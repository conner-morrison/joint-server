"""Relay storage on Postgres, for deployments with no disk of their own.

The same model as `relay.store` - workers, channels, memberships each with a
cursor, one increasing `seq` over the message log - with two differences.

Several processes read and write it at once, because a serverless deployment
runs as many copies of the application as it likes, so nothing is kept in
memory and any instance can serve any request.

And one deployment holds many **workspaces**. A workspace is a relay of its
own: its own channels, workers and messages, reached at its own path and
opened with its own password. `PgStore` owns the workspaces; `store.ws(slug)`
returns the relay inside one, whose methods are the ones `relay.store` has.
Nothing in a workspace can see anything in another, because every statement
carries the slug.

Passwords and tokens are stored as hashes: a copy of the database hands out no
working credentials.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import secrets
import time
from typing import Any

from psycopg import AsyncConnection, errors
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from relay.notify import CHANNEL as NOTIFY_CHANNEL, key as notify_key
from relay.kinds import KINDS, check_kind
from relay.reading import reading, thread_of
from relay.replies import compose, results_in
from relay.store import (  # one definition of a valid name, and of the server itself
    NAME_RE, SERVER_SENDER, _hash, check_name)

log = logging.getLogger("relay.pgstore")

SCHEMA = """
CREATE TABLE IF NOT EXISTS workspaces (
    slug          TEXT PRIMARY KEY,          -- what appears in the address
    name          TEXT NOT NULL DEFAULT '',  -- what the person typed
    password_hash TEXT NOT NULL,
    created_at    DOUBLE PRECISION NOT NULL
);

-- A worker is known by an id this server gave it. The id is its name to the
-- server and its way in at once, so it is random and long: everything else
-- about a worker can be edited, and none of it is what lets it speak.
--
-- `name` is what a person calls it, and need not be unique - two machines may
-- both reasonably be called "gmail". `token_hash` is only ever set on a worker
-- registered before ids existed, and is how that worker still gets in.
CREATE TABLE IF NOT EXISTS workers (
    workspace   TEXT NOT NULL REFERENCES workspaces(slug) ON DELETE CASCADE,
    worker_id   TEXT NOT NULL,
    name        TEXT NOT NULL DEFAULT '',
    token_hash  TEXT UNIQUE,
    -- Whether this worker may post a job the channel already has. Normally
    -- not: two workers watching the same board post one job between them.
    -- But a worker whose whole contribution is what it says *about* a job -
    -- a decision, a reason - is not repeating the job when it posts it again.
    may_repeat  BOOLEAN NOT NULL DEFAULT FALSE,
    -- What this worker is. Every switch that follows from it is set when it
    -- is named, and set again whenever anything about the workspace changes,
    -- so a channel can be put back in order by naming its workers.
    kind        TEXT,
    label       TEXT NOT NULL DEFAULT '',
    created_at  DOUBLE PRECISION NOT NULL,
    last_seen   DOUBLE PRECISION,
    PRIMARY KEY (workspace, worker_id)
);

-- A worker asking to join. It has nothing to offer but what it is called:
-- there is no credential for it to invent, and none for a person to carry
-- anywhere. The ticket is the one secret involved, it belongs to the request
-- rather than to the worker, and it is only good for asking what came of it.
-- `granted_id` is the answer, kept until the worker has collected it so that a
-- lost reply costs a retry rather than a registration.
CREATE TABLE IF NOT EXISTS registrations (
    workspace    TEXT NOT NULL REFERENCES workspaces(slug) ON DELETE CASCADE,
    ref          TEXT NOT NULL,
    name         TEXT NOT NULL,
    ticket_hash  TEXT NOT NULL,
    label        TEXT NOT NULL DEFAULT '',
    granted_id   TEXT,
    -- A refusal is kept rather than deleted. Deleted, it reads to the worker
    -- exactly like a request that expired, so it asks again - and a person
    -- who said no is asked the same question for ever.
    refused_at   DOUBLE PRECISION,
    requested_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace, ref)
);
CREATE INDEX IF NOT EXISTS registrations_ticket ON registrations(ticket_hash);

CREATE TABLE IF NOT EXISTS channels (
    workspace   TEXT NOT NULL REFERENCES workspaces(slug) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    created_at  DOUBLE PRECISION NOT NULL,
    -- Whether a worker is handed what others said about the same job along
    -- with the message. For a channel where work is passed along and each
    -- step needs what the step before it found.
    carries_thread BOOLEAN NOT NULL DEFAULT FALSE,
    -- Whether what is posted here is read as a job posting and handed to
    -- workers in parts. A channel carrying something else - replies, leads,
    -- anything - is left exactly as its publishers wrote it.
    reads_jobs  BOOLEAN NOT NULL DEFAULT FALSE,
    -- How many messages this channel keeps: NULL for the deployment's
    -- default, 0 for all of them.
    keep        INTEGER,
    -- Set, each message is handed to one taker rather than to every member,
    -- and the queue holds what was posted after this seq. NULL is a room.
    queue_from  BIGINT,
    PRIMARY KEY (workspace, name)
);

CREATE TABLE IF NOT EXISTS members (
    workspace   TEXT NOT NULL,
    channel     TEXT NOT NULL,
    worker_id   TEXT NOT NULL,
    cursor      BIGINT NOT NULL,
    joined_at   DOUBLE PRECISION NOT NULL,
    -- Whether this worker may repeat a job *here*. NULL means it has not been
    -- decided in this channel and the worker's own setting stands, which is
    -- what lets one answer serve every channel until one of them differs.
    may_repeat  BOOLEAN,
    -- Its turn among the takers of a queue: 1 is asked first. NULL means it is
    -- not a taker, and is handed everything as in any room.
    priority    INTEGER,
    -- Whose work it does here, for a kind that works for one person: it is
    -- handed only what names that person. NULL is no one, and so nothing.
    person      TEXT,
    -- Until when it is holding a poll open, which is what makes it idle and
    -- therefore first in line. A worker that is busy is not asking.
    polling_until DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (workspace, channel, worker_id),
    FOREIGN KEY (workspace, channel) REFERENCES channels(workspace, name) ON DELETE CASCADE,
    FOREIGN KEY (workspace, worker_id) REFERENCES workers(workspace, worker_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS members_worker ON members(workspace, worker_id);

-- Which taker a queued message was handed to. One row per message, so a
-- message cannot be handed to two of them, whichever instance asks. A claim
-- not acknowledged within the lease goes back to the queue.
CREATE TABLE IF NOT EXISTS claims (
    workspace   TEXT NOT NULL,
    channel     TEXT NOT NULL,
    seq         BIGINT NOT NULL,
    worker_id   TEXT NOT NULL,
    handed_at   DOUBLE PRECISION NOT NULL,
    acked_at    DOUBLE PRECISION,
    PRIMARY KEY (workspace, channel, seq),
    FOREIGN KEY (workspace, channel) REFERENCES channels(workspace, name) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS claims_worker ON claims(workspace, channel, worker_id);

-- Somewhere the server itself delivers to. Not a worker: nothing connects, so
-- there is nobody to approve and no token to hand out. A bot is registered
-- once for the workspace and then added to channels, exactly as a worker is.
--
-- Its token is kept as it is, because sending requires it in full. It is a
-- credential belonging to a service, not to a person, and whoever can read
-- this table can already read every message it would forward.
CREATE TABLE IF NOT EXISTS bots (
    workspace   TEXT NOT NULL REFERENCES workspaces(slug) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    kind        TEXT NOT NULL DEFAULT 'telegram',
    chat_id     TEXT NOT NULL,
    bot_token   TEXT NOT NULL,
    label       TEXT NOT NULL DEFAULT '',     -- what Telegram calls the bot
    created_at  DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace, name)
);

-- Which channels a bot is in, and how far it has been sent. The same shape as
-- a worker's membership, because it means the same thing.
CREATE TABLE IF NOT EXISTS bot_members (
    workspace   TEXT NOT NULL,
    channel     TEXT NOT NULL,
    bot         TEXT NOT NULL,
    cursor      BIGINT NOT NULL,
    joined_at   DOUBLE PRECISION NOT NULL,
    -- Workers this chat does not want to hear from. A channel may carry the
    -- work of two publishers where only one of them is worth a phone buzzing.
    deaf_to     TEXT[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (workspace, channel, bot),
    FOREIGN KEY (workspace, channel) REFERENCES channels(workspace, name) ON DELETE CASCADE,
    FOREIGN KEY (workspace, bot) REFERENCES bots(workspace, name) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS bot_members_pending ON bot_members(workspace, channel, cursor);

-- One message, asked for again by a person, for one member.
--
-- A cursor is a single mark: moving it back to reach one old message would
-- resend everything after it as well. This says "that one, once more" without
-- disturbing where the member had got to.
CREATE TABLE IF NOT EXISTS redeliveries (
    workspace   TEXT NOT NULL,
    channel     TEXT NOT NULL,
    worker_id   TEXT NOT NULL,
    seq         BIGINT NOT NULL,
    asked_at    DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace, channel, worker_id, seq)
);

-- Jobs to be let through no further. The key is the same id a publisher
-- gives a job, so muting is the dedupe rule pointed at something that has not
-- arrived yet: the job is refused at the door rather than stored, announced
-- and then explained away.
CREATE TABLE IF NOT EXISTS muted (
    workspace  TEXT NOT NULL REFERENCES workspaces(slug) ON DELETE CASCADE,
    key        TEXT NOT NULL,
    url        TEXT NOT NULL DEFAULT '',
    note       TEXT NOT NULL DEFAULT '',
    muted_at   DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace, key)
);

-- Somewhere to call when a channel gets something, for a worker that cannot
-- hold a request open - anything woken by an HTTP call rather than by asking.
--
-- It keeps a cursor like any other member, which is what makes it a trigger
-- rather than a delivery: a call that succeeds moves it to the head of the
-- channel, so a burst of ten items is one call saying there is work, and a
-- call that fails leaves it where it was and is tried again.
CREATE TABLE IF NOT EXISTS hooks (
    workspace   TEXT NOT NULL REFERENCES workspaces(slug) ON DELETE CASCADE,
    channel     TEXT NOT NULL,
    name        TEXT NOT NULL,
    url         TEXT NOT NULL,
    method      TEXT NOT NULL DEFAULT 'POST',
    headers     JSONB NOT NULL DEFAULT '{}'::jsonb,   -- an api key lives here
    body        JSONB,                                -- fixed payload, or the event
    cursor      BIGINT NOT NULL DEFAULT 0,
    created_at  DOUBLE PRECISION NOT NULL,
    last_at     DOUBLE PRECISION,
    last_status INTEGER,
    last_error  TEXT NOT NULL DEFAULT '',
    fires       BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (workspace, channel, name),
    FOREIGN KEY (workspace, channel) REFERENCES channels(workspace, name) ON DELETE CASCADE
);

-- Who hears whom in a channel. A channel is normally a room: everything
-- posted reaches every member. Some channels are a line of work instead, where
-- one worker answers another and a third answers that, and handing all of it
-- to all of them means each has to work out what is addressed to it.
--
-- A row says "what this sender posts here reaches this recipient". The rule is
-- per sender: a sender with no rows reaches everyone, as it always did, and a
-- sender with any rows reaches exactly those named. So a channel stays a room
-- until something is said about it, and then only the senders mentioned change.
CREATE TABLE IF NOT EXISTS routes (
    workspace   TEXT NOT NULL REFERENCES workspaces(slug) ON DELETE CASCADE,
    channel     TEXT NOT NULL,
    sender      TEXT NOT NULL,
    recipient   TEXT NOT NULL,
    made_at     DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace, channel, sender, recipient)
);

-- Something the server has to tell one worker about itself, rather than about
-- the world: that it has been put into a channel, or taken out of one. It is
-- not a message in a channel, because it is nobody else's business and because
-- a worker taken out of a channel can no longer be told anything through it.
--
-- Tied to the workspace and nothing else on purpose: a notice about leaving a
-- channel has to outlive the membership it describes, and one about a deleted
-- channel has to outlive the channel.
CREATE TABLE IF NOT EXISTS notices (
    id          BIGSERIAL PRIMARY KEY,
    workspace   TEXT NOT NULL REFERENCES workspaces(slug) ON DELETE CASCADE,
    worker_id   TEXT NOT NULL,
    kind        TEXT NOT NULL,              -- joined, or left
    channel     TEXT NOT NULL,
    at          DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS notices_worker ON notices(workspace, worker_id, id);

CREATE TABLE IF NOT EXISTS messages (
    seq         BIGSERIAL PRIMARY KEY,
    workspace   TEXT NOT NULL,
    channel     TEXT NOT NULL,
    sender      TEXT NOT NULL,              -- a worker id, or @server; not a foreign key so history survives
    client_id   TEXT,                       -- the publisher's id for this message, used to drop resends
    job_key     TEXT,                       -- the job this is about, read from its own link
    thread_key  TEXT,                       -- what ties it to the answers about it
                                            -- (its index is made alongside the column, in a
                                            -- migration: an older table has neither)
    body        JSONB NOT NULL,
    ts          DOUBLE PRECISION NOT NULL,
    -- Deleting a channel takes its messages, as it always has.
    FOREIGN KEY (workspace, channel) REFERENCES channels(workspace, name) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS messages_channel_seq ON messages(workspace, channel, seq);
CREATE INDEX IF NOT EXISTS messages_ts ON messages(ts);
-- What answers a message, found from the message: a handler is never handed a
-- lead something has already marked.
CREATE INDEX IF NOT EXISTS messages_reply_to
    ON messages(workspace, channel, (body->>'reply_to')) WHERE body ? 'reply_to';
-- One message per id in a channel, whoever published it, is made by
-- PgStore._dedupe_per_channel rather than here: an older database has a
-- different rule under a different name, and replacing it can fail on history.
"""


__all__ = ["PgStore", "WorkspaceStore", "SCHEMA", "NAME_RE", "check_name", "slugify",
           "ONLINE_WINDOW"]

# How many messages a channel keeps. The oldest go when the newest arrives,
# so a channel is the last hundred things that happened rather than everything
# that ever did. 0 keeps them all. A channel can choose its own; this is what
# one that has not chosen keeps.
CHANNEL_MAX = int(os.environ.get("RELAY_CHANNEL_MAX", "100"))

# How recently a worker must have been in touch to count as online.
#
# Nothing stays connected here: a worker holds one request at a time and opens
# the next when it returns, so being online means having been heard from
# lately rather than holding a socket. A worker waiting the full 25 seconds
# touches this at least that often, and this leaves room for two of those to
# be missed before it is called gone.
ONLINE_WINDOW = float(os.environ.get("RELAY_ONLINE_WINDOW", "75"))
# How long a refusal answers for. Long enough that a worker restarting in a
# loop cannot wear a person down; short enough that a change of mind costs a
# wait rather than a support request.
REFUSAL_STANDS = float(os.environ.get("RELAY_REFUSAL_STANDS", str(24 * 3600)))
# The most a taker is handed from a queue at once, whatever it asks for: a
# worker that asks for 200 and works through 10 would otherwise sit on the rest.
QUEUE_BATCH = int(os.environ.get("RELAY_QUEUE_BATCH", "10"))
# How long a taker has to acknowledge what it was handed before it goes back to
# the queue for someone else. Covers a hand-out that never arrived, or a taker
# that died holding it.
QUEUE_LEASE = float(os.environ.get("RELAY_QUEUE_LEASE", "300"))

# What is waiting in a queue for one taker: posted since the queue started, by
# someone who is not a taker there - a taker's own word is about the work, not
# more of it - held by nobody, and not routed away from it. Parameters:
# workspace, channel, queue_from, taker, taker.
def settled(g: str) -> str:
    """SQL true for a message that is itself an answer to another, or that an
    answer names with `reply_to`, whoever wrote it. Either way not a lead
    still to fetch."""
    return f"""({g}.body ? 'reply_to'
            OR EXISTS (SELECT 1 FROM messages r
                        WHERE r.workspace = {g}.workspace AND r.channel = {g}.channel
                          AND r.body ? 'reply_to' AND r.body->>'reply_to' = {g}.seq::text))"""


# The kinds that are never handed what is already settled.
SKIPS_FETCHED = [kind for kind, rules in KINDS.items() if rules.get("skips_fetched")]

# The kinds whose taking a message is itself the mark that it is fetched.
MARKS_TAKEN = [kind for kind, rules in KINDS.items() if rules.get("marks_taken")]


def taken_mark(g: str) -> str:
    """SQL true for a mark the server made when it handed a message over. It
    is for the console to show, not work for anyone. Takes one parameter,
    MARKS_TAKEN."""
    # Known by the id the server gave it, not by what it says: a handler's own
    # `fetched` mark says the same thing and still reaches everyone.
    # COALESCE because a message with no id compares as unknown, not false, and
    # NOT unknown would drop it from every delivery.
    return f"""COALESCE({g}.body ? 'reply_to'
            AND {g}.client_id = 'fetched-' || {g}.channel || '-' || ({g}.body->>'reply_to')
            AND EXISTS (SELECT 1 FROM workers tw
                         WHERE tw.workspace = {g}.workspace AND tw.worker_id = {g}.sender
                           AND tw.kind = ANY(%s)), FALSE)"""


# The kinds that work for one person, and are handed only what names them.
FOR_PERSON = [kind for kind, rules in KINDS.items() if rules.get("people")]


def for_person(g: str, mem: str) -> str:
    """SQL true for a message member `mem` is handed by person: any message,
    unless its worker works for one person, and then only one whose `person`
    is that person. A member with no person set is handed none of them: a
    proposal sent to the wrong person's account is worse than one held back.
    Takes one parameter, FOR_PERSON."""
    return f"""(NOT EXISTS (SELECT 1 FROM workers pw
                             WHERE pw.workspace = {mem}.workspace AND pw.worker_id = {mem}.worker_id
                               AND pw.kind = ANY(%s))
            OR lower(btrim({g}.body->>'person')) = lower(btrim({mem}.person)))"""

QUEUED = """g.workspace = %s AND g.channel = %s AND g.seq > %s AND g.sender <> %s
       AND NOT """ + settled("g") + """
       AND NOT EXISTS (SELECT 1 FROM members s
                        WHERE s.workspace = g.workspace AND s.channel = g.channel
                          AND s.worker_id = g.sender AND s.priority IS NOT NULL)
       AND NOT EXISTS (SELECT 1 FROM claims k
                        WHERE k.workspace = g.workspace AND k.channel = g.channel
                          AND k.seq = g.seq)
       AND (NOT EXISTS (SELECT 1 FROM routes t
                         WHERE t.workspace = g.workspace AND t.channel = g.channel
                           AND t.sender = g.sender)
            OR EXISTS (SELECT 1 FROM routes t
                        WHERE t.workspace = g.workspace AND t.channel = g.channel
                          AND t.sender = g.sender AND t.recipient = %s))"""


# Upwork names a job in its own links: ~021987abc. Two links to one job differ
# in their tracking, never in that. This is the rule a publisher uses to name a
# job, and muting has to agree with it exactly or it would mute nothing.
UPWORK_JOB = re.compile(r"~[0-9a-z]+", re.I)


WORKER_NAME_RE = re.compile(r"^[^\x00-\x1f]{1,64}$")


def check_worker_name(name: str) -> str:
    """What a worker calls itself, tidied. A name is shown to people and is
    nothing else: it does not have to be unique, and it never has to be typed
    into an address, so it may contain whatever reads well."""
    said = " ".join((name or "").split())
    if not said or not WORKER_NAME_RE.match(said):
        raise ValueError("a worker needs a name of 1 to 64 characters")
    return said


def new_worker_id() -> str:
    """The id this server gives a worker when it is registered.

    It identifies the worker and lets it in, both, which is why it is random
    and not counted: a guessable id would be a way into a workspace. Shaped so
    it is safe in an address, because it travels in one.
    """
    return "w-" + secrets.token_hex(16)


UPWORK_JOB_URL = re.compile(r"upwork\.com/jobs/(~[0-9a-z]+)", re.I)
# Where a publisher puts the job's own link. Looked at first, so a job
# mentioned inside a description does not decide what the message is about.
JOB_LINK_KEYS = ("upworkUrl", "upwork_url", "job_url", "jobUrl", "jobLink", "url", "link")


def job_of(body: Any) -> str | None:
    """The job a message is about, from the job's own link.

    The publisher's id is what normally keeps a repeat from being stored, but
    that only works for a publisher that sends one. Reading the link instead
    means two workers watching the same board - or one worker reading the same
    job out of two emails - post a job once between them, whatever either of
    them chose to call it.
    """
    def found(value: Any) -> str | None:
        if isinstance(value, str):
            seen = UPWORK_JOB_URL.search(value)
            return f"job:{seen.group(1).lower()}" if seen else None
        if isinstance(value, dict):
            for item in value.values():
                got = found(item)
                if got:
                    return got
        elif isinstance(value, (list, tuple)):
            for item in value:
                got = found(item)
                if got:
                    return got
        return None

    if isinstance(body, dict):
        for key in JOB_LINK_KEYS:
            got = found(body.get(key))
            if got:
                return got
        for key in ("links", "urls"):
            got = found(body.get(key))
            if got:
                return got
    # Nothing under a name this server knows. A job written as labelled text
    # carries its link in the text, so the whole body is worth one look.
    return found(body if isinstance(body, str) else json.dumps(body, default=str))


def job_key(url_or_key: str) -> str:
    """The id a job is known by, from a link or from an id already formed."""
    said = (url_or_key or "").strip()
    if not said:
        return ""
    if not said.startswith(("http://", "https://")):
        return said                      # already an id
    found = UPWORK_JOB.search(said)
    return f"job:{found.group(0)}" if found else f"job:{said}"


def slugify(name: str) -> str:
    """The address a workspace lives at, from the name someone typed. Matches
    what the console derives, so both agree on where a workspace is."""
    return "".join(c for c in "".join(name.strip().lower().split())
                   if c.isascii() and (c.isalnum() or c in "_.-"))


def _message(row: dict[str, Any]) -> dict[str, Any]:
    """A stored row as it is handed over.

    `body` is what the publisher sent, untouched. `fields` is the server's
    reading of it under one set of names, added only when there is something to
    read: every worker would otherwise write that parser itself, and each would
    get a slightly different answer from the same message.
    """
    message = {"seq": row["seq"], "channel": row["channel"], "sender": row["sender"],
               "body": row["body"], "ts": row["ts"]}
    # Only where the channel says what it carries is a job posting. Elsewhere a
    # body is whatever its publisher meant by it, and reading it into job-shaped
    # parts would be this server deciding what someone else's channel is for.
    if row.get("reads_jobs"):
        read = reading(row["body"])
        if read:
            message["fields"] = read
    # Which job this message was filed under, where the channel carries one.
    # Not always the job the message names: an answer that forgot to echo the
    # id is tied back by what it copied, and without this there is no way to
    # see that it was - or that it was not.
    if row.get("thread_key"):
        message["job"] = row["thread_key"]
    return message


class PgStore:
    """The deployment: a pool, and the workspaces in it.

    Async because every call is a network round trip; a blocking driver would
    stall the event loop for the whole of it.
    """

    def __init__(self, dsn: str, *, min_size: int = 0, max_size: int = 3):
        # Opened on first use, not at startup. An instance that only serves the
        # console should not pay for a connection, and a database that is
        # unreachable should fail the request that needed it with something
        # readable rather than killing the process before it can answer at all.
        self.pool = AsyncConnectionPool(dsn, min_size=min_size, max_size=max_size,
                                        open=False, kwargs={"row_factory": dict_row})
        self._ready = False
        self._opening = asyncio.Lock()

    async def open(self) -> None:
        await self.ready()

    async def ready(self) -> None:
        """Connect and make sure the schema is there, once per process."""
        if self._ready:
            return
        async with self._opening:
            if self._ready:
                return
            await self.pool.open(wait=True, timeout=15)
            await self.setup()
            self._ready = True

    async def close(self) -> None:
        if self.pool.closed:
            return
        await self.pool.close()

    async def setup(self) -> None:
        """Create the schema if it is not there. Two instances starting at once
        both run CREATE TABLE IF NOT EXISTS, and Postgres may raise a duplicate
        object error rather than serialise them, which is not a failure."""
        async with self.pool.connection() as conn:
            try:
                await conn.execute(SCHEMA)
            except (errors.DuplicateTable, errors.DuplicateObject, errors.UniqueViolation):
                pass
        await self._dedupe_per_channel()
        await self._retire_tokens()
        await self._read_job_links()
        await self._find_job_channels()

    async def _dedupe_per_channel(self) -> None:
        """One message per id in a channel, whoever published it.

        The same job can reach two different workers - a mail parser and a
        webhook, say - and in one channel it is still one job. In another
        channel it is that channel's own copy: posting a job to #jobs must not
        stop the same job going to #github.

        Earlier databases deduplicated per sender (`messages_dedupe`) or across
        the whole workspace (`messages_dedupe_workspace`). Either is replaced
        by name here, since `CREATE INDEX IF NOT EXISTS` never changes an index
        that exists. Done in its own transaction and never at the cost of
        starting: a deployment that cannot change its dedupe should still run.
        """
        try:
            async with self.pool.connection() as conn:
                async with conn.transaction():
                    have = await (await conn.execute(
                        "SELECT 1 FROM pg_indexes WHERE indexname = 'messages_dedupe_channel'"
                    )).fetchone()
                    if have is None:
                        # Two messages in one channel already sharing an id, from
                        # different senders, make the index impossible. They are
                        # history and not ours to delete, so say so and leave the
                        # old rule in place.
                        clash = await (await conn.execute("""
                            SELECT workspace, channel, client_id, COUNT(*) AS n FROM messages
                             WHERE client_id IS NOT NULL
                             GROUP BY workspace, channel, client_id HAVING COUNT(*) > 1
                             LIMIT 1""")).fetchone()
                        if clash is not None:
                            log.warning(
                                "keeping the old dedupe: id %r in #%s of workspace %r is already "
                                "on %d messages. Remove or re-id them to dedupe per channel.",
                                clash["client_id"], clash["channel"], clash["workspace"],
                                clash["n"])
                            return
                        await conn.execute(
                            "CREATE UNIQUE INDEX messages_dedupe_channel "
                            "ON messages(workspace, channel, client_id) WHERE client_id IS NOT NULL")
                        log.info("dedupe now covers each channel on its own")
                    await conn.execute("DROP INDEX IF EXISTS messages_dedupe_workspace")
                    await conn.execute("DROP INDEX IF EXISTS messages_dedupe")
        except Exception as exc:                 # noqa: BLE001 - reported, never fatal
            log.warning("could not change dedupe (%s); the old rule still applies",
                        type(exc).__name__)

    async def _read_job_links(self) -> None:
        """Give the messages already stored the job key they would get now.

        Without this, a job posted before this existed is not recognised when
        it is posted again, and the first repeat of every job already in a
        channel gets through. Reading them once at startup costs one pass over
        a few hundred rows and saves every one of those.

        Never at the cost of starting.
        """
        # The column and its index first, in their own transaction: a table made
        # before this existed has neither, and nothing below may be allowed to
        # roll back the one thing that stops every write failing.
        try:
            async with self.pool.connection() as conn:
                await conn.execute("ALTER TABLE messages ADD COLUMN IF NOT EXISTS job_key TEXT")
                # Added here for the same reason: a table that already exists
                # gains nothing from CREATE TABLE IF NOT EXISTS.
                await conn.execute("ALTER TABLE bot_members ADD COLUMN IF NOT EXISTS "
                                   "deaf_to TEXT[] NOT NULL DEFAULT '{}'")
                await conn.execute("ALTER TABLE workers ADD COLUMN IF NOT EXISTS "
                                   "may_repeat BOOLEAN NOT NULL DEFAULT FALSE")
                # Nullable here, and deliberately: not decided is not the same
                # as decided no.
                await conn.execute("ALTER TABLE members ADD COLUMN IF NOT EXISTS "
                                   "may_repeat BOOLEAN")
                await conn.execute("ALTER TABLE channels ADD COLUMN IF NOT EXISTS "
                                   "reads_jobs BOOLEAN NOT NULL DEFAULT FALSE")
                await conn.execute("ALTER TABLE channels ADD COLUMN IF NOT EXISTS "
                                   "carries_thread BOOLEAN NOT NULL DEFAULT FALSE")
                await conn.execute("ALTER TABLE channels ADD COLUMN IF NOT EXISTS keep INTEGER")
                await conn.execute("ALTER TABLE channels ADD COLUMN IF NOT EXISTS queue_from BIGINT")
                await conn.execute("ALTER TABLE members ADD COLUMN IF NOT EXISTS priority INTEGER")
                await conn.execute("ALTER TABLE members ADD COLUMN IF NOT EXISTS person TEXT")
                await conn.execute("ALTER TABLE members ADD COLUMN IF NOT EXISTS "
                                   "polling_until DOUBLE PRECISION NOT NULL DEFAULT 0")
                await conn.execute("ALTER TABLE workers ADD COLUMN IF NOT EXISTS kind TEXT")
                await conn.execute("ALTER TABLE registrations ADD COLUMN IF NOT EXISTS "
                                   "refused_at DOUBLE PRECISION")
                await conn.execute("ALTER TABLE messages ADD COLUMN IF NOT EXISTS "
                                   "thread_key TEXT")
                await conn.execute("CREATE INDEX IF NOT EXISTS messages_thread "
                                   "ON messages(workspace, channel, thread_key)")
                await conn.execute("CREATE INDEX IF NOT EXISTS messages_job "
                                   "ON messages(workspace, channel, job_key)")
        except Exception as exc:                 # noqa: BLE001 - reported, never fatal
            log.warning("could not add the job column (%s); jobs will not be deduplicated "
                        "by their link", type(exc).__name__)
            return
        try:
            async with self.pool.connection() as conn:
                missing = await (await conn.execute(
                    "SELECT seq, body FROM messages "
                    " WHERE job_key IS NULL OR thread_key IS NULL")).fetchall()
                found = []
                for row in missing:
                    key, thread = job_of(row["body"]), thread_of(row["body"])
                    if thread is None:
                        thread = await self._thread_by_source_in(conn, row["seq"], row["body"])
                    if key or thread:
                        found.append((key, thread, row["seq"]))
                for key, thread, seq in found:
                    await conn.execute(
                        "UPDATE messages SET job_key = COALESCE(job_key, %s), "
                        "                    thread_key = COALESCE(thread_key, %s) WHERE seq = %s",
                        (key, thread, seq))
                if found:
                    log.info("read the job link of %d stored messages", len(found))
        except Exception as exc:                 # noqa: BLE001 - reported, never fatal
            log.warning("could not read job links from stored messages (%s); a job posted "
                        "before now may get through once more", type(exc).__name__)

    async def _find_job_channels(self) -> None:
        """Turn the reading on where it is plainly already wanted.

        A channel is read as job postings only if it says so, and nothing says
        so on an existing database. Rather than leave a working channel
        suddenly handing out bodies and nothing else, one is switched on where
        it already holds a posting with an Upwork job link in it - which is a
        job channel by any reading, and is not true of a channel carrying
        replies, leads, or anything else.

        Once only: a channel switched off by hand stays off, because this runs
        against channels that have never been asked.
        """
        try:
            async with self.pool.connection() as conn:
                await conn.execute("""
                    UPDATE channels c SET reads_jobs = TRUE
                     WHERE c.reads_jobs = FALSE
                       AND EXISTS (SELECT 1 FROM messages m
                                    WHERE m.workspace = c.workspace AND m.channel = c.name
                                      AND m.job_key IS NOT NULL)""")
        except Exception as exc:                 # noqa: BLE001 - reported, never fatal
            log.warning("could not work out which channels carry job postings (%s); "
                        "turn the reading on by hand", type(exc).__name__)

    async def _thread_by_source_in(self, conn: Any, seq: int, body: Any) -> str | None:
        """The same rescue, for a message already stored. Looked up by what it
        copied, in the channel it is in."""
        sources = []
        for item in results_in(body):
            for key in ("source", "url", "from"):
                said = item.get(key) if isinstance(item, dict) else None
                if isinstance(said, str) and said.startswith(("http://", "https://")):
                    sources.append(said)
                    break
        if not sources:
            return None
        for url in sources[:5]:
            row = await (await conn.execute("""
                SELECT m.thread_key FROM messages m
                  JOIN messages me ON me.seq = %s
                 WHERE m.workspace = me.workspace AND m.channel = me.channel
                   AND m.thread_key IS NOT NULL AND m.seq <> me.seq
                   AND m.body::text LIKE %s
                 ORDER BY m.seq DESC LIMIT 1""", (seq, f"%{url}%"))).fetchone()
            if row is not None:
                return str(row["thread_key"])
        return None

    async def _retire_tokens(self) -> None:
        """Move an existing database to workers identified by an id.

        A worker used to arrive with an id and a token it chose itself. Now it
        arrives with a name and the server gives it an id. The workers already
        registered keep their token, because the alternative is a pipeline that
        stops at deploy time and three machines to go and edit before it runs
        again; their name becomes the id they were registered under, which is
        what a person had been reading all along.

        Requests still waiting under the old flow cannot be honoured - their
        whole premise was a token the worker brought - so that table goes.

        Never at the cost of starting: a deployment that cannot migrate should
        still serve the workers it has.
        """
        try:
            async with self.pool.connection() as conn:
                await conn.execute(
                    "ALTER TABLE workers ADD COLUMN IF NOT EXISTS name TEXT NOT NULL DEFAULT ''")
                # Written before ids existed: the id was the name.
                await conn.execute("UPDATE workers SET name = worker_id WHERE name = ''")
                # A worker registered from now on has no token at all.
                await conn.execute("ALTER TABLE workers ALTER COLUMN token_hash DROP NOT NULL")
                await conn.execute("DROP TABLE IF EXISTS pending_workers")
        except Exception as exc:                 # noqa: BLE001 - reported, never fatal
            log.warning("could not move workers onto ids (%s); they keep their tokens",
                        type(exc).__name__)

    async def _all(self, sql: str, args: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        await self.ready()
        async with self.pool.connection() as conn:
            cur = await conn.execute(sql, args)
            return await cur.fetchall()

    async def _one(self, sql: str, args: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        await self.ready()
        async with self.pool.connection() as conn:
            cur = await conn.execute(sql, args)
            return await cur.fetchone()

    async def _run(self, sql: str, args: tuple[Any, ...] = ()) -> int:
        await self.ready()
        async with self.pool.connection() as conn:
            cur = await conn.execute(sql, args)
            return cur.rowcount

    # --- workspaces ------------------------------------------------------
    def ws(self, slug: str) -> WorkspaceStore:
        """The relay inside one workspace. Does not check that it exists:
        callers authenticate first, which settles that."""
        return WorkspaceStore(self, slug)

    async def create_workspace(self, slug: str, password: str, name: str = "") -> None:
        check_name("workspace", slug)
        if not password:
            raise ValueError("a workspace needs a password")
        try:
            await self._run(
                "INSERT INTO workspaces(slug, name, password_hash, created_at) VALUES (%s, %s, %s, %s)",
                (slug, name or slug, _hash(password), time.time()))
        except errors.UniqueViolation:
            raise ValueError(f"workspace {slug!r} already exists") from None

    async def find_workspace(self, slug: str) -> dict[str, Any] | None:
        """Slug, name and when it was made. Never the password hash."""
        return await self._one(
            "SELECT slug, name, created_at FROM workspaces WHERE slug = %s", (slug,))

    async def workspace_exists(self, slug: str) -> bool:
        return await self._one("SELECT 1 FROM workspaces WHERE slug = %s", (slug,)) is not None

    async def check_password(self, slug: str, password: str) -> bool:
        """Whether this password opens this workspace. Compared as hashes and
        in constant time, so neither the password nor whether the workspace
        exists can be read off the time it takes."""
        row = await self._one("SELECT password_hash FROM workspaces WHERE slug = %s", (slug,))
        # Still compare when there is no such workspace, so a missing one and a
        # wrong password cost the same.
        return secrets.compare_digest(row["password_hash"] if row else "x" * 64, _hash(password)) and row is not None

    async def set_password(self, slug: str, password: str) -> bool:
        if not password:
            raise ValueError("a workspace needs a password")
        return await self._run("UPDATE workspaces SET password_hash = %s WHERE slug = %s",
                               (_hash(password), slug)) > 0

    async def remove_workspace(self, slug: str) -> bool:
        return await self._run("DELETE FROM workspaces WHERE slug = %s", (slug,)) > 0

    async def list_workspaces(self) -> list[dict[str, Any]]:
        """Slugs and names only. Never the password hashes."""
        return await self._all("SELECT slug, name, created_at FROM workspaces ORDER BY slug")

    # --- bot delivery, across every workspace ----------------------------
    async def hooks_with_work(self, limit: int = 50, retry: float = 60.0) -> list[dict[str, Any]]:
        """Triggers with something to be woken for. Asked deployment-wide, like
        the bots, because one loop serves the whole server."""
        return await self._all("""
            SELECT h.*, (SELECT MAX(seq) FROM messages g
                          WHERE g.workspace = h.workspace AND g.channel = h.channel) AS head,
                        (SELECT COUNT(*) FROM messages g
                          WHERE g.workspace = h.workspace AND g.channel = h.channel
                            AND g.seq > h.cursor) AS waiting
              FROM hooks h
             WHERE EXISTS (SELECT 1 FROM messages g
                            WHERE g.workspace = h.workspace AND g.channel = h.channel
                              AND g.seq > h.cursor)
               -- One that just failed is left alone for a while: a trigger
               -- whose address is wrong would otherwise be called on every
               -- publish, for ever.
               AND (h.last_at IS NULL OR h.last_at < %s
                    OR (h.last_status BETWEEN 200 AND 299))
             ORDER BY h.cursor LIMIT %s""", (time.time() - retry, limit))

    async def hook_fired(self, workspace: str, channel: str, name: str, seq: int,
                         status: int, error: str = "") -> None:
        """A call that was answered moves the trigger to the head of the
        channel: it says there is work, not what the work is, so one call
        covers everything that arrived while it was being made."""
        await self._run("""
            UPDATE hooks SET cursor = GREATEST(cursor, %s), last_at = %s, last_status = %s,
                             last_error = %s, fires = fires + 1
             WHERE workspace = %s AND channel = %s AND name = %s""",
            (seq, time.time(), status, error[:300], workspace, channel, name))

    async def hook_failed(self, workspace: str, channel: str, name: str,
                          status: int, error: str) -> None:
        """Left where it was, so it is tried again."""
        await self._run("""
            UPDATE hooks SET last_at = %s, last_status = %s, last_error = %s
             WHERE workspace = %s AND channel = %s AND name = %s""",
            (time.time(), status, error[:300], workspace, channel, name))

    async def bots_with_work(self, limit: int = 50) -> list[dict[str, Any]]:
        """Bot memberships that have something waiting. Asked deployment-wide,
        because the sender is one loop for the whole server rather than one
        per workspace."""
        return await self._all("""
            SELECT m.workspace, m.channel, m.bot AS name, m.cursor, m.deaf_to,
                   b.kind, b.chat_id, b.bot_token
              FROM bot_members m JOIN bots b
                ON b.workspace = m.workspace AND b.name = m.bot
             WHERE EXISTS (SELECT 1 FROM messages g
                            WHERE g.workspace = m.workspace AND g.channel = m.channel
                              AND g.seq > m.cursor)
             ORDER BY m.cursor
             LIMIT %s""", (limit,))

    async def bot_ack(self, workspace: str, channel: str, name: str, seq: int) -> None:
        """Advance a bot's cursor on one channel. Never backwards, so a
        redelivery cannot undo what was already sent."""
        await self._run("""
            UPDATE bot_members SET cursor = GREATEST(cursor, %s)
             WHERE workspace = %s AND channel = %s AND bot = %s""",
            (seq, workspace, channel, name))

    async def prune(self, before_ts: float) -> int:
        """Old messages, across every workspace."""
        return await self._run("DELETE FROM messages WHERE ts < %s", (before_ts,))


class WorkspaceStore:
    """One workspace's relay. Every statement carries the slug, so nothing here
    can reach into another workspace even if asked to."""

    def __init__(self, store: PgStore, slug: str):
        self.store = store
        self.slug = slug

    # --- workers ---------------------------------------------------------
    async def add_worker(self, name: str, label: str = "") -> dict[str, Any]:
        """Register a worker outright, without waiting to be asked. The id is
        the server's to give, here as everywhere."""
        name = check_worker_name(name)
        worker_id = new_worker_id()
        await self.store._run(
            "INSERT INTO workers(workspace, worker_id, name, label, created_at) "
            "VALUES (%s, %s, %s, %s, %s)", (self.slug, worker_id, name, label, time.time()))
        return {"worker_id": worker_id, "name": name}

    async def rename_worker(self, worker_id: str, name: str) -> str | None:
        """A name is only what people call it, so it can be corrected without
        anything else changing: the id goes on working."""
        name = check_worker_name(name)
        changed = await self.store._run(
            "UPDATE workers SET name = %s WHERE workspace = %s AND worker_id = %s",
            (name, self.slug, worker_id))
        return name if changed else None

    async def set_member_repeats(self, channel: str, worker_id: str,
                                 allowed: bool | None) -> bool:
        """Whether this worker may repeat a job in this channel in particular.

        None puts the question back to the worker's own setting, which is not
        the same as answering no: a channel that has never been asked should
        follow a decision made later somewhere else.
        """
        return await self.store._run(
            "UPDATE members SET may_repeat = %s "
            " WHERE workspace = %s AND channel = %s AND worker_id = %s",
            (allowed, self.slug, channel, worker_id)) > 0

    async def set_kind(self, worker_id: str, kind: str | None) -> bool:
        """Say what a worker is, and put everything that follows from it in
        order. None takes the kind away and leaves every switch as it stands:
        forgetting what something is should not undo what was decided."""
        kind = check_kind(kind)
        changed = await self.store._run(
            "UPDATE workers SET kind = %s WHERE workspace = %s AND worker_id = %s",
            (kind, self.slug, worker_id)) > 0
        if changed and kind:
            await self.apply_kinds()
        return changed

    async def apply_kinds(self) -> None:
        """Set every switch that follows from what the workers here are.

        Done for the whole workspace at once, because half of it is about pairs
        - who hands work to whom - and naming one worker settles nothing until
        the other is named too. Idempotent on purpose: running it twice is the
        same as running it once, which is what makes it a repair.

        A worker with no kind is left alone, and so is every switch about it.
        """
        workers = {w["worker_id"]: w for w in await self.store._all(
            "SELECT worker_id, kind FROM workers WHERE workspace = %s AND kind IS NOT NULL",
            (self.slug,))}
        if not workers:
            return
        for worker_id, row in workers.items():
            rules = KINDS.get(row["kind"])
            if rules:
                await self.store._run(
                    "UPDATE workers SET may_repeat = %s WHERE workspace = %s AND worker_id = %s",
                    (bool(rules["repeats"]), self.slug, worker_id))

        members: dict[str, list[str]] = {}
        for row in await self.store._all(
                "SELECT channel, worker_id FROM members WHERE workspace = %s "
                " ORDER BY joined_at, worker_id", (self.slug,)):
            members.setdefault(row["channel"], []).append(row["worker_id"])

        for channel, here in members.items():
            typed = [w for w in here if w in workers]
            for worker_id in typed:
                rules = KINDS.get(workers[worker_id]["kind"], {})
                # Next in line, in the order they joined. A turn already given,
                # by hand or before, is kept.
                if rules.get("takes_turns"):
                    await self.store._run("""
                        UPDATE members m SET priority = (
                               SELECT COALESCE(MAX(o.priority), 0) + 1 FROM members o
                                WHERE o.workspace = m.workspace AND o.channel = m.channel)
                         WHERE m.workspace = %s AND m.channel = %s AND m.worker_id = %s
                           AND m.priority IS NULL""", (self.slug, channel, worker_id))
                wanted = {other for other in typed
                          if workers[other]["kind"] in rules.get("sends_to", ())
                          and other != worker_id}
                await self.store._run(
                    "DELETE FROM routes WHERE workspace = %s AND channel = %s AND sender = %s",
                    (self.slug, channel, worker_id))
                for recipient in sorted(wanted):
                    await self.store._run("""
                        INSERT INTO routes(workspace, channel, sender, recipient, made_at)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (workspace, channel, sender, recipient) DO NOTHING""",
                        (self.slug, channel, worker_id, recipient, time.time()))
            # Which publishers a chat here is not told about. Only the typed
            # ones are decided: a chat told to ignore something untyped was
            # told so by a person, and that stands.
            deaf = sorted(w for w in typed
                          if not KINDS.get(workers[w]["kind"], {}).get("chats_hear", True))
            keep_typed = {w for w in typed}
            for bot in await self.store._all(
                    "SELECT bot, deaf_to FROM bot_members WHERE workspace = %s AND channel = %s",
                    (self.slug, channel)):
                by_hand = [w for w in (bot["deaf_to"] or ()) if w not in keep_typed]
                await self.store._run(
                    "UPDATE bot_members SET deaf_to = %s "
                    " WHERE workspace = %s AND channel = %s AND bot = %s",
                    (sorted(set(by_hand) | set(deaf)), self.slug, channel, bot["bot"]))

    async def set_repeats(self, worker_id: str, allowed: bool) -> bool:
        """Whether this worker may post a job the channel already has.

        The rule exists because two workers watching the same board should post
        one job between them. It is wrong for a worker whose contribution is
        what it says *about* a job - a decision, a reason, a score - because
        then the second posting is not the job again, it is the judgement, and
        dropping it drops the only part worth having.
        """
        return await self.store._run(
            "UPDATE workers SET may_repeat = %s WHERE workspace = %s AND worker_id = %s",
            (allowed, self.slug, worker_id)) > 0

    async def reissue_id(self, worker_id: str) -> dict[str, Any] | None:
        """A new id for a worker whose id got out, keeping everything else: the
        same name, the same channels, the same place in each of them.

        Done as a new row the memberships are moved onto, because the id is
        what they are keyed by. The old id stops working the moment this
        returns, which is the point of asking for it.
        """
        row = await self.store._one(
            "SELECT name, label, created_at FROM workers WHERE workspace = %s AND worker_id = %s",
            (self.slug, worker_id))
        if row is None:
            return None
        fresh = new_worker_id()
        async with self.store.pool.connection() as conn:
            async with conn.transaction():
                await conn.execute(
                    "INSERT INTO workers(workspace, worker_id, name, label, created_at) "
                    "VALUES (%s, %s, %s, %s, %s)",
                    (self.slug, fresh, row["name"], row["label"], row["created_at"]))
                await conn.execute(
                    "UPDATE members SET worker_id = %s WHERE workspace = %s AND worker_id = %s",
                    (fresh, self.slug, worker_id))
                await conn.execute(
                    "UPDATE redeliveries SET worker_id = %s WHERE workspace = %s AND worker_id = %s",
                    (fresh, self.slug, worker_id))
                # Everything else keyed by who this worker is. A new id that
                # left these behind would be the quietest kind of breakage:
                # the worker still works, and what it posts stops arriving.
                await conn.execute(
                    "UPDATE routes SET sender = %s WHERE workspace = %s AND sender = %s",
                    (fresh, self.slug, worker_id))
                await conn.execute(
                    "UPDATE routes SET recipient = %s WHERE workspace = %s AND recipient = %s",
                    (fresh, self.slug, worker_id))
                await conn.execute(
                    "UPDATE bot_members SET deaf_to = array_replace(deaf_to, %s, %s) "
                    " WHERE workspace = %s AND %s = ANY(deaf_to)",
                    (worker_id, fresh, self.slug, worker_id))
                await conn.execute("DELETE FROM workers WHERE workspace = %s AND worker_id = %s",
                                   (self.slug, worker_id))
        return {"worker_id": fresh, "name": row["name"]}

    async def remove_worker(self, worker_id: str) -> bool:
        """Takes its memberships with it, and everything said about it.

        A route naming a worker that is gone would go on narrowing the sender
        it mentions - a channel quietly delivering to nobody - so it goes too.
        """
        async with self.store.pool.connection() as conn:
            async with conn.transaction():
                await conn.execute(
                    "DELETE FROM routes WHERE workspace = %s AND (sender = %s OR recipient = %s)",
                    (self.slug, worker_id, worker_id))
                await conn.execute(
                    "UPDATE bot_members SET deaf_to = array_remove(deaf_to, %s) "
                    " WHERE workspace = %s AND %s = ANY(deaf_to)",
                    (worker_id, self.slug, worker_id))
                cur = await conn.execute(
                    "DELETE FROM workers WHERE workspace = %s AND worker_id = %s",
                    (self.slug, worker_id))
                return cur.rowcount > 0

    async def worker_exists(self, worker_id: str) -> bool:
        return await self.store._one("SELECT 1 FROM workers WHERE workspace = %s AND worker_id = %s",
                                     (self.slug, worker_id)) is not None

    async def name_of(self, worker_id: str) -> str:
        """What to call a worker when showing it to a person. Falls back to the
        id, which is all there is to say about a worker that has no name."""
        row = await self.store._one(
            "SELECT name FROM workers WHERE workspace = %s AND worker_id = %s",
            (self.slug, worker_id))
        return str(row["name"] or worker_id) if row else worker_id

    async def authenticate(self, presented: str) -> str | None:
        """The worker behind what arrived in the Authorization header.

        Normally the id itself: it is the credential now, so a worker needs
        nothing else to carry. A worker registered before ids existed is found
        by its token instead, so a pipeline that was working did not stop the
        day this changed. Scoped to this workspace, because the address already
        says which workspace is being asked.
        """
        if not presented:
            return None
        row = await self.store._one(
            "SELECT worker_id FROM workers "
            " WHERE workspace = %s AND worker_id = %s AND token_hash IS NULL",
            (self.slug, presented))
        if row is not None:
            return str(row["worker_id"])
        row = await self.store._one(
            "SELECT worker_id FROM workers WHERE workspace = %s AND token_hash = %s",
            (self.slug, _hash(presented)))
        return str(row["worker_id"]) if row else None

    async def touch_worker(self, worker_id: str) -> None:
        await self.store._run("UPDATE workers SET last_seen = %s WHERE workspace = %s AND worker_id = %s",
                              (time.time(), self.slug, worker_id))

    async def list_workers(self) -> list[dict[str, Any]]:
        """Name first: it is what a person reads. The id comes too, because it
        is what the worker was given and what it is identified by here."""
        rows = await self.store._all(
            "SELECT worker_id, name, label, created_at, last_seen, may_repeat, kind, "
            "       (token_hash IS NOT NULL) AS legacy, "
            "       (last_seen IS NOT NULL AND last_seen > %s) AS online "
            "  FROM workers WHERE workspace = %s ORDER BY name, worker_id",
            (time.time() - ONLINE_WINDOW, self.slug))
        channels: dict[str, list[str]] = {}
        for m in await self.store._all(
                "SELECT worker_id, channel FROM members WHERE workspace = %s ORDER BY channel", (self.slug,)):
            channels.setdefault(m["worker_id"], []).append(m["channel"])
        return [{**r, "name": r["name"] or r["worker_id"],
                 "channels": channels.get(r["worker_id"], [])} for r in rows]

    # --- registering -----------------------------------------------------
    # A worker arrives knowing nothing and holding nothing. It says what it is
    # called; a person here says yes; the server gives it an id and that id is
    # how it speaks from then on. Nobody copies a secret from one machine to
    # another at any point, because there is never one to copy.
    async def request_worker(self, name: str, label: str = "") -> dict[str, Any]:
        """Ask to join. Returns the ticket to come back with, which is good for
        one thing: asking what came of this request."""
        name = check_worker_name(name)
        ticket = secrets.token_urlsafe(32)
        ref = secrets.token_hex(8)
        # A worker that asks again while its first request is still waiting is
        # the same worker asking again - it restarted, or lost the ticket. One
        # row per name waiting, so a person is not asked to approve the same
        # machine four times and left wondering which one is real. An answered
        # request is left alone: it is a record of something that happened.
        # Asking again after being told no is not a new request. Said plainly
        # rather than quietly queued, or a person who refused something is
        # asked the same question until they give in.
        refused = await self.store._one(
            "SELECT refused_at FROM registrations "
            " WHERE workspace = %s AND name = %s AND refused_at IS NOT NULL "
            "   AND refused_at > %s ORDER BY refused_at DESC LIMIT 1",
            (self.slug, name, time.time() - REFUSAL_STANDS))
        if refused is not None:
            raise PermissionError(
                f"{name!r} was refused here. Nothing is waiting for approval, and asking "
                "again will not change that until someone removes the refusal.")
        await self.store._run(
            "DELETE FROM registrations WHERE workspace = %s AND name = %s "
            "  AND granted_id IS NULL AND refused_at IS NULL", (self.slug, name))
        await self.store._run(
            "INSERT INTO registrations(workspace, ref, name, ticket_hash, label, requested_at) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (self.slug, ref, name, _hash(ticket), label, time.time()))
        # An answered request is kept only so a worker that missed the answer
        # can ask again. After a week it has either collected it or gone.
        await self.store._run(
            "DELETE FROM registrations WHERE workspace = %s AND granted_id IS NOT NULL "
            "  AND requested_at < %s", (self.slug, time.time() - 7 * 86400))
        return {"ref": ref, "ticket": ticket, "name": name}

    async def registration(self, ticket: str) -> dict[str, Any] | None:
        """What came of a request, for the worker that made it.

        An answer is kept for a week so a worker that missed it can ask again.
        But the worker it named can be removed or given a new id in that week,
        and handing out an id that opens nothing leaves the asker in a loop:
        collect, be refused, collect the same id again. So an answer that no
        longer names a worker is no answer, and the request is gone.
        """
        if not ticket:
            return None
        found = await self.store._one(
            "SELECT ref, name, label, granted_id, refused_at, requested_at FROM registrations "
            " WHERE workspace = %s AND ticket_hash = %s", (self.slug, _hash(ticket)))
        if found is None or not found["granted_id"]:
            return found
        if await self.worker_exists(str(found["granted_id"])):
            return found
        await self.store._run(
            "DELETE FROM registrations WHERE workspace = %s AND ticket_hash = %s",
            (self.slug, _hash(ticket)))
        return None

    async def is_pending(self, ticket: str) -> str | None:
        """The name a ticket is waiting as, if it is still waiting."""
        found = await self.registration(ticket)
        return None if found is None or found["granted_id"] else str(found["name"])

    async def list_pending(self) -> list[dict[str, Any]]:
        """What is waiting for a person. The fingerprint is the start of the
        ticket's hash, which the worker prints too, so whoever approves can
        check they are approving the machine in front of them rather than
        whatever else happened to ask at the same moment."""
        rows = await self.store._all(
            "SELECT ref, name, label, ticket_hash, requested_at FROM registrations "
            " WHERE workspace = %s AND granted_id IS NULL AND refused_at IS NULL "
            " ORDER BY requested_at", (self.slug,))
        return [{"ref": r["ref"], "name": r["name"], "label": r["label"],
                 "requested_at": r["requested_at"], "fingerprint": r["ticket_hash"][:12]}
                for r in rows]

    async def approve_worker(self, ref: str) -> dict[str, Any] | None:
        """Say yes: the worker is registered and given its id. Approving twice
        gives the same id rather than a second worker."""
        row = await self.store._one(
            "SELECT name, label, granted_id FROM registrations WHERE workspace = %s AND ref = %s",
            (self.slug, ref))
        if row is None:
            return None
        if row["granted_id"]:
            return {"worker_id": str(row["granted_id"]), "name": str(row["name"])}
        worker_id = new_worker_id()
        await self.store._run(
            "INSERT INTO workers(workspace, worker_id, name, label, created_at) "
            "VALUES (%s, %s, %s, %s, %s)",
            (self.slug, worker_id, row["name"], row["label"], time.time()))
        await self.store._run(
            "UPDATE registrations SET granted_id = %s WHERE workspace = %s AND ref = %s",
            (worker_id, self.slug, ref))
        return {"worker_id": worker_id, "name": str(row["name"])}

    async def reject_worker(self, ref: str) -> bool:
        """No, and remembered. The worker is told it was refused rather than
        told nothing, so it can stop asking instead of starting again."""
        return await self.store._run(
            "UPDATE registrations SET refused_at = %s "
            " WHERE workspace = %s AND ref = %s AND refused_at IS NULL",
            (time.time(), self.slug, ref)) > 0

    # --- channels --------------------------------------------------------
    async def add_channel(self, name: str, description: str = "") -> None:
        check_name("channel", name)
        try:
            await self.store._run(
                "INSERT INTO channels(workspace, name, description, created_at) VALUES (%s, %s, %s, %s)",
                (self.slug, name, description, time.time()))
        except errors.UniqueViolation:
            raise ValueError(f"channel {name!r} already exists") from None

    async def remove_channel(self, name: str) -> bool:
        return await self.store._run("DELETE FROM channels WHERE workspace = %s AND name = %s",
                                     (self.slug, name)) > 0

    async def channel_exists(self, name: str) -> bool:
        return await self.store._one("SELECT 1 FROM channels WHERE workspace = %s AND name = %s",
                                     (self.slug, name)) is not None

    async def set_carries_thread(self, channel: str, carries: bool) -> bool:
        """Whether a worker here is handed what others said about the same job.

        For a channel where work is passed along: a job, what one worker found
        about it, what the next chose from that. Each step needs the one before
        it, and routing means it never saw it.
        """
        return await self.store._run(
            "UPDATE channels SET carries_thread = %s WHERE workspace = %s AND name = %s",
            (carries, self.slug, channel)) > 0

    async def set_keep(self, channel: str, keep: int | None) -> bool:
        """How many messages this channel keeps: None for the default, 0 for
        all of them.

        Lowering it drops what is now over the limit straight away, rather
        than on the next message, so the channel is never longer than it says
        it keeps.
        """
        if keep is not None and keep < 0:
            raise ValueError("keep must be 0 (no limit) or more")
        await self.store.ready()
        async with self.store.pool.connection() as conn:
            async with conn.transaction():
                cur = await conn.execute(
                    "UPDATE channels SET keep = %s WHERE workspace = %s AND name = %s",
                    (keep, self.slug, channel))
                if cur.rowcount == 0:
                    return False
                await self._trim(conn, channel)
        return True

    async def set_reads_jobs(self, channel: str, reads: bool) -> bool:
        """Whether what is posted here is read as a job posting.

        Off, a body is whatever its publisher meant by it and is handed over
        exactly as written. On, the server reads it into parts as well, so
        every worker gets the same answer instead of writing that parser
        itself. Per channel, because a channel carrying replies or leads is
        not a channel of job postings and should not be read as one.
        """
        return await self.store._run(
            "UPDATE channels SET reads_jobs = %s WHERE workspace = %s AND name = %s",
            (reads, self.slug, channel)) > 0

    async def _frontier(self, conn: Any, channel: str, after: int) -> int:
        """How far a queue can start from: past everything above `after` that
        no taker will ever be handed - fetched, already acknowledged, or a
        taker's own word - up to the first message still to do.

        Never past a message stored in the last minute. A seq is taken before
        its message commits, so a lower one can still be on its way; a minute
        is far longer than any insert takes.
        """
        row = await (await conn.execute(f"""
            SELECT (SELECT MIN(g.seq) FROM messages g
                     WHERE g.workspace = %s AND g.channel = %s AND g.seq > %s
                       AND NOT ({settled("g")}
                                OR EXISTS (SELECT 1 FROM claims k
                                            WHERE k.workspace = g.workspace AND k.channel = g.channel
                                              AND k.seq = g.seq AND k.acked_at IS NOT NULL)
                                OR EXISTS (SELECT 1 FROM members s
                                            WHERE s.workspace = g.workspace AND s.channel = g.channel
                                              AND s.worker_id = g.sender AND s.priority IS NOT NULL)))
                   AS first_open,
                   (SELECT MAX(g.seq) FROM messages g
                     WHERE g.workspace = %s AND g.channel = %s AND g.seq > %s AND g.ts <= %s)
                   AS settled_upto""",
            (self.slug, channel, after, self.slug, channel, after, time.time() - 60))).fetchone()
        upto = after if row["settled_upto"] is None else int(row["settled_upto"])
        if row["first_open"] is not None:
            upto = min(upto, int(row["first_open"]) - 1)
        return max(after, upto)

    async def set_queue(self, channel: str, on: bool) -> bool:
        """Whether each message here is handed to one taker rather than to
        every member.

        On, the queue starts at the head: what is already here was posted to a
        room and may already have been handed to every taker. Off, every taker
        starts from now as well, for the same reason the other way round -
        below the head is what the queue already shared out.

        Where a member is a handler that skips what is fetched, the queue
        starts instead at the first lead nobody has fetched: a fetched one is
        done whoever was handed it, and one that is not is still to do.
        """
        head = await self.head()
        await self.store.ready()
        async with self.store.pool.connection() as conn:
            async with conn.transaction():
                if on and await (await conn.execute("""
                        SELECT 1 FROM members m JOIN workers w
                            ON w.workspace = m.workspace AND w.worker_id = m.worker_id
                         WHERE m.workspace = %s AND m.channel = %s AND w.kind = ANY(%s)
                         LIMIT 1""", (self.slug, channel, SKIPS_FETCHED))).fetchone():
                    head = await self._frontier(conn, channel, 0)
                cur = await conn.execute(
                    "UPDATE channels SET queue_from = "
                    + ("COALESCE(queue_from, %s)" if on else "NULL")
                    + " WHERE workspace = %s AND name = %s",
                    ((head,) if on else ()) + (self.slug, channel))
                if cur.rowcount == 0:
                    return False
                if not on:
                    await conn.execute(
                        "UPDATE members SET cursor = GREATEST(cursor, %s) "
                        " WHERE workspace = %s AND channel = %s AND priority IS NOT NULL",
                        (head, self.slug, channel))
                    await conn.execute("DELETE FROM claims WHERE workspace = %s AND channel = %s",
                                       (self.slug, channel))
        return True

    async def set_priority(self, channel: str, worker_id: str, priority: int | None) -> bool:
        """A member's turn among the takers of a queue, 1 first. None makes it
        an ordinary member again, and what it held but never acknowledged goes
        back to the queue rather than waiting out its lease."""
        changed = await self.store._run(
            "UPDATE members SET priority = %s WHERE workspace = %s AND channel = %s AND worker_id = %s",
            (priority, self.slug, channel, worker_id)) > 0
        if changed and priority is None:
            await self._release(channel, worker_id)
        return changed

    async def set_person(self, channel: str, worker_id: str, person: str | None) -> bool:
        """Whose work a member does in this channel. None is no one's."""
        return await self.store._run(
            "UPDATE members SET person = %s WHERE workspace = %s AND channel = %s AND worker_id = %s",
            (person, self.slug, channel, worker_id)) > 0

    async def _release(self, channel: str, worker_id: str) -> None:
        await self.store._run(
            "DELETE FROM claims WHERE workspace = %s AND channel = %s AND worker_id = %s "
            "   AND acked_at IS NULL", (self.slug, channel, worker_id))

    async def polling(self, worker_id: str, until: float) -> None:
        """Say that a taker is holding a poll open until `until`, or, with 0,
        that it no longer is. Only a taker that is waiting is idle, and only an
        idle one is first in line."""
        await self.store._run(
            "UPDATE members SET polling_until = %s "
            " WHERE workspace = %s AND worker_id = %s AND priority IS NOT NULL",
            (until, self.slug, worker_id))

    async def _take(self, worker_id: str, limit: int) -> list[int]:
        """Hand this taker its share of every queue it is in, and say which
        messages those are."""
        queues = await self.store._all("""
            SELECT m.channel FROM members m
              JOIN channels c ON c.workspace = m.workspace AND c.name = m.channel
             WHERE m.workspace = %s AND m.worker_id = %s
               AND m.priority IS NOT NULL AND c.queue_from IS NOT NULL""",
            (self.slug, worker_id))
        taken: list[int] = []
        for q in queues:
            taken += await self._take_from(q["channel"], worker_id, min(limit, QUEUE_BATCH))
        return taken

    async def _take_from(self, channel: str, worker_id: str, limit: int) -> list[int]:
        """One taker's share of one queue.

        What it already holds comes back again: a taker that asks while
        holding something did not receive it, or is asking again before it
        acknowledged, and either way it is still its to do. Otherwise it takes
        what nobody holds - unless a taker ahead of it is idle and asking,
        because then the work is that one's.

        Decided under a lock per channel, so two instances cannot both
        conclude that their taker is first.
        """
        await self.store.ready()
        async with self.store.pool.connection() as conn:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))",
                                   (f"queue:{self.slug}:{channel}",))
                now = time.time()
                await conn.execute(
                    "DELETE FROM claims WHERE workspace = %s AND channel = %s "
                    "   AND acked_at IS NULL AND handed_at < %s",
                    (self.slug, channel, now - QUEUE_LEASE))
                # Held, and fetched meanwhile by hand or by someone else: no
                # longer anybody's to do.
                await conn.execute(f"""
                    DELETE FROM claims k USING messages g
                     WHERE k.workspace = %s AND k.channel = %s AND k.acked_at IS NULL
                       AND g.workspace = k.workspace AND g.channel = k.channel
                       AND g.seq = k.seq AND {settled("g")}""", (self.slug, channel))
                held = await (await conn.execute(
                    "SELECT seq FROM claims WHERE workspace = %s AND channel = %s "
                    "   AND worker_id = %s AND acked_at IS NULL ORDER BY seq",
                    (self.slug, channel, worker_id))).fetchall()
                me = await (await conn.execute("""
                    SELECT m.priority, c.queue_from FROM members m
                      JOIN channels c ON c.workspace = m.workspace AND c.name = m.channel
                     WHERE m.workspace = %s AND m.channel = %s AND m.worker_id = %s""",
                    (self.slug, channel, worker_id))).fetchone()
                if me is not None and me["queue_from"] is not None:
                    # Remembered: the queue starts past what is done, so the
                    # next look begins at the first lead still to do, not at
                    # the start.
                    queue_from = await self._frontier(conn, channel, int(me["queue_from"]))
                    if queue_from > me["queue_from"]:
                        await conn.execute(
                            "UPDATE channels SET queue_from = %s WHERE workspace = %s AND name = %s",
                            (queue_from, self.slug, channel))
                if held:
                    return [int(r["seq"]) for r in held]
                if me is None or me["priority"] is None or me["queue_from"] is None:
                    return []
                ahead = await (await conn.execute("""
                    SELECT 1 FROM members o
                     WHERE o.workspace = %s AND o.channel = %s AND o.worker_id <> %s
                       AND o.priority IS NOT NULL
                       AND (o.priority < %s OR (o.priority = %s AND o.worker_id < %s))
                       AND o.polling_until > %s
                       AND NOT EXISTS (SELECT 1 FROM claims k
                                        WHERE k.workspace = o.workspace AND k.channel = o.channel
                                          AND k.worker_id = o.worker_id AND k.acked_at IS NULL)
                     LIMIT 1""",
                    (self.slug, channel, worker_id, me["priority"], me["priority"], worker_id,
                     now))).fetchone()
                if ahead is not None:
                    return []
                rows = await (await conn.execute(f"""
                    INSERT INTO claims(workspace, channel, seq, worker_id, handed_at)
                    SELECT g.workspace, g.channel, g.seq, %s, %s FROM messages g
                     WHERE {QUEUED}
                     ORDER BY g.seq LIMIT %s
                    RETURNING seq""",
                    (worker_id, now, self.slug, channel, queue_from, worker_id,
                     worker_id, limit))).fetchall()
                if rows:
                    # Whoever is behind this one and waiting looks again: if
                    # more is left, this taker is busy now and it is theirs.
                    await conn.execute("SELECT pg_notify(%s, %s)",
                                       (NOTIFY_CHANNEL, notify_key(self.slug, channel)))
                return sorted(int(r["seq"]) for r in rows)

    async def _queued(self, channel: str, queue_from: int, worker_id: str) -> int:
        """How many messages in a queue nobody holds and this taker could take."""
        row = await self.store._one(f"SELECT COUNT(*) AS n FROM messages g WHERE {QUEUED}",
                                    (self.slug, channel, queue_from, worker_id, worker_id))
        return int(row["n"]) if row else 0

    async def list_channels(self) -> list[dict[str, Any]]:
        rows = await self.store._all("""
            SELECT c.name, c.description, c.created_at, c.reads_jobs, c.carries_thread,
                   c.queue_from IS NOT NULL AS queue,
                   COALESCE(c.keep, %s) AS keep,
                   (SELECT COUNT(*) FROM messages m WHERE m.workspace = c.workspace AND m.channel = c.name) AS messages,
                   (SELECT MAX(seq) FROM messages m WHERE m.workspace = c.workspace AND m.channel = c.name) AS last_seq
              FROM channels c WHERE c.workspace = %s ORDER BY c.name""",
            (CHANNEL_MAX, self.slug))
        # Each member as both of its names: the one a person reads, and the id
        # every request about that member is made with.
        members: dict[str, list[dict[str, Any]]] = {}
        for m in await self.store._all("""
                SELECT m.channel, m.worker_id, COALESCE(NULLIF(w.name, ''), m.worker_id) AS name,
                       m.may_repeat, m.priority, m.person
                  FROM members m LEFT JOIN workers w
                    ON w.workspace = m.workspace AND w.worker_id = m.worker_id
                 WHERE m.workspace = %s ORDER BY name, m.worker_id""", (self.slug,)):
            members.setdefault(m["channel"], []).append(
                {"worker_id": m["worker_id"], "name": m["name"],
                 "may_repeat": m["may_repeat"], "priority": m["priority"],
                 "person": m["person"]})
        return [{**r, "members": members.get(r["name"], [])} for r in rows]

    # --- membership ------------------------------------------------------
    async def head(self) -> int:
        """The last seq ever issued, deployment-wide. Read from the sequence
        rather than MAX(seq), so pruning does not rewind it and hand a new
        member messages it should never see."""
        row = await self.store._one(
            "SELECT CASE WHEN is_called THEN last_value ELSE 0 END AS head FROM messages_seq_seq")
        return int(row["head"]) if row else 0

    async def join(self, channel: str, worker_id: str, *, from_start: bool = False) -> bool:
        if not await self.channel_exists(channel):
            raise LookupError(f"no channel {channel!r}")
        if not await self.worker_exists(worker_id):
            raise LookupError(f"no worker {worker_id!r}")
        cursor = 0 if from_start else await self.head()
        joined = await self.store._run("""
            INSERT INTO members(workspace, channel, worker_id, cursor, joined_at) VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (workspace, channel, worker_id) DO NOTHING""",
            (self.slug, channel, worker_id, cursor, time.time())) > 0
        if joined:
            await self.tell_worker(worker_id, "joined", channel)
            # Who hands work to whom is settled by who is in the channel.
            await self.apply_kinds()
        return joined

    async def leave(self, channel: str, worker_id: str) -> bool:
        left = await self.store._run(
            "DELETE FROM members WHERE workspace = %s AND channel = %s AND worker_id = %s",
            (self.slug, channel, worker_id)) > 0
        if left:
            # Its routes here go with it. A route to a worker that has left is
            # worse than none: a sender routed only to it reaches nobody, and
            # nothing says so.
            await self.store._run(
                "DELETE FROM routes WHERE workspace = %s AND channel = %s "
                "   AND (sender = %s OR recipient = %s)",
                (self.slug, channel, worker_id, worker_id))
            # What it was handed and never acknowledged is somebody else's now.
            await self._release(channel, worker_id)
            # And whoever handed work to it is re-wired by type, so the line of
            # work closes over the gap instead of ending at it.
            await self.apply_kinds()
            await self.tell_worker(worker_id, "left", channel)
        return left

    async def tell_worker(self, worker_id: str, kind: str, channel: str) -> None:
        """Leave a worker something to find the next time it asks.

        A worker is told what it was put into and taken out of because it
        cannot see either: being added to a channel is the moment it may start
        publishing there, and being taken out is the moment its work stops
        reaching anyone. Without this, both look exactly like a quiet day.
        """
        await self.store._run(
            "INSERT INTO notices(workspace, worker_id, kind, channel, at) VALUES (%s, %s, %s, %s, %s)",
            (self.slug, worker_id, kind, channel, time.time()))

    async def notices_for(self, worker_id: str, limit: int = 50) -> list[dict[str, Any]]:
        rows = await self.store._all(
            "SELECT id, kind, channel, at FROM notices "
            " WHERE workspace = %s AND worker_id = %s ORDER BY id LIMIT %s",
            (self.slug, worker_id, limit))
        said = {"joined": "added to", "left": "removed from"}
        return [{"id": r["id"], "kind": r["kind"], "channel": r["channel"], "at": r["at"],
                 "message": f"{said.get(r['kind'], r['kind'])} #{r['channel']}"} for r in rows]

    async def notices_taken(self, ids: list[int]) -> None:
        """Spent once handed over. A notice says something happened, not that
        anything is owed; keeping it until the worker acknowledged would repeat
        it on every poll until then."""
        if not ids:
            return
        await self.store._run("DELETE FROM notices WHERE workspace = %s AND id = ANY(%s)",
                              (self.slug, ids))

    async def is_member(self, channel: str, worker_id: str) -> bool:
        return await self.store._one(
            "SELECT 1 FROM members WHERE workspace = %s AND channel = %s AND worker_id = %s",
            (self.slug, channel, worker_id)) is not None

    async def members_of(self, channel: str) -> list[dict[str, Any]]:
        """Who is in a channel: the id each one is keyed by, and the name to
        show for it. Both, because a person reads the name and every request
        about a member is made with the id."""
        return [{"worker_id": r["worker_id"], "name": r["name"] or r["worker_id"]}
                for r in await self.store._all("""
            SELECT m.worker_id, COALESCE(w.name, '') AS name
              FROM members m LEFT JOIN workers w
                ON w.workspace = m.workspace AND w.worker_id = m.worker_id
             WHERE m.workspace = %s AND m.channel = %s
             ORDER BY w.name, m.worker_id""", (self.slug, channel))]

    async def channels_of(self, worker_id: str) -> dict[str, int]:
        """channel -> acknowledged cursor, for every channel the worker is in."""
        return {r["channel"]: int(r["cursor"]) for r in await self.store._all(
            "SELECT channel, cursor FROM members WHERE workspace = %s AND worker_id = %s ORDER BY channel",
            (self.slug, worker_id))}

    async def skip_to_now(self, channel: str, name: str, *, bot: bool = False) -> int:
        """Give up on what a member never collected and start it from here.

        A backlog is kept because a worker that was away should miss nothing.
        That is the right default and the wrong answer for a worker that was
        away for a week: the news it would receive is no longer news. Returns
        how many were passed over.
        """
        head = await self.head()
        table, column = ("bot_members", "bot") if bot else ("members", "worker_id")
        row = await self.store._one(
            f"SELECT cursor FROM {table} WHERE workspace = %s AND channel = %s AND {column} = %s",
            (self.slug, channel, name))
        if row is None:
            raise LookupError(f"{name!r} is not in channel {channel!r}")
        skipped = await self.store._one(
            "SELECT COUNT(*) AS n FROM messages WHERE workspace = %s AND channel = %s AND seq > %s",
            (self.slug, channel, int(row["cursor"])))
        await self.store._run(
            f"UPDATE {table} SET cursor = GREATEST(cursor, %s) "
            f"WHERE workspace = %s AND channel = %s AND {column} = %s",
            (head, self.slug, channel, name))
        return int(skipped["n"]) if skipped else 0

    async def resend_to(self, channel: str, name: str, *, count: int = 1,
                        bot: bool = False) -> int:
        """Put a member's place back by `count` messages, so it is sent them
        again.

        A cursor never moves backwards on its own: a worker's own
        acknowledgement must not be able to rewind it, or a confused worker
        would read the same message for ever. Moving it back deliberately is a
        different act, and the only way to answer "did that actually arrive".
        Returns how many will be sent again.
        """
        table, column = ("bot_members", "bot") if bot else ("members", "worker_id")
        row = await self.store._one(
            f"SELECT cursor FROM {table} WHERE workspace = %s AND channel = %s AND {column} = %s",
            (self.slug, channel, name))
        if row is None:
            raise LookupError(f"{name!r} is not in channel {channel!r}")
        # The last `count` messages at or below where it had got to. Anything
        # above the cursor is already coming, and does not need resending.
        rows = await self.store._all("""
            SELECT seq FROM messages
             WHERE workspace = %s AND channel = %s AND seq <= %s
             ORDER BY seq DESC LIMIT %s""",
            (self.slug, channel, int(row["cursor"]), max(1, count)))
        if not rows:
            return 0
        back = int(rows[-1]["seq"]) - 1
        await self.store._run(
            f"UPDATE {table} SET cursor = %s "
            f"WHERE workspace = %s AND channel = %s AND {column} = %s",
            (back, self.slug, channel, name))
        return len(rows)

    async def delivery_of(self, channel: str) -> list[dict[str, Any]]:
        """Each member of a channel and how far behind it is.

        Whether something reached a worker is otherwise unanswerable from
        outside: a worker that is not a member receives nothing and says
        nothing, and one that is offline is indistinguishable from one that is
        up to date. A count of what is still waiting separates them.
        """
        workers = await self.store._all(f"""
            SELECT m.worker_id, COALESCE(NULLIF(w.name, ''), m.worker_id) AS name,
                   m.cursor,
                   (SELECT COUNT(*) FROM messages g
                     WHERE g.workspace = m.workspace AND g.channel = m.channel
                       AND g.seq > m.cursor AND g.sender <> m.worker_id
                       -- Only what this member will actually be handed. A
                       -- channel that routes work has messages above a
                       -- member's cursor that are not for it, and counting
                       -- those shows a backlog that never clears - which is
                       -- what a worker that has stopped collecting looks like.
                       AND (NOT EXISTS (SELECT 1 FROM routes t
                                         WHERE t.workspace = g.workspace
                                           AND t.channel = g.channel AND t.sender = g.sender)
                            OR EXISTS (SELECT 1 FROM routes t
                                        WHERE t.workspace = g.workspace
                                          AND t.channel = g.channel AND t.sender = g.sender
                                          AND t.recipient = m.worker_id))
                       AND {for_person("g", "m")}
                       AND NOT {taken_mark("g")}) AS waiting
              FROM members m LEFT JOIN workers w
                ON w.workspace = m.workspace AND w.worker_id = m.worker_id
             WHERE m.workspace = %s AND m.channel = %s
             ORDER BY w.name, m.worker_id""", (FOR_PERSON, MARKS_TAKEN, self.slug, channel))
        # A taker in a queue is not behind by what is above its cursor: it is
        # owed nothing in particular. What it could take, and what it holds.
        queue = await self.store._one(
            "SELECT queue_from FROM channels WHERE workspace = %s AND name = %s",
            (self.slug, channel))
        if queue and queue["queue_from"] is not None:
            takers = {r["worker_id"]: int(r["priority"]) for r in await self.store._all(
                "SELECT worker_id, priority FROM members WHERE workspace = %s AND channel = %s "
                "   AND priority IS NOT NULL", (self.slug, channel))}
            holding = {r["worker_id"]: int(r["n"]) for r in await self.store._all(
                "SELECT worker_id, COUNT(*) AS n FROM claims WHERE workspace = %s AND channel = %s "
                "   AND acked_at IS NULL GROUP BY worker_id", (self.slug, channel))}
            for row in workers:
                if row["worker_id"] in takers:
                    row["waiting"] = await self._queued(channel, int(queue["queue_from"]),
                                                        row["worker_id"])
                    row["priority"] = takers[row["worker_id"]]
                    row["holding"] = holding.get(row["worker_id"], 0)
        bots = await self.store._all("""
            SELECT b.bot AS worker_id, b.bot AS name, b.cursor,
                   (SELECT COUNT(*) FROM messages g
                     WHERE g.workspace = b.workspace AND g.channel = b.channel
                       AND g.seq > b.cursor) AS waiting
              FROM bot_members b
             WHERE b.workspace = %s AND b.channel = %s
             ORDER BY b.bot""", (self.slug, channel))
        return ([{**r, "kind": "worker"} for r in workers]
                + [{**r, "kind": "bot"} for r in bots])

    async def ack(self, channel: str, worker_id: str, seq: int) -> None:
        """Advance a cursor. It never moves backwards, and never past the last
        stored message, so a bad ack cannot make a worker skip future ones."""
        await self.store._run("""
            UPDATE members
               SET cursor = GREATEST(cursor, LEAST(%s, (SELECT COALESCE(MAX(seq), 0) FROM messages)))
             WHERE workspace = %s AND channel = %s AND worker_id = %s""",
            (seq, self.slug, channel, worker_id))
        # In a queue the same acknowledgement settles what it was handed: done
        # is done, and nothing up to here goes back to anyone.
        await self.store._run(
            "UPDATE claims SET acked_at = %s WHERE workspace = %s AND channel = %s "
            "   AND worker_id = %s AND seq <= %s AND acked_at IS NULL",
            (time.time(), self.slug, channel, worker_id, seq))

    # --- bots ------------------------------------------------------------
    # Registered once for the workspace, then added to channels like a worker.
    async def add_bot(self, name: str, chat_id: str, bot_token: str, label: str = "") -> None:
        check_name("bot", name)
        # Pasted values arrive with the spaces and newlines they were copied
        # with. Untrimmed they are different strings, which is how a second
        # registration of one chat slips past the check below.
        chat_id, bot_token = chat_id.strip(), bot_token.strip()
        if not chat_id or not bot_token:
            raise ValueError("a bot needs a chat id and a token")
        # The same bot registered twice for one chat is two copies of every
        # alert and nothing gained: it is one bot, and a bot is workspace-wide
        # and joins as many channels as it likes. So that is refused.
        #
        # Two different bots in one chat is allowed. It is the owner's call:
        # they may want alerts arriving under a second name, and if both are
        # put in the same channel the chat is told twice - which is visible in
        # the chat, under two names, rather than silent.
        twin = await self.store._one(
            "SELECT name FROM bots WHERE workspace = %s AND chat_id = %s AND bot_token = %s",
            (self.slug, chat_id, bot_token))
        if twin is not None:
            raise ValueError(
                f"bot {twin['name']!r} is already registered for that chat with that same "
                "token. Add it to more channels instead: a second registration of one bot "
                "would send everything twice")
        try:
            await self.store._run(
                "INSERT INTO bots(workspace, name, kind, chat_id, bot_token, label, created_at) "
                "VALUES (%s, %s, 'telegram', %s, %s, %s, %s)",
                (self.slug, name, chat_id, bot_token, label, time.time()))
        except errors.UniqueViolation:
            raise ValueError(f"bot {name!r} already exists") from None

    async def list_bots(self) -> list[dict[str, Any]]:
        """Never the token. It is needed to send and nowhere else, so it does
        not travel to a console that only wants to list what is registered."""
        rows = await self.store._all(
            "SELECT name, kind, chat_id, label, created_at FROM bots WHERE workspace = %s "
            "ORDER BY name", (self.slug,))
        channels: dict[str, list[str]] = {}
        # Who each chat is deaf to, per channel: a chat may follow two channels
        # and want everything from one of them and only half of the other.
        deaf: dict[str, dict[str, list[str]]] = {}
        for m in await self.store._all(
                "SELECT bot, channel, deaf_to FROM bot_members WHERE workspace = %s "
                " ORDER BY channel", (self.slug,)):
            channels.setdefault(m["bot"], []).append(m["channel"])
            if m["deaf_to"]:
                deaf.setdefault(m["bot"], {})[m["channel"]] = list(m["deaf_to"])
        return [{**r, "channels": channels.get(r["name"], []),
                 "deaf_to": deaf.get(r["name"], {})} for r in rows]

    async def bot_for_chat(self, chat_id: str, token: str) -> str | None:
        """The same bot already registered for this chat, if it is.

        The chat alone does not decide it: a second, different bot in one chat
        is the owner's business, and arrives under its own name where they can
        see it. The same token twice is the one that gains nothing and doubles
        every alert, so that is what this finds.
        """
        row = await self.store._one(
            "SELECT name FROM bots WHERE workspace = %s AND chat_id = %s AND bot_token = %s",
            (self.slug, chat_id.strip(), token.strip()))
        return None if row is None else str(row["name"])

    async def bot_exists(self, name: str) -> bool:
        return await self.store._one("SELECT 1 FROM bots WHERE workspace = %s AND name = %s",
                                     (self.slug, name)) is not None

    async def remove_bot(self, name: str) -> bool:
        return await self.store._run("DELETE FROM bots WHERE workspace = %s AND name = %s",
                                     (self.slug, name)) > 0

    async def join_bot(self, channel: str, bot: str, *, from_start: bool = False) -> bool:
        """Add a bot to a channel. Starts at the head, like any new member:
        joining is not a request for what the channel already carried."""
        if not await self.channel_exists(channel):
            raise LookupError(f"no channel {channel!r}")
        if not await self.bot_exists(bot):
            raise LookupError(f"no bot {bot!r}")
        cursor = 0 if from_start else await self.head()
        return await self.store._run("""
            INSERT INTO bot_members(workspace, channel, bot, cursor, joined_at)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (workspace, channel, bot) DO NOTHING""",
            (self.slug, channel, bot, cursor, time.time())) > 0

    async def leave_bot(self, channel: str, bot: str) -> bool:
        return await self.store._run(
            "DELETE FROM bot_members WHERE workspace = %s AND channel = %s AND bot = %s",
            (self.slug, channel, bot)) > 0

    async def bots_of(self, channel: str) -> list[dict[str, Any]]:
        return await self.store._all("""
            SELECT b.name, b.chat_id, b.label, m.deaf_to
              FROM bot_members m JOIN bots b
                ON b.workspace = m.workspace AND b.name = m.bot
             WHERE m.workspace = %s AND m.channel = %s
             ORDER BY b.name""", (self.slug, channel))

    async def bot_hears(self, channel: str, bot: str, worker_id: str, hears: bool) -> bool:
        """Whether a chat is told about what one worker publishes here.

        A channel can carry the work of two publishers where only one of them
        is worth a phone buzzing - a search that sifts everything and a search
        that already decided. Silencing one of them is not the same as taking
        the chat out of the channel, and not the same as muting a job.
        """
        if not await self.store._one(
                "SELECT 1 FROM bot_members WHERE workspace = %s AND channel = %s AND bot = %s",
                (self.slug, channel, bot)):
            raise LookupError(f"{bot!r} is not in channel {channel!r}")
        if hears:
            sql = ("UPDATE bot_members SET deaf_to = array_remove(deaf_to, %s) "
                   " WHERE workspace = %s AND channel = %s AND bot = %s")
        else:
            sql = ("UPDATE bot_members SET deaf_to = array_append(deaf_to, %s) "
                   " WHERE workspace = %s AND channel = %s AND bot = %s "
                   "   AND NOT (%s = ANY(deaf_to))")
        args = ((worker_id, self.slug, channel, bot) if hears
                else (worker_id, self.slug, channel, bot, worker_id))
        return await self.store._run(sql, args) > 0

    # --- triggers ---------------------------------------------------------
    async def add_hook(self, channel: str, name: str, url: str, *, method: str = "POST",
                       headers: dict[str, str] | None = None,
                       body: Any = None, from_start: bool = False) -> dict[str, Any]:
        check_name("trigger", name)
        if not await self.channel_exists(channel):
            raise LookupError(f"no channel {channel!r}")
        cursor = 0 if from_start else await self.head()
        try:
            await self.store._run("""
                INSERT INTO hooks(workspace, channel, name, url, method, headers, body,
                                  cursor, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                (self.slug, channel, name, url, method.upper(),
                 json.dumps(headers or {}), None if body is None else json.dumps(body),
                 cursor, time.time()))
        except errors.UniqueViolation:
            raise ValueError(f"a trigger called {name!r} is already on #{channel}") from None
        return {"name": name, "channel": channel, "url": url}

    async def remove_hook(self, channel: str, name: str) -> bool:
        return await self.store._run(
            "DELETE FROM hooks WHERE workspace = %s AND channel = %s AND name = %s",
            (self.slug, channel, name)) > 0

    async def hooks_of(self, channel: str) -> list[dict[str, Any]]:
        """Never the headers: an api key lives in them, and this is read by a
        console that only wants to list what is set up."""
        return await self.store._all("""
            SELECT name, url, method, cursor, created_at, last_at, last_status, last_error,
                   fires, (headers <> '{}'::jsonb) AS has_headers
              FROM hooks WHERE workspace = %s AND channel = %s ORDER BY name""",
            (self.slug, channel))

    async def hook(self, channel: str, name: str) -> dict[str, Any] | None:
        return await self.store._one(
            "SELECT * FROM hooks WHERE workspace = %s AND channel = %s AND name = %s",
            (self.slug, channel, name))

    # --- messages --------------------------------------------------------
    # --- muted ------------------------------------------------------------
    async def mute(self, url_or_key: str, note: str = "") -> str:
        key = job_key(url_or_key)
        if not key:
            raise ValueError("give the job's link, or its id")
        await self.store._run("""
            INSERT INTO muted(workspace, key, url, note, muted_at) VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (workspace, key) DO UPDATE SET note = EXCLUDED.note""",
            (self.slug, key, url_or_key.strip(), note, time.time()))
        return key

    async def unmute(self, key: str) -> bool:
        return await self.store._run("DELETE FROM muted WHERE workspace = %s AND key = %s",
                                     (self.slug, job_key(key))) > 0

    async def muted(self) -> list[dict[str, Any]]:
        return await self.store._all(
            "SELECT key, url, note, muted_at FROM muted WHERE workspace = %s ORDER BY muted_at DESC",
            (self.slug,))

    async def is_muted(self, client_id: str | None) -> bool:
        if not client_id:
            return False
        return await self.store._one("SELECT 1 FROM muted WHERE workspace = %s AND key = %s",
                                     (self.slug, client_id)) is not None

    async def append(self, channel: str, sender: str, body: Any, client_id: str | None = None, *,
                     ts: float | None = None) -> tuple[int, bool]:
        """Store a message. Returns (seq, duplicate).

        A publisher that lost its connection before hearing back resends with
        the same client_id; that resend returns the original seq instead of
        storing the message twice.

        A job already in this channel is a duplicate too, however it arrived.
        The id a publisher chooses only works for a publisher that chooses one,
        and two workers watching the same board choose differently - so the
        job's own link decides, and the channel keeps the first telling of it.
        """
        await self.store.ready()
        key = job_of(body)
        async with self.store.pool.connection() as conn:
            try:
                if key is not None:
                    # Asked here and answered by the worker where the channel
                    # has not said: a setting made once should serve every
                    # channel until one of them wants to differ.
                    rule = await (await conn.execute("""
                        SELECT COALESCE(m.may_repeat, w.may_repeat, FALSE) AS allowed
                          FROM workers w
                          LEFT JOIN members m ON m.workspace = w.workspace
                                             AND m.worker_id = w.worker_id AND m.channel = %s
                         WHERE w.workspace = %s AND w.worker_id = %s""",
                        (channel, self.slug, sender))).fetchone()
                    # Inside the transaction that would store it, so the answer
                    # cannot be made stale by something committing meanwhile.
                    # A sender allowed to repeat skips the check entirely: what
                    # it adds to a job it has seen before is the point of it.
                    seen = None if (rule and rule["allowed"]) else await (await conn.execute(
                        "SELECT seq FROM messages "
                        " WHERE workspace = %s AND channel = %s AND job_key = %s "
                        " ORDER BY seq LIMIT 1", (self.slug, channel, key))).fetchone()
                    if seen is not None:
                        return int(seen["seq"]), True
                thread = thread_of(body) or await self._thread_by_source(conn, channel, body)
                cur = await conn.execute(
                    "INSERT INTO messages(workspace, channel, sender, client_id, job_key, "
                    "                     thread_key, body, ts) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING seq",
                    (self.slug, channel, sender, client_id, key, thread,
                     json.dumps(body), time.time() if ts is None else ts))
                row = await cur.fetchone()
                # A handler's own answer about a lead takes the place of the
                # mark the server made for it on handing the lead over: one
                # answer, not the lead fetched twice. The lead stays answered
                # throughout, because both happen here or neither does.
                answers = body.get("reply_to") if isinstance(body, dict) else None
                placeholder = f"fetched-{channel}-{answers}"
                if ((isinstance(answers, int) and not isinstance(answers, bool))
                        or (isinstance(answers, str) and answers.isdigit())) \
                        and client_id != placeholder:
                    await conn.execute(
                        "DELETE FROM messages WHERE workspace = %s AND channel = %s "
                        "   AND sender = %s AND client_id = %s",
                        (self.slug, channel, sender, placeholder))
                await self._trim(conn, channel)
                # Announced in the same transaction as the insert, so nobody is
                # ever told about a message that then fails to commit.
                await conn.execute("SELECT pg_notify(%s, %s)",
                                   (NOTIFY_CHANNEL, notify_key(self.slug, channel)))
                return int(row["seq"]), False                    # type: ignore[index]
            except errors.UniqueViolation:
                if client_id is None:
                    raise
                # A failed INSERT poisons the transaction; the lookup needs a clean one.
                await conn.rollback()
                # Found by id in this channel: the message that claimed it may
                # have come from another publisher, which is the point.
                cur = await conn.execute(
                    "SELECT seq FROM messages "
                    " WHERE workspace = %s AND channel = %s AND client_id = %s",
                    (self.slug, channel, client_id))
                row = await cur.fetchone()
                if row is None:
                    raise
                return int(row["seq"]), True

    async def _thread_by_source(self, conn: Any, channel: str, body: Any) -> str | None:
        """The job an answer belongs to, worked out from what it copied.

        A worker that forgets to echo the job id leaves its answer belonging to
        nothing: no thread, no reply, and whoever asked cannot tell which job
        was answered. It does say where each published copy came from, and the
        search that found those said which job it was looking for - so the two
        can be tied together without guessing.

        This is a rescue, not the design. A worker should echo the id.
        """
        sources = []
        for item in results_in(body):
            for key in ("source", "url", "from"):
                said = item.get(key) if isinstance(item, dict) else None
                if isinstance(said, str) and said.startswith(("http://", "https://")):
                    sources.append(said)
                    break
        for url in sources[:5]:
            row = await (await conn.execute(
                "SELECT thread_key FROM messages "
                " WHERE workspace = %s AND channel = %s AND thread_key IS NOT NULL "
                "   AND body::text LIKE %s ORDER BY seq DESC LIMIT 1",
                (self.slug, channel, f"%{url}%"))).fetchone()
            if row is not None:
                return str(row["thread_key"])
        return None

    async def _trim(self, conn: Any, channel: str) -> None:
        """Drop the oldest so the channel keeps only its newest: as many as it
        has chosen to keep, or CHANNEL_MAX if it has not chosen.

        In the same transaction as the message that pushed it over, so the
        channel is never briefly longer than it is allowed to be. A member
        that had not reached the dropped messages will not see them: the cap
        is a statement that they are no longer worth delivering, and a cursor
        below them simply has nothing there to find.
        """
        chosen = await (await conn.execute(
            "SELECT keep FROM channels WHERE workspace = %s AND name = %s",
            (self.slug, channel))).fetchone()
        keep = CHANNEL_MAX if chosen is None or chosen["keep"] is None else int(chosen["keep"])
        if keep <= 0:
            return
        cutoff = await (await conn.execute(
            "SELECT seq FROM messages WHERE workspace = %s AND channel = %s "
            " ORDER BY seq DESC OFFSET %s LIMIT 1",
            (self.slug, channel, keep))).fetchone()
        if cutoff is None:
            return
        await conn.execute(
            "DELETE FROM messages WHERE workspace = %s AND channel = %s AND seq <= %s",
            (self.slug, channel, cutoff["seq"]))
        # A request to send one of them again can no longer be honoured.
        await conn.execute(
            "DELETE FROM redeliveries WHERE workspace = %s AND channel = %s AND seq <= %s",
            (self.slug, channel, cutoff["seq"]))
        await conn.execute(
            "DELETE FROM claims WHERE workspace = %s AND channel = %s AND seq <= %s",
            (self.slug, channel, cutoff["seq"]))

    async def delete_message(self, channel: str, seq: int) -> list[int]:
        """Take one message out of the channel, with the answers that name it
        with `reply_to`: a mark about a lead that is gone is about nothing.

        Whoever had not been handed it yet never will be, and nobody can be
        sent it again. Returns what went, empty if it was not there.
        """
        await self.store.ready()
        async with self.store.pool.connection() as conn:
            async with conn.transaction():
                rows = await (await conn.execute("""
                    DELETE FROM messages
                     WHERE workspace = %s AND channel = %s
                       AND (seq = %s OR (body ? 'reply_to' AND body->>'reply_to' = %s::text))
                       AND EXISTS (SELECT 1 FROM messages t WHERE t.workspace = %s
                                     AND t.channel = %s AND t.seq = %s)
                    RETURNING seq""",
                    (self.slug, channel, seq, seq, self.slug, channel, seq))).fetchall()
                gone = sorted(int(r["seq"]) for r in rows)
                if gone:
                    for table in ("redeliveries", "claims"):
                        await conn.execute(
                            f"DELETE FROM {table} WHERE workspace = %s AND channel = %s "
                            f"   AND seq = ANY(%s)", (self.slug, channel, gone))
                return gone

    async def messages_after(self, channel: str, after: int, *, limit: int = 200,
                             exclude_sender: str | None = None) -> list[dict[str, Any]]:
        rows = await self.store._all("""
            SELECT m.seq, m.channel, m.sender, m.body, m.ts, m.thread_key, c.reads_jobs
              FROM messages m JOIN channels c
                ON c.workspace = m.workspace AND c.name = m.channel
             WHERE m.workspace = %s AND m.channel = %s AND m.seq > %s AND m.sender <> %s
             ORDER BY m.seq LIMIT %s""", (self.slug, channel, after, exclude_sender or "", limit))
        return [_message(r) for r in rows]

    async def messages_before(self, channel: str, before: int, *, limit: int = 100) -> list[dict[str, Any]]:
        """The newest `limit` messages below `before`, oldest first."""
        rows = await self.store._all("""
            SELECT m.seq, m.channel, m.sender, m.body, m.ts, m.thread_key, c.reads_jobs
              FROM messages m JOIN channels c
                ON c.workspace = m.workspace AND c.name = m.channel
             WHERE m.workspace = %s AND m.channel = %s AND m.seq < %s
             ORDER BY m.seq DESC LIMIT %s""", (self.slug, channel, before, limit))
        return [_message(r) for r in reversed(rows)]

    async def last_fetched(self, channel: str) -> dict[str, Any] | None:
        """The newest answer here that names what it answers with `reply_to`,
        whoever wrote it, and the message it names."""
        row = await self.store._one("""
            SELECT seq, sender, ts, body->>'reply_to' AS reply_to FROM messages
             WHERE workspace = %s AND channel = %s
               AND body ? 'reply_to' AND body->>'reply_to' ~ '^[0-9]+$'
             ORDER BY seq DESC LIMIT 1""", (self.slug, channel))
        if row is None:
            return None
        return {"seq": int(row["reply_to"]), "mark": row["seq"], "by": row["sender"],
                "ts": row["ts"]}

    async def set_route(self, channel: str, sender: str, recipient: str, on: bool) -> bool:
        """Whether what `sender` posts in this channel reaches `recipient`.

        The first route made about a sender changes that sender from reaching
        everyone to reaching only who is named, which is worth knowing before
        making one: it is not "also send to", it is "send to these".
        """
        if on:
            return await self.store._run("""
                INSERT INTO routes(workspace, channel, sender, recipient, made_at)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (workspace, channel, sender, recipient) DO NOTHING""",
                (self.slug, channel, sender, recipient, time.time())) > 0
        return await self.store._run(
            "DELETE FROM routes WHERE workspace = %s AND channel = %s "
            "  AND sender = %s AND recipient = %s",
            (self.slug, channel, sender, recipient)) > 0

    async def routes_of(self, channel: str) -> dict[str, list[str]]:
        """sender -> who it reaches. A sender absent from this reaches every
        member, which is what a channel does when nothing has been said."""
        found: dict[str, list[str]] = {}
        for row in await self.store._all(
                "SELECT sender, recipient FROM routes WHERE workspace = %s AND channel = %s "
                " ORDER BY sender, recipient", (self.slug, channel)):
            found.setdefault(row["sender"], []).append(row["recipient"])
        return found

    async def mark_taken(self, worker_id: str, handed: list[dict[str, Any]]) -> list[int]:
        """Marked fetched by the server the moment a worker whose kind says so
        is handed them, as a handler's own mark would be: an answer from it
        naming each with `reply_to`. One already answered is left as it is.
        Returns the seqs of the marks made."""
        if not handed or not MARKS_TAKEN:
            return []
        me = await self.store._one(
            "SELECT COALESCE(NULLIF(name, ''), worker_id) AS name, kind FROM workers "
            " WHERE workspace = %s AND worker_id = %s", (self.slug, worker_id))
        if me is None or me["kind"] not in MARKS_TAKEN:
            return []
        open_ = {(r["channel"], int(r["seq"])) for r in await self.store._all(f"""
            SELECT m.channel, m.seq FROM messages m
             WHERE m.workspace = %s AND m.seq = ANY(%s) AND NOT {settled("m")}""",
            (self.slug, [int(m["seq"]) for m in handed]))}
        made = []
        for m in handed:
            if (m["channel"], int(m["seq"])) not in open_:
                continue
            body: dict[str, Any] = {"status": "fetched", "reply_to": int(m["seq"]), "by": me["name"]}
            person = m["body"].get("person") if isinstance(m["body"], dict) else None
            if person:
                body["person"] = person
            seq, duplicate = await self.append(m["channel"], worker_id, body,
                                               f"fetched-{m['channel']}-{m['seq']}")
            if not duplicate:
                made.append(seq)
        return made

    async def waiting_for(self, worker_id: str, *, limit: int = 200) -> list[dict[str, Any]]:
        """Everything above this worker's cursors, across all its channels,
        oldest first, plus anything asked for again by hand. One query,
        because a poll should be one round trip.

        A taker in a queue is the exception: from that channel it is handed
        only its share of the queue, never the room's copy of everything."""
        taken = await self._take(worker_id, limit)
        rows = await self.store._all(f"""
            SELECT m.seq, m.channel, m.sender, m.body, m.ts, m.thread_key,
                   c.reads_jobs, c.carries_thread
              FROM messages m
              JOIN channels c ON c.workspace = m.workspace AND c.name = m.channel
              JOIN members mem
                ON mem.workspace = m.workspace AND mem.channel = m.channel
             WHERE m.workspace = %s AND mem.worker_id = %s AND m.sender <> %s
               AND (m.seq > mem.cursor
                    OR EXISTS (SELECT 1 FROM redeliveries r
                                WHERE r.workspace = m.workspace AND r.channel = m.channel
                                  AND r.worker_id = mem.worker_id AND r.seq = m.seq))
               -- Who this sender reaches here, where that has been said at all.
               -- Asking for one message by hand is an act, not a rule, so it
               -- is honoured whatever the routes say.
               AND (NOT EXISTS (SELECT 1 FROM routes t
                                 WHERE t.workspace = m.workspace AND t.channel = m.channel
                                   AND t.sender = m.sender)
                    OR EXISTS (SELECT 1 FROM routes t
                                WHERE t.workspace = m.workspace AND t.channel = m.channel
                                  AND t.sender = m.sender AND t.recipient = mem.worker_id)
                    OR EXISTS (SELECT 1 FROM redeliveries r
                                WHERE r.workspace = m.workspace AND r.channel = m.channel
                                  AND r.worker_id = mem.worker_id AND r.seq = m.seq))
               AND (c.queue_from IS NULL OR mem.priority IS NULL
                    OR EXISTS (SELECT 1 FROM redeliveries r
                                WHERE r.workspace = m.workspace AND r.channel = m.channel
                                  AND r.worker_id = mem.worker_id AND r.seq = m.seq))
               -- A handler is not handed a lead already fetched, by anyone,
               -- nor the marks themselves. Asked for again by hand, it is.
               AND (NOT EXISTS (SELECT 1 FROM workers w
                                 WHERE w.workspace = m.workspace AND w.worker_id = mem.worker_id
                                   AND w.kind = ANY(%s))
                    OR NOT {settled("m")}
                    OR EXISTS (SELECT 1 FROM redeliveries r
                                WHERE r.workspace = m.workspace AND r.channel = m.channel
                                  AND r.worker_id = mem.worker_id AND r.seq = m.seq))
               -- One that works for a person is handed only that person's work.
               AND ({for_person("m", "mem")}
                    OR EXISTS (SELECT 1 FROM redeliveries r
                                WHERE r.workspace = m.workspace AND r.channel = m.channel
                                  AND r.worker_id = mem.worker_id AND r.seq = m.seq))
               AND NOT {taken_mark("m")}
             ORDER BY m.seq LIMIT %s""",
            (self.slug, worker_id, worker_id, SKIPS_FETCHED, FOR_PERSON, MARKS_TAKEN, limit))
        if taken:
            have = {int(r["seq"]) for r in rows}
            rows = sorted(rows + await self.store._all("""
                SELECT m.seq, m.channel, m.sender, m.body, m.ts, m.thread_key,
                       c.reads_jobs, c.carries_thread
                  FROM messages m
                  JOIN channels c ON c.workspace = m.workspace AND c.name = m.channel
                 WHERE m.workspace = %s AND m.seq = ANY(%s)""",
                (self.slug, [s for s in taken if s not in have])), key=lambda r: int(r["seq"]))
        return await self._with_threads(rows, worker_id)

    async def _with_threads(self, rows: list[dict[str, Any]],
                            worker_id: str) -> list[dict[str, Any]]:
        """Hand a worker what others said about the same job, where the channel
        carries it.

        A channel where work is passed along leaves each step needing what the
        step before it found, and routing means a worker never saw it. Attached
        beside the message rather than folded into it, because it is other
        workers' messages and they are theirs as they wrote them.
        """
        found = [_message(row) for row in rows]
        wanted = {(row["channel"], row["thread_key"]) for row in rows
                  if row.get("carries_thread") and row.get("thread_key")}
        if not wanted:
            return found
        siblings = await self.store._all("""
            SELECT seq, channel, sender, body, ts, thread_key FROM messages
             WHERE workspace = %s AND (channel, thread_key) IN (
                   SELECT * FROM UNNEST(%s::text[], %s::text[]))
               AND sender <> %s
             ORDER BY seq""",
            (self.slug, [c for c, _ in wanted], [t for _, t in wanted], worker_id))
        by_thread: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for row in siblings:
            by_thread.setdefault((row["channel"], row["thread_key"]), []).append(row)
        for message, row in zip(found, rows):
            if not (row.get("carries_thread") and row.get("thread_key")):
                continue
            # Everything else said about this job, by anyone but this worker
            # and other than the message being handed over.
            also = [{"seq": r["seq"], "sender": r["sender"], "body": r["body"], "ts": r["ts"]}
                    for r in by_thread.get((row["channel"], row["thread_key"]), ())
                    if r["seq"] != row["seq"]]
            # The worker that finishes a job is the trigger, not the author.
            # What asked for the job should be handed the answer once, whole,
            # rather than two messages and the work of joining them.
            answer = compose(row["body"], also, row["thread_key"])
            if answer:
                # The answer is the message. The parts it was made from say
                # one thing more than it does - where each published copy was
                # copied from - and that is the publisher's business, not the
                # proposal's, so they do not go.
                message["reply"] = answer
                message.pop("body", None)
                # Nor the server's reading of them: the job is already here,
                # and the rest is the triggering message said again.
                message.pop("fields", None)
                # The server wrote this one. The worker that finished the job
                # triggered it and wrote none of it - most of it is the
                # search's - so handing it over under that worker's name would
                # pass the server's own composition off as that worker
                # broadcasting to the channel.
                message["sender"] = SERVER_SENDER
            elif also:
                message["thread"] = also
        return found
        return [_message(r) for r in rows]

    async def bot_member(self, channel: str, bot: str) -> dict[str, Any] | None:
        """One bot's place in a channel, with what is needed to send to it."""
        return await self.store._one("""
            SELECT m.bot AS name, m.channel, b.kind, b.chat_id, b.bot_token
              FROM bot_members m JOIN bots b
                ON b.workspace = m.workspace AND b.name = m.bot
             WHERE m.workspace = %s AND m.channel = %s AND m.bot = %s""",
            (self.slug, channel, bot))

    async def message_at(self, channel: str, seq: int) -> dict[str, Any] | None:
        """One message, by where it sits in its channel."""
        row = await self.store._one(
            "SELECT m.seq, m.channel, m.sender, m.body, m.ts, m.thread_key, c.reads_jobs "
            "  FROM messages m JOIN channels c "
            "    ON c.workspace = m.workspace AND c.name = m.channel "
            " WHERE m.workspace = %s AND m.channel = %s AND m.seq = %s",
            (self.slug, channel, seq))
        return _message(row) if row else None

    async def send_again(self, channel: str, worker_id: str, seq: int) -> bool:
        """Ask for one message to be delivered to one member again."""
        if not await self.is_member(channel, worker_id):
            raise LookupError(f"{worker_id!r} is not in channel {channel!r}")
        if await self.store._one(
                "SELECT 1 FROM messages WHERE workspace = %s AND channel = %s AND seq = %s",
                (self.slug, channel, seq)) is None:
            raise LookupError(f"no message {seq} in channel {channel!r}")
        async with self.store.pool.connection() as conn:
            await conn.execute("""
                INSERT INTO redeliveries(workspace, channel, worker_id, seq, asked_at)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (workspace, channel, worker_id, seq) DO NOTHING""",
                (self.slug, channel, worker_id, seq, time.time()))
            # Announced like a publish, so a worker holding a poll has it now
            # rather than whenever its wait happens to run out.
            await conn.execute("SELECT pg_notify(%s, %s)",
                               (NOTIFY_CHANNEL, notify_key(self.slug, channel)))
        return True

    async def redelivered(self, worker_id: str, seqs: list[int]) -> None:
        """Spent once handed over. A message asked for by hand is asked for
        again by hand if it needs to be: keeping the row until the worker
        acknowledges would resend it on every poll until then."""
        if not seqs:
            return
        await self.store._run(
            "DELETE FROM redeliveries WHERE workspace = %s AND worker_id = %s AND seq = ANY(%s)",
            (self.slug, worker_id, seqs))
