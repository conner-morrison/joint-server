# relay

One server on the internet, any number of local workers. The server creates
**channels** and decides which workers belong to each. A member posts to a
channel, and every other member receives the post: right away if it is
connected, or when it next connects if it is not.

```
  worker A ─┐                              ┌─ worker C
            │        websocket + token     │
  worker B ─┼──►  relay server (SQLite)  ◄─┼─ worker D
            │                              │
            │   channel "jobs":    A B C   │
            │   channel "results": C D     │
            └──────────────────────────────┘
```

A worker can only post to, and receive from, the channels it is a member of.
The server is the delivery medium. It does not interpret message bodies:
a body is any JSON.

## Quick start

```bash
pip install -e ".[server,client]"

export RELAY_ADMIN_TOKEN=$(python3 -c "import secrets;print(secrets.token_urlsafe(24))")
python -m relay channel add jobs --description "work to be picked up"
python -m relay worker add scout-1      # prints a token, shown once
python -m relay worker add builder-1
python -m relay join jobs scout-1 builder-1
python -m relay serve --port 8700
```

In two more terminals, using the tokens printed above:

```bash
python examples/worker.py --url http://127.0.0.1:8700 --token <scout-1 token>   --channel jobs
python examples/worker.py --url http://127.0.0.1:8700 --token <builder-1 token> --channel jobs
```

Type `{"url": "https://example.com/job/1"}` into one terminal. It appears in the other.

## Writing a worker

```python
import asyncio
from relay import RelayClient

client = RelayClient("https://relay.example.com", token)

@client.on("jobs")
async def on_job(msg):
    # msg.channel, msg.seq, msg.sender, msg.body, msg.ts
    result = await do_the_work(msg.body)
    await client.publish("results", {"job": msg.body["url"], "result": result})

@client.on()                            # any channel without its own handler
async def everything_else(msg):
    print(msg.channel, msg.body)

asyncio.run(client.run())
```

`run()` reconnects on its own with backoff. It returns only after `close()`,
and raises `AuthError` if the token is rejected, because retrying cannot help.
`publish()` returns the message's sequence number once the server has stored
it. It raises `PublishError` if the worker is not a member of that channel.

## Delivery guarantees

- **Stored before it is confirmed.** `publish()` returns only after the message
  is in the database, so a confirmed message survives a server restart.
- **At least once.** Each member has a cursor on each channel, which is the
  last message it acknowledged. The client acknowledges a message after its
  handler returns. On reconnect the server resends everything after the
  cursor. The client skips resends it already handled in the same process, so
  in practice only a worker that restarts mid-message sees one twice. Make
  handlers idempotent where that matters.
- **In order per channel.** Messages arrive in sequence order, and the handlers
  run one at a time.
- **Resends from the publisher are dropped.** A publish that was sent but not
  confirmed before the connection dropped is resent on reconnect. The server
  recognises the message id and does not store it twice.
- **A failing handler does not block the channel.** The exception is logged
  and the message is acknowledged, so one bad message cannot stall the channel.
- **New members start now.** Joining a channel delivers messages posted from
  that point on. Use `--from-start` (or `{"from_start": true}`) to also get
  what the channel still holds.
- **Retention.** Messages older than `--retention-days` (default 7, `0` = keep
  for ever) are deleted, including ones an offline worker has not received yet.

## Admin HTTP API

Every call needs `Authorization: Bearer $RELAY_ADMIN_TOKEN`.

| method | path | does |
|---|---|---|
| `GET` | `/api/workers` | workers, their channels, online state |
| `POST` | `/api/workers` `{"worker_id", "label"}` | register; returns the token once |
| `POST` | `/api/workers/{id}/token` | new token; disconnects the worker |
| `DELETE` | `/api/workers/{id}` | remove; disconnects the worker |
| `GET` | `/api/channels` | channels, members, who is online, message counts |
| `POST` | `/api/channels` `{"name", "description"}` | create a channel |
| `DELETE` | `/api/channels/{name}` | delete a channel and its messages |
| `PUT` | `/api/channels/{name}/members/{id}` `{"from_start"}` | add a member |
| `DELETE` | `/api/channels/{name}/members/{id}` | remove a member |
| `GET` | `/api/channels/{name}/messages?limit=100` | newest messages; `before=<seq>` pages back, `after=<seq>` reads forward |
| `POST` | `/api/channels/{name}/messages` `{"body", "id"}` | post as `@server`; an `id` is remembered, so a retried post is stored once |
| `GET` | `/api/stream` | server-sent events: `hello`, `worker` (online/offline), `message`, `changed`, `resync` |

The CLI (`python -m relay worker|channel|join|leave`) writes to the database
directly and works with the server stopped. Through the API, a connected worker
hears about changes immediately, and a removed worker is disconnected.

## Publishing over HTTP

Not every publisher can hold a websocket. A Google Apps Script, a cron job or
someone else's webhook gets one HTTP request and no more. `POST /publish` gives
them the worker protocol's authority without the admin token.

```bash
curl -X POST https://relay.example.com/publish \
  -H "Authorization: Bearer <worker token>" -H "Content-Type: application/json" \
  -d '{"channel": "jobs", "id": "gmail-18f2a1b:0", "body": {"url": "https://example.com/job/1"}}'
```

The message arrives from that worker, not from `@server`, and the worker must
be a member of the channel. A channel it is not in and a channel that does not
exist both answer `403`, so a token cannot be used to find out what exists.
`id` is optional and works like the websocket's: send the same one again and
the resend is dropped, with the original `seq` returned and `duplicate` true.

Give a publisher like this its own worker (`worker add`) and put it only in the
channels it should reach. Losing that token costs you one worker, replaceable
with `worker token <id>`; losing the admin token costs you the server.

## Wire protocol

Workers written in other languages only need a websocket and JSON. Connect to
`/ws` with `Authorization: Bearer <token>` (or `?token=` where headers are not
possible).

| direction | frame |
|---|---|
| server → worker | `{"type":"welcome","worker_id","channels":[...]}` |
| worker → server | `{"type":"publish","id":"<unique>","channel","body":<json>}` |
| server → worker | `{"type":"published","id","channel","seq","duplicate"}` |
| server → worker | `{"type":"message","channel","seq","sender","body","ts"}` |
| worker → server | `{"type":"ack","channel","seq"}` (everything up to `seq` is done) |
| server → worker | `{"type":"joined"\|"left","channel"}` |
| server → worker | `{"type":"error","id","code","message"}` (`not_member`, `too_large`, `bad_frame`, ...) |
| worker → server | `{"type":"ping","id"}` → `{"type":"pong","id"}` |

Close code `4401` means the token is invalid or was revoked, so stop
reconnecting. `4000` means the same worker connected again from somewhere else.

## Web console

`ui/` is the admin console: workspaces, workers with their waiting list,
channels, members, a live message feed per channel, and posting as `@server`.
Plain HTML, CSS and JS with no build step.

The server serves it, from the same address as the API. That is what makes
`/acme` both a page and a relay: the console knows where its relay is because
it is the same place it came from, and no CORS is involved. Opening the
deployment's root lists the workspaces it holds.

To run the whole thing locally:

```bash
pip install -e ".[server,client,dev]"
DATABASE_URL=postgresql://localhost/relay uvicorn app:app --port 8000
```

Without `DATABASE_URL` it still starts, and the first page says what is
missing rather than failing obscurely.

## Registering a worker

A worker arrives knowing nothing and holding nothing. It says what it is
called; a person approves it in the console; the server gives it an id, and
that id is what it speaks with from then on. Nobody copies a secret from one
machine to another at any point, because there is never one to copy.

```
worker  ->  POST /{ws}/enrol  {"name": "Office PC"}
        <-  202 {"status": "pending", "ticket": "...", "poll": "/{ws}/enrol/..."}

person  ->  approves it in the console, which shows the name and a fingerprint
            the worker printed too, so the right machine gets approved

worker  ->  GET /{ws}/enrol/{ticket}?wait=25
        <-  200 {"status": "registered", "worker_id": "w-9f3c…", "name": "Office PC"}

worker  ->  everything after that, with Authorization: Bearer w-9f3c…
```

The server never calls the worker: a worker has no address, which is the point
of it dialling out. So it learns it was approved by asking - and with `wait` the
question is held open, so the answer arrives when the person clicks rather than
whenever the worker next had a reason to speak.

Refusing a request is remembered. Deleting it would read to the worker exactly
like a request that had expired, so it would ask again - and a person who said
no would be asked the same question for ever. A refused worker is told it was
refused, asking again under that name is refused too, and a refusal stands for
a day (`RELAY_REFUSAL_STANDS`).

The id is the worker's identity and its credential at once, so it is random,
128 bits of it, and it deserves the care a password does. The console shows it
next to the name, because it is what every request about that worker is made
with, but what a person reads is the name.

A name is only what people call a worker. It need not be unique - two machines
may both reasonably be called `gmail` - it can be corrected without the worker
noticing, and nothing a worker says about itself decides which worker it is.
Messages are stamped with the publisher's id for that reason; the console shows
the name beside them.

An id that gets out is replaced with **New id** in the console: the worker keeps
its name, its channels and its place in each of them, and the old id stops
working at once.

Workers registered before this existed keep the token they have always used,
because some of them are code that cannot be edited today, and a deploy is no
time for a pipeline to stop. The console marks them. Nothing new is ever given
a token.

## What a worker is handed

A poll answers with the messages waiting in the worker's channels. Each is the
body exactly as its publisher sent it, and, where there is something to read,
the server's reading of it:

```json
{
  "seq": 412, "channel": "jobs", "sender": "w-9f3c…",
  "body": "Decision: apply\nJob title: Community Manager\n…",
  "fields": {
    "title": "Community Manager",
    "url": "https://www.upwork.com/jobs/~0221",
    "jobId": "~0221",
    "decision": "apply",
    "description": "PopsPhone is a launcher.",
    "projectInfo": "Fixed price: $1,200\nDuration: 1 to 3 months",
    "clientInfo": "Location: Italy\nPayment: verified",
    "workHistory": "18 jobs posted, 72% hire rate",
    "clientName": "Comunicazione",
    "screeningQuestions": ["Why you?", "When can you start?"],
    "skills": ["Community Management", "Social Media Marketing"]
  }
}
```

`skills` is always a list, whether the publisher sent one or a
`Skills: a, b, c` line. In text it is the last `Skills:` line with skills on
it, standing apart after a blank line; a "Skills:" heading inside the client's
description stays part of the description.

One publisher sends a block of labelled text, another sends `job_title` and
`client_name`, a third sends `title` and a nested client. Every worker that
wants the parts of a posting would otherwise write that parser itself, and each
would get a slightly different answer from the same message. The server reads
it once and hands the reading to all of them, under one set of names, so a
worker written against one publisher goes on working when the next spells
things differently.

`body` is never touched: what was published is what is stored and what is
delivered. `fields` is an extra way of looking at it, offered beside it, and it
is absent entirely when there is nothing to read - half a reading is worse than
none, because it invites a worker to believe a field was missing when it was
only unread.

**A channel is read this way only if it says so**, because a channel carrying
replies, or leads, or anything else is not a channel of job postings, and
reading one into job-shaped parts would be this server deciding what somebody
else's channel is for. It is a checkbox on the channel, **Read as job
postings**, and off everywhere until it is ticked:

```
POST /{ws}/api/channels/{channel}/reads-jobs   {"reads": true}
```

## A channel that is a line of work

A channel is normally a room: everything posted reaches every member but the
one that posted it. Some channels are a line of work instead - one worker
answers another, a third answers that - and handing all of it to all of them
means each has to work out what was addressed to it.

```
PUT    /{ws}/api/channels/{channel}/routes/{sender}/{recipient}
DELETE /{ws}/api/channels/{channel}/routes/{sender}/{recipient}
GET    /{ws}/api/channels/{channel}/routes
```

A route says what one sender posts here reaches one recipient, and the rule is
per sender: a sender with no routes reaches everyone, as it always did, and a
sender with any routes reaches exactly those named. So a channel stays a room
until something is said about it, and then only the senders mentioned change.
The first route about a sender is therefore not "also send to" but "send to
these" - worth knowing before making one. Removing the last route about a
sender puts it back to reaching everyone rather than leaving it reaching
nobody.

In the console it is in a member's settings, beside the other decisions about
one worker in one channel: open the gear beside its name.

Routing leaves the last step in a line of work needing what the first one
found, because it never saw that message. **Carry the thread**, a checkbox on
the channel, hands a worker what others said about the same job alongside the
message:

```json
{"seq": 3, "sender": "w-f2b6…", "body": { …the answer… },
 "thread": [ {"seq": 2, "sender": "w-78d5…", "body": { …what the step before found… }} ]}
```

Where those messages are the parts of one answer, the answer itself comes with
them, as `reply`:

```
Job d792948d: done

A 3PL with fulfillment operations wants its inventory analysed and improved: …

Published: https://github.com/…/working  (working)
Fit: Use it as the analytics backbone: …
Reason: The same inventory-health analysis the job asks for …
Know how:
  - Snapshot-based inventory plus transaction facts lets aging …
```

A job is worked on by more than one worker: one finds repositories and says why
each matters, another publishes the chosen ones and reports where they went.
Neither is the answer - the answer is both. The one that finishes is the
trigger, not the author, and whoever asked for the job is handed the answer
once, whole, rather than two messages and the work of joining them. Composed,
never stored: the messages stay exactly as their workers wrote them.

A message that is not an answer never gets that shape, and an answer that fell
short says so at the top, where it cannot be mistaken for a whole one.

When the answer goes, the messages it was made from do not. They say one thing
more than it does - where each published copy was copied from - and that is the
publisher's business rather than the proposal's. So the delivery is the job,
what became of it, each published address and what the search said about it,
and nothing else.

That `source` is read, though: it is how a published copy is paired with what
was said about the thing it was copied from. An answer that does not report it
cannot have descriptions attached to it.

Beside the message, never folded into it: those are other workers' messages and
they stay as they were written. What ties them together is the job each names -
`job_id`, `jobId`, `job`, or an Upwork link - so a worker that names no job
carries nothing and is carried nowhere. A worker's own messages are never
carried back to it.

Sending one message to one worker by hand ignores all of this. That is an act
rather than a rule, and acts are honoured - otherwise a route could leave a
channel impossible to repair from the console.

## A channel that hands each message to one taker

Several handlers working the same leads should not all work every lead. Tick
**One taker per message** on the channel, and give each handler a **turn** in
its member settings (1 is asked first):

```
POST /{ws}/api/channels/{channel}/queue                       {"on": true}
PUT  /{ws}/api/channels/{channel}/members/{worker_id}/priority  {"priority": 1}
```

Members with a turn are takers. Everything posted by anyone else is queued and
handed to one taker at a time, up to 10 at once (`RELAY_QUEUE_BATCH`):

- **The first idle taker in line takes it.** Idle means holding a poll open
  right now; a taker that is busy with what it took is not asking. So with
  handlers 1 and 2 both waiting, a new lead is handler 1's; while handler 1 is
  busy, the next is handler 2's; and 25 leads waiting go 10, 10 and 5.
- **Acknowledging settles it.** A taker that asks again before acknowledging
  gets what it holds, not more. Anything not acknowledged within
  `RELAY_QUEUE_LEASE` seconds (300) goes back to the queue for someone else.
- **A taker's own posts are not work.** What a handler says about a lead - a
  `fetched` mark - reaches the other members as in any room, and never another
  taker, which would read it as a lead.
- **It starts at the head** - or, with a LinkedIn handler in the channel, at
  the first lead nobody has fetched, so the handlers work through the backlog
  oldest first. Turning it off starts every taker from that moment.
- **It remembers how far it has got.** Each time a taker asks, the queue's
  start moves past everything done - fetched, acknowledged, or a taker's own
  word - so it never searches from the beginning again. It never moves past a
  message stored in the last minute, which may still be committing.

Workers need no change: they poll and acknowledge as they always did. Naming a
worker a **LinkedIn handler** gives it the next turn in each of its channels.
Keep a queue's channel unlimited (`keep` 0), or a backlog longer than the
channel keeps is dropped before anyone takes it.

**A lead already fetched is skipped.** A LinkedIn handler is never handed a
lead that any message answers with `reply_to` - another handler's mark, or one
made by hand - nor the marks themselves. That holds with or without a queue,
and a lead held by a taker and then marked is not handed back to it. Sending
one again by hand from the console still delivers it.

**Handed is fetched.** The moment a lead is handed to a LinkedIn handler, the
server marks it fetched for that handler (`{"status": "fetched", "reply_to":
<seq>, "by": <handler>}`). So no second handler is handed it, however slow the
first is or whether it ever reports back - a lead that fails is done too. The
mark is for the console; no worker is handed it. The handler's own answer
about the lead, if it posts one, takes its place - one answer under the lead,
not two - and still reaches everyone. The console shows one answer per worker
under each card: the last it gave.

In the console, a lead card has **Copy LinkedIn URL** and **Mark fetched**,
which replies `fetched manually` with `reply_to` set to that lead.
**Last fetched**, in the channel panel, loads back as far as it needs to and
shows the lead the newest mark names (`GET /{ws}/api/channels/{name}/last-fetched`).

Every card also has a delete button (✕). It removes the item for good, with the
replies that name it with `reply_to`; a worker that had not received it never
will (`DELETE /{ws}/api/channels/{name}/messages/{seq}`).

## A proposal goes to its person's handler

A proposal is written for one person's account and says so in `person`
(`"Zachary"`, `"Connor"`, `"Michael"`). An **Upwork handler** works one account: in each
channel it has a person instead of a turn, set in its settings (⚙), and it is
handed only the messages whose `person` is that person (case and spaces aside).
With no person set it is handed none of them, since a proposal sent from the
wrong account is worse than one held back. Everyone else in the channel still
hears every proposal, and sending one to a handler by hand always works.

**Taken is fetched.** The moment a proposal is handed to an Upwork handler, the
server answers it for the handler with `{"status": "fetched", "reply_to": <seq>,
"by": <handler>}`, which the console shows under the card. From then on no
Upwork handler is handed it. The mark is only a signal: no worker is handed it.

```
PUT /{ws}/api/channels/{name}/members/{worker_id}/person   {"person": "Zachary"}
```

The people a handler can work for are listed with its kind (`people` in
`GET /api/kinds`).

## Being told about itself

A poll answers with what is waiting in the worker's channels, and with anything
the server has to say about the worker itself:

```json
{
  "messages": [ … ],
  "notices": [ {"kind": "joined", "channel": "jobs", "message": "added to #jobs"} ],
  "worker_id": "w-9f3c…"
}
```

A worker cannot see either event on its own. Being added to a channel is the
moment it may start publishing there; being taken out is the moment its work
stops reaching anyone. Without being told, both look exactly like a quiet day.

A notice ends a wait, so a worker holding a poll open acts on it at once. It is
handed over once and then forgotten: it says something happened, not that
anything is owed. And it outlives what it describes - a worker taken out of a
channel cannot be told anything through that channel, and one that was away
while it happened still finds out when it comes back.

## A chat that does not hear everything

A channel can carry the work of two publishers where only one of them is worth
a phone buzzing: a search that sifts everything, and a search that has already
decided. In the channel's members panel each chat lists the workers it hears;
clicking one strikes it through.

```
DELETE /{ws}/api/channels/{channel}/bots/{bot}/hears/{worker_id}   # stop
PUT    /{ws}/api/channels/{channel}/bots/{bot}/hears/{worker_id}   # start again
```

It silences a phone and nothing else. Everything is still published, still
stored, still delivered to every worker, and still shown in the console - this
is not muting a job, and not taking the chat out of the channel. The chat's
place in the channel moves past what it was not told about, so a backlog that
never clears cannot build up behind it.

### What a worker is

Every rule here is a switch somewhere: whether a worker may post a job the
channel already has, whether a chat is told what it publishes, who hears what
it says. Set one at a time they are easy to get wrong and impossible to
remember, and a wrong one is quiet - the worker goes on working while what it
publishes stops arriving.

Saying what a worker **is** sets all of them:

| | repeats a job | a chat hears it | reaches |
|---|---|---|---|
| Gmail alert | no | yes | everyone |
| Vollna scraper | **yes** | no | everyone |
| Proposal writer | no | yes | the repo finder |
| Repo finder | no | no | the GitHub editor |
| GitHub editor | no | no | the proposal writer |
| LinkedIn harvester | no | yes | everyone |
| LinkedIn handler | no | no | everyone |
| Upwork handler | no | no | everyone |

```
GET  /api/kinds
POST /{ws}/api/workers/{worker_id}/kind   {"kind": "repo-finder"}
```

Applied for the workspace each time, because half of it is about pairs: naming
a proposal writer settles nothing until something is a repo finder too. And
applied again on every change, so naming a worker is also how a channel is put
back in order after something was changed by hand.

Taking a kind away (`null`) says "I no longer want to describe this", not "undo
everything it implied" - the second would be a quiet way to break a working
channel. What a person set by hand about an untyped worker is never touched.

### A worker that may repeat a job

A channel keeps one copy of a job, decided by the job's own link. That is right
for two workers watching the same board: they should post a job once between
them, whoever sees it first.

It is wrong for a worker whose contribution is what it says *about* a job - a
decision, a reason, a score. Its second posting is the judgement, not the job
again, and refusing it drops the only part of that worker worth having. Such a
worker is marked **Repeats allowed** on the Workers page.

```
POST /{ws}/api/workers/{worker_id}/repeats   {"allowed": true}
```

A channel may decide for itself instead, where the same worker is worth
repeating in one place and not in another:

```
POST /{ws}/api/channels/{channel}/members/{worker_id}/repeats   {"allowed": false}
POST /{ws}/api/channels/{channel}/members/{worker_id}/repeats   {"allowed": null}
```

`null` is the third answer and the one worth having: it puts the question back
to the worker, so a channel that has never been asked follows a decision made
later somewhere else. Not decided here is not decided no.

Everything else is still held to the rule. And none of this is about a job
arriving again as the same message: a publisher that lost its connection and
resent one is still stored once, because that is decided by the id the
publisher sent rather than by the link.

## Waking something that cannot wait

A worker is told by being answered: it holds a request open and the server
releases it. Anything woken by being *called* instead - a scheduled task, a
function, a browser extension that cannot hold a connection - needs the server
to go to it. A channel can have triggers for that.

```
POST /{ws}/api/channels/{channel}/hooks
{"name": "claude", "url": "https://…", "headers": {"x-api-key": "…"},
 "body": {"trigger_id": "…"}}
```

`headers` is where an api key goes; it is sent on every call and never appears
in a listing. `body` is for an endpoint that wants a particular shape, and
without it the call says which channel has work and how much.

It is a trigger, not a delivery. It keeps a cursor like any other member, and a
call that is answered moves it to the head of the channel: ten leads arriving
together is **one** call saying there is work, not ten calls each carrying one.
What the work is stays in the channel, to be collected by whatever the call
woke up, with its own id. A call that is not answered leaves the cursor where
it was and is tried again, so nothing is missed by a trigger that was briefly
down.

Anyone may create a workspace here, so a trigger is an address someone else
chose. Only `https://` is called, and never an address that resolves inside the
network this server runs in - a database beside it, a cloud instance's metadata
service, anything on localhost. Otherwise this would be a way to reach what
only the server can reach.

## Deploying the relay

The relay needs somewhere to run and a Postgres to talk to, reached through
`DATABASE_URL`. It keeps nothing of its own, so the container can be restarted
or replaced freely, and `Dockerfile` runs anywhere, taking its port from
`$PORT` where the host sets one.

**Railway.** `railway.json` selects the Dockerfile. Put a Postgres in the
**same project** and give the relay service one variable:

```
DATABASE_URL = ${{Postgres.DATABASE_URL}}
```

That is a reference to the service called `Postgres`, and it only resolves
within one project: a database in another project leaves it empty, which the
deployment then reports as having no database at all. Keeping them together
also keeps the database off the internet, and its traffic off the egress bill.

Pushing to `main` rebuilds and redeploys, the console included, since the
console is part of the image.

**A worker as a second service.** The image carries `examples/` too, so the
same repository deployed again with a different start command is a worker that
runs where the relay does rather than on somebody's laptop:

```
Start command   python examples/mailer.py --channel jobs
Variables       RELAY_URL, RELAY_TOKEN, SMTP_URL, MAIL_TO
```

Telegram does not need one of these. The server sends to a chat itself, from
the console's **+ Telegram bot** button: a chat is somewhere to be sent to
rather than something that connects, so there is nothing to enrol, approve or
keep running. A worker doing the same job alongside it is how one alert
becomes two.

Set `RELAY_TOKEN` yourself. A container keeps no disk, so a worker that
invents its own token comes back after every deploy as a stranger waiting to be
approved again; given one, it is the same worker each time. It prints the token
it made if you do not set one.

**The bridge as a container.** `examples/bridge.compose.yml` runs the bridge
from the same image, so it is not a terminal somebody has to leave open:

```bash
docker compose -f examples/bridge.compose.yml up -d --build
docker compose -f examples/bridge.compose.yml logs -f
```

Two settings in it are load-bearing. `network_mode: host`, because a container
has its own loopback and `127.0.0.1` inside it is not the machine's - without
it proposal-writer is unreachable. (On macOS or Windows, drop that line and
point `PROPOSAL_UI` at `http://host.docker.internal:8765`.) And the volume
holding its state, because the worker's id lives there: without it every `up`
is a worker the relay has never seen, asking to join under a name that already
exists.

It asks to join under its own name the first time it starts, so it cannot be
confused with a worker you already have. Approve it once in the console.

**Render.** `render.yaml` describes the same service; import it as a Blueprint
and set `DATABASE_URL` in the dashboard. A free instance sleeps when idle, so
a worker's poll waits for it to wake.

**Your own server.** Put it behind a TLS reverse proxy (Caddy, nginx) so workers
use `https://` and `wss://`. Tokens travel in a header, so plain HTTP exposes
them.

Wherever it runs:

- **Back up the Postgres.** It is the whole state: workspaces, workers, their
  token hashes, and every message.
- **Passwords and tokens are stored as hashes.** A workspace password that is
  lost cannot be read back, and a lost worker token can only be replaced.
- **`RELAY_POOL_MAX`** caps connections per instance. A managed pooler absorbs
  many instances; a plain Postgres has about a hundred connections to give out.

## Tests

```bash
python -m unittest discover tests -v
```

The end-to-end tests start a real server on a free local port and drive it
with the real client.
