"""The multi-workspace relay, over HTTP, against a real Postgres.

A live server on a free port, driven with real requests. The enrolment path is
the reason this file is long: a worker that nobody has heard of must be able to
arrive, be refused in a way it can act on, ask, wait, and then carry on without
anyone touching it again.
"""
from __future__ import annotations

import asyncio
import json
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from typing import Any

import uvicorn
from http.server import BaseHTTPRequestHandler, HTTPServer

from relay import telegram as telegram_module
from relay.notify import Notifier
from relay.pgstore import PgStore
from relay.sender import BotSender
from relay.serverless import create_app

try:
    import pgserver
except ImportError:                                   # pragma: no cover
    pgserver = None

_server = None
_tmp = None


def setUpModule() -> None:
    global _server, _tmp
    if pgserver is None:
        raise unittest.SkipTest("pgserver is not installed")
    _tmp = tempfile.TemporaryDirectory()
    _server = pgserver.get_server(_tmp.name)


def tearDownModule() -> None:
    if _server is not None:
        _server.cleanup()
    if _tmp is not None:
        _tmp.cleanup()


class LiveApp:
    def __init__(self, dsn: str):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        app = create_app(PgStore(dsn, min_size=1, max_size=8), Notifier(dsn))
        config = uvicorn.Config(app, host="127.0.0.1", port=self.port,
                                log_level="warning", timeout_graceful_shutdown=2)
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def start(self) -> None:
        self.thread.start()
        deadline = time.time() + 15
        while not self.server.started:
            if time.time() > deadline:
                raise RuntimeError("server did not start")
            time.sleep(0.02)

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(10)


class ServerlessTest(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        assert _server is not None
        cls.app = LiveApp(_server.get_uri())
        cls.app.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.app.stop()

    def setUp(self) -> None:
        assert _server is not None
        _server.psql("TRUNCATE workspaces CASCADE;")

    async def call(self, method: str, path: str, body: Any = None, token: str | None = None
                   ) -> tuple[int, Any]:
        def go() -> tuple[int, Any]:
            headers = {"Content-Type": "application/json"}
            if token is not None:
                headers["Authorization"] = f"Bearer {token}"
            data = json.dumps(body).encode() if body is not None else None
            req = urllib.request.Request(self.app.url + path, data=data, method=method, headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=40) as r:
                    return r.status, json.loads(r.read() or b"null")
            except urllib.error.HTTPError as e:
                with e:
                    return e.code, json.loads(e.read() or b"null")
        return await asyncio.to_thread(go)

    async def workspace(self, name: str = "Acme Jobs", password: str = "hunter2") -> str:
        status, body = await self.call("POST", "/api/workspaces", {"name": name, "password": password})
        self.assertEqual(status, 201, body)
        return body["slug"]

    # --- workspaces -------------------------------------------------------
    async def test_a_workspace_is_created_at_a_slug_of_its_name(self) -> None:
        status, body = await self.call("POST", "/api/workspaces", {"name": "My Acme Jobs", "password": "p"})
        self.assertEqual((status, body["slug"], body["name"]), (201, "myacmejobs", "My Acme Jobs"))

    async def test_a_slug_is_claimed_once(self) -> None:
        await self.workspace("Acme")
        status, _ = await self.call("POST", "/api/workspaces", {"name": "acme", "password": "other"})
        self.assertEqual(status, 409)

    async def test_a_name_with_nothing_usable_in_it_is_refused(self) -> None:
        status, _ = await self.call("POST", "/api/workspaces", {"name": "???", "password": "p"})
        self.assertEqual(status, 400)

    async def test_the_password_opens_only_its_own_workspace(self) -> None:
        await self.workspace("Acme", "acme-pass")
        await self.workspace("Upwork", "upwork-pass")
        ok, _ = await self.call("GET", "/acme/api/channels", token="acme-pass")
        wrong, _ = await self.call("GET", "/acme/api/channels", token="upwork-pass")
        none, _ = await self.call("GET", "/acme/api/channels")
        self.assertEqual((ok, wrong, none), (200, 401, 401))

    async def test_an_unknown_workspace_is_404(self) -> None:
        status, _ = await self.call("GET", "/nosuch/api/channels", token="p")
        self.assertEqual(status, 404)

    async def test_the_workspaces_here_are_listed_by_name(self) -> None:
        await self.workspace("Acme", "acme-pass")
        await self.workspace("Upwork", "upwork-pass")
        status, listed = await self.call("GET", "/api/workspaces")
        self.assertEqual(status, 200)
        self.assertEqual([w["slug"] for w in listed], ["acme", "upwork"])
        self.assertEqual([w["name"] for w in listed], ["Acme", "Upwork"])

    async def test_the_listing_never_carries_a_password(self) -> None:
        """Names are public here; what opens them is not."""
        await self.workspace("Acme", "swordfish")
        _, listed = await self.call("GET", "/api/workspaces")
        blob = json.dumps(listed)
        self.assertNotIn("swordfish", blob)
        self.assertNotIn("password", blob)

    async def test_an_address_says_what_workspace_lives_there(self) -> None:
        """A workspace URL opened on a new device has to be able to greet the
        visitor by name before anyone has a password to offer."""
        await self.workspace("Acme Jobs", "p")
        status, body = await self.call("GET", "/api/workspaces/acmejobs")
        self.assertEqual((status, body["exists"], body["name"]), (200, True, "Acme Jobs"))

        status, body = await self.call("GET", "/api/workspaces/nosuch")
        self.assertEqual((status, body["exists"], body["name"]), (200, False, ""))

    # --- enrolment --------------------------------------------------------
    async def test_an_unknown_worker_is_told_how_to_ask(self) -> None:
        ws = await self.workspace()
        status, body = await self.call("POST", f"/{ws}/publish",
                                       {"channel": "jobs", "body": 1}, token="a-token-nobody-knows")
        self.assertEqual(status, 401)
        self.assertEqual(body["status"], "unregistered")
        self.assertEqual(body["enrol"], f"/{ws}/enrol")

    async def test_reading_also_tells_an_unknown_worker_how_to_ask(self) -> None:
        ws = await self.workspace()
        status, body = await self.call("GET", f"/{ws}/messages", token="nobody-knows-this")
        self.assertEqual((status, body["status"]), (401, "unregistered"))

    # --- registering ------------------------------------------------------
    # A worker arrives knowing nothing and holding nothing. It says what it is
    # called, a person says yes, and the server gives it an id. Nobody copies a
    # secret from one machine to another at any point.
    async def enrol(self, ws: str, name: str, password: str = "hunter2") -> str:
        """The whole handshake, as a worker and a person between them do it.
        Returns the id the server gave out."""
        status, asked = await self.call("POST", f"/{ws}/enrol", {"name": name})
        self.assertEqual((status, asked["status"]), (202, "pending"), asked)
        _, rows = await self.call("GET", f"/{ws}/api/pending", token=password)
        ref = next(r["ref"] for r in rows if r["name"] == name)
        status, approved = await self.call("POST", f"/{ws}/api/pending/{ref}", token=password)
        self.assertEqual(status, 200, approved)
        status, got = await self.call("GET", f"/{ws}/enrol/{asked['ticket']}")
        self.assertEqual((status, got["status"]), (200, "registered"), got)
        return str(got["worker_id"])

    async def test_a_request_waits_and_the_ticket_is_not_a_way_in(self) -> None:
        ws = await self.workspace()
        status, body = await self.call("POST", f"/{ws}/enrol",
                                       {"name": "Office PC", "label": "scraper"})
        self.assertEqual((status, body["status"], body["name"]), (202, "pending", "Office PC"))
        self.assertTrue(body["ticket"])

        # The request can be asked after, and says only that it is waiting.
        status, waiting = await self.call("GET", f"/{ws}/enrol/{body['ticket']}")
        self.assertEqual((status, waiting["status"]), (202, "pending"))

        # Refused, but with something to wait on rather than retry blindly.
        status, said = await self.call("POST", f"/{ws}/publish",
                                       {"channel": "jobs", "body": 1}, token=body["ticket"])
        self.assertEqual((status, said["status"], said["name"]), (403, "pending", "Office PC"))

    async def test_a_person_sees_the_request_by_name_with_a_fingerprint(self) -> None:
        ws = await self.workspace()
        _, asked = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        status, pending = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        self.assertEqual(status, 200)
        self.assertEqual([r["name"] for r in pending], ["Office PC"])
        # Something the worker can print too, so a person can compare the two.
        self.assertEqual(len(pending[0]["fingerprint"]), 12)
        self.assertNotIn(asked["ticket"], json.dumps(pending))

    async def test_approval_gives_the_worker_an_id_it_comes_back_for(self) -> None:
        """The whole point: nobody carries a credential anywhere. The worker
        brings a name, and leaves with an id it did not choose."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        _, asked = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})

        _, rows = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        status, approved = await self.call("POST", f"/{ws}/api/pending/{rows[0]['ref']}",
                                          token="hunter2")
        self.assertEqual((status, approved["name"]), (200, "Office PC"))
        worker_id = approved["worker_id"]
        self.assertNotEqual(worker_id, "Office PC")
        self.assertGreaterEqual(len(worker_id), 32)

        # The worker asks again and is told, with the id and that it worked.
        status, got = await self.call("GET", f"/{ws}/enrol/{asked['ticket']}")
        self.assertEqual((status, got["status"], got["worker_id"], got["name"]),
                         (200, "registered", worker_id, "Office PC"))
        self.assertIn("registered", got["message"])

        # And the id is what it speaks with from then on.
        status, _ = await self.call("PUT", f"/{ws}/api/channels/jobs/members/{worker_id}",
                                    {"from_start": False}, token="hunter2")
        self.assertEqual(status, 200)
        status, said = await self.call("POST", f"/{ws}/publish",
                                       {"channel": "jobs", "body": {"n": 1}}, token=worker_id)
        self.assertEqual((status, said["worker_id"]), (201, worker_id))

    async def test_a_ticket_stops_being_a_way_in_once_it_is_answered(self) -> None:
        """A ticket is for asking what came of a request, and is not the
        credential: the id is. Presenting the ticket afterwards is presenting
        nothing."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        _, asked = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        _, rows = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        await self.call("POST", f"/{ws}/api/pending/{rows[0]['ref']}", token="hunter2")

        status, body = await self.call("GET", f"/{ws}/messages", token=asked["ticket"])
        self.assertEqual((status, body["status"]), (401, "unregistered"))

    async def test_approving_twice_gives_the_same_id(self) -> None:
        """A second click is a second click, not a second worker."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        _, rows = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        _, first = await self.call("POST", f"/{ws}/api/pending/{rows[0]['ref']}", token="hunter2")
        _, again = await self.call("POST", f"/{ws}/api/pending/{rows[0]['ref']}", token="hunter2")
        self.assertEqual(first["worker_id"], again["worker_id"])
        _, workers = await self.call("GET", f"/{ws}/api/workers", token="hunter2")
        self.assertEqual(len(workers), 1)

    async def test_asking_again_while_waiting_replaces_the_request(self) -> None:
        """A worker that restarts asks again, and it is the same worker asking.
        One row per name waiting, or a person is asked to approve the same
        machine four times and left to guess which is real."""
        ws = await self.workspace()
        tickets = [(await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"}))[1]["ticket"]
                   for _ in range(3)]
        _, pending = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        self.assertEqual([r["name"] for r in pending], ["Office PC"])

        # The last ticket is the live one; the ones it replaced are gone.
        for spent in tickets[:-1]:
            status, _ = await self.call("GET", f"/{ws}/enrol/{spent}")
            self.assertEqual(status, 404)
        status, _ = await self.call("GET", f"/{ws}/enrol/{tickets[-1]}")
        self.assertEqual(status, 202)

    async def test_another_worker_waiting_is_untouched(self) -> None:
        ws = await self.workspace()
        _, first = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        await self.call("POST", f"/{ws}/enrol", {"name": "Laptop"})
        await self.call("POST", f"/{ws}/enrol", {"name": "Laptop"})
        _, pending = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        self.assertEqual(sorted(r["name"] for r in pending), ["Laptop", "Office PC"])
        self.assertEqual((await self.call("GET", f"/{ws}/enrol/{first['ticket']}"))[0], 202)

    async def test_an_answer_naming_a_worker_that_is_gone_is_no_answer(self) -> None:
        """An answer is kept a week so a worker that missed it can ask again.
        If the worker it named is removed or given a new id meanwhile, handing
        the id out leaves the asker in a loop: collect, be refused, collect the
        same id again - which reads in a log as registering over and over."""
        ws = await self.workspace()
        _, asked = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        _, rows = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        _, approved = await self.call("POST", f"/{ws}/api/pending/{rows[0]['ref']}",
                                      token="hunter2")
        self.assertEqual((await self.call("GET", f"/{ws}/enrol/{asked['ticket']}"))[0], 200)

        await self.call("DELETE", f"/{ws}/api/workers/{approved['worker_id']}", token="hunter2")
        status, said = await self.call("GET", f"/{ws}/enrol/{asked['ticket']}")
        self.assertEqual((status, said["status"]), (404, "unknown"))

    async def test_a_new_id_leaves_the_old_answer_useless(self) -> None:
        ws = await self.workspace()
        _, asked = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        _, rows = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        _, approved = await self.call("POST", f"/{ws}/api/pending/{rows[0]['ref']}",
                                      token="hunter2")
        await self.call("POST", f"/{ws}/api/workers/{approved['worker_id']}/id", token="hunter2")
        self.assertEqual((await self.call("GET", f"/{ws}/enrol/{asked['ticket']}"))[0], 404)

    async def test_a_refusal_is_remembered_and_said(self) -> None:
        """Deleting a refused request reads to the worker exactly like one that
        expired, so it asks again - and a person who said no is asked the same
        question for ever. Mine asked eleven times in an afternoon."""
        ws = await self.workspace()
        _, asked = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        _, rows = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        status, _ = await self.call("DELETE", f"/{ws}/api/pending/{rows[0]['ref']}",
                                    token="hunter2")
        self.assertEqual(status, 200)
        _, pending = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        self.assertEqual(pending, [], "a refused request is still in the waiting list")

        # The worker is told no, rather than told nothing.
        status, body = await self.call("GET", f"/{ws}/enrol/{asked['ticket']}")
        self.assertEqual((status, body["status"]), (403, "refused"))

    async def test_asking_again_after_a_refusal_is_refused(self) -> None:
        """And does not put the question back in front of a person."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        _, rows = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        await self.call("DELETE", f"/{ws}/api/pending/{rows[0]['ref']}", token="hunter2")

        for _ in range(3):
            status, said = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
            self.assertEqual((status, said["status"]), (403, "refused"))
        _, pending = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        self.assertEqual(pending, [], "refusing it put it back in the waiting list")

    async def test_a_refusal_is_about_that_name_only(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        _, rows = await self.call("GET", f"/{ws}/api/pending", token="hunter2")
        await self.call("DELETE", f"/{ws}/api/pending/{rows[0]['ref']}", token="hunter2")
        status, _ = await self.call("POST", f"/{ws}/enrol", {"name": "Laptop"})
        self.assertEqual(status, 202)

    async def test_two_workers_may_be_called_the_same_thing(self) -> None:
        """Two machines may both reasonably be called "gmail". The name is for
        people; the id is what tells them apart, and nothing a worker says
        about itself decides it."""
        ws = await self.workspace()
        first, second = await self.enrol(ws, "gmail"), await self.enrol(ws, "gmail")
        self.assertNotEqual(first, second)
        _, workers = await self.call("GET", f"/{ws}/api/workers", token="hunter2")
        self.assertEqual(sorted(w["name"] for w in workers), ["gmail", "gmail"])
        self.assertEqual(len({w["worker_id"] for w in workers}), 2)

    async def test_a_name_is_required_and_tidied(self) -> None:
        ws = await self.workspace()
        for bad in ("", "   ", "a" * 65):
            status, _ = await self.call("POST", f"/{ws}/enrol", {"name": bad})
            self.assertEqual(status, 400, f"{bad!r} was accepted")
        _, body = await self.call("POST", f"/{ws}/enrol", {"name": "  Office   PC  "})
        self.assertEqual(body["name"], "Office PC")

    async def test_a_name_can_be_corrected_without_touching_the_id(self) -> None:
        ws = await self.workspace()
        worker_id = await self.enrol(ws, "Ofice PC")
        status, body = await self.call("POST", f"/{ws}/api/workers/{worker_id}/name",
                                       {"name": "Office PC"}, token="hunter2")
        self.assertEqual((status, body["name"]), (200, "Office PC"))
        _, workers = await self.call("GET", f"/{ws}/api/workers", token="hunter2")
        self.assertEqual((workers[0]["name"], workers[0]["worker_id"]), ("Office PC", worker_id))

    async def test_a_new_id_keeps_the_worker_and_retires_the_old_one(self) -> None:
        """For an id that got out. It is the credential, so replacing it must
        not cost the worker its channels or its place in them."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        old = await self.enrol(ws, "Office PC")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{old}", {}, token="hunter2")

        status, body = await self.call("POST", f"/{ws}/api/workers/{old}/id", token="hunter2")
        self.assertEqual(status, 200)
        fresh = body["worker_id"]
        self.assertNotEqual(fresh, old)
        self.assertEqual(body["name"], "Office PC")

        # The same worker, in the same channel, under a new id.
        _, workers = await self.call("GET", f"/{ws}/api/workers", token="hunter2")
        self.assertEqual([(w["worker_id"], w["channels"]) for w in workers], [(fresh, ["jobs"])])
        status, _ = await self.call("POST", f"/{ws}/publish",
                                    {"channel": "jobs", "body": 1}, token=fresh)
        self.assertEqual(status, 201)
        status, said = await self.call("POST", f"/{ws}/publish",
                                       {"channel": "jobs", "body": 1}, token=old)
        self.assertEqual((status, said["status"]), (401, "unregistered"))

    async def test_a_waiting_worker_hears_the_moment_it_is_approved(self) -> None:
        """The server cannot call a worker - a worker has no address, which is
        why it dials out - so it learns it was approved by asking. Holding the
        question open is what makes the answer arrive when the person clicks,
        rather than whenever the worker next had a reason to speak."""
        ws = await self.workspace()
        _, asked = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        _, rows = await self.call("GET", f"/{ws}/api/pending", token="hunter2")

        async def approve_soon() -> None:
            await asyncio.sleep(1.0)
            await self.call("POST", f"/{ws}/api/pending/{rows[0]['ref']}", token="hunter2")

        started = time.monotonic()
        clicker = asyncio.create_task(approve_soon())
        status, got = await self.call("GET", f"/{ws}/enrol/{asked['ticket']}?wait=20")
        took = time.monotonic() - started
        await clicker
        self.assertEqual((status, got["status"]), (200, "registered"), got)
        self.assertTrue(got["worker_id"])
        self.assertLess(took, 2.5, f"heard {took - 1:.1f}s after being approved")

    async def test_a_held_question_gives_up_rather_than_hanging(self) -> None:
        ws = await self.workspace()
        _, asked = await self.call("POST", f"/{ws}/enrol", {"name": "Office PC"})
        started = time.monotonic()
        status, body = await self.call("GET", f"/{ws}/enrol/{asked['ticket']}?wait=1")
        self.assertEqual((status, body["status"]), (202, "pending"))
        self.assertLess(time.monotonic() - started, 4)

    async def test_a_request_is_confined_to_its_workspace(self) -> None:
        acme = await self.workspace("Acme", "acme-pass")
        upwork = await self.workspace("Upwork", "upwork-pass")
        worker_id = await self.enrol(acme, "scout", "acme-pass")

        _, pending = await self.call("GET", f"/{upwork}/api/pending", token="upwork-pass")
        self.assertEqual(pending, [])
        # Registered in Acme, nothing at all in Upwork.
        status, body = await self.call("GET", f"/{upwork}/messages", token=worker_id)
        self.assertEqual((status, body["status"]), (401, "unregistered"))

    async def test_one_job_is_posted_once_however_it_arrives(self) -> None:
        """Two workers watch the same boards, and one worker reads the same job
        out of two emails. The id a publisher chooses only keeps a repeat out
        when the publisher chooses one, so the job's own link decides and the
        channel keeps the first telling of it."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("zachary", "general")}
        for who in ("zachary", "general"):
            await self.call("PUT", f"/{ws}/api/channels/jobs/members/{ids[who]}", {},
                            token="hunter2")

        url = "https://www.upwork.com/jobs/~02210583609411881381"
        _, first = await self.call("POST", f"/{ws}/publish",
                                   {"channel": "jobs", "id": "a",
                                    "body": {"title": "Community Manager", "upworkUrl": url}},
                                   token=ids["zachary"])
        self.assertFalse(first.get("duplicate"))

        # The same job, another publisher, another id, and written differently.
        _, again = await self.call(
            "POST", f"/{ws}/publish",
            {"channel": "jobs", "id": "b",
             "body": f"Decision: apply\nJob title: Community Manager\nJob link: {url}"},
            token=ids["general"])
        self.assertTrue(again.get("duplicate"))
        self.assertEqual(again["seq"], first["seq"])

        _, stored = await self.call("GET", f"/{ws}/api/channels/jobs/messages", token="hunter2")
        self.assertEqual(len(stored), 1)

    async def test_a_worker_may_be_allowed_to_repeat_a_job(self) -> None:
        """One job per channel is right for two workers watching the same board.
        It is wrong for a worker whose contribution is what it says *about* a
        job: its second posting is the judgement, not the job again, and
        refusing it drops the only part of that worker worth having."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("finder", "judge")}
        for who in ("finder", "judge"):
            await self.call("PUT", f"/{ws}/api/channels/jobs/members/{ids[who]}", {},
                            token="hunter2")
        url = "https://www.upwork.com/jobs/~0221"

        _, first = await self.call("POST", f"/{ws}/publish",
                                   {"channel": "jobs", "body": {"title": "A job", "url": url}},
                                   token=ids["finder"])
        # Refused while it is held to the usual rule.
        _, blocked = await self.call(
            "POST", f"/{ws}/publish",
            {"channel": "jobs", "body": {"title": "A job", "url": url, "decision": "apply"}},
            token=ids["judge"])
        self.assertTrue(blocked["duplicate"])

        status, said = await self.call("POST", f"/{ws}/api/workers/{ids['judge']}/repeats",
                                       {"allowed": True}, token="hunter2")
        self.assertEqual((status, said["may_repeat"]), (200, True))

        _, allowed = await self.call(
            "POST", f"/{ws}/publish",
            {"channel": "jobs", "body": {"title": "A job", "url": url, "decision": "apply"}},
            token=ids["judge"])
        self.assertFalse(allowed["duplicate"])
        self.assertNotEqual(allowed["seq"], first["seq"])

        # Only that worker: the other is still held to it.
        _, still = await self.call("POST", f"/{ws}/publish",
                                   {"channel": "jobs", "body": {"title": "A job", "url": url}},
                                   token=ids["finder"])
        self.assertTrue(still["duplicate"])

    async def test_a_channel_can_decide_for_itself(self) -> None:
        """The same worker may be worth repeating in one channel and not in
        another. The channel's answer wins where it has given one."""
        ws = await self.workspace()
        for channel in ("jobs", "review"):
            await self.call("POST", f"/{ws}/api/channels", {"name": channel}, token="hunter2")
        who = await self.enrol(ws, "judge")
        for channel in ("jobs", "review"):
            await self.call("PUT", f"/{ws}/api/channels/{channel}/members/{who}", {},
                            token="hunter2")

        status, said = await self.call(
            "POST", f"/{ws}/api/channels/jobs/members/{who}/repeats", {"allowed": True},
            token="hunter2")
        self.assertEqual((status, said["may_repeat"]), (200, True))

        url = "https://www.upwork.com/jobs/~0231"
        job = {"title": "A job", "url": url}
        for channel in ("jobs", "review"):
            await self.call("POST", f"/{ws}/publish", {"channel": channel, "body": job},
                            token=who)
        _, in_jobs = await self.call("POST", f"/{ws}/publish", {"channel": "jobs", "body": job},
                                     token=who)
        _, in_review = await self.call("POST", f"/{ws}/publish",
                                       {"channel": "review", "body": job}, token=who)
        self.assertFalse(in_jobs["duplicate"], "the channel said it was allowed here")
        self.assertTrue(in_review["duplicate"], "the channel said nothing, so the worker decides")

    async def test_a_channel_can_refuse_what_the_worker_allows(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        who = await self.enrol(ws, "judge")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{who}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/workers/{who}/repeats", {"allowed": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/members/{who}/repeats",
                        {"allowed": False}, token="hunter2")

        job = {"title": "A job", "url": "https://www.upwork.com/jobs/~0232"}
        await self.call("POST", f"/{ws}/publish", {"channel": "jobs", "body": job}, token=who)
        _, again = await self.call("POST", f"/{ws}/publish", {"channel": "jobs", "body": job},
                                   token=who)
        self.assertTrue(again["duplicate"])

    async def test_a_channel_can_put_the_question_back(self) -> None:
        """Not decided here is not decided no: a channel that has never been
        asked follows a decision made later on the worker."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        who = await self.enrol(ws, "judge")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{who}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/members/{who}/repeats",
                        {"allowed": False}, token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/members/{who}/repeats",
                        {"allowed": None}, token="hunter2")
        await self.call("POST", f"/{ws}/api/workers/{who}/repeats", {"allowed": True},
                        token="hunter2")

        job = {"title": "A job", "url": "https://www.upwork.com/jobs/~0233"}
        await self.call("POST", f"/{ws}/publish", {"channel": "jobs", "body": job}, token=who)
        _, again = await self.call("POST", f"/{ws}/publish", {"channel": "jobs", "body": job},
                                   token=who)
        self.assertFalse(again["duplicate"])
        _, channels = await self.call("GET", f"/{ws}/api/channels", token="hunter2")
        member = [m for m in channels[0]["members"] if m["worker_id"] == who][0]
        self.assertIsNone(member["may_repeat"], "the console should show it as not decided here")

    async def test_allowing_repeats_can_be_undone(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        who = await self.enrol(ws, "judge")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{who}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/workers/{who}/repeats", {"allowed": True},
                        token="hunter2")
        url = "https://www.upwork.com/jobs/~0222"
        for _ in range(2):
            await self.call("POST", f"/{ws}/publish",
                            {"channel": "jobs", "body": {"title": "A job", "url": url}},
                            token=who)
        await self.call("POST", f"/{ws}/api/workers/{who}/repeats", {"allowed": False},
                        token="hunter2")
        _, blocked = await self.call("POST", f"/{ws}/publish",
                                     {"channel": "jobs", "body": {"title": "A job", "url": url}},
                                     token=who)
        self.assertTrue(blocked["duplicate"])
        _, workers = await self.call("GET", f"/{ws}/api/workers", token="hunter2")
        self.assertFalse(workers[0]["may_repeat"])

    async def test_a_resend_of_the_same_message_is_still_one_message(self) -> None:
        """Allowing repeats is about a job arriving again, not about a publisher
        that lost its connection and sent the same thing twice."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        who = await self.enrol(ws, "judge")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{who}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/workers/{who}/repeats", {"allowed": True},
                        token="hunter2")
        message = {"channel": "jobs", "id": "job:~0223",
                   "body": {"title": "A job", "url": "https://www.upwork.com/jobs/~0223"}}
        _, first = await self.call("POST", f"/{ws}/publish", message, token=who)
        _, retry = await self.call("POST", f"/{ws}/publish", message, token=who)
        self.assertEqual((retry["seq"], retry["duplicate"]), (first["seq"], True))

    async def test_a_different_job_is_not_mistaken_for_it(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        for job in ("~0221058360941188138", "~0221058360941188139"):
            await self.call("POST", f"/{ws}/api/channels/jobs/messages",
                            {"body": {"title": "A job",
                                      "upworkUrl": f"https://www.upwork.com/jobs/{job}"}},
                            token="hunter2")
        _, stored = await self.call("GET", f"/{ws}/api/channels/jobs/messages", token="hunter2")
        self.assertEqual(len(stored), 2)

    async def test_a_reply_about_a_job_is_not_the_job(self) -> None:
        """A worker answering about a job carries its id, not its link, and the
        answer belongs in the channel beside the thing it answers."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "github"}, token="hunter2")
        for body in ({"title": "Build it", "jobId": "~0221", "source": "https://github.com/a/b"},
                     {"jobId": "~0221", "status": "done",
                      "published": "https://example.com/live"}):
            await self.call("POST", f"/{ws}/api/channels/github/messages", {"body": body},
                            token="hunter2")
        _, stored = await self.call("GET", f"/{ws}/api/channels/github/messages", token="hunter2")
        self.assertEqual(len(stored), 2)

    async def test_the_same_job_may_be_in_two_channels(self) -> None:
        """Posting a job on and sending it somewhere else are different acts;
        a channel keeps one copy of a job, not the workspace."""
        ws = await self.workspace()
        url = "https://www.upwork.com/jobs/~0221"
        for channel in ("jobs", "review"):
            await self.call("POST", f"/{ws}/api/channels", {"name": channel}, token="hunter2")
            _, said = await self.call("POST", f"/{ws}/api/channels/{channel}/messages",
                                      {"body": {"title": "A job", "upworkUrl": url}},
                                      token="hunter2")
            self.assertFalse(said.get("duplicate"), channel)

    # --- being told about itself -------------------------------------------
    async def test_a_worker_is_told_it_was_added_and_removed(self) -> None:
        """A worker cannot see either event. Being added to a channel is the
        moment it may start publishing there; being taken out is the moment its
        work stops reaching anyone. Without being told, both look exactly like
        a quiet day."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        worker_id = await self.enrol(ws, "scout")

        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{worker_id}", {}, token="hunter2")
        _, got = await self.call("GET", f"/{ws}/messages", token=worker_id)
        self.assertEqual([(n["kind"], n["channel"]) for n in got["notices"]], [("joined", "jobs")])
        self.assertEqual(got["notices"][0]["message"], "added to #jobs")

        await self.call("DELETE", f"/{ws}/api/channels/jobs/members/{worker_id}", token="hunter2")
        _, after = await self.call("GET", f"/{ws}/messages", token=worker_id)
        self.assertEqual([n["message"] for n in after["notices"]], ["removed from #jobs"])

    async def test_a_notice_is_handed_over_once(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        worker_id = await self.enrol(ws, "scout")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{worker_id}", {}, token="hunter2")
        await self.call("GET", f"/{ws}/messages", token=worker_id)
        _, again = await self.call("GET", f"/{ws}/messages?wait=1", token=worker_id)
        self.assertEqual(again["notices"], [])

    async def test_a_notice_ends_a_wait(self) -> None:
        """So a worker holding a poll open acts on it now rather than whenever
        its wait happens to run out."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        worker_id = await self.enrol(ws, "scout")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{worker_id}", {}, token="hunter2")
        await self.call("GET", f"/{ws}/messages", token=worker_id)

        async def remove_soon() -> None:
            await asyncio.sleep(0.5)
            await self.call("DELETE", f"/{ws}/api/channels/jobs/members/{worker_id}",
                            token="hunter2")

        started = time.monotonic()
        remover = asyncio.create_task(remove_soon())
        _, got = await self.call("GET", f"/{ws}/messages?wait=20", token=worker_id)
        took = time.monotonic() - started
        await remover
        self.assertEqual([n["message"] for n in got["notices"]], ["removed from #jobs"])
        self.assertLess(took, 8, f"heard {took - 0.5:.1f}s after being removed")

    async def test_being_told_outlives_what_it_is_about(self) -> None:
        """The hard half. A worker taken out of a channel can no longer be told
        anything through it, and a worker that was away while it happened must
        still find out."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        worker_id = await self.enrol(ws, "scout")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{worker_id}", {}, token="hunter2")
        await self.call("DELETE", f"/{ws}/api/channels/jobs/members/{worker_id}", token="hunter2")
        await self.call("DELETE", f"/{ws}/api/channels/jobs", token="hunter2")

        _, got = await self.call("GET", f"/{ws}/messages", token=worker_id)
        self.assertEqual([n["message"] for n in got["notices"]],
                         ["added to #jobs", "removed from #jobs"])

    async def test_adding_a_worker_already_there_says_nothing(self) -> None:
        """Clicking twice is clicking twice, not two events."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        worker_id = await self.enrol(ws, "scout")
        for _ in range(3):
            await self.call("PUT", f"/{ws}/api/channels/jobs/members/{worker_id}", {},
                            token="hunter2")
        _, got = await self.call("GET", f"/{ws}/messages", token=worker_id)
        self.assertEqual(len(got["notices"]), 1)

    async def test_a_worker_is_handed_the_reading_as_well_as_the_body(self) -> None:
        """A posting arrives as a block of labelled text. Every worker that
        wants its parts would otherwise write that parser itself, and each
        would get a slightly different answer from the same message."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        who = await self.enrol(ws, "reader")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{who}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/reads-jobs", {"reads": True},
                        token="hunter2")

        raw = ("Decision: apply\nJob title: Community Manager\n"
               "Job link: https://www.upwork.com/jobs/~0221\nClient name: Comunicazione\n"
               "Job description:\nPopsPhone is a launcher.\n"
               "Project info:\nFixed price: $1,200\n"
               "Client info:\nLocation: Italy\n"
               "Work history:\n18 jobs posted\n"
               "Screening questions:\n1. Why you?\n2. When can you start?")
        await self.call("POST", f"/{ws}/api/channels/jobs/messages", {"body": raw},
                        token="hunter2")

        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=who)
        message = got["messages"][0]
        # What was published is what is delivered, untouched.
        self.assertEqual(message["body"], raw)
        read = message["fields"]
        self.assertEqual(read["title"], "Community Manager")
        self.assertEqual(read["decision"], "apply")
        self.assertEqual(read["clientName"], "Comunicazione")
        self.assertEqual(read["projectInfo"], "Fixed price: $1,200")
        self.assertEqual(read["clientInfo"], "Location: Italy")
        self.assertEqual(read["workHistory"], "18 jobs posted")
        self.assertEqual(read["screeningQuestions"], ["Why you?", "When can you start?"])
        self.assertEqual(read["jobId"], "~0221")

    async def test_a_publisher_that_sends_fields_is_read_the_same_way(self) -> None:
        """One shape for every worker, so a consumer written against one
        publisher goes on working when the next spells things differently."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        who = await self.enrol(ws, "reader")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{who}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/reads-jobs", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/messages",
                        {"body": {"job_title": "Community Manager",
                                  "job_url": "https://www.upwork.com/jobs/~0221",
                                  "client_name": "Comunicazione",
                                  "questions": ["Why you?"]}}, token="hunter2")
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=who)
        read = got["messages"][0]["fields"]
        self.assertEqual(read["title"], "Community Manager")
        self.assertEqual(read["clientName"], "Comunicazione")
        self.assertEqual(read["screeningQuestions"], ["Why you?"])

    async def test_the_skills_a_job_calls_for_are_handed_over_as_a_list(self) -> None:
        """A proposal writer matches a job by its skills, so it is handed them
        as a list of their own - not as one more screening question, which is
        where the line after the questions used to end up."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        who = await self.enrol(ws, "writer")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{who}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/reads-jobs", {"reads": True},
                        token="hunter2")
        raw = ("Decision: bid\nJob title: Brand Designer\n"
               "Job link: https://www.upwork.com/jobs/~0222\n\n"
               "Job description:\nWe want a rebrand.\nRequired Skills:\n- Illustrator\n"
               "Skills: you tell us\nThanks.\n\n"
               "Screening Questions:\n  1. Why you?\n\n"
               "Skills: Brand Identity Design, Logo Design, Logo Design\n\n"
               "Project info:\n  Project period: 1 to 3 months")
        await self.call("POST", f"/{ws}/api/channels/jobs/messages", {"body": raw},
                        token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/messages",
                        {"body": {"title": "DevOps", "skills": ["DevOps", "SQLite"]}},
                        token="hunter2")
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=who)
        read = got["messages"][0]["fields"]
        self.assertEqual(read["skills"], ["Brand Identity Design", "Logo Design"])
        self.assertEqual(read["screeningQuestions"], ["Why you?"])
        # The client's own "Skills:" lines are still the description.
        self.assertIn("Required Skills:\n- Illustrator\nSkills: you tell us\nThanks.",
                      read["description"])
        self.assertEqual(read["projectInfo"], "Project period: 1 to 3 months")
        self.assertEqual(got["messages"][1]["fields"]["skills"], ["DevOps", "SQLite"])

    async def test_a_channel_is_not_read_as_jobs_unless_it_says_so(self) -> None:
        """A channel carrying replies, or leads, or anything else is not a
        channel of job postings, and reading one into job-shaped parts would be
        this server deciding what someone else's channel is for."""
        ws = await self.workspace()
        for channel in ("jobs", "github"):
            await self.call("POST", f"/{ws}/api/channels", {"name": channel}, token="hunter2")
        who = await self.enrol(ws, "reader")
        for channel in ("jobs", "github"):
            await self.call("PUT", f"/{ws}/api/channels/{channel}/members/{who}", {},
                            token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/reads-jobs", {"reads": True},
                        token="hunter2")

        raw = "Job title: Community Manager\nJob link: https://www.upwork.com/jobs/~0221"
        for channel in ("jobs", "github"):
            await self.call("POST", f"/{ws}/api/channels/{channel}/messages", {"body": raw},
                            token="hunter2")

        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=who)
        read = {m["channel"]: m for m in got["messages"]}
        self.assertIn("fields", read["jobs"])
        self.assertNotIn("fields", read["github"], "a channel that did not ask was read anyway")
        # Both still carry exactly what was published.
        self.assertEqual(read["github"]["body"], raw)
        self.assertEqual(read["jobs"]["body"], raw)

    async def test_it_can_be_turned_off_again(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        who = await self.enrol(ws, "reader")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{who}", {}, token="hunter2")
        for reads in (True, False):
            status, said = await self.call("POST", f"/{ws}/api/channels/jobs/reads-jobs",
                                           {"reads": reads}, token="hunter2")
            self.assertEqual((status, said["reads_jobs"]), (200, reads))
        await self.call("POST", f"/{ws}/api/channels/jobs/messages",
                        {"body": "Job title: A job\nJob link: https://www.upwork.com/jobs/~0222"},
                        token="hunter2")
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=who)
        self.assertNotIn("fields", got["messages"][0])
        _, channels = await self.call("GET", f"/{ws}/api/channels", token="hunter2")
        self.assertFalse(channels[0]["reads_jobs"])

    async def test_nothing_to_read_means_no_reading_at_all(self) -> None:
        """Half a reading is worse than none: it invites a worker to believe a
        field was absent when it was only unread."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        who = await self.enrol(ws, "reader")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{who}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/reads-jobs", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/messages", {"body": "just some words"},
                        token="hunter2")
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=who)
        self.assertNotIn("fields", got["messages"][0])
        self.assertEqual(got["messages"][0]["body"], "just some words")

    # --- who hears whom -----------------------------------------------------
    async def line_of_work(self, ws: str) -> dict[str, str]:
        """Three workers in one channel, as a line of work rather than a room."""
        await self.call("POST", f"/{ws}/api/channels", {"name": "github"}, token="hunter2")
        ids = {who: await self.enrol(ws, who)
               for who in ("writer", "repo-finder", "github-finder")}
        for who in ids:
            await self.call("PUT", f"/{ws}/api/channels/github/members/{ids[who]}", {},
                            token="hunter2")
            await self.call("GET", f"/{ws}/messages", token=ids[who])   # take the join notice
        return ids

    async def heard_by(self, ws: str, ids: dict[str, str]) -> dict[str, list[Any]]:
        got = {}
        for who, worker in ids.items():
            _, said = await self.call("GET", f"/{ws}/messages?wait=1", token=worker)
            # A message the server answered for arrives as the answer, with
            # the parts it was made from left behind, so there may be no body.
            got[who] = [m["body"] for m in said["messages"] if "body" in m]
        return got

    # --- a queue: each message to one taker -------------------------------
    async def queue(self, ws: str, takers: int = 2) -> dict[str, str]:
        """A harvester and some handlers in one channel, each handler with a
        turn in the order it is named, and the channel handing each lead to one
        of them."""
        await self.call("POST", f"/{ws}/api/channels", {"name": "leads"}, token="hunter2")
        ids = {"harvester": await self.enrol(ws, "harvester")}
        for n in range(1, takers + 1):
            ids[f"h{n}"] = await self.enrol(ws, f"handler-{n}")
        for who, worker in ids.items():
            await self.call("PUT", f"/{ws}/api/channels/leads/members/{worker}", {}, token="hunter2")
            await self.call("GET", f"/{ws}/messages", token=worker)      # take the join notice
            if who != "harvester":
                status, _ = await self.call(
                    "PUT", f"/{ws}/api/channels/leads/members/{worker}/priority",
                    {"priority": int(who[1:])}, token="hunter2")
                self.assertEqual(status, 200)
        status, _ = await self.call("POST", f"/{ws}/api/channels/leads/queue", {"on": True},
                                    token="hunter2")
        self.assertEqual(status, 200)
        return ids

    async def lead(self, ws: str, ids: dict[str, str], n: int) -> int:
        _, said = await self.call("POST", f"/{ws}/publish",
                                  {"channel": "leads", "body": {"url": f"https://li/{n}"}},
                                  token=ids["harvester"])
        return int(said["seq"])

    async def taken(self, ws: str, worker: str, wait: float = 0) -> list[str]:
        _, said = await self.call("GET", f"/{ws}/messages?wait={wait}", token=worker)
        return [m["body"]["url"] for m in said["messages"]]

    async def test_a_queued_message_goes_to_one_taker(self) -> None:
        ws = await self.workspace()
        ids = await self.queue(ws)
        for n in range(3):
            await self.lead(ws, ids, n)
        # Nobody is idle and waiting, so whoever asks first takes it.
        self.assertEqual(await self.taken(ws, ids["h2"]), ["https://li/0", "https://li/1",
                                                          "https://li/2"])
        self.assertEqual(await self.taken(ws, ids["h1"]), [], "a lead was handed out twice")

    async def test_a_taker_is_handed_ten_at_most_and_the_next_takes_the_rest(self) -> None:
        ws = await self.workspace()
        ids = await self.queue(ws, takers=3)
        for n in range(25):
            await self.lead(ws, ids, n)
        first = await self.taken(ws, ids["h1"])
        second = await self.taken(ws, ids["h2"])
        third = await self.taken(ws, ids["h3"])
        self.assertEqual((len(first), len(second), len(third)), (10, 10, 5))
        self.assertEqual(len(set(first + second + third)), 25)
        # Asking again before acknowledging is the same ten, not ten more.
        self.assertEqual(await self.taken(ws, ids["h1"]), first)

    async def test_the_first_idle_taker_in_line_takes_a_new_lead(self) -> None:
        """Both waiting: the lead is the first one's, and the second keeps
        waiting. Then the first is busy, and the next lead is the second's."""
        ws = await self.workspace()
        ids = await self.queue(ws)

        async def soon(n: int) -> None:
            await asyncio.sleep(0.7)
            await self.lead(ws, ids, n)

        h1, h2, _ = await asyncio.gather(self.taken(ws, ids["h1"], wait=3),
                                         self.taken(ws, ids["h2"], wait=3), soon(0))
        self.assertEqual((h1, h2), (["https://li/0"], []))

        # h1 holds it and has not come back: it is busy, so h2 is next.
        h2, _ = await asyncio.gather(self.taken(ws, ids["h2"], wait=3), soon(1))
        self.assertEqual(h2, ["https://li/1"])

    async def test_a_taker_behind_one_that_is_away_is_not_kept_waiting(self) -> None:
        ws = await self.workspace()
        ids = await self.queue(ws)

        async def soon() -> None:
            await asyncio.sleep(0.5)
            await self.lead(ws, ids, 0)

        started = time.monotonic()
        h2, _ = await asyncio.gather(self.taken(ws, ids["h2"], wait=5), soon())
        self.assertEqual(h2, ["https://li/0"])
        self.assertLess(time.monotonic() - started, 3)

    async def test_an_acknowledged_lead_is_done_and_an_unacknowledged_one_comes_back(self) -> None:
        from relay import pgstore
        ws = await self.workspace()
        ids = await self.queue(ws)
        a = await self.lead(ws, ids, 0)
        await self.lead(ws, ids, 1)
        self.assertEqual(len(await self.taken(ws, ids["h1"])), 2)
        status, _ = await self.call("POST", f"/{ws}/ack", {"channel": "leads", "seq": a},
                                    token=ids["h1"])
        self.assertEqual(status, 200)

        was, pgstore.QUEUE_LEASE = pgstore.QUEUE_LEASE, 0.3
        try:
            await asyncio.sleep(0.5)
            # The one it never acknowledged went back, and is h2's to take.
            self.assertEqual(await self.taken(ws, ids["h2"]), ["https://li/1"])
        finally:
            pgstore.QUEUE_LEASE = was
        self.assertEqual(await self.taken(ws, ids["h1"]), [])

    async def test_a_queue_starts_at_the_head(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "leads"}, token="hunter2")
        harvester = await self.enrol(ws, "harvester")
        handler = await self.enrol(ws, "handler")
        for worker in (harvester, handler):
            await self.call("PUT", f"/{ws}/api/channels/leads/members/{worker}", {}, token="hunter2")
            await self.call("GET", f"/{ws}/messages", token=worker)
        await self.call("POST", f"/{ws}/publish", {"channel": "leads", "body": {"url": "https://li/old"}},
                        token=harvester)
        await self.call("PUT", f"/{ws}/api/channels/leads/members/{handler}/priority",
                        {"priority": 1}, token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/leads/queue", {"on": True}, token="hunter2")
        await self.call("POST", f"/{ws}/publish", {"channel": "leads", "body": {"url": "https://li/new"}},
                        token=harvester)
        self.assertEqual(await self.taken(ws, handler), ["https://li/new"])

    async def test_a_takers_mark_reaches_the_harvester_and_no_other_taker(self) -> None:
        """A handler's word about a lead looks like a lead. Handed to another
        handler, it would be worked as one."""
        ws = await self.workspace()
        ids = await self.queue(ws)
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "leads",
                         "body": {"url": "https://li/0", "status": "fetched", "reply_to": 1}},
                        token=ids["h1"])
        self.assertEqual(await self.taken(ws, ids["h2"]), [])
        self.assertEqual(await self.taken(ws, ids["harvester"]), ["https://li/0"])

    async def test_switching_the_queue_off_starts_takers_from_now(self) -> None:
        ws = await self.workspace()
        ids = await self.queue(ws)
        await self.lead(ws, ids, 0)
        self.assertEqual(len(await self.taken(ws, ids["h1"])), 1)
        await self.call("POST", f"/{ws}/api/channels/leads/queue", {"on": False}, token="hunter2")
        self.assertEqual(await self.taken(ws, ids["h2"]), [], "what the queue shared out came again")
        await self.lead(ws, ids, 1)
        self.assertEqual(await self.taken(ws, ids["h1"]), ["https://li/1"])
        self.assertEqual(await self.taken(ws, ids["h2"]), ["https://li/1"])

    async def test_the_console_shows_turns_and_the_queue(self) -> None:
        ws = await self.workspace()
        ids = await self.queue(ws)
        for n in range(3):
            await self.lead(ws, ids, n)
        await self.taken(ws, ids["h1"])
        await self.lead(ws, ids, 3)
        _, channels = await self.call("GET", f"/{ws}/api/channels", token="hunter2")
        leads = next(c for c in channels if c["name"] == "leads")
        self.assertTrue(leads["queue"])
        turns = {m["worker_id"]: m["priority"] for m in leads["members"]}
        self.assertEqual((turns[ids["h1"]], turns[ids["h2"]], turns[ids["harvester"]]), (1, 2, None))
        _, rows = await self.call("GET", f"/{ws}/api/channels/leads/delivery", token="hunter2")
        by = {r["worker_id"]: r for r in rows}
        self.assertEqual((by[ids["h1"]]["holding"], by[ids["h1"]]["waiting"]), (3, 1))
        self.assertEqual((by[ids["h2"]]["holding"], by[ids["h2"]]["waiting"]), (0, 1))

    async def test_a_handler_takes_the_next_turn_by_being_named(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "leads"}, token="hunter2")
        handlers = [await self.enrol(ws, f"handler-{n}") for n in range(2)]
        for worker in handlers:
            await self.call("PUT", f"/{ws}/api/channels/leads/members/{worker}", {}, token="hunter2")
        for worker in handlers:
            status, _ = await self.call("POST", f"/{ws}/api/workers/{worker}/kind",
                                        {"kind": "linkedin-handler"}, token="hunter2")
            self.assertEqual(status, 200)
        _, channels = await self.call("GET", f"/{ws}/api/channels", token="hunter2")
        turns = {m["worker_id"]: m["priority"] for m in channels[0]["members"]}
        self.assertEqual([turns[w] for w in handlers], [1, 2])
        # Named again, a handler keeps the turn it has.
        await self.call("POST", f"/{ws}/api/workers/{handlers[1]}/kind",
                        {"kind": "linkedin-handler"}, token="hunter2")
        _, channels = await self.call("GET", f"/{ws}/api/channels", token="hunter2")
        self.assertEqual({m["priority"] for m in channels[0]["members"]}, {1, 2})

    async def mark(self, ws: str, seq: int, channel: str = "leads") -> int:
        """Marked fetched by hand, as the console does it."""
        status, said = await self.call(
            "POST", f"/{ws}/api/channels/{channel}/messages",
            {"body": {"status": "fetched manually", "reply_to": seq, "by": "console"},
             "id": f"fetched-manually-{channel}-{seq}"}, token="hunter2")
        self.assertEqual(status, 201)
        return int(said["seq"])

    async def test_a_handler_skips_a_lead_already_fetched_by_anyone(self) -> None:
        """No queue: every handler reads the channel from its cursor. A lead
        marked by hand, or by another handler, is not handed to it, and nor is
        the mark - which still reaches everyone who is not a handler."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "leads"}, token="hunter2")
        ids = {"harvester": await self.enrol(ws, "harvester"),
               "h1": await self.enrol(ws, "handler-1"), "h2": await self.enrol(ws, "handler-2"),
               "reader": await self.enrol(ws, "reader")}
        for who, worker in ids.items():
            await self.call("PUT", f"/{ws}/api/channels/leads/members/{worker}", {}, token="hunter2")
            await self.call("GET", f"/{ws}/messages", token=worker)
            if who.startswith("h") and who != "harvester":
                await self.call("POST", f"/{ws}/api/workers/{worker}/kind",
                                {"kind": "linkedin-handler"}, token="hunter2")
        seqs = [await self.lead(ws, ids, n) for n in range(4)]
        await self.mark(ws, seqs[1])
        # Another handler's own mark counts as much as one made by hand.
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "leads", "body": {"status": "fetched", "reply_to": seqs[2]}},
                        token=ids["h2"])
        self.assertEqual(await self.taken(ws, ids["h1"]), ["https://li/0", "https://li/3"])
        _, said = await self.call("GET", f"/{ws}/messages", token=ids["reader"])
        self.assertEqual(len(said["messages"]), 6, "someone who is not a handler lost a message")

        # Asked for by hand, a fetched lead is still handed over.
        status, _ = await self.call(
            "POST", f"/{ws}/api/channels/leads/send/{ids['h1']}?seq={seqs[1]}", token="hunter2")
        self.assertIn(status, (200, 201))
        self.assertIn("https://li/1", await self.taken(ws, ids["h1"]))

    async def test_a_proposal_goes_to_the_handler_of_its_person(self) -> None:
        """An Upwork handler works one person's account. It is handed only the
        proposals naming that person, and none at all while it has no person;
        everyone else in the channel still hears every proposal."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "bids"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("writer", "zachary", "connor", "nobody", "reader")}
        for who, worker in ids.items():
            await self.call("PUT", f"/{ws}/api/channels/bids/members/{worker}", {}, token="hunter2")
            await self.call("GET", f"/{ws}/messages", token=worker)
            if who in ("zachary", "connor", "nobody"):
                await self.call("POST", f"/{ws}/api/workers/{worker}/kind",
                                {"kind": "upwork-handler"}, token="hunter2")
        for who, person in (("zachary", "Zachary"), ("connor", " connor ")):
            status, said = await self.call(
                "PUT", f"/{ws}/api/channels/bids/members/{ids[who]}/person",
                {"person": person}, token="hunter2")
            self.assertEqual((status, said["person"]), (200, person.strip()))
        for n, person in enumerate(("Zachary", "Connor", "Zachary", None)):
            body = {"job": f"j{n}", "title": f"Job {n}", "proposal": "Hi"}
            if person:
                body["person"] = person
            await self.call("POST", f"/{ws}/publish", {"channel": "bids", "body": body},
                            token=ids["writer"])

        async def jobs(who: str) -> list[str]:
            _, said = await self.call("GET", f"/{ws}/messages", token=ids[who])
            return [m["body"]["job"] for m in said["messages"]]

        _, rows = await self.call("GET", f"/{ws}/api/channels/bids/delivery", token="hunter2")
        waiting = {r["worker_id"]: r["waiting"] for r in rows}
        self.assertEqual([waiting[ids[w]] for w in ("zachary", "connor", "nobody", "reader")],
                         [2, 1, 0, 4])
        self.assertEqual(await jobs("zachary"), ["j0", "j2"])
        self.assertEqual(await jobs("connor"), ["j1"])
        self.assertEqual(await jobs("nobody"), [])
        self.assertEqual(await jobs("reader"), ["j0", "j1", "j2", "j3"])
        _, channels = await self.call("GET", f"/{ws}/api/channels", token="hunter2")
        people = {m["worker_id"]: m["person"] for m in channels[0]["members"]}
        self.assertEqual((people[ids["zachary"]], people[ids["nobody"]]), ("Zachary", None))
        _, kinds = await self.call("GET", "/api/kinds")
        self.assertEqual(next(k for k in kinds if k["kind"] == "upwork-handler")["people"],
                         ["Zachary", "Connor", "Michael"])

    async def test_a_proposal_handed_to_an_upwork_handler_is_marked_fetched(self) -> None:
        """Taken is fetched: the server answers the proposal with a mark from
        the handler, and no other handler is handed it after that. The mark is
        for the console - no worker is handed it, and none counts it."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "bids"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("writer", "first", "second")}
        for who, worker in ids.items():
            await self.call("PUT", f"/{ws}/api/channels/bids/members/{worker}", {}, token="hunter2")
            await self.call("GET", f"/{ws}/messages", token=worker)
            if who != "writer":
                await self.call("POST", f"/{ws}/api/workers/{worker}/kind",
                                {"kind": "upwork-handler"}, token="hunter2")
                await self.call("PUT", f"/{ws}/api/channels/bids/members/{worker}/person",
                                {"person": "Zachary"}, token="hunter2")
        _, said = await self.call("POST", f"/{ws}/publish", {"channel": "bids", "body": {
            "job": "j1", "url": "https://www.upwork.com/jobs/~01", "person": "Zachary",
            "proposal": "Hi"}}, token=ids["writer"])
        proposal = int(said["seq"])

        _, said = await self.call("GET", f"/{ws}/messages", token=ids["first"])
        self.assertEqual([m["seq"] for m in said["messages"]], [proposal])
        _, rows = await self.call("GET", f"/{ws}/api/channels/bids/messages?after=0&limit=10",
                                  token="hunter2")
        marks = [m for m in rows if m["body"].get("reply_to") == proposal]
        self.assertEqual(len(marks), 1)
        self.assertEqual((marks[0]["sender"], marks[0]["body"]["status"], marks[0]["body"]["by"]),
                         (ids["first"], "fetched", "first"))

        _, said = await self.call("GET", f"/{ws}/messages", token=ids["second"])
        self.assertEqual(said["messages"], [], "a fetched proposal went to another handler")
        _, said = await self.call("GET", f"/{ws}/messages", token=ids["writer"])
        self.assertEqual(said["messages"], [], "a worker was handed the mark")
        _, rows = await self.call("GET", f"/{ws}/api/channels/bids/delivery", token="hunter2")
        self.assertEqual({r["worker_id"]: r["waiting"] for r in rows}[ids["writer"]], 0)

        # Handed again, it is not marked twice.
        await self.call("GET", f"/{ws}/messages", token=ids["first"])
        _, rows = await self.call("GET", f"/{ws}/api/channels/bids/messages?after=0&limit=10",
                                  token="hunter2")
        self.assertEqual(len([m for m in rows if m["body"].get("reply_to") == proposal]), 1)

    async def test_a_queue_does_not_hand_out_a_lead_marked_fetched(self) -> None:
        ws = await self.workspace()
        ids = await self.queue(ws)
        seqs = [await self.lead(ws, ids, n) for n in range(3)]
        await self.mark(ws, seqs[0])
        self.assertEqual(await self.taken(ws, ids["h1"]), ["https://li/1", "https://li/2"])
        # Held and then marked by hand: it is not handed back to the one holding it.
        await self.mark(ws, seqs[2])
        self.assertEqual(await self.taken(ws, ids["h1"]), ["https://li/1"])
        _, rows = await self.call("GET", f"/{ws}/api/channels/leads/delivery", token="hunter2")
        by = {r["worker_id"]: r for r in rows}
        self.assertEqual((by[ids["h1"]]["holding"], by[ids["h2"]]["waiting"]), (1, 0))

    async def test_handlers_start_from_the_first_lead_nobody_fetched(self) -> None:
        """Leads posted while the channel was a room, some fetched and some
        not. Turned into a queue, it starts at the first one nobody fetched -
        not at the head - and remembers how far it has got, so the next look
        starts there rather than at the beginning."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "leads"}, token="hunter2")
        ids = {"harvester": await self.enrol(ws, "harvester"),
               "h1": await self.enrol(ws, "handler-1"), "h2": await self.enrol(ws, "handler-2")}
        for who, worker in ids.items():
            await self.call("PUT", f"/{ws}/api/channels/leads/members/{worker}", {}, token="hunter2")
            await self.call("GET", f"/{ws}/messages", token=worker)
            if who != "harvester":
                await self.call("POST", f"/{ws}/api/workers/{worker}/kind",
                                {"kind": "linkedin-handler"}, token="hunter2")
        seqs = [await self.lead(ws, ids, n) for n in range(6)]
        for n in (0, 1, 3):
            await self.mark(ws, seqs[n])
        # Handlers read from the head until now: none of the old leads is theirs.
        for h in ("h1", "h2"):
            await self.call("POST", f"/{ws}/ack", {"channel": "leads", "seq": seqs[-1] + 10},
                            token=ids[h])
        # Stored more than a minute ago, so the queue may start past them.
        _server.psql(f"UPDATE messages SET ts = ts - 120 WHERE workspace = '{ws}';")

        def queue_from() -> int:
            out = _server.psql(f"SELECT queue_from FROM channels WHERE workspace = '{ws}' "
                               "AND name = 'leads';")
            return int(next(line for line in out.split() if line.strip().isdigit()))

        status, _ = await self.call("POST", f"/{ws}/api/channels/leads/queue", {"on": True},
                                    token="hunter2")
        self.assertEqual(status, 200)
        self.assertEqual(queue_from(), seqs[2] - 1, "the queue did not start at the first lead to do")
        self.assertEqual(await self.taken(ws, ids["h1"]), ["https://li/2", "https://li/4", "https://li/5"])
        # Handed is fetched: each is marked by the handler that took it, at once.
        _, rows = await self.call("GET", f"/{ws}/api/channels/leads/messages?after=0&limit=50",
                                  token="hunter2")
        marked = {m["body"]["reply_to"]: m["body"].get("by") for m in rows if "reply_to" in m["body"]}
        self.assertEqual({n: marked.get(seqs[n]) for n in (2, 4, 5)},
                         {2: "handler-1", 4: "handler-1", 5: "handler-1"})
        # The handler's own report on lead 2 takes the place of the server's
        # mark: one answer under the lead, not two.
        await self.call("POST", f"/{ws}/publish", {"channel": "leads", "body": {
            "status": "fetched", "reply_to": seqs[2], "name": "Two"}}, token=ids["h1"])
        _, rows = await self.call("GET", f"/{ws}/api/channels/leads/messages?after=0&limit=50",
                                  token="hunter2")
        answers = [m["body"] for m in rows if m["body"].get("reply_to") == seqs[2]]
        self.assertEqual(answers, [{"status": "fetched", "reply_to": seqs[2], "name": "Two"}])
        # Never acknowledged and long past the lease: still nobody else's.
        _server.psql(f"UPDATE claims SET handed_at = handed_at - 3600 WHERE workspace = '{ws}';")
        _server.psql(f"UPDATE messages SET ts = ts - 120 WHERE workspace = '{ws}';")
        self.assertEqual(await self.taken(ws, ids["h2"]), [])
        # And the queue remembers it is past all of them.
        self.assertGreaterEqual(queue_from(), seqs[5])
        await self.lead(ws, ids, 6)
        self.assertEqual(await self.taken(ws, ids["h2"]), ["https://li/6"])

    async def test_the_console_deletes_an_item_with_its_marks(self) -> None:
        """Gone for good: never handed out, its marks with it, and nothing else
        touched."""
        ws = await self.workspace()
        ids = await self.queue(ws)
        seqs = [await self.lead(ws, ids, n) for n in range(3)]
        self.assertEqual(len(await self.taken(ws, ids["h1"])), 3)    # h1 holds all three
        mark = await self.mark(ws, seqs[1])
        status, said = await self.call("DELETE", f"/{ws}/api/channels/leads/messages/{seqs[1]}",
                                       token="hunter2")
        self.assertEqual((status, said["deleted"]), (200, [seqs[1], mark]))
        status, said = await self.call("DELETE", f"/{ws}/api/channels/leads/messages/{seqs[2]}",
                                       token="hunter2")
        self.assertEqual((status, said["deleted"]), (200, [seqs[2]]))
        _, left = await self.call("GET", f"/{ws}/api/channels/leads/messages", token="hunter2")
        self.assertEqual([m["seq"] for m in left], [seqs[0]])
        # What h1 held of them is no longer held.
        self.assertEqual(await self.taken(ws, ids["h1"]), ["https://li/0"])
        # The harvester had not polled: it is not handed what was deleted.
        self.assertEqual(await self.taken(ws, ids["harvester"]), [])
        status, _ = await self.call("DELETE", f"/{ws}/api/channels/leads/messages/{seqs[2]}",
                                    token="hunter2")
        self.assertEqual(status, 404)
        status, _ = await self.call("DELETE", f"/{ws}/api/channels/leads/messages/{seqs[0]}",
                                    token=ids["h1"])
        self.assertIn(status, (401, 403))

    async def test_the_console_finds_the_lead_fetched_last(self) -> None:
        ws = await self.workspace()
        ids = await self.queue(ws)
        _, said = await self.call("GET", f"/{ws}/api/channels/leads/last-fetched", token="hunter2")
        self.assertIsNone(said["last"])
        seqs = [await self.lead(ws, ids, n) for n in range(3)]
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "leads", "body": {"status": "fetched", "reply_to": seqs[1]}},
                        token=ids["h1"])
        _, said = await self.call("GET", f"/{ws}/api/channels/leads/last-fetched", token="hunter2")
        self.assertEqual((said["last"]["seq"], said["last"]["by"]), (seqs[1], ids["h1"]))
        mark = await self.mark(ws, seqs[0])
        _, said = await self.call("GET", f"/{ws}/api/channels/leads/last-fetched", token="hunter2")
        self.assertEqual((said["last"]["seq"], said["last"]["mark"], said["last"]["by"]),
                         (seqs[0], mark, "@server"))

    async def test_a_channel_is_a_room_until_something_is_said(self) -> None:
        """Nothing changes for a channel nobody has routed: everything posted
        reaches every member but the one that posted it."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": "a job"},
                        token=ids["writer"])
        got = await self.heard_by(ws, ids)
        self.assertEqual(got["repo-finder"], ["a job"])
        self.assertEqual(got["github-finder"], ["a job"])
        self.assertEqual(got["writer"], [])

    async def test_a_sender_with_a_route_reaches_only_who_is_named(self) -> None:
        """The first route about a sender changes it from reaching everyone to
        reaching those named. That is the point, and the thing to know before
        making one."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        status, said = await self.call(
            "PUT", f"/{ws}/api/channels/github/routes/{ids['writer']}/{ids['repo-finder']}",
            token="hunter2")
        self.assertEqual((status, said["reaches"]), (200, True))

        await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": "a job"},
                        token=ids["writer"])
        got = await self.heard_by(ws, ids)
        self.assertEqual(got["repo-finder"], ["a job"])
        self.assertEqual(got["github-finder"], [], "a worker not named was sent it anyway")

    async def test_each_sender_is_routed_on_its_own(self) -> None:
        """A line of work: the job goes one way, the answer another, and the
        answer to that somewhere else again."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        for sender, recipient in (("writer", "repo-finder"),
                                  ("repo-finder", "github-finder"),
                                  ("github-finder", "writer")):
            await self.call(
                "PUT", f"/{ws}/api/channels/github/routes/{ids[sender]}/{ids[recipient]}",
                token="hunter2")

        for who, body in (("writer", "a job"), ("repo-finder", "some repos"),
                          ("github-finder", "the chosen urls")):
            await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": body},
                            token=ids[who])
        got = await self.heard_by(ws, ids)
        self.assertEqual(got["repo-finder"], ["a job"])
        self.assertEqual(got["github-finder"], ["some repos"])
        self.assertEqual(got["writer"], ["the chosen urls"])

    async def test_a_route_can_be_taken_back(self) -> None:
        """Removing the last route about a sender puts it back to reaching
        everyone, rather than leaving it reaching nobody."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        path = f"/{ws}/api/channels/github/routes/{ids['writer']}/{ids['repo-finder']}"
        await self.call("PUT", path, token="hunter2")
        await self.call("DELETE", path, token="hunter2")
        await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": "a job"},
                        token=ids["writer"])
        got = await self.heard_by(ws, ids)
        self.assertEqual(got["repo-finder"], ["a job"])
        self.assertEqual(got["github-finder"], ["a job"])

    async def test_sending_one_message_by_hand_ignores_the_routes(self) -> None:
        """Asking for a message to go to a worker is an act, not a rule, and
        an act is honoured: otherwise a route would make a channel impossible
        to repair from the console."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("PUT",
                        f"/{ws}/api/channels/github/routes/{ids['writer']}/{ids['repo-finder']}",
                        token="hunter2")
        _, said = await self.call("POST", f"/{ws}/publish",
                                  {"channel": "github", "body": "a job"}, token=ids["writer"])
        await self.heard_by(ws, ids)

        status, _ = await self.call(
            "POST", f"/{ws}/api/channels/github/send/{ids['github-finder']}?seq={said['seq']}",
            token="hunter2")
        self.assertEqual(status, 200)
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["github-finder"])
        self.assertEqual([m["body"] for m in got["messages"]], ["a job"])

    async def test_the_console_shows_what_was_said(self) -> None:
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("PUT",
                        f"/{ws}/api/channels/github/routes/{ids['writer']}/{ids['repo-finder']}",
                        token="hunter2")
        _, routes = await self.call("GET", f"/{ws}/api/channels/github/routes", token="hunter2")
        self.assertEqual(routes, {ids["writer"]: [ids["repo-finder"]]})

    async def test_the_console_sets_how_many_messages_a_channel_keeps(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "leads"}, token="hunter2")
        _, chans = await self.call("GET", f"/{ws}/api/channels", token="hunter2")
        self.assertEqual({c["name"]: c["keep"] for c in chans}["leads"], 100)
        for keep in (1000, 0):
            status, _ = await self.call("PUT", f"/{ws}/api/channels/leads/keep",
                                        {"keep": keep}, token="hunter2")
            self.assertEqual(status, 200)
            _, chans = await self.call("GET", f"/{ws}/api/channels", token="hunter2")
            self.assertEqual({c["name"]: c["keep"] for c in chans}["leads"], keep)
        status, _ = await self.call("PUT", f"/{ws}/api/channels/leads/keep",
                                    {"keep": -1}, token="hunter2")
        self.assertEqual(status, 422)
        status, _ = await self.call("PUT", f"/{ws}/api/channels/nowhere/keep",
                                    {"keep": 5}, token="hunter2")
        self.assertEqual(status, 404)
        status, _ = await self.call("PUT", f"/{ws}/api/channels/leads/keep", {"keep": 5})
        self.assertEqual(status, 401)

    async def test_a_channel_can_carry_what_others_said_about_a_job(self) -> None:
        """A line of work leaves the last step needing what the first found,
        and routing means it never saw that message. Carried beside the one it
        is handed, rather than folded into it: those are other workers'
        messages and they are theirs as they wrote them."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        for sender, recipient in (("writer", "repo-finder"),
                                  ("repo-finder", "github-finder"),
                                  ("github-finder", "writer")):
            await self.call(
                "PUT", f"/{ws}/api/channels/github/routes/{ids[sender]}/{ids[recipient]}",
                token="hunter2")

        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "23646e37", "title": "A job"}}, token=ids["writer"])
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "23646e37", "repos": [
                             {"url": "https://github.com/a/one",
                              "description": "does the sync"}]}}, token=ids["repo-finder"])
        await self.heard_by(ws, ids)
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         # `source` is how a published copy is paired with what
                         # the search said about the thing it was copied from.
                         # It is read here and never passed on.
                         "body": {"event": "done", "job_id": "23646e37", "repos": [
                             {"name": "one", "source": "https://github.com/a/one",
                              "published": "https://github.com/me/one"}]}},
                        token=ids["github-finder"])

        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        message = got["messages"][0]
        # The parts are carried as the answer made from them, which is the
        # point of carrying them: what repo-finder said, which routing never
        # sent this worker, reaches it attached to what became of the job.
        self.assertIn("does the sync", message["reply"])
        self.assertIn("https://github.com/me/one", message["reply"])
        # And the messages it was made from do not come too: they say one
        # thing more than it does, which is where each copy was copied from.
        self.assertNotIn("body", message)
        self.assertNotIn("thread", message)

    async def test_a_channel_that_does_not_carry_it_is_unchanged(self) -> None:
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        for who, body in (("repo-finder", {"job_id": "23646e37", "found": 1}),
                          ("github-finder", {"job_id": "23646e37", "event": "done"})):
            await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": body},
                            token=ids[who])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        for message in got["messages"]:
            self.assertNotIn("thread", message)

    async def test_only_the_same_job_is_carried(self) -> None:
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github", "body": {"job_id": "other", "note": "elsewhere"}},
                        token=ids["repo-finder"])
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github", "body": {"job_id": "23646e37", "note": "here"}},
                        token=ids["repo-finder"])
        await self.heard_by(ws, ids)
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github", "body": {"job_id": "23646e37", "event": "done"}},
                        token=ids["github-finder"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        # Reading does not acknowledge, so everything it is owed is here; the
        # one under test is the answer, not the messages that led to it.
        done = next(m for m in got["messages"] if m["body"].get("event") == "done")
        carried = [m["body"].get("note") for m in done.get("thread", [])]
        self.assertEqual(carried, ["here"], "a different job was carried along")

    async def test_a_new_id_keeps_the_routes_that_name_it(self) -> None:
        """A new id that left them behind would be the quietest kind of
        breakage: the worker still works, and what it posts stops arriving."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        for sender, recipient in (("writer", "repo-finder"), ("repo-finder", "github-finder"),
                                  ("github-finder", "writer")):
            await self.call(
                "PUT", f"/{ws}/api/channels/github/routes/{ids[sender]}/{ids[recipient]}",
                token="hunter2")

        _, fresh = await self.call("POST", f"/{ws}/api/workers/{ids['repo-finder']}/id",
                                   token="hunter2")
        new_id = fresh["worker_id"]
        _, routes = await self.call("GET", f"/{ws}/api/channels/github/routes", token="hunter2")
        self.assertEqual(routes.get(new_id), [ids["github-finder"]], "it no longer reaches anyone")
        self.assertEqual(routes.get(ids["writer"]), [new_id], "nothing reaches it any more")
        self.assertNotIn(ids["repo-finder"], routes)

        # And it still works, under the new id.
        await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": "found some"},
                        token=new_id)
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["github-finder"])
        self.assertIn("found some", [m["body"] for m in got["messages"]])

    async def test_removing_a_worker_takes_the_routes_with_it(self) -> None:
        """A route naming a worker that is gone goes on narrowing the sender it
        mentions, which is a channel delivering to nobody."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("PUT",
                        f"/{ws}/api/channels/github/routes/{ids['writer']}/{ids['repo-finder']}",
                        token="hunter2")
        await self.call("DELETE", f"/{ws}/api/workers/{ids['repo-finder']}", token="hunter2")
        _, routes = await self.call("GET", f"/{ws}/api/channels/github/routes", token="hunter2")
        self.assertEqual(routes, {})

        # The sender reaches everyone again, rather than nobody.
        await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": "a job"},
                        token=ids["writer"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["github-finder"])
        self.assertEqual([m["body"] for m in got["messages"]], ["a job"])

    # --- what a worker is ---------------------------------------------------
    async def test_naming_what_a_worker_is_sets_what_follows(self) -> None:
        """Six switches set one at a time are easy to get wrong and impossible
        to remember, and a wrong one is quiet: the worker goes on working while
        what it publishes stops arriving."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        for who, kind in (("writer", "proposal-writer"), ("repo-finder", "repo-finder"),
                          ("github-finder", "github-editor")):
            status, said = await self.call("POST", f"/{ws}/api/workers/{ids[who]}/kind",
                                           {"kind": kind}, token="hunter2")
            self.assertEqual((status, said["kind"]), (200, kind), who)

        _, routes = await self.call("GET", f"/{ws}/api/channels/github/routes", token="hunter2")
        # The repo finder answers whoever asked; nothing publishes in between.
        # A GitHub editor still in the channel answers the writer too.
        self.assertEqual(routes, {
            ids["writer"]: [ids["repo-finder"]],
            ids["repo-finder"]: [ids["writer"]],
            ids["github-finder"]: [ids["writer"]],
        }, "the line of work was not drawn from what each worker is")

        # And it works: each reaches the next and nobody else.
        for who, body in (("writer", "a job"), ("repo-finder", "some repos"),
                          ("github-finder", "the chosen urls")):
            await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": body},
                            token=ids[who])
        got = await self.heard_by(ws, ids)
        self.assertEqual(got["repo-finder"], ["a job"])
        self.assertEqual(got["github-finder"], [])
        self.assertEqual(got["writer"], ["some repos", "the chosen urls"])

    async def test_a_kind_decides_repeats(self) -> None:
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/workers/{ids['writer']}/kind",
                        {"kind": "vollna-scraper"}, token="hunter2")
        await self.call("POST", f"/{ws}/api/workers/{ids['repo-finder']}/kind",
                        {"kind": "gmail-alert"}, token="hunter2")
        _, workers = await self.call("GET", f"/{ws}/api/workers", token="hunter2")
        by_id = {w["worker_id"]: w for w in workers}
        self.assertTrue(by_id[ids["writer"]]["may_repeat"], "a scraper's judgement was refused")
        self.assertFalse(by_id[ids["repo-finder"]]["may_repeat"])

    async def test_naming_one_settles_nothing_until_the_other_is_named(self) -> None:
        """Half of what a kind means is about pairs, so it is applied for the
        workspace each time rather than for the worker just named."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/workers/{ids['writer']}/kind",
                        {"kind": "proposal-writer"}, token="hunter2")
        _, routes = await self.call("GET", f"/{ws}/api/channels/github/routes", token="hunter2")
        self.assertEqual(routes, {}, "it was routed to a worker that is not there yet")

        await self.call("POST", f"/{ws}/api/workers/{ids['repo-finder']}/kind",
                        {"kind": "repo-finder"}, token="hunter2")
        _, routes = await self.call("GET", f"/{ws}/api/channels/github/routes", token="hunter2")
        self.assertEqual(routes.get(ids["writer"]), [ids["repo-finder"]])

    async def test_saying_it_again_puts_a_channel_back_in_order(self) -> None:
        """Which is the point of it being a bundle rather than six switches."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        for who, kind in (("writer", "proposal-writer"), ("repo-finder", "repo-finder")):
            await self.call("POST", f"/{ws}/api/workers/{ids[who]}/kind", {"kind": kind},
                            token="hunter2")
        # Somebody changes it by hand, and gets it wrong.
        await self.call("DELETE",
                        f"/{ws}/api/channels/github/routes/{ids['writer']}/{ids['repo-finder']}",
                        token="hunter2")
        await self.call("PUT",
                        f"/{ws}/api/channels/github/routes/{ids['writer']}/{ids['github-finder']}",
                        token="hunter2")

        await self.call("POST", f"/{ws}/api/workers/{ids['writer']}/kind",
                        {"kind": "proposal-writer"}, token="hunter2")
        _, routes = await self.call("GET", f"/{ws}/api/channels/github/routes", token="hunter2")
        self.assertEqual(routes.get(ids["writer"]), [ids["repo-finder"]])

    async def test_forgetting_what_it_is_undoes_nothing(self) -> None:
        """Taking a kind away says "I no longer want to describe this", not
        "undo everything it implied" - which would be a quiet way to break a
        working channel."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        for who, kind in (("writer", "proposal-writer"), ("repo-finder", "repo-finder")):
            await self.call("POST", f"/{ws}/api/workers/{ids[who]}/kind", {"kind": kind},
                            token="hunter2")
        await self.call("POST", f"/{ws}/api/workers/{ids['writer']}/kind", {"kind": None},
                        token="hunter2")
        _, routes = await self.call("GET", f"/{ws}/api/channels/github/routes", token="hunter2")
        self.assertEqual(routes.get(ids["writer"]), [ids["repo-finder"]])
        _, workers = await self.call("GET", f"/{ws}/api/workers", token="hunter2")
        self.assertIsNone({w["worker_id"]: w for w in workers}[ids["writer"]]["kind"])

    async def test_a_kind_that_is_not_one_is_refused(self) -> None:
        """A typo that silently did nothing would be worse than a refusal."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        status, said = await self.call("POST", f"/{ws}/api/workers/{ids['writer']}/kind",
                                       {"kind": "proposal_writer"}, token="hunter2")
        self.assertEqual(status, 400)
        self.assertIn("no such kind", said["detail"])

    async def test_the_kinds_are_published(self) -> None:
        """The console asks rather than carrying its own, older copy."""
        status, kinds = await self.call("GET", "/api/kinds")
        self.assertEqual(status, 200)
        names = {k["kind"] for k in kinds}
        self.assertEqual(names, {"gmail-alert", "vollna-scraper", "proposal-writer",
                                 "repo-finder", "github-editor", "linkedin-harvester",
                                 "linkedin-handler", "upwork-handler"})
        for k in kinds:
            self.assertTrue(k["label"] and k["about"])

    async def test_what_is_waiting_counts_only_what_will_be_handed_over(self) -> None:
        """A routed channel has messages above a member's cursor that are not
        for it. Counted, they show as a backlog that never clears - which is
        exactly what a worker that has stopped collecting looks like, so the
        one number that says whether a pipeline is healthy would lie."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        for sender, recipient in (("writer", "repo-finder"), ("repo-finder", "github-finder"),
                                  ("github-finder", "writer")):
            await self.call(
                "PUT", f"/{ws}/api/channels/github/routes/{ids[sender]}/{ids[recipient]}",
                token="hunter2")
        # The editor answers; only the writer is owed it.
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github", "body": "the chosen urls"},
                        token=ids["github-finder"])

        _, rows = await self.call("GET", f"/{ws}/api/channels/github/delivery", token="hunter2")
        behind = {r["name"]: r["waiting"] for r in rows}
        self.assertEqual(behind["writer"], 1, "the one it is actually for is not owed it")
        self.assertEqual(behind["repo-finder"], 0, "it was shown work it will never be given")

    async def test_the_answer_to_a_job_arrives_as_one_message(self) -> None:
        """A job is worked on by more than one worker, and neither of them is
        the answer. The one that finishes is the trigger; whoever asked should
        be handed the answer once, whole, rather than two messages and the
        work of joining them."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        for sender, recipient in (("writer", "repo-finder"), ("repo-finder", "github-finder"),
                                  ("github-finder", "writer")):
            await self.call(
                "PUT", f"/{ws}/api/channels/github/routes/{ids[sender]}/{ids[recipient]}",
                token="hunter2")

        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job": "d792948d", "title": "Inventory analysis"}},
                        token=ids["writer"])
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "d792948d", "event": "similar_repos",
                                  "summary": "The client wants inventory analysed.",
                                  "repos": [{"url": "https://github.com/a/dead-stock",
                                             "reason": "The same analysis.",
                                             "fit": "Use it as the backbone.",
                                             "tech_stack": ["Python", "Power BI"]}]}},
                        token=ids["repo-finder"])
        await self.heard_by(ws, ids)
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "d792948d", "event": "done", "completed": 1,
                                  "failed": 0,
                                  "repos": [{"source": "https://github.com/a/dead-stock",
                                             "name": "working", "status": "done",
                                             "published": "https://github.com/me/working"}]}},
                        token=ids["github-finder"])

        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        answer = next(m for m in got["messages"] if m.get("reply"))
        reply = answer["reply"]
        self.assertTrue(reply.startswith("Job d792948d: done"), reply[:60])
        self.assertIn("The client wants inventory analysed.", reply)
        self.assertIn("Published: https://github.com/me/working  (working)", reply)
        self.assertIn("Reason: The same analysis.", reply)
        self.assertIn("Fit: Use it as the backbone.", reply)
        self.assertIn("Tech stack:\n  - Python\n  - Power BI", reply)
        # Where it came from is the publisher's business, not the proposal's.
        self.assertNotIn("https://github.com/a/dead-stock", reply)

    async def test_only_an_answer_is_given_that_shape(self) -> None:
        """A job being posted must not arrive wearing the shape of an answer
        to itself."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github", "body": {"job": "d792948d", "title": "A job"}},
                        token=ids["writer"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["repo-finder"])
        self.assertNotIn("reply", got["messages"][0])

    async def test_an_answer_that_fell_short_says_so_first(self) -> None:
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "x1", "event": "done", "completed": 1, "failed": 1,
                                  "repos": [{"published": "https://github.com/me/one",
                                             "name": "one"},
                                            {"name": "two", "error": "rate limited"}]}},
                        token=ids["github-finder"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        reply = got["messages"][0]["reply"]
        self.assertIn("Incomplete: 1 failed; two: rate limited", reply)
        self.assertLess(reply.index("Incomplete"), reply.index("Published"))
        self.assertIn("Not published: two - rate limited", reply)

    async def test_an_answer_that_forgot_the_job_is_tied_back_by_what_it_copied(self) -> None:
        """A worker that forgets to echo the job id leaves its answer belonging
        to nothing: no thread, no reply, and whoever asked cannot tell which
        job was answered. It does say where each copy came from, and the search
        that found those said which job it was looking for."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job": "88a2c2da", "title": "SharePoint work"}},
                        token=ids["writer"])
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "88a2c2da", "event": "similar_repos",
                                  "summary": "They want an intranet.",
                                  "repos": [{"url": "https://github.com/d/knowledge-hub",
                                             "fit": "Use its navigation."}]}},
                        token=ids["repo-finder"])
        await self.heard_by(ws, ids)
        # The answer names no job at all - the field is there and empty, which
        # is what a worker sends when it means to echo one and does not.
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": None, "event": "done", "completed": 1, "failed": 0,
                                  "repos": [{"source": "https://github.com/d/knowledge-hub",
                                             "name": "steady-migration",
                                             "published": "https://github.com/me/steady"}]}},
                        token=ids["github-finder"])

        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        answer = next((m for m in got["messages"] if m.get("reply")), None)
        self.assertIsNotNone(answer, "the answer was not tied to any job")
        self.assertTrue(answer["reply"].startswith("Job 88a2c2da: done"), answer["reply"][:40])
        self.assertIn("Use its navigation.", answer["reply"])

    async def test_a_search_is_not_an_answer(self) -> None:
        """A search carries a list of what it found, which is the same shape as
        a list of what was published. Composed as an answer it would tell
        whoever asked that a job was finished when it had only been looked
        at."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "aa11", "event": "similar_repos",
                                  "repos": [{"url": "https://github.com/a/one",
                                             "fit": "Use it."}]}},
                        token=ids["repo-finder"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        self.assertNotIn("reply", got["messages"][0])
        self.assertIn("body", got["messages"][0])

    async def test_an_answer_about_nothing_known_is_left_alone(self) -> None:
        """The rescue must not invent a job. Something that copied nothing this
        channel has seen belongs to nothing, and saying otherwise would file a
        proposal against the wrong job - which nothing afterwards would catch."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": None, "event": "done",
                                  "repos": [{"source": "https://github.com/nobody/else",
                                             "published": "https://github.com/me/x"}]}},
                        token=ids["github-finder"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        self.assertNotIn("reply", got["messages"][0])

    async def test_the_console_shows_which_job_a_message_was_filed_under(self) -> None:
        """Whether an answer was tied to its job is otherwise invisible: the
        reply is composed for the worker that asked, so the one place a person
        looks shows a message that names no job and gives no sign of being
        joined to one."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "88a2c2da", "event": "similar_repos",
                                  "repos": [{"url": "https://github.com/d/knowledge-hub"}]}},
                        token=ids["repo-finder"])
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": None, "event": "done",
                                  "repos": [{"source": "https://github.com/d/knowledge-hub",
                                             "published": "https://github.com/me/steady"}]}},
                        token=ids["github-finder"])

        _, feed = await self.call("GET", f"/{ws}/api/channels/github/messages", token="hunter2")
        filed = [m.get("job") for m in feed]
        self.assertEqual(filed, ["88a2c2da", "88a2c2da"],
                         "the rescued answer is not shown as belonging to the job")

    async def test_an_answer_says_each_thing_once(self) -> None:
        """repo-finder sends its prose and the same prose split into fields,
        which said everything twice and doubled the answer. The parts are kept
        over the blob: dropping the blob keeps every heading, dropping the
        parts would keep none."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "aa11", "event": "similar_repos",
                                  "repos": [{
                                      "url": "https://github.com/d/hub",
                                      "fit": "Use its navigation for the resource hub.",
                                      "know_how": ["Map ows_taxId_ crawled properties, not ows_."],
                                      "tech_stack": ["SharePoint Online with hub sites"],
                                      # The same two lines again, as prose.
                                      "description": (
                                          "Know-how:\n"
                                          "- Map ows_taxId_ crawled properties, not ows_.\n"
                                          "\nTech stack:\n"
                                          "- SharePoint Online with hub sites\n")}]}},
                        token=ids["repo-finder"])
        await self.heard_by(ws, ids)
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "aa11", "event": "done",
                                  "repos": [{"source": "https://github.com/d/hub",
                                             "name": "hub", "status": "done",
                                             "published": "https://github.com/me/hub"}]}},
                        token=ids["github-finder"])

        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        answer = next(m for m in got["messages"] if m.get("reply"))
        reply = answer["reply"]
        # Said once, under its heading, and not again as prose.
        self.assertEqual(reply.count("Map ows_taxId_ crawled properties"), 1, reply)
        self.assertEqual(reply.count("SharePoint Online with hub sites"), 1, reply)
        self.assertIn("Know how:", reply)
        self.assertIn("Tech stack:", reply)
        # What the answer is for, still there.
        self.assertTrue(reply.startswith("Job aa11: done"), reply[:40])
        self.assertIn("https://github.com/me/hub", reply)
        self.assertNotIn("https://github.com/d/hub", reply)

    async def test_a_composed_reply_comes_from_the_server(self) -> None:
        """The worker that finishes a job triggers the answer and writes none
        of it - most of it is the search's. Handed over under that worker's
        name, the server's own composition would read as that worker
        broadcasting to the channel."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/github/reads-jobs", {"reads": True},
                        token="hunter2")
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "aa11", "event": "similar_repos",
                                  "repos": [{"url": "https://github.com/d/hub",
                                             "fit": "Use its navigation."}]}},
                        token=ids["repo-finder"])
        await self.heard_by(ws, ids)
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github",
                         "body": {"job_id": "aa11", "event": "done",
                                  "repos": [{"source": "https://github.com/d/hub",
                                             "name": "hub",
                                             "published": "https://github.com/me/hub"}]}},
                        token=ids["github-finder"])

        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        answer = next(m for m in got["messages"] if m.get("reply"))
        self.assertEqual(answer["sender"], "@server", "the reply arrived as a worker's broadcast")
        self.assertNotEqual(answer["sender"], ids["github-finder"])
        # Nothing of the triggering message rides along: not its body, and not
        # the server's reading of it either.
        self.assertNotIn("body", answer)
        self.assertNotIn("fields", answer)
        self.assertNotIn("thread", answer)
        self.assertEqual(sorted(answer), ["channel", "job", "reply", "sender", "seq", "ts"])

    async def test_a_search_goes_straight_back_to_whoever_asked(self) -> None:
        """The line of work is two steps now: the proposal writer asks, the
        repo finder answers it. With the publisher gone the answer goes back
        as the repo finder wrote it, and taking the publisher out of the
        channel re-wires the line rather than leaving it ending at a gap."""
        ws = await self.workspace()
        ids = await self.line_of_work(ws)
        await self.call("POST", f"/{ws}/api/channels/github/carries-thread", {"reads": True},
                        token="hunter2")
        for who, kind in (("writer", "proposal-writer"), ("repo-finder", "repo-finder"),
                          ("github-finder", "github-editor")):
            await self.call("POST", f"/{ws}/api/workers/{ids[who]}/kind", {"kind": kind},
                            token="hunter2")
        status, _ = await self.call("DELETE",
                                    f"/{ws}/api/channels/github/members/{ids['github-finder']}",
                                    token="hunter2")
        self.assertEqual(status, 200)
        _, routes = await self.call("GET", f"/{ws}/api/channels/github/routes", token="hunter2")
        self.assertEqual(routes, {ids["writer"]: [ids["repo-finder"]],
                                  ids["repo-finder"]: [ids["writer"]]})

        await self.heard_by(ws, ids)
        await self.call("POST", f"/{ws}/publish",
                        {"channel": "github", "body": {"job": "aa11", "title": "Some work"}},
                        token=ids["writer"])
        search = {"job_id": "aa11", "event": "similar_repos", "summary": "They want an intranet.",
                  "repos": [{"url": "https://github.com/d/hub", "fit": "Use its navigation."}]}
        await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": search},
                        token=ids["repo-finder"])

        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        answer = [m for m in got["messages"] if m["sender"] == ids["repo-finder"]]
        self.assertEqual(len(answer), 1, got["messages"])
        self.assertEqual(answer[0]["body"], search, "the search was not handed over as written")
        self.assertNotIn("reply", answer[0])
        self.assertEqual(answer[0]["job"], "aa11")

    async def test_a_worker_is_online_while_it_keeps_in_touch(self) -> None:
        """Nothing stays connected here: a worker holds one request and opens
        the next when it returns. Online therefore means heard from lately,
        and a worker that has never called is not online however healthy it
        is elsewhere."""
        ws = await self.workspace()
        await self.enrol(ws, "quiet")                 # registered and never heard from again
        busy_id = await self.enrol(ws, "busy")

        _, before = await self.call("GET", f"/{ws}/api/workers", token="hunter2")
        self.assertEqual({w["name"]: w["online"] for w in before},
                         {"busy": False, "quiet": False})

        # Asking for messages is being in touch.
        await self.call("GET", f"/{ws}/messages", token=busy_id)
        _, after = await self.call("GET", f"/{ws}/api/workers", token="hunter2")
        seen = {w["name"]: w["online"] for w in after}
        self.assertTrue(seen["busy"], "a worker that just polled should be online")
        self.assertFalse(seen["quiet"], "a worker that never called should not be")

    async def test_a_new_member_starts_from_now(self) -> None:
        """Joining a channel is not a request for what it already carried. A
        worker added today is not owed a week of alerts it could do nothing
        about, and asking for them is the exception rather than the default."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "github"}, token="hunter2")
        for n in range(5):
            await self.call("POST", f"/{ws}/api/channels/github/messages", {"body": {"old": n}},
                            token="hunter2")

        ids = {who: await self.enrol(ws, who) for who in ("late", "late-with-history")}
        await self.call("PUT", f"/{ws}/api/channels/github/members/{ids['late']}", {},
                        token="hunter2")
        await self.call("PUT", f"/{ws}/api/channels/github/members/{ids['late-with-history']}",
                        {"from_start": True}, token="hunter2")

        _, rows = await self.call("GET", f"/{ws}/api/channels/github/delivery", token="hunter2")
        self.assertEqual({r["name"]: r["waiting"] for r in rows},
                         {"late": 0, "late-with-history": 5})

        # And it really is nothing, not merely nothing counted.
        status, got = await self.call("GET", f"/{ws}/messages?wait=1", token=ids["late"])
        self.assertEqual((status, got["messages"]), (200, []))

        # What is posted next does reach it.
        await self.call("POST", f"/{ws}/api/channels/github/messages", {"body": {"new": True}},
                        token="hunter2")
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["late"])
        self.assertEqual([m["body"] for m in got["messages"]], [{"new": True}])

    # --- delivery ---------------------------------------------------------
    async def test_a_worker_polls_acks_and_does_not_see_it_again(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        mailer_id = await self.enrol(ws, "mailer")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{mailer_id}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/messages", {"body": {"n": 1}}, token="hunter2")

        status, body = await self.call("GET", f"/{ws}/messages", token=mailer_id)
        self.assertEqual(status, 200)
        self.assertEqual([m["body"] for m in body["messages"]], [{"n": 1}])

        seq = body["messages"][0]["seq"]
        await self.call("POST", f"/{ws}/ack", {"channel": "jobs", "seq": seq}, token=mailer_id)
        _, body = await self.call("GET", f"/{ws}/messages", token=mailer_id)
        self.assertEqual(body["messages"], [])

    async def test_an_unacked_message_comes_back(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        mailer_id = await self.enrol(ws, "mailer")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{mailer_id}", {}, token="hunter2")
        await self.call("POST", f"/{ws}/api/channels/jobs/messages", {"body": 1}, token="hunter2")
        first, _ = await self.call("GET", f"/{ws}/messages", token=mailer_id)
        second, body = await self.call("GET", f"/{ws}/messages", token=mailer_id)
        self.assertEqual(first, 200)
        self.assertEqual(len(body["messages"]), 1)

    async def test_a_wait_returns_as_soon_as_something_arrives(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        mailer_id = await self.enrol(ws, "mailer")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{mailer_id}", {}, token="hunter2")

        # Being added to a channel is itself news, and ends a wait. Collected
        # first, so what is timed below is the wait for the message.
        _, joined = await self.call("GET", f"/{ws}/messages", token=mailer_id)
        self.assertEqual([n["message"] for n in joined["notices"]], ["added to #jobs"])

        async def post_soon() -> None:
            await asyncio.sleep(1.0)
            await self.call("POST", f"/{ws}/api/channels/jobs/messages", {"body": "late"}, token="hunter2")

        started = time.monotonic()
        poster = asyncio.create_task(post_soon())
        status, body = await self.call("GET", f"/{ws}/messages?wait=20", token=mailer_id)
        took = time.monotonic() - started
        await poster
        self.assertEqual(status, 200)
        self.assertEqual([m["body"] for m in body["messages"]], ["late"])
        # Published at t=1. The publish itself wakes the waiting request, so
        # this returns just after that rather than on the next check.
        self.assertLess(took, 1.6, f"woken {took - 1:.2f}s after the message was published")

    async def test_a_publish_does_not_wake_another_workspace(self) -> None:
        """Two workspaces can both have a channel called jobs. A worker waiting
        in one must not be woken by the other, or a busy neighbour would keep
        it querying for messages that are not its own."""
        acme = await self.workspace("Acme", "acme-pass")
        other = await self.workspace("Upwork", "upwork-pass")
        scouts = {}
        for ws, password in ((acme, "acme-pass"), (other, "upwork-pass")):
            await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token=password)
            scouts[ws] = await self.enrol(ws, "scout", password)
            await self.call("PUT", f"/{ws}/api/channels/jobs/members/{scouts[ws]}", {},
                            token=password)

        async def post_elsewhere() -> None:
            await asyncio.sleep(0.5)
            await self.call("POST", f"/{other}/api/channels/jobs/messages",
                            {"body": "not yours"}, token="upwork-pass")

        poster = asyncio.create_task(post_elsewhere())
        status, body = await self.call("GET", f"/{acme}/messages?wait=2", token=scouts[acme])
        await poster
        self.assertEqual((status, body["messages"]), (200, []))

    async def test_one_worker_publishing_wakes_every_other_member(self) -> None:
        """What a channel is for. A publish reaches each other member at once,
        each with its own copy: this is a channel, not a queue, so two workers
        waiting on it do not race for the same message and neither takes it
        away from the other. The publisher is not told its own news.
        """
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "github"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("reporter", "builder", "notifier")}
        for who in ("reporter", "builder", "notifier"):
            await self.call("PUT", f"/{ws}/api/channels/github/members/{ids[who]}", {}, token="hunter2")

        # Each was just added to the channel, which is news of its own.
        for who in ("reporter", "builder", "notifier"):
            await self.call("GET", f"/{ws}/messages", token=ids[who])

        async def publish_soon() -> None:
            await asyncio.sleep(0.5)
            await self.call("POST", f"/{ws}/publish",
                            {"channel": "github", "body": {"event": "push", "ref": "main"}},
                            token=ids["reporter"])

        started = time.monotonic()
        poster = asyncio.create_task(publish_soon())
        # Both other members wait at the same time.
        listeners = [self.call("GET", f"/{ws}/messages?wait=20", token=ids[who])
                     for who in ("builder", "notifier")]
        answers = await asyncio.gather(*listeners)
        woken = time.monotonic() - started
        await poster

        for status, body in answers:
            self.assertEqual(status, 200)
            self.assertEqual([m["body"] for m in body["messages"]],
                             [{"event": "push", "ref": "main"}],
                             f"{body['worker_id']} did not get its own copy")
            # Stamped with the publisher's id, which is who it was. A name is
            # for people and can be corrected; the log says which worker.
            self.assertEqual(body["messages"][0]["sender"], ids["reporter"])
        self.assertLess(woken - 0.5, 1.0, f"woken {woken - 0.5:.2f}s after the publish")

        # The one that published is not told about its own message.
        status, mine = await self.call("GET", f"/{ws}/messages?wait=1", token=ids["reporter"])
        self.assertEqual((status, mine["messages"]), (200, []))

    async def test_delivery_says_who_is_behind(self) -> None:
        """Whether something reached a worker is otherwise unanswerable from
        outside. A worker that never joined receives nothing and says nothing,
        and one that is asleep looks exactly like one that is up to date."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "github"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("reporter", "listener", "stranger")}
        for who in ("reporter", "listener"):
            await self.call("PUT", f"/{ws}/api/channels/github/members/{ids[who]}", {}, token="hunter2")

        await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": {"n": 1}},
                        token=ids["reporter"])
        status, rows = await self.call("GET", f"/{ws}/api/channels/github/delivery", token="hunter2")
        self.assertEqual(status, 200)
        behind = {r["name"]: r["waiting"] for r in rows}
        # The listener has it waiting; the sender is not owed its own message;
        # the one that never joined is not there at all, which is the answer.
        self.assertEqual(behind, {"listener": 1, "reporter": 0})

        # Once it collects and acknowledges, it is caught up.
        _, got = await self.call("GET", f"/{ws}/messages", token=ids["listener"])
        await self.call("POST", f"/{ws}/ack",
                        {"channel": "github", "seq": got["messages"][0]["seq"]},
                        token=ids["listener"])
        _, rows = await self.call("GET", f"/{ws}/api/channels/github/delivery", token="hunter2")
        self.assertEqual({r["name"]: r["waiting"] for r in rows}, {"listener": 0, "reporter": 0})

    async def test_skipping_a_backlog_starts_a_member_from_now(self) -> None:
        """A worker away long enough has a stack of stale news to read before
        it reaches anything current. Skipping passes over it without touching
        the channel: the messages stay, and everyone else still gets them."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "github"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("reporter", "away", "other")}
        for who in ("reporter", "away", "other"):
            await self.call("PUT", f"/{ws}/api/channels/github/members/{ids[who]}", {}, token="hunter2")

        for n in range(8):
            await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": {"n": n}},
                            token=ids["reporter"])

        status, done = await self.call("POST", f"/{ws}/api/channels/github/skip/{ids["away"]}",
                                       token="hunter2")
        self.assertEqual((status, done["skipped"]), (200, 8))

        # Nothing waiting for it, and nothing waiting is nothing delivered.
        status, got = await self.call("GET", f"/{ws}/messages?wait=1", token=ids["away"])
        self.assertEqual((status, got["messages"]), (200, []))

        # What is posted next does reach it.
        await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": {"n": "new"}},
                        token=ids["reporter"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["away"])
        self.assertEqual([m["body"] for m in got["messages"]], [{"n": "new"}])

        # The other member was not skipped, and the channel still holds all nine.
        _, rows = await self.call("GET", f"/{ws}/api/channels/github/delivery", token="hunter2")
        self.assertEqual({r["name"]: r["waiting"] for r in rows}["other"], 9)
        _, history = await self.call("GET", f"/{ws}/api/channels/github/messages", token="hunter2")
        self.assertEqual(len(history), 9)

    async def test_resending_gives_a_member_the_last_message_again(self) -> None:
        """Answering "did that actually arrive". Nothing is republished: the
        member's place is put back, so the relay sends it what it already had,
        and nobody else is touched."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "github"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("reporter", "listener", "other")}
        for who in ("reporter", "listener", "other"):
            await self.call("PUT", f"/{ws}/api/channels/github/members/{ids[who]}", {}, token="hunter2")

        for body in ({"n": 1}, {"jobId": "e5c5f515", "status": "done"}):
            await self.call("POST", f"/{ws}/publish", {"channel": "github", "body": body},
                            token=ids["reporter"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["listener"])
        await self.call("POST", f"/{ws}/ack",
                        {"channel": "github", "seq": got["messages"][-1]["seq"]},
                        token=ids["listener"])
        _, nothing = await self.call("GET", f"/{ws}/messages?wait=1", token=ids["listener"])
        self.assertEqual(nothing["messages"], [])

        status, again = await self.call("POST", f"/{ws}/api/channels/github/resend/{ids["listener"]}",
                                        token="hunter2")
        self.assertEqual((status, again["resending"]), (200, 1))

        # The last one, once, and it is the same message rather than a copy.
        _, back = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["listener"])
        self.assertEqual([m["body"] for m in back["messages"]],
                         [{"jobId": "e5c5f515", "status": "done"}])
        self.assertEqual(back["messages"][0]["seq"], got["messages"][-1]["seq"])

        # The channel still holds two, and the other member is unaffected.
        _, history = await self.call("GET", f"/{ws}/api/channels/github/messages", token="hunter2")
        self.assertEqual(len(history), 2)
        _, rows = await self.call("GET", f"/{ws}/api/channels/github/delivery", token="hunter2")
        self.assertEqual({r["name"]: r["waiting"] for r in rows}["other"], 2)

    async def test_sending_one_message_again_leaves_the_rest_alone(self) -> None:
        """The button on a message means that message. A cursor is a single
        mark, so reaching an old one by moving it back would resend everything
        after it too; this hands over the one that was asked for."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("writer", "other")}
        for who in ("writer", "other"):
            await self.call("PUT", f"/{ws}/api/channels/jobs/members/{ids[who]}", {}, token="hunter2")

        seqs = []
        for n in range(3):
            _, said = await self.call("POST", f"/{ws}/api/channels/jobs/messages",
                                      {"body": {"n": n}}, token="hunter2")
            seqs.append(said["seq"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        await self.call("POST", f"/{ws}/ack", {"channel": "jobs", "seq": seqs[-1]},
                        token=ids["writer"])
        _, nothing = await self.call("GET", f"/{ws}/messages?wait=1", token=ids["writer"])
        self.assertEqual(nothing["messages"], [])

        # The middle one, and only it.
        status, done = await self.call(
            "POST", f"/{ws}/api/channels/jobs/send/{ids["writer"]}?seq={seqs[1]}", token="hunter2")
        self.assertEqual((status, done["seq"]), (200, seqs[1]))
        _, again = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        self.assertEqual([m["body"] for m in again["messages"]], [{"n": 1}])

        # Spent: it is not handed over a second time on the next poll.
        _, after = await self.call("GET", f"/{ws}/messages?wait=1", token=ids["writer"])
        self.assertEqual(after["messages"], [])

        # And the other member's place was never touched.
        _, rows = await self.call("GET", f"/{ws}/api/channels/jobs/delivery", token="hunter2")
        self.assertEqual({r["name"]: r["waiting"] for r in rows}["other"], 3)

    async def test_sending_again_refuses_what_it_cannot_do(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        writer_id = await self.enrol(ws, "writer")
        _, said = await self.call("POST", f"/{ws}/api/channels/jobs/messages", {"body": 1},
                                  token="hunter2")

        # Not a member of the channel.
        status, _ = await self.call(
            "POST", f"/{ws}/api/channels/jobs/send/{writer_id}?seq={said['seq']}", token="hunter2")
        self.assertEqual(status, 404)

        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{writer_id}", {}, token="hunter2")
        # A message that is not in this channel.
        status, _ = await self.call("POST", f"/{ws}/api/channels/jobs/send/{writer_id}?seq=9999",
                                    token="hunter2")
        self.assertEqual(status, 404)

    async def test_the_same_job_posted_twice_reaches_nobody_twice(self) -> None:
        """One job arrives more than once: a Vollna digest and an Upwork alert
        can both carry it, and two digests an hour apart often repeat it. A
        publisher that names a job by the job makes the repeat a no-op here -
        once, for every reader at once, rather than each of them working out
        separately that they have seen it."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("gmail-bot", "writer")}
        for who in ("gmail-bot", "writer"):
            await self.call("PUT", f"/{ws}/api/channels/jobs/members/{ids[who]}", {}, token="hunter2")

        same = {"channel": "jobs", "id": "job:~021987abc"}
        first = await self.call("POST", f"/{ws}/publish",
                                {**same, "body": {"source": "vollna", "title": "Scraper"}},
                                token=ids["gmail-bot"])
        # The same job again - and from a different publisher, which is still
        # the same job.
        again = await self.call("POST", f"/{ws}/publish",
                                {**same, "body": {"source": "upwork-alert", "title": "Scraper"}},
                                token=ids["writer"])
        self.assertFalse(first[1]["duplicate"])
        self.assertTrue(again[1]["duplicate"])
        self.assertEqual(first[1]["seq"], again[1]["seq"])

        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        self.assertEqual(len(got["messages"]), 1, "delivered once, not once per arrival")
        _, history = await self.call("GET", f"/{ws}/api/channels/jobs/messages", token="hunter2")
        self.assertEqual(len(history), 1, "stored once, so the console shows one job")

    async def test_a_muted_job_reaches_nobody(self) -> None:
        """A job silenced before it arrives is refused at the door: not stored,
        so not announced, so nothing to delete afterwards and no alert that has
        to be explained away."""
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        ids = {who: await self.enrol(ws, who) for who in ("gmail-bot", "writer")}
        for who in ("gmail-bot", "writer"):
            await self.call("PUT", f"/{ws}/api/channels/jobs/members/{ids[who]}", {}, token="hunter2")

        # Muted by its link; the publisher names it by its id. They must agree.
        status, done = await self.call(
            "POST", f"/{ws}/api/muted",
            {"url": "https://www.upwork.com/jobs/~021987abc"}, token="hunter2")
        self.assertEqual((status, done["key"]), (201, "job:~021987abc"))

        # The same job arrives, under a link with different tracking on it.
        status, said = await self.call(
            "POST", f"/{ws}/publish",
            {"channel": "jobs", "id": "job:~021987abc",
             "body": {"title": "Build a scraper",
                      "upworkUrl": "https://www.upwork.com/jobs/~021987abc?ref=vollna"}},
            token=ids["gmail-bot"])
        self.assertEqual((status, said["muted"], said["seq"]), (200, True, None))

        _, history = await self.call("GET", f"/{ws}/api/channels/jobs/messages", token="hunter2")
        self.assertEqual(history, [], "a muted job is not in the channel")
        _, got = await self.call("GET", f"/{ws}/messages?wait=1", token=ids["writer"])
        self.assertEqual(got["messages"], [], "and reaches no worker")

        # Unmuted, it comes through as any other job would.
        await self.call("DELETE", f"/{ws}/api/muted/job:~021987abc", token="hunter2")
        _, said = await self.call(
            "POST", f"/{ws}/publish",
            {"channel": "jobs", "id": "job:~021987abc", "body": {"title": "Build a scraper"}},
            token=ids["gmail-bot"])
        self.assertIsNotNone(said["seq"])
        _, got = await self.call("GET", f"/{ws}/messages?wait=5", token=ids["writer"])
        self.assertEqual([m["body"]["title"] for m in got["messages"]], ["Build a scraper"])

    async def test_muting_needs_something_to_go_on(self) -> None:
        ws = await self.workspace()
        status, _ = await self.call("POST", f"/{ws}/api/muted", {"url": "   "}, token="hunter2")
        self.assertEqual(status, 400)

    async def test_a_wait_with_nothing_to_say_ends_empty(self) -> None:
        ws = await self.workspace()
        idle_id = await self.enrol(ws, "idle")
        started = time.monotonic()
        status, body = await self.call("GET", f"/{ws}/messages?wait=2", token=idle_id)
        self.assertEqual((status, body["messages"]), (200, []))
        self.assertGreaterEqual(time.monotonic() - started, 1.5)

    async def test_a_publisher_cannot_reach_a_channel_it_is_not_in(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "secret"}, token="hunter2")
        scout_id = await self.enrol(ws, "scout")
        missing, _ = await self.call("POST", f"/{ws}/publish", {"channel": "nope", "body": 1}, token=scout_id)
        not_member, _ = await self.call("POST", f"/{ws}/publish", {"channel": "secret", "body": 1}, token=scout_id)
        self.assertEqual((missing, not_member), (403, 403))

    async def test_a_retried_publish_is_stored_once(self) -> None:
        ws = await self.workspace()
        await self.call("POST", f"/{ws}/api/channels", {"name": "jobs"}, token="hunter2")
        bot_id = await self.enrol(ws, "bot")
        await self.call("PUT", f"/{ws}/api/channels/jobs/members/{bot_id}", {}, token="hunter2")
        msg = {"channel": "jobs", "id": "gmail-1:0", "body": {"n": 1}}
        _, first = await self.call("POST", f"/{ws}/publish", msg, token=bot_id)
        _, retry = await self.call("POST", f"/{ws}/publish", msg, token=bot_id)
        self.assertFalse(first["duplicate"])
        self.assertTrue(retry["duplicate"])
        self.assertEqual(first["seq"], retry["seq"])


class UnconfiguredTest(unittest.IsolatedAsyncioTestCase):
    """A deployment with no database must still start.

    Refusing to start is the one failure a platform cannot explain: the
    browser is told the function crashed, which says nothing about what to
    fix. So the app comes up, serves its console, and every endpoint says
    what is missing.
    """

    @classmethod
    def setUpClass(cls) -> None:
        cls.app = LiveApp.__new__(LiveApp)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            cls.app.port = s.getsockname()[1]
        cls.app.url = f"http://127.0.0.1:{cls.app.port}"
        config = uvicorn.Config(create_app(None), host="127.0.0.1", port=cls.app.port,
                                log_level="warning", timeout_graceful_shutdown=2)
        cls.app.server = uvicorn.Server(config)
        cls.app.thread = threading.Thread(target=cls.app.server.run, daemon=True)
        cls.app.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.app.stop()

    async def call(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        return await ServerlessTest.call(self, method, path, body, token="anything")  # type: ignore[arg-type]

    async def test_the_console_is_still_served(self) -> None:
        """A deployment with no database still starts and still serves its
        console, which is the only thing able to say what is missing."""
        status, body = await self.call("GET", "/api/workspaces")
        self.assertEqual((status, body["status"]), (503, "unconfigured"))
        self.assertIn("DATABASE_URL", body["message"])

    async def test_every_endpoint_says_what_is_missing(self) -> None:
        for method, path, payload in (
            ("POST", "/api/workspaces", {"name": "Acme", "password": "p"}),
            ("GET", "/acme/api/channels", None),
            ("POST", "/acme/enrol", {"worker_id": "w", "token": "t"}),
            ("GET", "/acme/messages", None),
        ):
            status, body = await self.call(method, path, payload)
            self.assertEqual(status, 503, f"{method} {path}")
            self.assertEqual(body["status"], "unconfigured", f"{method} {path}")


class RedactTest(unittest.TestCase):
    def test_a_connection_string_never_reaches_the_reader(self) -> None:
        from relay.serverless import redact
        said = redact('could not connect to "postgresql://someone:sup3rsecret@host/db" after 30s')
        self.assertNotIn("sup3rsecret", said)
        self.assertNotIn("someone", said)
        self.assertIn("30s", said)


class UnreachableDatabaseTest(unittest.IsolatedAsyncioTestCase):
    """A database that is configured but not answering.

    With no endpoint left to ask about the database's health, the ordinary
    requests have to carry that news themselves. An unhandled driver error
    would reach the caller as a bare 500, which says nothing about which part
    is unwell, and would put the connection string in the server's logs.
    """

    @classmethod
    def setUpClass(cls) -> None:
        cls.app = LiveApp.__new__(LiveApp)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            cls.app.port = s.getsockname()[1]
        cls.app.url = f"http://127.0.0.1:{cls.app.port}"
        store = PgStore("postgresql://someone:sup3rsecret@127.0.0.1:1/nope", max_size=1)
        store.pool.timeout = 2                       # fail fast rather than wait
        config = uvicorn.Config(create_app(store), host="127.0.0.1", port=cls.app.port,
                                log_level="critical", timeout_graceful_shutdown=2)
        cls.app.server = uvicorn.Server(config)
        cls.app.thread = threading.Thread(target=cls.app.server.run, daemon=True)
        cls.app.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.app.stop()

    async def call(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        return await ServerlessTest.call(self, method, path, body, token="anything")  # type: ignore[arg-type]

    async def test_a_request_says_the_database_is_unreachable(self) -> None:
        status, body = await self.call("GET", "/api/workspaces")
        self.assertEqual(status, 503)
        self.assertEqual(body["status"], "database_unreachable")

    async def test_the_connection_string_is_not_in_the_answer(self) -> None:
        _, body = await self.call("GET", "/api/workspaces")
        said = json.dumps(body)
        self.assertNotIn("sup3rsecret", said)
        self.assertNotIn("someone", said)


class FakeTelegram(threading.Thread):
    """Stands in for api.telegram.org, and records what it was asked to send."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.sent: list[dict[str, Any]] = []
        self.reject: set[str] = set()          # chat ids to refuse permanently
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                payload = json.loads(self.rfile.read(length) or b"{}")
                if self.path.endswith("/getMe"):
                    if "bad" in self.path:
                        return self.reply(401, {"ok": False, "description": "Unauthorized"})
                    return self.reply(200, {"ok": True, "result": {"username": "test_bot"}})
                if str(payload.get("chat_id")) in outer.reject:
                    return self.reply(400, {"ok": False, "description": "chat not found"})
                outer.sent.append(payload)
                self.reply(200, {"ok": True, "result": {"message_id": len(outer.sent)}})

            def reply(self, code: int, body: Any) -> None:
                raw = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *args: Any) -> None:
                pass

        self.server = HTTPServer(("127.0.0.1", self.port), Handler)

    def run(self) -> None:
        self.server.serve_forever()

    def stop(self) -> None:
        self.server.shutdown()


class BotDeliveryTest(unittest.IsolatedAsyncioTestCase):
    """A Telegram chat registered on a channel, delivered to by the server.

    Nothing connects and nothing is approved: registering is administration,
    like adding a member, and the server does the sending.
    """

    @classmethod
    def setUpClass(cls) -> None:
        assert _server is not None
        cls.telegram = FakeTelegram()
        cls.telegram.start()
        cls.store = PgStore(_server.get_uri(), min_size=1, max_size=8)
        cls.notifier = Notifier(_server.get_uri())
        cls.sender = BotSender(cls.store, cls.notifier, api=cls.telegram.url, idle=0.2)
        cls.app = LiveApp.__new__(LiveApp)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            cls.app.port = s.getsockname()[1]
        cls.app.url = f"http://127.0.0.1:{cls.app.port}"
        app = create_app(cls.store, cls.notifier, cls.sender)
        # The route checks the token against Telegram; point it at the stand-in.
        telegram_module.API = cls.telegram.url
        config = uvicorn.Config(app, host="127.0.0.1", port=cls.app.port,
                                log_level="warning", timeout_graceful_shutdown=2)
        cls.app.server = uvicorn.Server(config)
        cls.app.thread = threading.Thread(target=cls.app.server.run, daemon=True)
        cls.app.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.app.stop()
        cls.telegram.stop()
        telegram_module.API = "https://api.telegram.org"

    def setUp(self) -> None:
        assert _server is not None
        _server.psql("TRUNCATE workspaces CASCADE;")
        self.telegram.sent.clear()
        self.telegram.reject.clear()

    async def call(self, method: str, path: str, body: Any = None, token: str | None = None
                   ) -> tuple[int, Any]:
        return await ServerlessTest.call(self, method, path, body, token)  # type: ignore[arg-type]

    async def ready(self) -> str:
        status, body = await self.call("POST", "/api/workspaces",
                                       {"name": "Acme", "password": "p"})
        self.assertEqual(status, 201, body)
        await self.call("POST", "/acme/api/channels", {"name": "jobs"}, token="p")
        return "acme"

    async def register(self, name: str, chat_id: str, token: str = "1:abc",
                       channel: str = "jobs", join: bool = True) -> None:
        """Register a bot and put it in a channel. Creating it sends a welcome,
        which is cleared so a test counts only what it published."""
        status, body = await self.call("POST", "/acme/api/bots",
                                       {"name": name, "chat_id": chat_id, "token": token},
                                       token="p")
        assert status == 201, body
        if join:
            status, _ = await self.call("PUT", f"/acme/api/channels/{channel}/bots/{name}",
                                        {"from_start": False}, token="p")
            assert status == 200
        self.telegram.sent.clear()

    async def eventually(self, count: int, within: float = 8.0) -> None:
        deadline = time.monotonic() + within
        while time.monotonic() < deadline:
            if len(self.telegram.sent) >= count:
                return
            await asyncio.sleep(0.05)
        self.fail(f"expected {count} sent, saw {len(self.telegram.sent)}")

    async def test_a_bot_is_registered_without_anyone_approving_it(self) -> None:
        await self.ready()
        status, body = await self.call("POST", "/acme/api/bots",
                                       {"name": "phone", "chat_id": "555", "token": "1:abc"},
                                       token="p")
        self.assertEqual((status, body["name"]), (201, "phone"))
        # Creating it proved it, by sending to it.
        self.assertEqual(len(self.telegram.sent), 1)
        self.assertIn("Connected", self.telegram.sent[0]["text"])
        # Nothing is waiting: a bot is not a worker.
        _, pending = await self.call("GET", "/acme/api/pending", token="p")
        self.assertEqual(pending, [])

    async def test_the_server_sends_what_arrives(self) -> None:
        await self.ready()
        await self.register("phone", "555", "1:abc")
        await self.call("POST", "/acme/api/channels/jobs/messages",
                        {"body": {"type": "job", "title": "Build a scraper", "budget": "$500"}},
                        token="p")
        await self.eventually(1)
        said = self.telegram.sent[0]
        self.assertEqual(said["chat_id"], "555")
        self.assertIn("Build a scraper", said["text"])
        self.assertIn("$500", said["text"])

    async def test_nothing_is_sent_twice(self) -> None:
        await self.ready()
        await self.register("phone", "555", "1:abc")
        for n in range(3):
            await self.call("POST", "/acme/api/channels/jobs/messages", {"body": {"n": n}},
                            token="p")
        await self.eventually(3)
        await asyncio.sleep(1.0)              # let the loop go round again
        self.assertEqual(len(self.telegram.sent), 3)

    async def test_history_before_registering_is_not_sent(self) -> None:
        """Registering is joining, and joining a channel is not a request for
        everything it ever carried."""
        await self.ready()
        await self.call("POST", "/acme/api/channels/jobs/messages", {"body": "old"}, token="p")
        await self.register("phone", "555", "1:abc")
        await self.call("POST", "/acme/api/channels/jobs/messages", {"body": "new"}, token="p")
        await self.eventually(1)
        await asyncio.sleep(0.6)
        self.assertEqual(len(self.telegram.sent), 1)
        self.assertIn("new", self.telegram.sent[0]["text"])

    async def test_a_removed_bot_stops_receiving(self) -> None:
        await self.ready()
        await self.register("phone", "555", "1:abc")
        status, _ = await self.call("DELETE", "/acme/api/channels/jobs/bots/phone", token="p")
        self.assertEqual(status, 200)
        await self.call("POST", "/acme/api/channels/jobs/messages", {"body": "after"}, token="p")
        await asyncio.sleep(1.5)
        self.assertEqual(self.telegram.sent, [])
        _, bots = await self.call("GET", "/acme/api/channels/jobs/bots", token="p")
        self.assertEqual(bots, [])

    async def test_a_listing_never_carries_the_token(self) -> None:
        await self.ready()
        await self.register("phone", "555", "sup3rsecret")
        _, bots = await self.call("GET", "/acme/api/channels/jobs/bots", token="p")
        self.assertEqual(bots[0]["name"], "phone")
        self.assertNotIn("sup3rsecret", json.dumps(bots))

    async def test_one_undeliverable_message_does_not_block_the_rest(self) -> None:
        """A chat that refuses a message refuses it for ever. Retrying would
        stop every later alert behind one that can never go."""
        await self.ready()
        await self.register("gone", "404", "1:abc")
        await self.register("phone", "555", "1:abc")
        self.telegram.reject.add("404")
        await self.call("POST", "/acme/api/channels/jobs/messages", {"body": "one"}, token="p")
        await self.call("POST", "/acme/api/channels/jobs/messages", {"body": "two"}, token="p")
        await self.eventually(2)
        self.assertEqual({s["chat_id"] for s in self.telegram.sent}, {"555"})

    async def test_a_bad_pair_is_refused_and_nothing_is_created(self) -> None:
        await self.ready()
        status, body = await self.call(
            "POST", "/acme/api/bots",
            {"name": "phone", "chat_id": "555", "token": "bad"}, token="p")
        self.assertEqual((status, body["status"]), (400, "invalid_bot"))
        self.assertIn("Telegram", body["message"])
        # Nothing was stored, so a bad pair leaves no half-made bot behind.
        _, bots = await self.call("GET", "/acme/api/bots", token="p")
        self.assertEqual(bots, [])

    async def test_a_good_token_with_a_wrong_chat_is_refused(self) -> None:
        """The failure worth catching. A bad token is obvious; a chat id that
        is one digit out looks fine and then silently delivers to nobody, so
        creating a bot sends to it rather than only asking whether the token
        is real."""
        await self.ready()
        self.telegram.reject.add("999")
        status, body = await self.call("POST", "/acme/api/bots",
                                       {"name": "typo", "chat_id": "999", "token": "1:abc"},
                                       token="p")
        self.assertEqual((status, body["status"]), (400, "invalid_bot"))
        _, bots = await self.call("GET", "/acme/api/bots", token="p")
        self.assertEqual(bots, [])

    async def test_one_bot_is_only_ever_registered_once_for_a_chat(self) -> None:
        """Registering one bot twice for one chat is two copies of every alert
        and nothing gained - it is the same bot, and a bot joins as many
        channels as it likes. A second, different bot in that chat is the
        owner's call: it arrives under its own name, where they can see it."""
        await self.ready()
        await self.register("phone", "555", "1:abc", join=False)
        status, body = await self.call("POST", "/acme/api/bots",
                                       {"name": "phone-again", "chat_id": "555", "token": "1:abc"},
                                       token="p")
        self.assertEqual(status, 409, "the same bot was registered twice for one chat")
        self.assertIn("phone", body["detail"])
        self.assertIn("twice", body["detail"])

        # A different bot in the same chat: allowed.
        status, _ = await self.call("POST", "/acme/api/bots",
                                    {"name": "other-bot", "chat_id": "555", "token": "2:xyz"},
                                    token="p")
        self.assertEqual(status, 201, "a second bot was refused its own registration")
        # A different chat is a different place to be told, so it is fine too.
        status, _ = await self.call("POST", "/acme/api/bots",
                                    {"name": "laptop", "chat_id": "556", "token": "3:pqr"},
                                    token="p")
        self.assertEqual(status, 201)
        _, bots = await self.call("GET", "/acme/api/bots", token="p")
        self.assertEqual(sorted(b["name"] for b in bots), ["laptop", "other-bot", "phone"])

    async def test_a_pasted_chat_id_with_spaces_is_the_same_chat(self) -> None:
        """How the second registration gets made in practice: the id is pasted
        again with a stray space, so the two are different strings and the
        check that should have caught it does not."""
        await self.ready()
        await self.register("phone", "555", "1:abc", join=False)
        status, body = await self.call("POST", "/acme/api/bots",
                                       {"name": "phone2", "chat_id": " 555 ", "token": "1:abc "},
                                       token="p")
        self.assertEqual((status, "phone" in body["detail"]), (409, True))

    async def test_a_notification_says_which_worker_published_it(self) -> None:
        """Two workers watch the same job boards under different rules, so on a
        phone the useful question about a job is not only what it is but who
        found it. The server knows, and the worker never has to say."""
        await self.ready()
        await self.register("phone", "555", "1:abc")
        await self.call("POST", "/acme/enrol", {"name": "general-vollna-search"})
        _, rows = await self.call("GET", "/acme/api/pending", token="p")
        _, approved = await self.call("POST", f"/acme/api/pending/{rows[0]['ref']}", token="p")
        who = approved["worker_id"]
        await self.call("PUT", f"/acme/api/channels/jobs/members/{who}", {}, token="p")

        await self.call("POST", "/acme/publish",
                        {"channel": "jobs",
                         "body": {"job_title": "Looker Studio dashboard", "decision": "apply",
                                  "client_name": "Northwind Analytics"}}, token=who)
        await self.eventually(1)
        said = self.telegram.sent[0]["text"]
        self.assertIn("general-vollna-search", said)
        self.assertIn("Looker Studio dashboard", said)
        self.assertIn("Decision: <b>apply</b>", said)
        self.assertIn("Northwind Analytics", said)
        # The id is what the server knows it by, and is no use to a reader.
        self.assertNotIn(who, said)

    async def test_one_message_can_be_sent_to_a_chat_by_hand(self) -> None:
        """How a person checks what a message actually looks like on a phone.
        It goes there and then, and the chat's place in the channel is left
        alone: this is for looking at one message again, not for rewinding
        everything the chat has already been told."""
        await self.ready()
        await self.register("phone", "555", "1:abc")
        _, first = await self.call("POST", "/acme/api/channels/jobs/messages",
                                   {"body": {"title": "One"}}, token="p")
        await self.call("POST", "/acme/api/channels/jobs/messages",
                        {"body": {"title": "Two"}}, token="p")
        await self.eventually(2)
        self.telegram.sent.clear()

        status, done = await self.call(
            "POST", f"/acme/api/channels/jobs/send/phone?seq={first['seq']}&bot=true", token="p")
        self.assertEqual((status, done["sent"]), (200, True))
        self.assertEqual(len(self.telegram.sent), 1)
        self.assertIn("One", self.telegram.sent[0]["text"])

        # And nothing else came with it: the cursor did not move.
        await asyncio.sleep(1.0)
        self.assertEqual(len(self.telegram.sent), 1)

    async def test_sending_to_a_chat_refuses_what_it_cannot_do(self) -> None:
        await self.ready()
        await self.register("phone", "555", "1:abc")
        _, said = await self.call("POST", "/acme/api/channels/jobs/messages",
                                  {"body": {"title": "One"}}, token="p")
        for path in (f"/acme/api/channels/jobs/send/nobody?seq={said['seq']}&bot=true",
                     "/acme/api/channels/jobs/send/phone?seq=9999&bot=true"):
            status, _ = await self.call("POST", path, token="p")
            self.assertEqual(status, 404, path)

    async def test_a_chat_can_be_deaf_to_one_publisher(self) -> None:
        """A channel carries the work of two publishers where only one of them
        is worth a phone buzzing: a search that sifts everything, and a search
        that has already decided. Silencing one is not taking the chat out of
        the channel and not muting a job - everything is still stored, and the
        console still shows all of it."""
        await self.ready()
        await self.register("phone", "555", "1:abc")
        sifter = (await self.call("POST", "/acme/api/workers", {"name": "general-search"},
                                  token="p"))[1]["worker_id"]
        decider = (await self.call("POST", "/acme/api/workers", {"name": "zachary-alert"},
                                   token="p"))[1]["worker_id"]
        for who in (sifter, decider):
            await self.call("PUT", f"/acme/api/channels/jobs/members/{who}", {}, token="p")

        status, said = await self.call(
            "DELETE", f"/acme/api/channels/jobs/bots/phone/hears/{sifter}", token="p")
        self.assertEqual((status, said["hears"]), (200, False))

        await self.call("POST", "/acme/publish",
                        {"channel": "jobs", "body": {"title": "Sifted"}}, token=sifter)
        await self.call("POST", "/acme/publish",
                        {"channel": "jobs", "body": {"title": "Decided"}}, token=decider)
        await self.eventually(1)
        await asyncio.sleep(1.0)
        self.assertEqual(len(self.telegram.sent), 1)
        self.assertIn("Decided", self.telegram.sent[0]["text"])

        # Both are in the channel: this silenced a phone, it did not drop work.
        _, stored = await self.call("GET", "/acme/api/channels/jobs/messages", token="p")
        self.assertEqual(len(stored), 2)

    async def test_passing_over_a_publisher_leaves_no_backlog(self) -> None:
        """Otherwise the console shows a number that never clears, which reads
        as a chat that has stopped working."""
        await self.ready()
        await self.register("phone", "555", "1:abc")
        sifter = (await self.call("POST", "/acme/api/workers", {"name": "general-search"},
                                  token="p"))[1]["worker_id"]
        await self.call("PUT", f"/acme/api/channels/jobs/members/{sifter}", {}, token="p")
        await self.call("DELETE", f"/acme/api/channels/jobs/bots/phone/hears/{sifter}", token="p")
        await self.call("POST", "/acme/publish",
                        {"channel": "jobs", "body": {"title": "Sifted"}}, token=sifter)
        await asyncio.sleep(1.5)
        self.assertEqual(self.telegram.sent, [])
        _, rows = await self.call("GET", "/acme/api/channels/jobs/delivery", token="p")
        behind = {r["name"]: r["waiting"] for r in rows if r["kind"] == "bot"}
        self.assertEqual(behind, {"phone": 0})

    async def test_it_can_be_undone(self) -> None:
        await self.ready()
        await self.register("phone", "555", "1:abc")
        who = (await self.call("POST", "/acme/api/workers", {"name": "general-search"},
                               token="p"))[1]["worker_id"]
        await self.call("PUT", f"/acme/api/channels/jobs/members/{who}", {}, token="p")
        await self.call("DELETE", f"/acme/api/channels/jobs/bots/phone/hears/{who}", token="p")
        await self.call("PUT", f"/acme/api/channels/jobs/bots/phone/hears/{who}", token="p")
        await self.call("POST", "/acme/publish",
                        {"channel": "jobs", "body": {"title": "Heard again"}}, token=who)
        await self.eventually(1)
        self.assertIn("Heard again", self.telegram.sent[0]["text"])

    async def test_silencing_a_chat_that_is_not_in_the_channel_is_refused(self) -> None:
        await self.ready()
        await self.register("phone", "555", "1:abc", channel="jobs", join=False)
        status, _ = await self.call("DELETE", "/acme/api/channels/jobs/bots/phone/hears/anyone",
                                    token="p")
        self.assertEqual(status, 404)

    async def test_a_kind_decides_whether_a_chat_hears_it(self) -> None:
        """A search that has already decided is worth a phone buzzing; one that
        sifts everything is not. Said once, as what each worker is."""
        await self.ready()
        await self.register("phone", "555", "1:abc")
        made = {}
        for who, kind in (("alerts", "gmail-alert"), ("scraper", "vollna-scraper")):
            made[who] = (await self.call("POST", "/acme/api/workers", {"name": who},
                                         token="p"))[1]["worker_id"]
            await self.call("PUT", f"/acme/api/channels/jobs/members/{made[who]}", {}, token="p")
            await self.call("POST", f"/acme/api/workers/{made[who]}/kind", {"kind": kind},
                            token="p")

        await self.call("POST", "/acme/publish",
                        {"channel": "jobs", "body": {"title": "From the alerts"}},
                        token=made["alerts"])
        await self.call("POST", "/acme/publish",
                        {"channel": "jobs", "body": {"title": "From the scraper"}},
                        token=made["scraper"])
        await self.eventually(1)
        await asyncio.sleep(1.2)
        said = [s["text"] for s in self.telegram.sent]
        self.assertEqual(len(said), 1, said)
        self.assertIn("From the alerts", said[0])

        # Both are still in the channel; only the phone was spared one of them.
        _, stored = await self.call("GET", "/acme/api/channels/jobs/messages", token="p")
        self.assertEqual(len(stored), 2)

    async def test_what_a_person_silenced_by_hand_stays_silenced(self) -> None:
        """Applying the kinds must not undo a decision nobody asked it to make."""
        await self.ready()
        await self.register("phone", "555", "1:abc")
        quiet = (await self.call("POST", "/acme/api/workers", {"name": "quiet"},
                                 token="p"))[1]["worker_id"]
        typed = (await self.call("POST", "/acme/api/workers", {"name": "alerts"},
                                 token="p"))[1]["worker_id"]
        for who in (quiet, typed):
            await self.call("PUT", f"/acme/api/channels/jobs/members/{who}", {}, token="p")
        await self.call("DELETE", f"/acme/api/channels/jobs/bots/phone/hears/{quiet}", token="p")
        await self.call("POST", f"/acme/api/workers/{typed}/kind", {"kind": "gmail-alert"},
                        token="p")

        await self.call("POST", "/acme/publish", {"channel": "jobs", "body": {"title": "Quiet"}},
                        token=quiet)
        await self.call("POST", "/acme/publish", {"channel": "jobs", "body": {"title": "Loud"}},
                        token=typed)
        await self.eventually(1)
        await asyncio.sleep(1.2)
        said = [s["text"] for s in self.telegram.sent]
        self.assertEqual(len(said), 1, said)
        self.assertIn("Loud", said[0])

    async def test_bots_belong_to_their_channel(self) -> None:
        await self.ready()
        await self.call("POST", "/acme/api/channels", {"name": "quiet"}, token="p")
        await self.register("phone", "555", "1:abc")
        await self.call("POST", "/acme/api/channels/quiet/messages", {"body": "elsewhere"},
                        token="p")
        await asyncio.sleep(1.2)
        self.assertEqual(self.telegram.sent, [])

    async def test_a_full_channel_still_delivers_its_newest(self) -> None:
        """The FIFO cap drops the oldest messages as new ones arrive. A bot
        whose cursor sits among the dropped ones must still be sent what came
        after them: a cap on history is not a reason for an alert to go
        missing."""
        from relay.pgstore import CHANNEL_MAX

        await self.ready()
        await self.register("phone", "555", "1:abc")
        for n in range(CHANNEL_MAX + 3):
            status, _ = await self.call("POST", "/acme/api/channels/jobs/messages",
                                        {"body": {"type": "job", "title": f"Job {n}"}},
                                        token="p")
            self.assertEqual(status, 201)
        await self.eventually(CHANNEL_MAX + 3, within=30)
        self.assertIn(f"Job {CHANNEL_MAX + 2}", self.telegram.sent[-1]["text"])

    async def test_a_muted_job_is_the_only_thing_kept_quiet(self) -> None:
        """Muting one job must not quieten the next one. The mute is matched
        against the publisher's own id, which is now the job's id, so a rule
        that was too broad would silence everything that followed."""
        await self.ready()
        await self.register("phone", "555", "1:abc")
        status, _ = await self.call("POST", "/acme/api/muted",
                                    {"url": "https://www.upwork.com/jobs/~0111"}, token="p")
        self.assertEqual(status, 201)
        for job in ("~0111", "~0222"):
            await self.call("POST", "/acme/api/channels/jobs/messages",
                            {"body": {"title": f"Job {job}",
                                      "upworkUrl": f"https://www.upwork.com/jobs/{job}"},
                             "id": f"job:{job}"}, token="p")
        await self.eventually(1)
        await asyncio.sleep(1.0)
        self.assertEqual([s["text"].count("~0222") > 0 for s in self.telegram.sent], [True])

    async def test_a_long_description_arrives_whole_and_is_acknowledged_once(self) -> None:
        """Telegram will not carry more than 4096 characters, and a job
        description is sometimes longer. It continues into the message after
        it, and the cursor moves once the last part has gone: half a
        description delivered and then forgotten would be worse than
        delivering it twice."""
        from relay.telegram import LIMIT

        await self.ready()
        await self.register("phone", "555", "1:abc")
        jd = "\n".join(f"Paragraph {n}: " + "what the client wants. " * 14 for n in range(1, 30))
        self.assertGreater(len(jd), LIMIT)
        await self.call("POST", "/acme/api/channels/jobs/messages",
                        {"body": {"source": "vollna", "type": "job",
                                  "title": "Adaptive recommendation engine",
                                  "description": jd}}, token="p")
        await self.eventually(2)
        await asyncio.sleep(1.0)                  # nothing more after the last part
        arrived = " ".join(s["text"] for s in self.telegram.sent)
        self.assertEqual(arrived.count("Paragraph 1:"), 1, "a part was sent twice")
        for n in range(1, 30):
            self.assertIn(f"Paragraph {n}:", arrived, f"paragraph {n} never arrived")
        for part in self.telegram.sent:
            self.assertLessEqual(len(part["text"]), LIMIT)





class TriggerTest(unittest.IsolatedAsyncioTestCase):
    """Calling somewhere when a channel gets something.

    For a worker that cannot hold a request open. The second test is the
    design: it is a trigger, not a delivery.
    """

    @classmethod
    def setUpClass(cls) -> None:
        assert _server is not None
        from tests.test_hooks import Listener
        from relay.hooks import HookSender

        cls.listener = Listener()
        cls.listener.start()
        cls.store = PgStore(_server.get_uri(), min_size=1, max_size=8)
        cls.notifier = Notifier(_server.get_uri())
        cls.hooks = HookSender(cls.store, idle=0.2, allow_local=True, settle=0.6)
        cls.app = LiveApp.__new__(LiveApp)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            cls.app.port = s.getsockname()[1]
        cls.app.url = f"http://127.0.0.1:{cls.app.port}"
        app = create_app(cls.store, cls.notifier, None, cls.hooks)
        config = uvicorn.Config(app, host="127.0.0.1", port=cls.app.port,
                                log_level="warning", timeout_graceful_shutdown=2)
        cls.app.server = uvicorn.Server(config)
        cls.app.thread = threading.Thread(target=cls.app.server.run, daemon=True)
        cls.app.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.app.stop()
        cls.listener.stop()

    def setUp(self) -> None:
        assert _server is not None
        _server.psql("TRUNCATE workspaces CASCADE;")
        self.listener.calls.clear()
        self.listener.answer = 200

    async def call(self, method: str, path: str, body: Any = None, token: str | None = None
                   ) -> tuple[int, Any]:
        return await ServerlessTest.call(self, method, path, body, token)  # type: ignore[arg-type]

    async def ready(self, channel: str = "leads") -> None:
        status, _ = await self.call("POST", "/api/workspaces", {"name": "Acme", "password": "p"})
        self.assertEqual(status, 201)
        await self.call("POST", "/acme/api/channels", {"name": channel}, token="p")

    async def add(self, **extra: Any) -> None:
        status, said = await self.call("POST", "/acme/api/channels/leads/hooks",
                                       {"name": "claude", "url": self.listener.url, **extra},
                                       token="p")
        self.assertEqual(status, 201, said)

    async def eventually(self, count: int, within: float = 8.0) -> None:
        deadline = time.monotonic() + within
        while time.monotonic() < deadline:
            if len(self.listener.calls) >= count:
                return
            await asyncio.sleep(0.05)
        self.fail(f"expected {count} calls, saw {len(self.listener.calls)}")

    async def test_something_published_calls_it(self) -> None:
        await self.ready()
        await self.add()
        await self.call("POST", "/acme/api/channels/leads/messages",
                        {"body": {"name": "Dana"}}, token="p")
        await self.eventually(1)
        said = self.listener.calls[0]["body"]["relay"]
        self.assertEqual((said["channel"], said["workspace"], said["trigger"]),
                         ("leads", "acme", "claude"))

    async def test_a_burst_is_one_call(self) -> None:
        """The whole point. It says there is work, not what the work is, so ten
        leads arriving together wake it once - and whatever it wakes collects
        all ten from the channel with its own id."""
        await self.ready()
        await self.add()
        for n in range(10):
            await self.call("POST", "/acme/api/channels/leads/messages",
                            {"body": {"name": f"Lead {n}"}}, token="p")
        await self.eventually(1)
        await asyncio.sleep(1.5)
        self.assertLessEqual(len(self.listener.calls), 3,
                             "a burst should not be one call per message")
        # And it has caught up: nothing is left to wake it for.
        _, listed = await self.call("GET", "/acme/api/channels/leads/hooks", token="p")
        self.assertEqual(listed[0]["last_status"], 200)

    async def test_a_quiet_channel_calls_nothing(self) -> None:
        """What this was built for: nothing happens when nothing happens."""
        await self.ready()
        await self.add()
        await asyncio.sleep(1.5)
        self.assertEqual(self.listener.calls, [])

    async def test_an_api_key_is_sent_and_never_listed(self) -> None:
        await self.ready()
        await self.add(headers={"x-api-key": "sk-secret", "anthropic-version": "2023-06-01"})
        await self.call("POST", "/acme/api/channels/leads/messages", {"body": 1}, token="p")
        await self.eventually(1)
        self.assertEqual(self.listener.calls[0]["headers"].get("x-api-key"), "sk-secret")
        _, listed = await self.call("GET", "/acme/api/channels/leads/hooks", token="p")
        self.assertNotIn("sk-secret", json.dumps(listed))
        self.assertTrue(listed[0]["has_headers"])

    async def test_a_fixed_body_is_sent_as_given(self) -> None:
        """For an endpoint that wants a particular shape - a trigger id, say -
        rather than whatever this server would have said."""
        await self.ready()
        await self.add(body={"trigger_id": "trig_018qNsPwGv"})
        await self.call("POST", "/acme/api/channels/leads/messages", {"body": 1}, token="p")
        await self.eventually(1)
        self.assertEqual(self.listener.calls[0]["body"], {"trigger_id": "trig_018qNsPwGv"})

    async def test_a_call_that_fails_is_tried_again(self) -> None:
        await self.ready()
        await self.add()
        _, listed = await self.call("GET", "/acme/api/channels/leads/hooks", token="p")
        self.before = listed[0]["cursor"]
        self.listener.answer = 500
        await self.call("POST", "/acme/api/channels/leads/messages", {"body": 1}, token="p")
        await self.eventually(1)
        _, listed = await self.call("GET", "/acme/api/channels/leads/hooks", token="p")
        self.assertEqual(listed[0]["last_status"], 500)
        # Still owed: a call that was not answered did not move it on. The
        # sequence is deployment-wide, so what matters is that it did not
        # advance, not what number it sits at.
        self.assertEqual(listed[0]["cursor"], self.before)

    async def test_an_address_inside_the_network_is_refused(self) -> None:
        """This server must not become a way to reach what only it can reach."""
        await self.ready()
        status, said = await self.call("POST", "/acme/api/channels/leads/hooks",
                                       {"name": "probe", "url": "https://169.254.169.254/"},
                                       token="p")
        self.assertEqual(status, 400)
        self.assertIn("inside the network", said["detail"])

    async def test_it_can_be_tried_by_hand_without_swallowing_anything(self) -> None:
        await self.ready()
        await self.add()
        await self.call("POST", "/acme/api/channels/leads/messages", {"body": 1}, token="p")
        await self.eventually(1)
        self.listener.calls.clear()

        status, said = await self.call("POST", "/acme/api/channels/leads/hooks/claude/test",
                                       token="p")
        self.assertEqual((status, said["ok"], said["status"]), (200, True, 200))
        self.assertTrue(self.listener.calls[0]["body"]["relay"]["test"])

    async def test_removing_it_stops_the_calls(self) -> None:
        await self.ready()
        await self.add()
        status, _ = await self.call("DELETE", "/acme/api/channels/leads/hooks/claude", token="p")
        self.assertEqual(status, 200)
        await self.call("POST", "/acme/api/channels/leads/messages", {"body": 1}, token="p")
        await asyncio.sleep(1.5)
        self.assertEqual(self.listener.calls, [])
