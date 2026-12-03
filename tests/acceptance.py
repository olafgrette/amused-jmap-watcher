"""Exercise the built watcher with a local HTTPS JMAP server and a real AMuseD broker."""

import asyncio
import json
import os
import sqlite3
import ssl
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from amused.broker import serve_local
from amused.operator_api import OperatorAPI
from amused.providers import ProviderRegistry

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "target/release/amused-jmap-watcher"
CHAT = "615a0a92-b1ec-446a-860e-7861394ffe8d"
ACCOUNT = "me@example.test"
MAIL = "urn:ietf:params:jmap:mail"
CORE = "urn:ietf:params:jmap:core"


class MailServer:
    """Cap snapshot pages at two. Each revision holds (email ID, mailbox, thread)."""

    def __init__(self):
        self.revisions = [[("old1", "I", "old"), ("old2", "I", "old"), ("old3", "I", "old")]]
        self.change_page = False
        self.expired = False
        self.mismatch = False
        self.delta_gate = None
        self.delta_http_status = 200
        self.delta_error = None
        self.mailbox_limit = 100
        self.mailbox_revision = 0
        self.counts_changing = False
        self.boxes = [
            {"id": "I", "name": "Courrier entrant", "parentId": None, "role": "inbox"},
            {"id": "W", "name": "Work", "parentId": None, "role": None},
            {"id": "F", "name": "Alerts", "parentId": "W", "role": None},
        ]
        self.deltas = True
        self.include_total = True
        self.calls = []
        self.errors = []
        self.api_path = "/advertised/api"
        self.session_redirect = None
        self.requests = []

    async def start(self, cert, key):
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        server = await asyncio.start_server(self.serve, "127.0.0.1", 0, ssl=tls)
        self.url = f"https://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        return server

    async def serve(self, reader, writer):
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("ascii").split("\r\n")
            verb, path, _ = head[0].split()
            self.requests.append((verb, path))
            headers = {
                key.lower(): value.strip()
                for key, value in (line.split(":", 1) for line in head[1:] if line)
            }
            assert headers["authorization"] == "Bearer fixture-credential"
            assert "application/json" in headers["accept"]
            http_status = 200
            if verb == "GET":
                if path == "/discovery" and self.session_redirect:
                    writer.write(
                        f"HTTP/1.1 302 Found\r\nLocation: {self.session_redirect}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode()
                    )
                    await writer.drain()
                    return
                assert path in {"/discovery", "/session"}
                response = {
                    "capabilities": {CORE: {"maxObjectsInGet": self.mailbox_limit}, MAIL: {}},
                    "accounts": {"A": {"name": ACCOUNT, "accountCapabilities": {MAIL: {}}}},
                    "apiUrl": self.url + self.api_path,
                    "state": "session-1",
                }
            else:
                assert verb == "POST" and path == self.api_path
                body = json.loads(await reader.readexactly(int(headers["content-length"])))
                assert set(body["using"]) == {CORE, MAIL}
                ((method, args, tag),) = body["methodCalls"]
                self.calls.append((method, args))
                if method == "Email/queryChanges":
                    if self.delta_gate is not None:
                        await self.delta_gate.wait()
                    http_status = self.delta_http_status
                name, value = self.method(method, args)
                response = {
                    "sessionState": "session-1",
                    "methodResponses": [[name, value, tag]],
                }
            data = json.dumps(response).encode()
            writer.write(
                f"HTTP/1.1 {http_status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {len(data)}\r\nConnection: close\r\n\r\n".encode()
                + data
            )
            await writer.drain()
        except (
            AssertionError,
            KeyError,
            ValueError,
            asyncio.IncompleteReadError,
        ) as exc:
            self.errors.append(repr(exc))
        finally:
            writer.close()
            await writer.wait_closed()

    def method(self, method, args):
        assert args["accountId"] == "A"
        data = {"accountId": "A"}
        if method == "Mailbox/query":
            criteria = args.get("filter", {})
            boxes = [
                b
                for b in self.boxes
                if ("parentId" not in criteria or b["parentId"] == criteria["parentId"])
                and ("role" not in criteria or b["role"] == criteria["role"])
                and criteria.get("name", "") in b["name"]
            ]
            pos = args.get("position", 0)
            size = min(args.get("limit", 2), 2)
            data.update(
                position=pos,
                ids=[b["id"] for b in boxes[pos : pos + size]],
                queryState="boxes",
                total=len(boxes),
                canCalculateChanges=False,
            )
            return method, data
        if method == "Mailbox/get":
            ids = args.get("ids")
            selected = [b for b in self.boxes if ids is None or b["id"] in ids]
            if len(selected) > self.mailbox_limit:
                return "error", {"type": "requestTooLarge"}
            if self.counts_changing:
                self.mailbox_revision += 1
            data.update(list=selected, state=str(self.mailbox_revision), notFound=[])
            return method, data
        assert args["collapseThreads"] is False
        box = args["filter"]["inMailbox"]
        assert box in {b["id"] for b in self.boxes}
        if self.change_page and method == "Email/query" and args["position"] > 0:
            self.change_page = False
            self.revisions.append([("replacement", box, "t")])
        ids = [i for i, folder, _ in self.revisions[-1] if folder == box]
        state = str(len(self.revisions) - 1)
        if method == "Email/query":
            pos = args["position"]
            data.update(
                position=min(pos, len(ids)),
                ids=ids[pos : pos + 2],
                total=len(ids),
                queryState=state,
                canCalculateChanges=self.deltas,
            )
            if not self.include_total:
                del data["total"]
        else:
            assert method == "Email/queryChanges" and self.deltas
            if self.expired:
                return "error", {"type": "cannotCalculateChanges"}
            if self.delta_error:
                return "error", {"type": self.delta_error}
            old = args["sinceQueryState"]
            seen = {i for i, folder, _ in self.revisions[int(old)] if folder == box}
            # Include one reinserted row to exercise JMAP reorder handling.
            added = [{"id": i, "index": n} for n, i in enumerate(ids) if i not in seen or n == 0]
            data.update(oldQueryState=old, newQueryState=state, added=added, removed=ids[:1])
            if self.mismatch:
                data.update(oldQueryState="other", added=[{"id": "bogus", "index": 0}])
        return method, data


class SideChat:
    def __init__(self):
        self.registered = asyncio.Event()
        self.registered.set()
        self.posts = []
        self.hold = asyncio.Event()
        self.refused = set()

    async def send_chat(self, text, session_id, **options):
        self.posts.append((session_id, text))
        email_id = text.split()[2]
        if email_id in self.refused:
            return {"ok": False, "status": 404, "error": "fixture refusal"}
        if email_id == "lost":
            raise ConnectionError("fixture dropped acknowledgement")
        if email_id == "interrupted":
            await self.hold.wait()
        ack = {
            "message_id": f"receipt-{len(self.posts)}",
            "session_id": session_id,
            "is_thread": True,
        }
        return {"ok": True, "status": 200, "response": {"result": ack}}


class WatcherTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.cert = self.dir / "cert.pem"
        self.key = self.dir / "key.pem"
        await asyncio.to_thread(
            subprocess.run,
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=fixture",
                "-addext",
                "subjectAltName=IP:127.0.0.1",
                "-keyout",
                str(self.key),
                "-out",
                str(self.cert),
            ],
            check=True,
            capture_output=True,
        )
        self.jmap = await self.server()
        self.session = SideChat()
        host = SimpleNamespace(
            providers=ProviderRegistry(),
            service=SimpleNamespace(shell=SimpleNamespace(session=self.session)),
        )
        self.socket = self.dir / "broker.sock"
        await self.enterAsyncContext(
            serve_local(self.socket, dict, api=OperatorAPI(host), operator_uid=os.getuid())
        )
        (self.dir / "jmap-token").write_text("fixture-credential\n")
        self.db = self.dir / "state.sqlite3"
        self.proc = None
        self.log = self.enterContext((self.dir / "stderr").open("w+"))
        self.addAsyncCleanup(self.stop)

    async def server(self):
        jmap = MailServer()
        await self.enterAsyncContext(await jmap.start(self.cert, self.key))
        return jmap

    async def start(self, skill=True, folder="Inbox", extra="", side_chat=CHAT):
        config = self.dir / "watch.toml"
        config.write_text(
            f'jmap_session_url="{self.jmap.url}/discovery"\ntoken_file="jmap-token"\n'
            f'account="{ACCOUNT}"\nfolder="{folder}"\n'
            + (f'side_chat="{side_chat}"\n' if side_chat else "")
            + ('skill_name="triage"\n' if skill else "")
            + extra
        )
        env = {
            **os.environ,
            "CREDENTIALS_DIRECTORY": str(self.dir),
            "STATE_DIRECTORY": str(self.dir),
            "SSL_CERT_FILE": str(self.cert),
            "AMUSED_SOCKET": str(self.socket),
            "NO_PROXY": "*",
        }
        self.proc = await asyncio.create_subprocess_exec(BINARY, config, env=env, stderr=self.log)

    async def stop(self):
        if self.proc is not None:
            if self.proc.returncode is None:
                self.proc.terminate()
            await asyncio.wait_for(self.proc.wait(), 5)
            self.proc = None

    def rows(self, sql, args=()):
        if not self.db.exists():
            return []
        with sqlite3.connect(self.db) as db:
            if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='emails'").fetchone():
                return []
            return db.execute(sql, args).fetchall()

    async def until(self, predicate, timeout=5):
        async with asyncio.timeout(timeout):
            while not predicate():
                if self.jmap.errors or self.proc.returncode is not None:
                    self.fail((self.jmap.errors, (self.dir / "stderr").read_text()))
                await asyncio.sleep(0.025)

    async def baseline(self, **opts):
        await self.start(**opts)
        await self.until(lambda: self.rows("SELECT id FROM watches WHERE cursor='0'"))
        self.assertEqual(self.session.posts, [])
        await self.stop()

    async def test_poll_live_then_recover(self):
        await self.start()
        await self.until(lambda: self.rows("SELECT id FROM watches WHERE cursor='0'"))
        self.assertEqual(self.session.posts, [])
        self.jmap.revisions.append(
            self.jmap.revisions[0]
            + [("new1", "I", "same"), ("new2", "I", "same"), ("other", "F", "same")]
        )
        await self.until(
            lambda: self.rows("SELECT COUNT(*) FROM emails WHERE status='sent'") == [(2,)],
            70,
        )
        self.assertEqual(
            self.session.posts,
            [
                (CHAT, f"new email {i} in {ACCOUNT}/Inbox. Triage using triage")
                for i in ["new1", "new2"]
            ],
        )
        await self.stop()
        self.jmap.expired = True
        self.jmap.revisions.append(
            self.jmap.revisions[-1] + [("lost", "I", "t"), ("tail", "I", "t")]
        )
        await self.start(skill=False)
        await self.until(
            lambda: self.rows("SELECT status FROM emails WHERE email='tail'") == [("sent",)]
        )
        self.assertEqual(
            self.session.posts[2:],
            [(CHAT, f"new email {i} in {ACCOUNT}/Inbox.") for i in ["lost", "tail"]],
        )
        self.assertEqual(
            self.rows("SELECT status FROM emails WHERE email='lost'"), [("uncertain",)]
        )
        await self.stop()
        await self.start()
        await self.until(
            lambda: any(
                m == "Email/queryChanges" and a["sinceQueryState"] == "2"
                for m, a in self.jmap.calls
            )
        )
        self.assertEqual(len(self.session.posts), 4)

    async def test_restart_with_inflight_and_pending(self):
        await self.baseline()
        self.jmap.revisions.append(
            self.jmap.revisions[0] + [("interrupted", "I", "t"), ("later", "I", "t")]
        )
        await self.start()
        await self.until(lambda: len(self.session.posts) == 1)
        await self.stop()
        self.session.hold.set()
        await self.start(skill=False)
        await self.until(
            lambda: self.rows("SELECT status FROM emails WHERE email='later'") == [("sent",)]
        )
        self.assertEqual(
            self.rows("SELECT status FROM emails WHERE email='interrupted'"),
            [("uncertain",)],
        )
        self.assertEqual(
            self.session.posts,
            [
                (CHAT, f"new email {i} in {ACCOUNT}/Inbox. Triage using triage")
                for i in ["interrupted", "later"]
            ],
        )

    async def test_overlapping_providers_and_snapshot_only(self):
        self.jmap.revisions = [[("old1", "F", "t")]]
        await self.baseline(folder="Work/Alerts")
        self.jmap = await self.server()
        self.jmap.api_path = "/another/api"
        self.jmap.deltas = False
        self.jmap.revisions = [[("archive", "F", "t")]]
        await self.start(folder="Work/Alerts")
        await self.until(lambda: len(self.rows("SELECT id FROM watches WHERE cursor='0'")) == 2)
        self.assertEqual(self.session.posts, [])
        await self.stop()
        self.jmap.revisions.append([("archive", "F", "t"), ("old1", "F", "t")])
        await self.start(folder="Work/Alerts")
        await self.until(
            lambda: self.rows("SELECT receipt FROM emails WHERE status='sent'") == [("receipt-1",)]
        )
        self.assertEqual(
            self.session.posts,
            [(CHAT, f"new email old1 in {ACCOUNT}/Work/Alerts. Triage using triage")],
        )

    async def test_unstable_snapshot_and_confirmed_refusal(self):
        self.jmap.change_page = True
        self.jmap.include_total = False
        await self.start()
        await self.until(lambda: self.rows("SELECT cursor FROM watches") == [("1",)])
        self.assertEqual(
            self.rows("SELECT email,status FROM emails"), [("replacement", "baseline")]
        )
        self.assertEqual(self.session.posts, [])
        self.assertEqual(sum(m == "Mailbox/get" for m, _ in self.jmap.calls), 1)
        await self.stop()
        self.session.registered.clear()
        self.jmap.revisions.append(self.jmap.revisions[-1] + [("queued", "I", "t")])
        await self.start()
        await self.until(lambda: "gadget is not registered" in (self.dir / "stderr").read_text())
        self.assertEqual(
            self.rows("SELECT status FROM emails WHERE email='queued'"), [("pending",)]
        )
        self.session.registered.set()
        await self.until(
            lambda: self.rows("SELECT status FROM emails WHERE email='queued'") == [("sent",)]
        )
        self.assertEqual(len(self.session.posts), 1)

    async def test_failed_outbox_transaction_preserves_cursor(self):
        await self.baseline()
        self.jmap.revisions.append(
            self.jmap.revisions[0] + [("first", "I", "t"), ("second", "I", "t")]
        )
        with sqlite3.connect(self.db) as db:
            db.execute("""CREATE TRIGGER simulate_write_failure BEFORE INSERT ON emails
                        WHEN NEW.email='second' BEGIN SELECT RAISE(ABORT, 'fixture write failure'); END""")
        await self.start()
        self.assertEqual(await asyncio.wait_for(self.proc.wait(), 5), 1)
        self.assertIn("fixture write failure", (self.dir / "stderr").read_text())
        self.assertEqual(self.rows("SELECT cursor FROM watches"), [("0",)])
        self.assertEqual(self.rows("SELECT email FROM emails WHERE status != 'baseline'"), [])
        self.assertEqual(self.session.posts, [])
        await self.stop()
        with sqlite3.connect(self.db) as db:
            db.execute("DROP TRIGGER simulate_write_failure")
        await self.start()
        await self.until(
            lambda: self.rows("SELECT COUNT(*) FROM emails WHERE status='sent'") == [(2,)]
        )
        self.assertEqual(len(self.session.posts), 2)

    async def test_invalid_config_does_not_echo_secrets(self):
        await self.start(extra='misplaced_token="sensitive-fixture-value"\n')
        self.assertEqual(await asyncio.wait_for(self.proc.wait(), 3), 78)
        error = (self.dir / "stderr").read_text()
        self.assertIn("watch.toml", error)
        self.assertNotIn("sensitive-fixture-value", error)
        self.assertEqual(self.session.posts, [])
        await self.stop()
        await self.start(side_chat=None)
        self.assertEqual(await asyncio.wait_for(self.proc.wait(), 3), 78)
        self.assertIn("missing side_chat", (self.dir / "stderr").read_text())

    async def test_mismatched_delta_uses_snapshot(self):
        await self.baseline()
        self.jmap.revisions.append(self.jmap.revisions[0] + [("real", "I", "t")])
        self.jmap.mismatch = True
        await self.start(side_chat=CHAT.upper())
        await self.until(
            lambda: self.rows("SELECT email FROM emails WHERE status='sent'") == [("real",)]
        )
        self.assertEqual(
            self.session.posts,
            [(CHAT.upper(), f"new email real in {ACCOUNT}/Inbox. Triage using triage")],
        )
        self.assertEqual(self.rows("SELECT cursor FROM watches"), [("1",)])

    async def test_session_redirects(self):
        other = await self.server()
        self.jmap.session_redirect = other.url + "/session"
        await self.start()
        self.assertEqual(await asyncio.wait_for(self.proc.wait(), 3), 78)
        self.assertIn("direct HTTPS Session URL", (self.dir / "stderr").read_text())
        self.assertEqual(other.requests, [])
        await self.stop()
        self.jmap.session_redirect = "/session"
        await self.baseline()
        self.assertIn(("GET", "/session"), self.jmap.requests)

    async def test_pending_across_scope_change(self):
        await self.queue_while_broker_unavailable("queued")
        await self.start(folder="Work/Alerts")
        await self.until(
            lambda: self.rows("SELECT mailbox FROM watches WHERE mailbox='F' AND cursor='1'")
        )
        self.assertEqual(
            self.rows("SELECT status FROM emails WHERE email='queued'"), [("pending",)]
        )
        self.assertEqual(self.session.posts, [])
        self.assertIn("inactive", (self.dir / "stderr").read_text())
        await self.stop()
        await self.start()
        await self.until(
            lambda: self.rows("SELECT status FROM emails WHERE email='queued'") == [("sent",)]
        )
        self.assertEqual(len(self.session.posts), 1)

    async def test_refused_row_allows_other_deliveries(self):
        await self.baseline()
        self.session.refused.add("blocked")
        self.jmap.revisions.append(
            self.jmap.revisions[0] + [("blocked", "I", "t"), ("good", "I", "t")]
        )
        await self.start()
        await self.until(
            lambda: self.rows("SELECT status FROM emails WHERE email='good'") == [("sent",)]
        )
        self.session.refused.clear()
        await self.until(
            lambda: self.rows("SELECT status FROM emails WHERE email='blocked'") == [("sent",)]
        )
        self.assertEqual(sum(text.split()[2] == "good" for _, text in self.session.posts), 1)

    async def queue_while_broker_unavailable(self, email):
        await self.baseline()
        self.session.registered.clear()
        self.jmap.revisions.append(self.jmap.revisions[0] + [(email, "I", "t")])
        await self.start()
        await self.until(lambda: "gadget is not registered" in (self.dir / "stderr").read_text())
        await self.stop()
        self.session.registered.set()

    async def test_fatal_poll_persists_inflight_ack(self):
        await self.queue_while_broker_unavailable("interrupted")
        self.jmap.revisions.append(self.jmap.revisions[-1] + [("fault", "I", "t")])
        with sqlite3.connect(self.db) as db:
            db.execute("""CREATE TRIGGER stop_poll BEFORE INSERT ON emails WHEN NEW.email='fault'
                          BEGIN SELECT RAISE(ABORT, 'fatal poll fixture'); END""")
        self.jmap.delta_gate = asyncio.Event()
        await self.start()
        await self.until(lambda: len(self.session.posts) == 1)
        self.jmap.delta_gate.set()
        await self.until(
            lambda: any(
                m == "Email/queryChanges" and a["sinceQueryState"] == "1"
                for m, a in self.jmap.calls
            )
        )
        # Keep the acknowledgement in flight until the failing poll rolls back.
        await asyncio.sleep(0.1)
        self.session.hold.set()
        self.assertEqual(await asyncio.wait_for(self.proc.wait(), 5), 1)
        self.assertIn("fatal poll fixture", (self.dir / "stderr").read_text())
        self.assertEqual(
            self.rows("SELECT status,receipt FROM emails WHERE email='interrupted'"),
            [("sent", "receipt-1")],
        )

    async def test_paged_mailbox_discovery_and_denied_deltas(self):
        self.jmap.mailbox_limit = 1
        self.jmap.counts_changing = True
        self.jmap.boxes.extend(
            {"id": name, "name": name, "parentId": None, "role": None}
            for name in ["Workshop", "Workplace"]
        )
        await self.baseline(folder="Work/Alerts")
        self.assertTrue(
            any(m == "Mailbox/query" and a.get("position", 0) > 0 for m, a in self.jmap.calls)
        )
        self.jmap.delta_error = "forbidden"
        self.jmap.revisions.append([("snapshot", "F", "t")])
        await self.start(folder="Work/Alerts")
        await self.until(
            lambda: self.rows("SELECT email FROM emails WHERE status='sent'") == [("snapshot",)]
        )
        self.assertEqual(len(self.session.posts), 1)

    async def test_folder_replacement_baselines_the_new_mailbox(self):
        await self.start(folder="Work/Alerts")
        await self.until(
            lambda: self.rows("SELECT mailbox FROM watches WHERE cursor='0'") == [("F",)]
        )
        self.jmap.boxes[-1]["name"] = "Quiet"
        self.jmap.boxes.append({"id": "G", "name": "Alerts", "parentId": "W", "role": None})
        self.jmap.revisions.append([("wrong-folder", "F", "t"), ("existing", "G", "t")])
        await self.until(
            lambda: self.rows("SELECT mailbox FROM watches WHERE cursor='1'") == [("G",)], 70
        )
        self.assertEqual(self.rows("SELECT email,status FROM emails"), [("existing", "baseline")])
        self.assertEqual(self.session.posts, [])

    async def test_runtime_authorization_failure_recovers(self):
        await self.baseline()
        self.jmap.revisions.append(self.jmap.revisions[0] + [("recovered", "I", "t")])
        self.jmap.delta_http_status = 403
        await self.start()
        await self.until(lambda: "403" in (self.dir / "stderr").read_text())
        self.jmap.delta_http_status = 200
        await self.until(
            lambda: self.rows("SELECT status FROM emails WHERE email='recovered'") == [("sent",)]
        )

    async def test_invalid_id_retries_without_advancing_cursor(self):
        await self.baseline()
        self.jmap.revisions.append([("bad id", "I", "t")])
        await self.start()
        await self.until(lambda: "invalid JMAP email ID" in (self.dir / "stderr").read_text())
        self.assertEqual(self.rows("SELECT cursor FROM watches"), [("0",)])
        self.assertNotIn("bad id", (self.dir / "stderr").read_text())
        self.jmap.revisions.append([("valid", "I", "t")])
        await self.until(
            lambda: self.rows("SELECT email FROM emails WHERE status='sent'") == [("valid",)]
        )

    async def test_global_refusal_backs_off_across_rows(self):
        await self.baseline()
        self.session.registered.clear()
        self.jmap.revisions.append([(f"q{i}", "I", "t") for i in range(8)])
        await self.start()
        log = self.dir / "stderr"
        await self.until(lambda: "gadget is not registered" in log.read_text())
        await asyncio.sleep(0.15)
        self.assertEqual(log.read_text().count("gadget is not registered"), 1)
        self.session.registered.set()
        await self.until(
            lambda: self.rows("SELECT COUNT(*) FROM emails WHERE status='sent'") == [(8,)]
        )

    async def test_missing_role_suspends_queue_until_restored(self):
        await self.queue_while_broker_unavailable("held")
        self.session.registered.clear()
        self.jmap.delta_gate = asyncio.Event()
        self.jmap.delta_http_status = 503
        await self.start()
        await self.until(
            lambda: any(
                m == "Email/queryChanges" and a["sinceQueryState"] == "1"
                for m, a in self.jmap.calls
            )
        )
        self.jmap.boxes[0]["role"] = None
        self.jmap.delta_gate.set()
        log = self.dir / "stderr"
        await self.until(lambda: "folder not found" in log.read_text())
        self.session.registered.set()
        # Wait for a second failed discovery with the broker available.
        await self.until(lambda: log.read_text().count("folder not found") >= 2, 8)
        self.assertEqual(self.session.posts, [])
        self.jmap.boxes[0]["role"] = "inbox"
        self.jmap.delta_http_status = 200
        await self.until(
            lambda: self.rows("SELECT status FROM emails WHERE email='held'") == [("sent",)], 12
        )


if __name__ == "__main__":
    unittest.main()
