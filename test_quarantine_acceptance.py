"""Cross-process acceptance for quarantine/repair (subprocess workers).

Mirrors the operator scenario: remote A is submitted and indexed, then a
local B; A is claimed with a held delivery receipt, quarantined while its
body is still intact, the receipt released (the old token must not deliver),
diagnostics still reach A, complementary corrupt mirrors repair it while
B is consumed by another process, a downed service fails the repair but
keeps the quarantine, and a restarted service lets the retried repair make A
consumable again under its original id.
"""
from __future__ import annotations

import json
import socket
import subprocess
import sys
import textwrap
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

PROJECT = Path(__file__).resolve().parent


def held_proxy_source() -> str:
    return textwrap.dedent(
        """
        import http.server, sys, urllib.request, urllib.error

        target_port, listen_port, release_flag = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _reply(self, status, data):
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                if not self.path.startswith("/blobs"):
                    self._reply(404, b"")
                    return
                with open(release_flag + ".waiting", "w") as handle:
                    handle.write("waiting")
                while not __import__("os").path.exists(release_flag + ".go"):
                    __import__("time").sleep(0.05)
                try:
                    response = urllib.request.urlopen(
                        "http://127.0.0.1:%d%s" % (target_port, self.path), timeout=None
                    )
                    status, data = response.status, response.read()
                except urllib.error.HTTPError as error:
                    status, data = error.code, error.read()
                self._reply(status, data)

            def do_PUT(self):
                self._reply(405, b"")

            def do_DELETE(self):
                self._reply(405, b"")

        server = http.server.ThreadingHTTPServer(("127.0.0.1", listen_port), Handler)
        server.serve_forever()
        """
    )


def worker_source(project: Path) -> str:
    return "import sys\nsys.path.insert(0, %r)\n" % str(project) + textwrap.dedent(
        """
        import json
        from blobqueue import Mailbox, DeliveryPool

        op, db, blobs, outdir, url = sys.argv[1:6]
        mailbox = Mailbox(db, blobs, payload_url=url or None)
        if op == "deliver":
            message_id, token = int(sys.argv[6]), sys.argv[7]
            pool = DeliveryPool(mailbox, outdir, 1 << 30)
            calls = []
            path = pool.deliver(message_id, token, after_publish=calls.append)
            print(json.dumps({
                "path": None if path is None else str(path),
                "callbacks": len(calls),
            }))
        elif op == "repair":
            message_id = int(sys.argv[6])
            mirrors = sys.argv[7].split(",") if sys.argv[7] else []
            flag = sys.argv[8]
            if flag:
                def pause():
                    with open(flag + ".ready", "w") as handle:
                        handle.write("paused")
                    while not __import__("os").path.exists(flag + ".go"):
                        __import__("time").sleep(0.05)
            else:
                pause = None
            try:
                ok = mailbox.repair_payload(message_id, mirrors, before_install=pause)
                print(json.dumps({"ok": ok}))
            except Exception as exc:
                print(json.dumps({
                    "error": type(exc).__name__,
                    "id": getattr(exc, "message_id", None),
                }))
        elif op == "next":
            item = mailbox.next()
            print(json.dumps({"id": None if item is None else item[0]}))
        elif op == "ranges":
            message_id = int(sys.argv[6])
            got = mailbox.read_ranges(message_id, [(0, 8), (23, 31)])
            print(json.dumps({"len": [len(fragment) for fragment in got]}))
        elif op == "seq":
            message_id = int(sys.argv[6])
            pool = DeliveryPool(mailbox, outdir, 1 << 30)
            claim = pool.reserve("w", 60)
            path = pool.deliver(claim[0], claim[1]) if claim else None
            print(json.dumps({
                "claim": None if claim is None else claim[0],
                "head": mailbox._head_id(),
            }))
        """
    )


def write_script(directory: Path, name: str, source: str) -> Path:
    path = directory / name
    path.write_text(source)
    return path


def run_worker(script, workdir, *args):
    proc = subprocess.run(
        [sys.executable, "-I", "-B", str(script), *map(str, args)],
        cwd=str(workdir), capture_output=True, text=True, timeout=120,
    )
    if proc.returncode != 0:
        raise AssertionError(f"worker failed: {proc.stderr}")
    return json.loads(proc.stdout.strip().splitlines()[-1])


class QuarantineAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.tools = self.root / "tools"
        self.tools.mkdir()
        self.worker = write_script(self.tools, "worker.py", worker_source(PROJECT))
        self.service_dir = self.root / "service"
        self.db = self.root / "queue.db"
        self.blobs = self.root / "blobs"
        self.outdir = self.root / "deliveries"
        self._procs = []
        self.start_service()

    def tearDown(self):
        for proc in self._procs:
            if proc.poll() is None:
                proc.kill()
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()
            proc.wait(timeout=10)
        try:
            self.server.shutdown()
            self.server.server_close()
        except Exception:
            pass
        self._tmp.cleanup()

    def start_service(self):
        from blobservice.server import build_server

        self.server = build_server(self.service_dir, 0)
        self.service_port = self.server.server_address[1]
        threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
        ).start()
        self.service_url = f"http://127.0.0.1:{self.service_port}"

    def stop_service(self):
        self.server.shutdown()
        self.server.server_close()

    def mailbox(self, url=None):
        from blobqueue import Mailbox

        return Mailbox(self.db, self.blobs, payload_url=url)

    def _spawn(self, argv):
        proc = subprocess.Popen(
            argv, cwd=str(self.tools),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self._procs.append(proc)
        return proc

    def test_operator_scenario(self):
        from blobqueue import DeliveryPool, request_blob_key

        body_a = bytes((i * 7 + 3) & 0xFF for i in range(3 * 65536 + 41))
        body_b = b"B-local-body" * 211
        mb = self.mailbox(self.service_url)
        a_id = mb.submit(body_a, request_id="remA")
        b_id = mb.submit(body_b, request_id="locB")
        mb.index_payload(a_id)

        # A pause-capable proxy holds the GET that delivery needs.
        flag = self.root / "held"
        proxy_script = write_script(self.tools, "proxy.py", held_proxy_source())
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        proxy_port = sock.getsockname()[1]
        sock.close()
        self._spawn(
            [sys.executable, "-I", "-B", str(proxy_script), str(self.service_port),
             str(proxy_port), str(flag)]
        )
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", proxy_port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.05)
        proxy_url = f"http://127.0.0.1:{proxy_port}"
        proxied = self.mailbox(proxy_url)

        pool = DeliveryPool(proxied, self.outdir, 1 << 30)
        claim = pool.reserve("w1", 60)
        self.assertEqual(claim[0], a_id)

        # Deliver A in a worker; it blocks on the held GET.
        deliver_proc = self._spawn(
            [sys.executable, "-I", "-B", str(self.worker), "deliver", str(self.db),
             str(self.blobs), str(self.outdir), proxy_url, str(a_id), claim[1]]
        )
        deadline = time.time() + 40
        while not Path(str(flag) + ".waiting").exists() and time.time() < deadline:
            time.sleep(0.05)
        self.assertTrue(
            Path(str(flag) + ".waiting").exists(), "delivery did not reach the held GET"
        )

        # Quarantine A while its body is still intact (open claim revoked).
        self.assertTrue(proxied.quarantine(a_id))
        self.assertTrue(proxied.quarantine(a_id))
        Path(str(flag) + ".go").write_text("go")
        deliver_proc.wait(timeout=60)
        result = json.loads(deliver_proc.stdout.read().decode().strip().splitlines()[-1])
        self.assertEqual(result, {"path": None, "callbacks": 0})
        self.assertFalse((self.outdir / f"{a_id}.msg").exists())

        # next returns B in an independent process; A diagnostics still work.
        nxt = run_worker(self.worker, self.tools, "next", self.db, self.blobs,
                         self.outdir, self.service_url)
        self.assertEqual(nxt["id"], b_id)
        ranges = run_worker(self.worker, self.tools, "ranges", self.db, self.blobs,
                            self.outdir, self.service_url, a_id)
        self.assertEqual(ranges["len"], [8, 8])

        # Corrupt A's remote copy and build complementary corrupt mirrors.
        key = request_blob_key("remA")
        (self.service_dir / key).write_bytes(bytes(len(body_a)))
        block_count = (len(body_a) - 1) // 65536 + 1
        left = bytearray(body_a)
        right = bytearray(body_a)
        for index in range(block_count):
            if index % 2 == 0:
                left[index * 65536:index * 65536 + 9] = bytes(9)
            else:
                right[index * 65536:index * 65536 + 9] = bytes(9)
        left_path = self.root / "left"
        right_path = self.root / "right"
        left_path.write_bytes(bytes(left))
        right_path.write_bytes(bytes(right))

        # Incomplete mirror set: must report A's id and keep the quarantine.
        res = run_worker(self.worker, self.tools, "repair", self.db, self.blobs,
                         self.outdir, self.service_url, a_id, str(left_path), "")
        self.assertEqual(res, {"error": "UnreadablePayload", "id": a_id})
        nxt = run_worker(self.worker, self.tools, "next", self.db, self.blobs,
                         self.outdir, self.service_url)
        self.assertEqual(nxt["id"], b_id)

        # Complementary mirrors repair, paused in before_install.
        pause_flag = self.root / "pause"
        repair_proc = self._spawn(
            [sys.executable, "-I", "-B", str(self.worker), "repair", str(self.db),
             str(self.blobs), str(self.outdir), self.service_url, str(a_id),
             f"{left_path},{right_path}", str(pause_flag)]
        )
        deadline = time.time() + 60
        while not Path(str(pause_flag) + ".ready").exists() and time.time() < deadline:
            time.sleep(0.05)
        self.assertTrue(Path(str(pause_flag) + ".ready").exists())

        # A separate process delivers B while the repair is paused; A stays
        # invisible to next.
        consumed = run_worker(self.worker, self.tools, "seq", self.db, self.blobs,
                              self.outdir, self.service_url, b_id)
        self.assertEqual(consumed["claim"], b_id)
        self.assertIsNone(consumed["head"])
        nxt = run_worker(self.worker, self.tools, "next", self.db, self.blobs,
                         self.outdir, self.service_url)
        self.assertIsNone(nxt["id"])

        # Stop the target service, then release the repair: it fails with
        # OSError and A stays quarantined.
        self.stop_service()
        Path(str(pause_flag) + ".go").write_text("go")
        repair_proc.wait(timeout=60)
        self.assertEqual(repair_proc.returncode, 0, repair_proc.stderr.read().decode())
        result = json.loads(repair_proc.stdout.read().decode().strip().splitlines()[-1])
        self.assertEqual(result["error"], "OSError")
        nxt = run_worker(self.worker, self.tools, "next", self.db, self.blobs,
                         self.outdir, self.service_url)
        self.assertIsNone(nxt["id"])

        # Restart the service and retry the repair.  A becomes consumable
        # with its original bytes, id and range index; the same request key
        # returns the original id and one fresh token makes one file.
        self.start_service()
        res = run_worker(self.worker, self.tools, "repair", self.db, self.blobs,
                         self.outdir, self.service_url, a_id,
                         f"{left_path},{right_path}", "")
        self.assertEqual(res, {"ok": True})
        nxt = run_worker(self.worker, self.tools, "next", self.db, self.blobs,
                         self.outdir, self.service_url)
        self.assertEqual(nxt["id"], a_id)
        ranges = run_worker(self.worker, self.tools, "ranges", self.db, self.blobs,
                            self.outdir, self.service_url, a_id)
        self.assertEqual(ranges["len"], [8, 8])
        self.assertEqual(mb.submit(body_a, request_id="remA"), a_id)
        consumed = run_worker(self.worker, self.tools, "seq", self.db, self.blobs,
                              self.outdir, self.service_url, a_id)
        self.assertEqual(consumed["claim"], a_id)
        self.assertIsNone(consumed["head"])
        files = sorted(path.name for path in self.outdir.glob("*.msg"))
        # B was delivered earlier; A produced exactly one file under its
        # original id and no duplicate.
        self.assertEqual(files, sorted([f"{a_id}.msg", f"{b_id}.msg"]))
        self.assertEqual((self.outdir / f"{a_id}.msg").read_bytes(), body_a)


if __name__ == "__main__":
    unittest.main()
