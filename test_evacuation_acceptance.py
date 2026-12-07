"""Real-subprocess acceptance for online storage evacuation.

Drives a real ``blobservice`` process (SIGKILL, restart on the old disk,
restart on the new disk) through the duty-operator scenario:

* write A, B, D; pause A's ``after_copy``; read A and B while the move waits;
* delete A, rewrite A with different bytes, add C, delete D;
* ending 1: release the copy - A's new version must survive the cutover;
* ending 2: keep it paused and SIGKILL the service; restart on the old
  directory and immediately observe A(new), B, C and D's 404 without rerun;
  re-evacuate to the same target, then remove the old disk and confirm both
  the running service and a service restarted on the new disk only expose
  A(new), B and C;
* B is an indexed Mailbox payload whose sparse range read returns identical
  bytes before and after the move with no index rebuild.
"""
from __future__ import annotations

import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import textwrap
import time
import unittest
import urllib.request
from pathlib import Path
from tempfile import TemporaryDirectory

from blobqueue import RANGE_BLOCK_SIZE as B, Mailbox, request_blob_key

PROJECT = Path(__file__).resolve().parent


def driver_source() -> str:
    return textwrap.dedent(
        '''
        import json
        import sys
        import threading
        import time
        from pathlib import Path

        sys.path.insert(0, %r)
        from blobservice.server import build_server

        RESUME_NAME = ".blobservice-resume.request"

        command = sys.argv[1]
        state = json.loads(sys.argv[2])
        port = int(state["port"])
        source = Path(state["source"])
        server = build_server(source, port, resume_evacuation=False)

        def watch_resume_requests():
            # A plain restart stays on the old disk until the test asks it to
            # resume the evacuation onto the recorded target.
            request = source / RESUME_NAME
            while True:
                time.sleep(0.1)
                if not request.exists():
                    continue
                try:
                    payload = json.loads(request.read_text())
                    target = Path(payload["target"])
                    server.evacuate(target)
                    request.with_suffix(".done").write_text("done")
                    request.unlink(missing_ok=True)
                except Exception as exc:  # keep the service alive; test fails on timeout
                    sys.stderr.write("resume failed: " + repr(exc) + "\\n")
                    time.sleep(0.5)

        if command == "serve":
            threading.Thread(target=watch_resume_requests, daemon=True).start()
        elif command == "evacuate":
            target = Path(state["target"])
            flag = state.get("flag")
            pause_key = state.get("pause_key")

            class Gate:
                def __call__(self, key):
                    if flag and key == pause_key:
                        Path(flag + ".ready").write_text("ready")
                        while not Path(flag + ".go").exists():
                            time.sleep(0.05)

            threading.Thread(
                target=lambda: server.evacuate(target, after_copy=Gate()),
                daemon=True,
            ).start()
        else:
            raise SystemExit("unknown command " + command)

        print(json.dumps({"port": server.server_address[1]}), flush=True)
        server.serve_forever(poll_interval=0.1)
        '''
        % str(PROJECT)
    )


class ServiceProcess:
    def __init__(self, script: Path, workdir: Path, state: dict, command: str):
        self.proc = subprocess.Popen(
            [sys.executable, "-I", "-B", str(script), command, json.dumps(state)],
            cwd=str(workdir),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        line = self.proc.stdout.readline()
        if not line:
            err = self.proc.stderr.read()
            raise AssertionError(f"service did not start: {err}")
        self.port = json.loads(line.strip())["port"]

    def kill(self):
        self.proc.kill()
        self.proc.wait(timeout=15)
        for stream in (self.proc.stdout, self.proc.stderr):
            stream.close()

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=15)
        for stream in (self.proc.stdout, self.proc.stderr):
            stream.close()


class HttpClient:
    def __init__(self, port: int):
        self.port = port
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def _conn(self):
        return http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)

    def put(self, key, body):
        conn = self._conn()
        conn.request("PUT", f"/blobs/{key}", body=body,
                     headers={"Content-Type": "application/octet-stream"})
        resp = conn.getresponse()
        status = resp.status
        resp.read()
        conn.close()
        return status

    def get(self, key, headers=None):
        conn = self._conn()
        conn.request("GET", f"/blobs/{key}", headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
        conn.close()
        return status, data

    def delete(self, key):
        conn = self._conn()
        conn.request("DELETE", f"/blobs/{key}")
        resp = conn.getresponse()
        status = resp.status
        resp.read()
        conn.close()
        return status

    def list(self):
        conn = self._conn()
        conn.request("GET", "/blobs")
        resp = conn.getresponse()
        data = json.loads(resp.read().decode("utf-8"))
        conn.close()
        return data

    def blocks(self, key, indices):
        raw = ",".join(str(i) for i in indices)
        conn = self._conn()
        conn.request("GET", f"/blobs/{key}/blocks?indices={raw}")
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
        conn.close()
        return status, data


def wait_until(path: Path, timeout: float = 30.0):
    deadline = time.time() + timeout
    while not path.exists():
        if time.time() > deadline:
            raise AssertionError(f"timed out waiting for {path}")
        time.sleep(0.05)


def wait_port_closed(port: int, timeout: float = 15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
        except OSError:
            return
        time.sleep(0.05)
    raise AssertionError(f"port {port} still accepting connections")


class EvacuationAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.tools = self.root / "tools"
        self.tools.mkdir()
        self.source = self.root / "old-disk"
        self.target = self.root / "new-disk"
        self.source.mkdir()
        self.target.mkdir()
        self.script = self.tools / "driver.py"
        self.script.write_text(driver_source())
        self.port = self._free_port()
        self.proc = None
        self.key_a = request_blob_key("evacA")
        self.key_b = request_blob_key("evacB")
        self.key_d = request_blob_key("evacD")
        self.key_c = request_blob_key("evacC")
        self.body_a1 = b"A-first-version" * 1000
        self.body_a2 = b"A-SECOND-version-completely" * 1000
        self.body_b = bytes((i * 13 + 1) & 0xFF for i in range(4 * B + 1234))
        self.body_d = b"D-payload" * 100
        self.db = self.root / "queue.db"

    def tearDown(self):
        if self.proc is not None and self.proc.proc.poll() is None:
            self.proc.kill()
        self._tmp.cleanup()

    @staticmethod
    def _free_port():
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        return port

    def start(self, command, flag=None, directory=None):
        state = {
            "port": self.port,
            "source": str(directory if directory is not None else self.source),
            "target": str(self.target),
            "flag": flag,
            "pause_key": self.key_a,
        }
        self.proc = ServiceProcess(self.script, self.tools, state, command)
        self.port = self.proc.port
        return HttpClient(self.port)

    def restart_plain(self):
        self.proc.stop()
        wait_port_closed(self.port)
        return self.start("serve")

    def _seed_and_index(self, http):
        # B is the indexed Mailbox payload used for the sparse read check.
        mailbox = Mailbox(self.db, self.source,
                          payload_url=f"http://127.0.0.1:{self.port}")
        self.b_id = mailbox.submit(self.body_b, request_id="evacB")
        mailbox.index_payload(self.b_id)
        self.ranges = [(0, 16), (B - 4, B + 4), (2 * B + 7, 2 * B + 29),
                       (len(self.body_b) - 11, len(self.body_b))]
        self.b_fragments = mailbox.read_ranges(self.b_id, self.ranges)
        self.assertEqual(
            self.b_fragments,
            tuple(self.body_b[s:e] for s, e in self.ranges),
        )
        self.assertEqual(http.put(self.key_a, self.body_a1), 204)
        self.assertEqual(http.put(self.key_d, self.body_d), 204)

    def _mutate_during_pause(self, http):
        # Read A and B while A's after_copy is paused: both must advance.
        status, data = http.get(self.key_a)
        self.assertEqual((status, data), (200, self.body_a1))
        status, data = http.get(self.key_b)
        self.assertEqual((status, data), (200, self.body_b))
        # Range and block-batch reads must also make progress.
        status, data = http.get(self.key_a, {"Range": "bytes=100-199"})
        self.assertEqual(status, 206)
        self.assertEqual(data, self.body_a1[100:200])
        status, data = http.blocks(self.key_b, [0, 3])
        self.assertEqual(status, 200)
        self.assertEqual(
            data,
            self.body_b[0:B] + self.body_b[3 * B:4 * B],
        )
        # Delete A, rewrite A with different content, add C, delete D.
        self.assertEqual(http.delete(self.key_a), 204)
        self.assertEqual(http.get(self.key_a)[0], 404)
        self.assertEqual(http.put(self.key_a, self.body_a2), 204)
        self.assertEqual(http.put(self.key_c, b"C-brand-new"), 204)
        self.assertEqual(http.delete(self.key_d), 204)

    def _assert_final_library(self, http):
        status, data = http.get(self.key_a)
        self.assertEqual((status, data), (200, self.body_a2))
        status, data = http.get(self.key_b)
        self.assertEqual((status, data), (200, self.body_b))
        status, data = http.get(self.key_c)
        self.assertEqual((status, data), (200, b"C-brand-new"))
        self.assertEqual(http.get(self.key_d)[0], 404)
        self.assertEqual(http.delete(self.key_d), 404)
        self.assertEqual(sorted(http.list()),
                         sorted([self.key_a, self.key_b, self.key_c]))
        # The PUT content rules still hold on the finished library.
        self.assertEqual(http.put(self.key_a, self.body_a2), 204)
        self.assertEqual(http.put(self.key_a, b"other"), 409)
        # B's indexed sparse read returns the same bytes, no index rebuild.
        mailbox = Mailbox(self.db, self.source,
                          payload_url=f"http://127.0.0.1:{self.port}")
        self.assertEqual(
            mailbox.read_ranges(self.b_id, self.ranges), self.b_fragments
        )

    def test_ending_one_release_copy_keeps_new_a(self):
        http = self.start("serve")
        self._seed_and_index(http)
        flag = self.root / "gate1"
        self.proc.stop()
        wait_port_closed(self.port)
        http = self.start("evacuate", flag=str(flag))
        wait_until(Path(str(flag) + ".ready"))
        self._mutate_during_pause(http)
        # Ending 1: let the paused background copy finish.
        Path(str(flag) + ".go").write_text("go")
        self._wait_cutover()
        self._assert_final_library(http)
        # Removing the old disk does not affect the running service, and a
        # service started on the new disk alone behaves identically.
        shutil.rmtree(self.source)
        self._assert_final_library(http)
        self.proc.stop()
        wait_port_closed(self.port)
        self.proc = None
        http = self.start("serve", directory=self.target)
        # Restarted on the target directory (it is now the only disk).
        self.assertEqual(sorted(http.list()),
                         sorted([self.key_a, self.key_b, self.key_c]))
        self._assert_final_library(http)

    def test_ending_two_sigkill_then_restart_and_re_evacuate(self):
        http = self.start("serve")
        self._seed_and_index(http)
        flag = self.root / "gate2"
        self.proc.stop()
        wait_port_closed(self.port)
        http = self.start("evacuate", flag=str(flag))
        wait_until(Path(str(flag) + ".ready"))
        self._mutate_during_pause(http)
        # Ending 2: keep the copy paused and SIGKILL the service.
        self.proc.kill()
        wait_port_closed(self.port)
        self.proc = None
        # Restart on the OLD directory: confirmed semantics immediately,
        # without rerunning the evacuation.
        http = self.start("serve")
        status, data = http.get(self.key_a)
        self.assertEqual((status, data), (200, self.body_a2))
        status, data = http.get(self.key_b)
        self.assertEqual((status, data), (200, self.body_b))
        status, data = http.get(self.key_c)
        self.assertEqual((status, data), (200, b"C-brand-new"))
        self.assertEqual(http.get(self.key_d)[0], 404)
        self.assertEqual(sorted(http.list()),
                         sorted([self.key_a, self.key_b, self.key_c]))
        # Resume the evacuation onto the same target (no callback now).
        resume = self.source / ".blobservice-resume.request"
        resume.write_text(json.dumps({"target": str(self.target)}))
        wait_until(resume.with_suffix(".done"), timeout=40)
        resume.with_suffix(".done").unlink(missing_ok=True)
        self._wait_cutover()
        self._assert_final_library(http)
        # Remove the old disk; running service stays correct.
        shutil.rmtree(self.source)
        self._assert_final_library(http)
        # Restart using only the new directory.
        self.proc.stop()
        wait_port_closed(self.port)
        self.proc = None
        http = self.start("serve", directory=self.target)
        self._assert_final_library(http)

    def _wait_cutover(self):
        """Wait until the service's live directory is the target."""
        deadline = time.time() + 40
        marker = self.target / ".blobservice-evac" / "journal.jsonl"
        while time.time() < deadline:
            try:
                with open(marker, "rb") as handle:
                    if any(b'"event":"complete"' in line for line in handle):
                        # Give the running process a beat to settle its view.
                        time.sleep(0.2)
                        return
            except FileNotFoundError:
                pass
            time.sleep(0.1)
        raise AssertionError("evacuation never reached the complete marker")


if __name__ == "__main__":
    unittest.main()
