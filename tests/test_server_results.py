"""Run with: python3 -B -m unittest discover -s tests -v."""

import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest


ROOT = Path(__file__).resolve().parents[1]


class ServerResultsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = tempfile.TemporaryDirectory(prefix="job-runner-results-")
        cls.addClassCleanup(cls.build.cleanup)
        cls.server = str(Path(cls.build.name) / "server")
        subprocess.run(
            ["cc", "-std=c11", "-Wall", "-Wextra", "-Wpedantic", "-Werror",
             str(ROOT / "src/server.c"), str(ROOT / "src/net_utils.c"),
             "-o", cls.server],
            check=True,
        )

    def setUp(self):
        self.stdout = tempfile.TemporaryFile()
        self.stderr = tempfile.TemporaryFile()
        self.addCleanup(self.stdout.close)
        self.addCleanup(self.stderr.close)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.process = subprocess.Popen(
            [self.server, str(self.port)],
            stdout=self.stdout, stderr=self.stderr,
        )
        self.addCleanup(self.stop_server)
        self.wait_for(self.stdout, b"server: listening on port")

    def stop_server(self):
        if self.process.poll() is None:
            self.process.terminate()
        self.process.wait(timeout=3)

    @staticmethod
    def contents(stream):
        return os.pread(stream.fileno(), os.fstat(stream.fileno()).st_size, 0)

    def wait_for(self, stream, expected):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if expected in self.contents(stream):
                return
            if self.process.poll() is not None:
                break
            time.sleep(0.01)
        self.fail(f"Missing {expected!r}; stderr={self.contents(self.stderr)!r}")

    def connect(self):
        connection = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(connection.close)
        return connection

    @staticmethod
    def read_line(connection):
        line = bytearray()
        while not line.endswith(b"\n"):
            byte = connection.recv(1)
            if not byte:
                raise AssertionError("Unexpected EOF")
            line.extend(byte)
        return bytes(line)

    def worker(self):
        connection = self.connect()
        before = self.contents(self.stdout).count(b"worker connected, K=1\n")
        connection.sendall(b"WORKER 1\n")
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if self.contents(self.stdout).count(b"worker connected, K=1\n") > before:
                return connection
            time.sleep(0.01)
        self.fail("Worker was not registered")

    def submit(self, worker):
        with self.connect() as client:
            client.sendall(b"SUBMIT 5 0 printf test\n")
            # This reply must arrive before we send any worker result.
            response = self.read_line(client)
        self.assertTrue(response.startswith(b"0 T"), response)
        job_id = response.rstrip(b"\n").split(b" ")[1]
        self.assertEqual(self.read_line(worker),
                         b"RUN " + job_id + b" 5 printf test\n")
        return job_id

    def test_result_kinds_binary_output_and_worker_reuse(self):
        worker = self.worker()
        cases = [
            (b"DONE", 0, b"a\x00b\n", b"DONE 0"),
            (b"DONE", 7, b"", b"DONE 7"),
            (b"TIMEOUT", 0, b"partial", b"KILLED TIMEOUT"),
            (b"SIGNAL", 9, b"", b"KILLED SIGNAL 9"),
            (b"CANCELLED", 0, b"", b"CANCELLED"),
            (b"ERROR", 0, b"", b"ERROR"),
            (b"DONE", 0, bytes(range(256)) * 256, b"DONE 0"),
        ]
        for kind, num, body, status in cases:
            with self.subTest(kind=kind, length=len(body)):
                job_id = self.submit(worker)
                header = (b"RESULT " + job_id + b" " + kind +
                          f" {num} {len(body)}\r\n".encode())
                worker.sendall(header + body)
                expected = b"job " + job_id + b" finished: " + status + b"\n" + body
                self.wait_for(self.stdout, expected)
        self.assertEqual(self.contents(self.stderr), b"")

    def test_malformed_results_disconnect_and_requeue_without_reading_body(self):
        cases = [
            b"RESULT {id} DONE 0 -1\n",
            b"RESULT {id} DONE 0 65537\n",
            b"RESULT {id} DONE 0 999999999999999999999999999\n",
            b"RESULT wrong-id DONE 0 0\n",
            b"RESULT {id} UNKNOWN 0 0\n",
            b"RESULT {id} DONE nope 0\n",
            b"RESULT {id} DONE 256 0\n",
            b"RESULT {id} SIGNAL 0 0\n",
            b"RESULT {id} TIMEOUT 1 0\n",
            b"RESULT {id} DONE 0 0 extra\n",
            b"RESULT {id} DONE 0\n",
            b"RESULT {id} DONE 0 0\x00hidden\n",
            b"x" * 4096 + b"\n",
        ]
        for template in cases:
            with self.subTest(header=template[:80]):
                worker = self.worker()
                job_id = self.submit(worker)
                worker.sendall(template.replace(b"{id}", job_id))
                self.wait_for(self.stderr, b"job " + job_id + b" returned to QUEUED")
                self.assertNotIn(b"job " + job_id + b" finished:",
                                 self.contents(self.stdout))
                try:
                    self.assertEqual(worker.recv(1), b"")
                except ConnectionResetError:
                    pass
                worker.close()

    def test_disconnects_during_header_or_body_requeue(self):
        for partial in (b"", b"RESULT {id}",
                        b"RESULT {id} DONE 0 4\n",
                        b"RESULT {id} DONE 0 4\nab"):
            with self.subTest(partial=partial):
                worker = self.worker()
                job_id = self.submit(worker)
                worker.sendall(partial.replace(b"{id}", job_id))
                worker.close()
                self.wait_for(self.stderr, b"job " + job_id + b" returned to QUEUED")
                self.assertNotIn(b"job " + job_id + b" finished:",
                                 self.contents(self.stdout))

    def test_no_worker_stays_queued_and_server_accepts_again(self):
        with self.connect() as client:
            client.sendall(b"SUBMIT 5 0 printf test\n")
            response = self.read_line(client)
        job_id = response.rstrip(b"\n").split(b" ")[1]
        self.wait_for(self.stdout, b"job " + job_id + b" queued: no worker connected")
        worker = self.worker()
        next_id = self.submit(worker)
        worker.sendall(b"RESULT " + next_id + b" DONE 0 0\n")
        self.wait_for(self.stdout, b"job " + next_id + b" finished: DONE 0\n")


if __name__ == "__main__":
    unittest.main()
