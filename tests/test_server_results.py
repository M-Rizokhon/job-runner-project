"""Run with: python3 -B -m unittest discover -s tests -v."""

import os
from concurrent.futures import ThreadPoolExecutor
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
            ["cc", "-std=c11", "-Wall", "-Wextra", "-Wpedantic", "-Werror", "-pthread",
             str(ROOT / "src/server.c"), str(ROOT / "src/scheduler.c"), str(ROOT / "src/jobs.c"),
             str(ROOT / "src/net_utils.c"),
             "-o", cls.server],
            check=True,
        )
        for name, sources in (("client", ["client.c", "net_utils.c"]),
                              ("worker", ["worker.c", "runner.c", "net_utils.c"])):
            executable = str(Path(cls.build.name) / name)
            subprocess.run(
                ["cc", "-std=c11", "-Wall", "-Wextra", "-Wpedantic", "-Werror", "-pthread",
                 *(str(ROOT / "src" / source) for source in sources), "-o", executable],
                check=True,
            )
            setattr(cls, name + "_executable", executable)

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="job-runner-server-")
        self.addCleanup(self.directory.cleanup)
        self.stdout = tempfile.TemporaryFile()
        self.stderr = tempfile.TemporaryFile()
        self.addCleanup(self.stdout.close)
        self.addCleanup(self.stderr.close)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.process = subprocess.Popen(
            [self.server, str(self.port)],
            stdout=self.stdout, stderr=self.stderr, cwd=self.directory.name,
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

    def request(self, line):
        with self.connect() as client:
            client.sendall(line + b"\n")
            header = self.read_line(client)
            body = bytearray()
            while True:
                chunk = client.recv(4096)
                if not chunk:
                    break
                body.extend(chunk)
            return header, bytes(body)

    def start_real_worker(self, capacity=1):
        log = tempfile.TemporaryFile()
        self.addCleanup(log.close)
        process = subprocess.Popen(
            [self.worker_executable, "127.0.0.1", str(self.port), str(capacity)],
            cwd=self.directory.name, stdout=log, stderr=log,
        )
        def stop():
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=3)
        self.addCleanup(stop)
        self.wait_for(self.stdout, f"worker connected, K={capacity}\n".encode())
        return process

    @staticmethod
    def descendants(parent):
        processes = {}
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            try:
                fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
                command = (entry / "cmdline").read_bytes().rstrip(b"\0").split(b"\0")
                processes[int(entry.name)] = (int(fields[1]), command)
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                pass
        found = []
        pending = [parent]
        while pending:
            current = pending.pop()
            for pid, (ppid, command) in processes.items():
                if ppid == current:
                    found.append((pid, command))
                    pending.append(pid)
        return found

    def test_scheduler_fifo_capacity_and_result_ownership(self):
        worker = self.connect()
        worker.sendall(b"WORKER 2\n")
        self.wait_for(self.stdout, b"worker connected, K=2\n")
        ids = []
        for priority in (9, 0, 0):
            with self.connect() as client:
                client.sendall(f"SUBMIT 5 {priority} true\n".encode())
                ids.append(self.read_line(client).strip().split()[1])
        first, second = self.read_line(worker), self.read_line(worker)
        self.assertTrue(first.startswith(b"RUN " + ids[0] + b" "))
        self.assertTrue(second.startswith(b"RUN " + ids[1] + b" "))
        worker.settimeout(0.15)
        with self.assertRaises(TimeoutError):
            worker.recv(1)
        worker.settimeout(3)
        other = self.worker()
        self.assertTrue(self.read_line(other).startswith(b"RUN " + ids[2] + b" "))
        other.sendall(b"RESULT " + ids[0] + b" DONE 0 5\nspoof")
        self.wait_for(self.stderr, b"ignoring unassigned RESULT")
        self.assertEqual(self.request(b"STATUS " + ids[0]),
                         (b"0 " + ids[0] + b" RUNNING\n", b""))
        for connection, job_id in ((worker, ids[0]), (worker, ids[1]), (other, ids[2])):
            connection.sendall(b"RESULT " + job_id + b" DONE 0 0\n")
            self.wait_for(self.stdout, b"job " + job_id + b" finished: DONE 0")

    def test_scheduler_k1_runs_three_sleep3_jobs_serially(self):
        worker = self.start_real_worker()
        started = time.monotonic()
        ids = []
        for _ in range(3):
            with self.connect() as client:
                client.sendall(b"SUBMIT 10 0 sleep 3\n")
                ids.append(self.read_line(client).strip().split()[1])
        self.assertLess(time.monotonic() - started, 2)
        maximum = 0
        while time.monotonic() - started < 13:
            count = sum(command == [b"sleep", b"3"]
                        for _, command in self.descendants(worker.pid))
            maximum = max(maximum, count)
            self.assertLessEqual(count, 1)
            states = [self.request(b"STATUS " + job_id)[0] for job_id in ids]
            if all(state.endswith(b" DONE 0\n") for state in states):
                break
            time.sleep(0.05)
        else:
            self.fail("Three K=1 jobs did not finish within 13 seconds")
        elapsed = time.monotonic() - started
        self.assertEqual(maximum, 1)
        self.assertGreaterEqual(elapsed, 9)
        self.assertLess(elapsed, 12)
        print(f"M2 acceptance: K=1 three sleep-3 jobs finished in {elapsed:.3f}s; max sleepers={maximum}")

    def test_worker_loss_requeues_oldest_job_before_newer_submissions(self):
        lost = self.worker()
        first = self.submit(lost)
        with self.connect() as client:
            client.sendall(b"SUBMIT 5 0 printf newer\n")
            second = self.read_line(client).strip().split()[1]
        lost.close()
        self.wait_for(self.stderr, b"job " + first + b" returned to QUEUED")
        replacement = self.worker()
        self.assertEqual(self.read_line(replacement), b"RUN " + first + b" 5 printf test\n")
        replacement.sendall(b"RESULT " + first + b" DONE 0 0\n")
        self.assertEqual(self.read_line(replacement), b"RUN " + second + b" 5 printf newer\n")
        replacement.sendall(b"RESULT " + second + b" DONE 0 0\n")
        self.wait_for(self.stdout, b"job " + second + b" finished: DONE 0")

    def test_worker_limit_and_non_repeating_ids_on_slot_reuse(self):
        workers = [self.worker() for _ in range(32)]
        extra = self.connect()
        extra.sendall(b"WORKER 1\n")
        self.assertEqual(self.read_line(extra), b"4 ERR too many workers\n")
        for worker in workers:
            worker.close()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            candidate = self.connect()
            candidate.sendall(b"WORKER 1\n")
            try:
                candidate.settimeout(0.05)
                line = candidate.recv(1)
            except TimeoutError:
                break  # Registration succeeds without an acknowledgment.
            candidate.close()
            self.assertEqual(line, b"4")
        else:
            self.fail("Disconnected worker slot was not reusable")
        candidate.settimeout(3)
        job_id = self.submit(candidate)
        self.wait_for(self.stdout, b"job " + job_id + b" dispatched, worker=33")
        candidate.sendall(b"RESULT " + job_id + b" DONE 0 0\n")

    def test_silent_connection_does_not_block_clients(self):
        silent = self.connect()
        started = time.monotonic()
        response, _ = self.request(b"SUBMIT 5 0 true")
        self.assertTrue(response.startswith(b"0 T"))
        self.assertLess(time.monotonic() - started, 1)
        silent.close()

    def test_eight_clients_reply_promptly_and_running_status_is_visible(self):
        self.start_real_worker()
        def submit(_):
            return subprocess.run(
                [self.client_executable, "127.0.0.1", str(self.port),
                 "submit", "sleep 2", "10"], capture_output=True, timeout=3,
            )
        started = time.monotonic()
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(submit, range(8)))
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 2)
        for result in results:
            self.assertEqual(result.returncode, 0, result.stderr)
        ids = [result.stdout.strip() for result in results]
        self.assertEqual(len(set(ids)), 8)
        running = [job_id for job_id in ids
                   if self.request(b"STATUS " + job_id)[0].endswith(b" RUNNING\n")]
        self.assertEqual(len(running), 1)
        for job_id in sorted(ids):
            self.wait_for(self.stdout, b"job " + job_id + b" finished: DONE 0")
        print(f"M1 acceptance: eight sleep-2 submits returned in {elapsed:.3f}s; RUNNING visible")

    def test_result_kinds_binary_output_and_worker_reuse(self):
        worker = self.worker()
        cases = [
            (b"DONE", 0, b"a\x00b\n", b"DONE 0"),
            (b"DONE", 7, b"", b"DONE 7"),
            (b"TIMEOUT", 0, b"partial", b"KILLED TIMEOUT"),
            (b"SIGNAL", 9, b"", b"KILLED SIGNAL 9"),
            (b"CANCELLED", 0, b"", b"CANCELLED"),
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
                self.assertEqual((Path(self.directory.name) / "out" / job_id.decode()).read_bytes(), body)
                self.assertEqual(self.request(b"STATUS " + job_id),
                                 (b"0 " + job_id + b" " + status + b"\n", b""))
                self.assertEqual(self.request(b"FETCH " + job_id),
                                 (f"0 OUTPUT {len(body)}\n".encode(), body))
        self.assertEqual(self.contents(self.stderr), b"")

    def test_malformed_results_disconnect_and_requeue_without_reading_body(self):
        cases = [
            b"RESULT {id} DONE 0 -1\n",
            b"RESULT {id} DONE 0 65537\n",
            b"RESULT {id} DONE 0 999999999999999999999999999\n",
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
                replacement = self.worker()
                self.assertTrue(self.read_line(replacement).startswith(b"RUN " + job_id + b" "))
                replacement.sendall(b"RESULT " + job_id + b" DONE 0 0\n")
                self.wait_for(self.stdout, b"job " + job_id + b" finished: DONE 0")
                replacement.close()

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
                replacement = self.worker()
                self.assertTrue(self.read_line(replacement).startswith(b"RUN " + job_id + b" "))
                replacement.sendall(b"RESULT " + job_id + b" DONE 0 0\n")
                self.wait_for(self.stdout, b"job " + job_id + b" finished: DONE 0")
                replacement.close()

    def test_no_worker_stays_queued_and_server_accepts_again(self):
        with self.connect() as client:
            client.sendall(b"SUBMIT 5 0 printf test\n")
            response = self.read_line(client)
        job_id = response.rstrip(b"\n").split(b" ")[1]
        self.wait_for(self.stdout, b"job " + job_id + b" queued: no worker connected")
        worker = self.worker()
        self.assertEqual(self.read_line(worker), b"RUN " + job_id + b" 5 printf test\n")
        worker.sendall(b"RESULT " + job_id + b" DONE 0 0\n")
        self.wait_for(self.stdout, b"job " + job_id + b" finished: DONE 0\n")
        next_id = self.submit(worker)
        worker.sendall(b"RESULT " + next_id + b" DONE 0 0\n")
        self.wait_for(self.stdout, b"job " + next_id + b" finished: DONE 0\n")

    def test_queued_status_fetch_unknown_ids_and_cancel_stub(self):
        header, _ = self.request(b"SUBMIT 5 0 echo hello")
        job_id = header.rstrip().split()[1]
        self.assertEqual(self.request(b"STATUS " + job_id),
                         (b"0 " + job_id + b" QUEUED\n", b""))
        self.assertEqual(self.request(b"FETCH " + job_id),
                         (b"1 " + job_id + b" NOT FINISHED\n", b""))
        prefix = job_id.split(b"-")[0] + b"-"
        for bad in (b"garbage", prefix, prefix + b"9999999999999999999999",
                    b"T999-1", prefix + b"01", b"x" * 63):
            self.assertEqual(self.request(b"STATUS " + bad),
                             (b"2 " + bad + b" UNKNOWN\n", b""))
            self.assertEqual(self.request(b"FETCH " + bad),
                             (b"2 " + bad + b" UNKNOWN\n", b""))
        self.assertEqual(self.request(b"CANCEL " + job_id),
                         (b"4 ERR not implemented\n", b""))

    def test_status_and_fetch_reject_bad_request_arity(self):
        for word in (b"STATUS", b"FETCH"):
            for suffix in (b"", b" ", b" T5-1 extra", b" T5-1 ",
                           b"  T5-1", b" T5-1\textra"):
                with self.subTest(request=word + suffix):
                    self.assertEqual(self.request(word + suffix),
                                     (b"4 ERR bad request\n", b""))

    def test_status_and_fetch_reject_unsafe_or_oversized_ids(self):
        for word in (b"STATUS", b"FETCH"):
            for bad in (b"x" * 64, b"x" * 1000, b"../out", b"T5-1\x1b", b"T5-1\xff"):
                with self.subTest(word=word, id=bad[:70]):
                    self.assertEqual(self.request(word + b" " + bad),
                                     (b"4 ERR bad id\n", b""))

    def test_unknown_id_cli_output_matches_spec(self):
        for action in ("status", "fetch"):
            result = subprocess.run(
                [self.client_executable, "127.0.0.1", str(self.port), action, "T5-99"],
                capture_output=True, timeout=3,
            )
            self.assertEqual((result.returncode, result.stdout, result.stderr),
                             (2, b"T5-99 UNKNOWN\n", b""))

    def test_team_twelve_override_matches_unknown_id_spec_example(self):
        with tempfile.TemporaryDirectory(prefix="job-runner-team12-") as directory:
            executable = str(Path(directory) / "server")
            subprocess.run(
                ["cc", "-std=c11", "-Wall", "-Wextra", "-Wpedantic", "-Werror", "-pthread",
                 "-DTEAM_NUMBER=12", str(ROOT / "src/server.c"),
                 str(ROOT / "src/jobs.c"), str(ROOT / "src/net_utils.c"),
                 str(ROOT / "src/scheduler.c"), "-o", executable], check=True,
            )
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]
            with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
                process = subprocess.Popen([executable, str(port)], cwd=directory,
                                           stdout=stdout, stderr=stderr)
                try:
                    deadline = time.monotonic() + 3
                    while b"server: listening on port" not in self.contents(stdout):
                        if process.poll() is not None or time.monotonic() >= deadline:
                            self.fail(f"Team-12 server failed: {self.contents(stderr)!r}")
                        time.sleep(0.01)
                    for action in ("status", "fetch"):
                        result = subprocess.run(
                            [self.client_executable, "127.0.0.1", str(port),
                             action, "T12-99999"], capture_output=True, timeout=3,
                        )
                        self.assertEqual((result.returncode, result.stdout, result.stderr),
                                         (2, b"T12-99999 UNKNOWN\n", b""))
                    with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
                        client.sendall(b"SUBMIT 1 0 true\n")
                        self.assertEqual(self.read_line(client), b"0 T12-1\n")
                finally:
                    if process.poll() is None:
                        process.terminate()
                    process.wait(timeout=3)

    def test_command_limit_validation_and_table_growth(self):
        response, _ = self.request(b"SUBMIT 5 0 " + b"x" * 2048)
        first = response.rstrip().split()[1]
        self.assertTrue(response.startswith(b"0 T"))
        self.assertEqual(self.request(b"SUBMIT 5 0 " + b"x" * 2049),
                         (b"4 ERR command too long\n", b""))
        self.assertEqual(self.request(b"SUBMIT 5 0 echo\rhello"),
                         (b"4 ERR bad SUBMIT\n", b""))
        self.assertEqual(self.request(b"SUBMIT 5 0 echo\x00hidden"),
                         (b"4 ERR malformed line\n", b""))
        for _ in range(150):
            response, _ = self.request(b"SUBMIT 1 0 true")
            self.assertTrue(response.startswith(b"0 T"))
        self.assertEqual(self.request(b"STATUS " + first),
                         (b"0 " + first + b" QUEUED\n", b""))

    def test_worker_error_requeues_without_a_sixth_state(self):
        worker = self.worker()
        job_id = self.submit(worker)
        worker.sendall(b"RESULT " + job_id + b" ERROR 0 0\n")
        self.wait_for(self.stderr, b"job " + job_id + b" returned to QUEUED")
        self.assertEqual(self.read_line(worker), b"RUN " + job_id + b" 5 printf test\n")
        self.assertEqual(self.request(b"STATUS " + job_id),
                         (b"0 " + job_id + b" RUNNING\n", b""))
        self.assertFalse((Path(self.directory.name) / "out" / job_id.decode()).exists())
        worker.sendall(b"RESULT " + job_id + b" DONE 0 0\n")
        self.wait_for(self.stdout, b"job " + job_id + b" finished: DONE 0\n")
        next_id = self.submit(worker)
        worker.sendall(b"RESULT " + next_id + b" DONE 0 0\n")
        self.wait_for(self.stdout, b"job " + next_id + b" finished: DONE 0\n")

    def test_output_write_failure_never_marks_finished(self):
        worker = self.worker()
        job_id = self.submit(worker)
        # A directory at the destination forces the final rename to fail.
        path = Path(self.directory.name) / "out" / job_id.decode()
        path.mkdir()
        worker.sendall(b"RESULT " + job_id + b" DONE 0 3\nabc")
        self.wait_for(self.stderr, b"output could not be saved")
        self.assertNotIn(b"job " + job_id + b" finished:", self.contents(self.stdout))
        self.assertEqual(self.read_line(worker), b"RUN " + job_id + b" 5 printf test\n")
        self.assertEqual(self.request(b"STATUS " + job_id),
                         (b"0 " + job_id + b" RUNNING\n", b""))
        self.assertEqual(list(path.parent.glob(".*")), [])
        path.rmdir()
        worker.sendall(b"RESULT " + job_id + b" DONE 0 3\nabc")
        self.wait_for(self.stdout, b"job " + job_id + b" finished: DONE 0")

    def test_missing_or_truncated_output_returns_error_before_header(self):
        worker = self.worker()
        for missing in (False, True):
            job_id = self.submit(worker)
            worker.sendall(b"RESULT " + job_id + b" DONE 0 3\nabc")
            self.wait_for(self.stdout, b"job " + job_id + b" finished: DONE 0\n")
            path = Path(self.directory.name) / "out" / job_id.decode()
            if missing:
                path.unlink()
            else:
                path.write_bytes(b"a")
            self.assertEqual(self.request(b"FETCH " + job_id),
                             (b"4 ERR output unavailable\n", b""))
            self.wait_for(self.stderr, b"cannot fetch out/" + job_id)

    def test_real_client_and_worker_workflow(self):
        def client(*arguments):
            return subprocess.run(
                [self.client_executable, "127.0.0.1", str(self.port), *arguments],
                capture_output=True, timeout=3,
            )

        submitted = client("submit", "echo queued", "10")
        self.assertEqual(submitted.returncode, 0, submitted.stderr)
        queued_id = submitted.stdout.strip().decode()
        status = client("status", queued_id)
        self.assertEqual(status.stdout, f"{queued_id} QUEUED\n".encode())
        fetched = client("fetch", queued_id)
        self.assertEqual((fetched.returncode, fetched.stdout, fetched.stderr),
                         (1, b"", f"{queued_id} NOT FINISHED\n".encode()))

        worker_log = tempfile.TemporaryFile()
        self.addCleanup(worker_log.close)
        process = subprocess.Popen(
            [self.worker_executable, "127.0.0.1", str(self.port)],
            cwd=self.directory.name, stdout=worker_log, stderr=worker_log,
        )
        def stop_worker():
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=3)
        self.addCleanup(stop_worker)
        self.wait_for(self.stdout, b"worker connected, K=1\n")

        for command, expected_status, output in (
                ("echo hello", "DONE 0", b"hello\n"),
                (r"printf 'a\000b\n'", "DONE 0", b"a\x00b\n"),
                ("exit 7", "DONE 7", b""),
                ("kill -KILL $$", "KILLED SIGNAL 9", b"")):
            submitted = client("submit", command, "10")
            self.assertEqual(submitted.returncode, 0, submitted.stderr)
            job_id = submitted.stdout.strip()
            self.wait_for(self.stdout, b"job " + job_id + b" finished: " + expected_status.encode())
            status = client("status", job_id.decode())
            self.assertEqual((status.returncode, status.stdout, status.stderr),
                             (0, job_id + b" " + expected_status.encode() + b"\n", b""))
            fetched = client("fetch", job_id.decode())
            self.assertEqual((fetched.returncode, fetched.stdout, fetched.stderr), (0, output, b""))


if __name__ == "__main__":
    unittest.main()
