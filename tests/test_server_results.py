"""Run with: python3 -B -m unittest discover -s tests -v."""

import os
import shlex
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest


ROOT = Path(__file__).resolve().parents[1]
EXTRA_CFLAGS = shlex.split(os.environ.get("JOB_RUNNER_TEST_CFLAGS", ""))


class ServerResultsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = tempfile.TemporaryDirectory(prefix="job-runner-results-")
        cls.addClassCleanup(cls.build.cleanup)
        cls.server = str(Path(cls.build.name) / "server")
        subprocess.run(
            ["cc", "-std=c11", "-Wall", "-Wextra", "-Wpedantic", "-Werror", "-pthread",
             *EXTRA_CFLAGS,
             str(ROOT / "src/server.c"), str(ROOT / "src/scheduler.c"), str(ROOT / "src/jobs.c"),
             str(ROOT / "src/net_utils.c"),
             str(ROOT / "src/persistence.c"), str(ROOT / "src/resources.c"),
             "-o", cls.server],
            check=True,
        )
        for name, sources in (("client", ["client.c", "net_utils.c"]),
                              ("worker", ["worker.c", "runner.c", "net_utils.c", "resources.c"])):
            executable = str(Path(cls.build.name) / name)
            subprocess.run(
                ["cc", "-std=c11", "-Wall", "-Wextra", "-Wpedantic", "-Werror", "-pthread",
                 *EXTRA_CFLAGS,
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
        self.assertEqual(self.process.returncode, 0, self.contents(self.stderr))
        self.assert_clean_runtime(self.stderr)

    def assert_clean_runtime(self, log):
        output = self.contents(log)
        for error in (b"ERROR: AddressSanitizer", b"ERROR: LeakSanitizer", b"runtime error:"):
            self.assertNotIn(error, output)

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
        marker = f"worker connected, K={capacity}\n".encode()
        before = self.contents(self.stdout).count(marker)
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
            self.assertIn(process.returncode, (0, -9), self.contents(log))
            self.assert_clean_runtime(log)
        self.addCleanup(stop)
        deadline = time.monotonic() + 3
        while self.contents(self.stdout).count(marker) <= before:
            if process.poll() is not None or time.monotonic() >= deadline:
                self.fail(f"Worker failed to register: {self.contents(log)!r}")
            time.sleep(0.01)
        return process

    def submit_command(self, command, timeout=10):
        with self.connect() as client:
            client.sendall(f"SUBMIT {timeout} 0 {command}\n".encode())
            response = self.read_line(client)
        self.assertTrue(response.startswith(b"0 T"), response)
        return response.strip().split()[1]

    def wait_done(self, job_id, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            status = self.request(b"STATUS " + job_id)[0]
            if not status.endswith((b" QUEUED\n", b" RUNNING\n")):
                return status
            time.sleep(0.02)
        self.fail(f"Job did not finish: {job_id!r}")

    def test_connection_and_accepted_job_have_event_logs(self):
        worker = self.worker()
        before = self.contents(self.stdout).count(b"server: client connected")
        job_id = self.submit(worker)
        self.wait_for(self.stdout, b"server: job " + job_id + b" accepted\n")
        self.assertGreater(self.contents(self.stdout).count(b"server: client connected"), before)
        worker.sendall(b"RESULT " + job_id + b" DONE 0 0\n")
        self.wait_done(job_id)

    def test_unterminated_binary_output_does_not_join_next_event_line(self):
        worker = self.worker()
        job_id = self.submit(worker)
        body = b"raw\x00output"
        worker.sendall(b"RESULT " + job_id + b" DONE 0 10\n" + body)
        self.wait_done(job_id)
        next_id = self.submit(worker)
        self.wait_for(self.stdout, b"server: job " + next_id + b" dispatched")
        logged = self.contents(self.stdout)
        self.assertIn(body + b"\n", logged)
        self.assertNotIn(body + b"server:", logged)
        self.assertEqual(self.request(b"FETCH " + job_id), (b"0 OUTPUT 10\n", body))
        worker.sendall(b"RESULT " + next_id + b" DONE 0 0\n")
        self.wait_done(next_id)

    def test_k2_worker_runs_two_sleep3_jobs_in_parallel(self):
        worker = self.start_real_worker(2)
        started = time.monotonic()
        ids = [self.submit_command("sleep 3") for _ in range(2)]
        maximum = 0
        deadline = started + 5
        while time.monotonic() < deadline:
            count = sum(command == [b"sleep", b"3"]
                        for _, command in self.descendants(worker.pid))
            maximum = max(maximum, count)
            self.assertLessEqual(count, 2)
            if all(self.request(b"STATUS " + job_id)[0].endswith(b" DONE 0\n") for job_id in ids):
                break
            time.sleep(0.03)
        else:
            self.fail("K=2 jobs did not finish in five seconds")
        elapsed = time.monotonic() - started
        self.assertEqual(maximum, 2)
        self.assertGreaterEqual(elapsed, 3)
        self.assertLess(elapsed, 4.5)
        self.assertEqual(self.descendants(worker.pid), [])
        print(f"M3 acceptance: K=2 two sleep-3 jobs finished in {elapsed:.3f}s; max sleepers={maximum}")

    def test_two_workers_share_jobs(self):
        first = self.start_real_worker()
        second = self.start_real_worker()
        ids = [self.submit_command("sleep 1") for _ in range(2)]
        deadline = time.monotonic() + 0.8
        while time.monotonic() < deadline:
            if self.descendants(first.pid) and self.descendants(second.pid):
                break
            time.sleep(0.01)
        else:
            self.fail("Jobs were not spread across both workers")
        for job_id in ids:
            self.assertTrue(self.wait_done(job_id).endswith(b" DONE 0\n"))

    def test_parallel_binary_results_and_no_inherited_pipe_delays(self):
        worker = self.start_real_worker(2)
        baseline_fds = len(list(Path(f"/proc/{worker.pid}/fd").iterdir()))
        long_job = self.submit_command("sleep 1")
        started = time.monotonic()
        short_job = self.submit_command("printf short")
        self.assertTrue(self.wait_done(short_job, 0.8).endswith(b" DONE 0\n"))
        self.assertLess(time.monotonic() - started, 0.8)
        self.assertTrue(self.wait_done(long_job).endswith(b" DONE 0\n"))
        ids = [self.submit_command("head -c 65536 /dev/zero"),
               self.submit_command(r"head -c 65536 /dev/zero | tr '\000' A")]
        for job_id, body in zip(ids, (b"\0" * 65536, b"A" * 65536)):
            self.assertTrue(self.wait_done(job_id).endswith(b" DONE 0\n"))
            self.assertEqual(self.request(b"FETCH " + job_id), (b"0 OUTPUT 65536\n", body))
        self.assertEqual(len(list(Path(f"/proc/{worker.pid}/fd").iterdir())), baseline_fds)
        self.assertEqual(self.descendants(worker.pid), [])

    def test_sigkill_worker_requeues_job_for_replacement(self):
        worker = self.start_real_worker()
        job_id = self.submit_command("exec sleep 3")
        deadline = time.monotonic() + 2
        while not self.descendants(worker.pid):
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.01)
        worker.kill()
        worker.wait(timeout=2)
        self.wait_for(self.stderr, b"job " + job_id + b" returned to QUEUED")
        self.assertEqual(self.request(b"STATUS " + job_id),
                         (b"0 " + job_id + b" QUEUED\n", b""))
        self.start_real_worker()
        self.assertTrue(self.wait_done(job_id, 5).endswith(b" DONE 0\n"))
        self.assertIn(b"job " + job_id + b" dispatched, worker=2", self.contents(self.stdout))

    def test_timeout_kills_sleep100_group_after_two_seconds(self):
        worker = self.start_real_worker()
        started = time.monotonic()
        job_id = self.submit_command("sleep 100", timeout=2)
        status = self.wait_done(job_id, 4)
        elapsed = time.monotonic() - started
        self.assertEqual(status, b"0 " + job_id + b" KILLED TIMEOUT\n")
        self.assertGreaterEqual(elapsed, 2)
        self.assertLess(elapsed, 3.5)
        self.assertEqual(self.descendants(worker.pid), [])
        self.assertEqual(self.request(b"FETCH " + job_id), (b"0 OUTPUT 0\n", b""))
        print(f"M4 acceptance: sleep-100 timeout classified KILLED TIMEOUT in {elapsed:.3f}s; no children")

    def test_running_cancel_stops_job_and_preserves_partial_output(self):
        worker = self.start_real_worker()
        job_id = self.submit_command("printf partial; sleep 30", timeout=60)
        deadline = time.monotonic() + 2
        while not self.descendants(worker.pid):
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.01)
        started = time.monotonic()
        self.assertEqual(self.request(b"CANCEL " + job_id),
                         (b"0 " + job_id + b" CANCELLED\n", b""))
        self.assertEqual(self.wait_done(job_id), b"0 " + job_id + b" CANCELLED\n")
        self.assertLess(time.monotonic() - started, 2)
        self.assertEqual(self.descendants(worker.pid), [])
        header, body = self.request(b"FETCH " + job_id)
        self.assertIn(body, (b"", b"partial"))
        self.assertEqual(header, f"0 OUTPUT {len(body)}\n".encode())
        self.assertEqual(self.request(b"CANCEL " + job_id),
                         (b"1 " + job_id + b" ALREADY FINISHED\n", b""))

    def wait_running(self, job_id):
        deadline = time.monotonic() + 3
        while self.request(b"STATUS " + job_id)[0] != b"0 " + job_id + b" RUNNING\n":
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.005)

    def test_status_right_after_cancel_is_never_running(self):
        worker = self.start_real_worker()
        for _ in range(20):
            job_id = self.submit_command("sleep 30", timeout=60)
            self.wait_running(job_id)
            self.assertEqual(self.request(b"CANCEL " + job_id)[0],
                             b"0 " + job_id + b" CANCELLED\n")
            # One look only, no retry: the first answer must already be right.
            self.assertEqual(self.request(b"STATUS " + job_id)[0],
                             b"0 " + job_id + b" CANCELLED\n")
            self.assertEqual(self.descendants(worker.pid), [])

    def test_cancel_waits_for_worker_without_blocking_other_clients(self):
        worker = self.worker()
        job_id = self.submit(worker)
        with self.connect() as first, self.connect() as second:
            for client in (first, second):
                client.sendall(b"CANCEL " + job_id + b"\n")
                self.assertEqual(self.read_line(worker), b"CANCEL " + job_id + b"\n")
            first.settimeout(0.3)
            with self.assertRaises(TimeoutError):
                first.recv(1)
            first.settimeout(3)
            # While both cancels sleep, the server still serves everybody else.
            self.assertEqual(self.request(b"STATUS " + job_id)[0],
                             b"0 " + job_id + b" RUNNING\n")
            other_id = self.submit_command("true")
            worker.sendall(b"RESULT " + job_id + b" CANCELLED 0 0\n")
            for client in (first, second):
                self.assertEqual(self.read_line(client), b"0 " + job_id + b" CANCELLED\n")
        self.assertEqual(self.read_line(worker), b"RUN " + other_id + b" 10 true\n")

    def test_cancel_is_kept_when_worker_disappears(self):
        worker = self.worker()
        job_id = self.submit(worker)
        with self.connect() as client:
            client.sendall(b"CANCEL " + job_id + b"\n")
            self.assertEqual(self.read_line(worker), b"CANCEL " + job_id + b"\n")
            worker.close()
            self.assertEqual(self.read_line(client), b"0 " + job_id + b" CANCELLED\n")
        self.assertEqual(self.request(b"STATUS " + job_id)[0],
                         b"0 " + job_id + b" CANCELLED\n")

    def test_cancel_gives_up_on_a_hanging_worker(self):
        worker = self.worker()
        job_id = self.submit(worker)
        with self.connect() as client:
            client.settimeout(8)
            started = time.monotonic()
            client.sendall(b"CANCEL " + job_id + b"\n")
            self.assertEqual(self.read_line(client), b"4 ERR cancel not confirmed\n")
            self.assertGreater(time.monotonic() - started, 4)
        # The request is remembered: a late DONE still becomes CANCELLED.
        worker.sendall(b"RESULT " + job_id + b" DONE 0 0\n")
        self.assertEqual(self.wait_done(job_id), b"0 " + job_id + b" CANCELLED\n")

    def test_cancel_racing_with_job_finish_gives_one_consistent_answer(self):
        worker = self.start_real_worker(4)
        def race(number):
            job_id = self.submit_command("sleep 0.05")
            time.sleep(0.03 + (number % 20) * 0.003)
            return job_id, self.request(b"CANCEL " + job_id)[0]
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(race, range(200)))
        answers = {"cancelled": 0, "finished": 0}
        for job_id, answer in results:
            status = self.request(b"STATUS " + job_id)[0]
            if answer == b"0 " + job_id + b" CANCELLED\n":
                answers["cancelled"] += 1
                self.assertEqual(status, b"0 " + job_id + b" CANCELLED\n")
            else:
                answers["finished"] += 1
                self.assertEqual(answer, b"1 " + job_id + b" ALREADY FINISHED\n")
                self.assertEqual(status, b"0 " + job_id + b" DONE 0\n")
        # Both sides must win sometimes, or this test did not create a race.
        self.assertGreater(answers["cancelled"], 0)
        self.assertGreater(answers["finished"], 0)
        self.assertEqual(self.descendants(worker.pid), [])
        # All four slots must still be free.
        ids = [self.submit_command("sleep 1") for _ in range(4)]
        for job_id in ids:
            self.wait_running(job_id)
        print(f"Cancel/finish race: {answers}")

    def test_cancel_validates_unknown_and_malformed_ids(self):
        self.assertEqual(self.request(b"CANCEL T5-999"), (b"2 T5-999 UNKNOWN\n", b""))
        self.assertEqual(self.request(b"CANCEL"), (b"4 ERR bad request\n", b""))
        self.assertEqual(self.request(b"CANCEL T5-1 extra"), (b"4 ERR bad request\n", b""))

    def test_timeout_handles_closed_and_continuously_filled_output_pipes(self):
        worker = self.start_real_worker(2)
        ids = [self.submit_command("exec 1>&- 2>&-; sleep 100", 1),
               self.submit_command("yes x", 1)]
        for job_id in ids:
            self.assertEqual(self.wait_done(job_id, 3), b"0 " + job_id + b" KILLED TIMEOUT\n")
        self.assertEqual(self.descendants(worker.pid), [])
        header, body = self.request(b"FETCH " + ids[1])
        self.assertEqual(header, b"0 OUTPUT 65536\n")
        self.assertEqual(len(body), 65536)

    def test_worker_sigterm_reaps_jobs_and_reports_signal9_within_two_seconds(self):
        worker = self.start_real_worker(2)
        ids = [self.submit_command("sleep 100", 120) for _ in range(2)]
        deadline = time.monotonic() + 2
        while True:
            children = self.descendants(worker.pid)
            if sum(command == [b"sleep", b"100"] for _, command in children) == 2:
                break
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.01)
        started = time.monotonic()
        worker.terminate()
        worker.wait(timeout=2)
        elapsed = time.monotonic() - started
        self.assertEqual(worker.returncode, 0)
        for job_id in ids:
            self.assertEqual(self.wait_done(job_id), b"0 " + job_id + b" KILLED SIGNAL 9\n")
        for pid, _ in children:
            self.assertFalse(Path(f"/proc/{pid}").exists(), f"Unreaped job process {pid}")
        print(f"M5 acceptance: worker SIGTERM exited in {elapsed:.3f}s; all job children reaped")

    def test_server_sigterm_unblocks_partial_frames_and_restarts_same_port(self):
        silent = self.connect()
        worker = self.worker()
        job_id = self.submit(worker)
        worker.sendall(b"RESULT " + job_id + b" DONE 0 5\nab")
        started = time.monotonic()
        self.process.terminate()
        self.process.wait(timeout=2)
        elapsed = time.monotonic() - started
        self.assertEqual(self.process.returncode, 0, self.contents(self.stderr))
        self.assertIn(b"server: shutting down\n", self.contents(self.stdout))
        self.assert_clean_runtime(self.stderr)
        silent.close()
        worker.close()
        before = self.contents(self.stdout).count(b"server: listening on port")
        self.process = subprocess.Popen([self.server, str(self.port)],
                                       cwd=self.directory.name, stdout=self.stdout, stderr=self.stderr)
        deadline = time.monotonic() + 2
        while self.contents(self.stdout).count(b"server: listening on port") <= before:
            self.assertIsNone(self.process.poll(), self.contents(self.stderr))
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.01)
        self.assertEqual(self.request(b"STATUS T5-999"), (b"2 T5-999 UNKNOWN\n", b""))
        print(f"M5 acceptance: server SIGTERM exited in {elapsed:.3f}s; same port restarted immediately")

    def test_worker_sigterm_interrupts_partial_run_header(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            listener.settimeout(3)
            log = tempfile.TemporaryFile()
            self.addCleanup(log.close)
            worker = subprocess.Popen([self.worker_executable, "127.0.0.1",
                                       str(listener.getsockname()[1])], stdout=log, stderr=log)
            try:
                with listener.accept()[0] as connection:
                    self.assertEqual(self.read_line(connection), b"WORKER 1\n")
                    connection.sendall(b"RUN T5-1 100 ")
                    worker.terminate()
                    worker.wait(timeout=2)
                    self.assertEqual(worker.returncode, 0, self.contents(log))
                    self.assert_clean_runtime(log)
            finally:
                if worker.poll() is None:
                    worker.kill()
                worker.wait(timeout=3)

    def test_parallel_short_jobs_keep_stable_records_and_binary_frames(self):
        worker = self.start_real_worker(4)
        baseline = len(list(Path(f"/proc/{worker.pid}/fd").iterdir()))
        def submit(number):
            return number, self.submit_command(f"printf job-{number}")
        with ThreadPoolExecutor(max_workers=8) as pool:
            records = list(pool.map(submit, range(64)))
        self.assertEqual(len({job_id for _, job_id in records}), 64)
        for number, job_id in records:
            self.assertTrue(self.wait_done(job_id).endswith(b" DONE 0\n"))
            output = f"job-{number}".encode()
            self.assertEqual(self.request(b"FETCH " + job_id),
                             (f"0 OUTPUT {len(output)}\n".encode(), output))
        self.assertEqual(self.descendants(worker.pid), [])
        self.assertEqual(len(list(Path(f"/proc/{worker.pid}/fd").iterdir())), baseline)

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
        # The official 25-second deadline covers all eight jobs together.
        deadline = started + 25
        for job_id in ids:
            remaining = deadline - time.monotonic()
            self.assertGreater(remaining, 0)
            self.assertEqual(self.wait_done(job_id, remaining), b"0 " + job_id + b" DONE 0\n")
        self.assertLessEqual(time.monotonic() - started, 25)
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

    def test_queued_status_fetch_unknown_ids_and_cancellation(self):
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
                         (b"0 " + job_id + b" CANCELLED\n", b""))
        self.assertEqual(self.request(b"FETCH " + job_id), (b"0 OUTPUT 0\n", b""))
        self.assertEqual(self.request(b"CANCEL " + job_id),
                         (b"1 " + job_id + b" ALREADY FINISHED\n", b""))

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
                 *EXTRA_CFLAGS,
                 "-DTEAM_NUMBER=12", str(ROOT / "src/server.c"),
                 str(ROOT / "src/jobs.c"), str(ROOT / "src/net_utils.c"),
                 str(ROOT / "src/scheduler.c"),
                 str(ROOT / "src/persistence.c"), str(ROOT / "src/resources.c"), "-o", executable], check=True,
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
            self.assertEqual(process.returncode, 0, self.contents(worker_log))
            self.assert_clean_runtime(worker_log)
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
