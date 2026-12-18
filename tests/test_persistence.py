"""Replay and journal-failure regressions; every test owns a temporary jobs.log."""
import os
import hashlib
from pathlib import Path
import shlex
import socket
import subprocess
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]


class PersistenceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = tempfile.TemporaryDirectory(prefix="job-runner-persistence-build-")
        cls.addClassCleanup(cls.build.cleanup)
        cls.executable = str(Path(cls.build.name) / "server")
        subprocess.run([
            "cc", "-std=c11", "-Wall", "-Wextra", "-Wpedantic", "-Werror", "-pthread",
            *shlex.split(os.environ.get("JOB_RUNNER_TEST_CFLAGS", "")),
            *(str(ROOT / "src" / name) for name in
              ("server.c", "scheduler.c", "jobs.c", "net_utils.c", "persistence.c", "resources.c")),
            str(ROOT / "tests/journal_fault.c"),
            "-Wl,--wrap=write,--wrap=read,--wrap=ftruncate,--wrap=fsync", "-o", cls.executable,
        ], check=True)

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="job-runner-persistence-")
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name)
        self.log = tempfile.TemporaryFile()
        self.addCleanup(self.log.close)
        self.process = None
        self.addCleanup(self.stop_server)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.start_server()

    def contents(self):
        return os.pread(self.log.fileno(), os.fstat(self.log.fileno()).st_size, 0)

    def start_server(self):
        before = self.contents().count(b"server: listening on port")
        self.process = subprocess.Popen([self.executable, str(self.port)],
                                        cwd=self.path, stdout=self.log, stderr=self.log)
        deadline = time.monotonic() + 2
        while self.contents().count(b"server: listening on port") == before:
            self.assertIsNone(self.process.poll(), self.contents())
            self.assertLess(time.monotonic(), deadline, self.contents())
            time.sleep(0.01)

    def stop_server(self):
        if self.process is not None:
            if self.process.poll() is None:
                self.process.terminate()
            self.process.wait(timeout=2)

    def restart_with(self, journal):
        self.stop_server()
        (self.path / "jobs.log").write_bytes(journal)
        self.start_server()

    def request(self, text):
        with socket.create_connection(("127.0.0.1", self.port), timeout=3) as peer:
            peer.sendall(text + b"\n")
            data = bytearray()
            while True:
                chunk = peer.recv(4096)
                if not chunk:
                    return bytes(data)
                data.extend(chunk)

    def fault(self, mode):
        (self.path / ".journal-fault").write_text(mode)

    def test_instructor_header_is_unchanged(self):
        self.assertEqual(hashlib.sha256((ROOT / "src/journal.h").read_bytes()).hexdigest(),
                         "b325c2742f6915d1e1e4f9fb558f73469fb5f141337f348a5d5ca93768b57998")

    def test_replay_skips_unknown_records_and_keeps_valid_jobs(self):
        journal = (b"FUTURE_EVENT before\nSUBMIT T5-1 10 0 printf one\n"
                   b"FUTURE_EVENT between\nSUBMIT T5-2 10 0 printf two\n"
                   b"FUTURE_EVENT after\n")
        self.restart_with(journal)
        for job_id in (b"T5-1", b"T5-2"):
            self.assertEqual(self.request(b"STATUS " + job_id), b"0 " + job_id + b" QUEUED\n")
        self.assertEqual((self.path / "jobs.log").read_bytes(), journal)
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-3\n")

    def test_invalid_submit_does_not_create_ghost_job_or_advance_counter(self):
        bad = [b"SUBMIT T13-1 10 0 true", b"SUBMIT garbage 10 0 true",
               b"SUBMIT T5-01 10 0 true", b"SUBMIT T5-99999999999999999999999 10 0 true",
               b"SUBMIT T5-1 0 0 true", b"SUBMIT T5-1 10 10 true",
               b"SUBMIT T5-1 10 0 ", b"SUBMIT T5-1 10 0 x\x00hidden",
               b"SUBMIT T5-1 10 0 " + b"x" * 2049]
        self.restart_with(b"\n".join(bad) + b"\nSUBMIT T5-1 10 0 true\n")
        self.assertEqual(self.request(b"STATUS T5-1"), b"0 T5-1 QUEUED\n")
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-2\n")

    def test_replay_restores_explicit_sequence_with_gaps(self):
        self.restart_with(b"SUBMIT T5-7 10 0 true\n")
        self.assertEqual(self.request(b"STATUS T5-7"), b"0 T5-7 QUEUED\n")
        self.assertEqual(self.request(b"STATUS T5-1"), b"2 T5-1 UNKNOWN\n")
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-8\n")

    def test_bad_state_is_skipped_without_mutating_valid_job(self):
        self.restart_with(
            b"SUBMIT T5-1 10 0 true\n"
            b"STATE T5-1 RUNNING BOGUS 0 1 0 1 1 0\n"
            b"STATE T5-1 RUNNING NONE 0 999999999999999999999 0 1 1 0\n"
            b"STATE T5-1 RUNNING NONE 0 1 0 1 1 0 extra\n"
            b"STATE T5-1 RUNNING NONE 0 1 0 1 1 0\n"
            b"STATE T5-1 DONE NONE 999 -1 0 1 1 2\n"
            b"STATE T5-1 DONE NONE 3 -1 0 1 1 2\n"
            b"STATE T5-1 QUEUED NONE 0 -1 0 1 0 0\n")
        self.assertEqual(self.request(b"STATUS T5-1"), b"0 T5-1 DONE 3\n")

    def test_incomplete_tail_is_removed_and_replay_does_not_duplicate_records(self):
        complete = b"SUBMIT T5-1 10 0 true\n"
        self.restart_with(complete + b"SUBMIT T5-2")
        self.assertEqual((self.path / "jobs.log").read_bytes(), complete)
        self.stop_server()
        self.start_server()
        self.assertEqual((self.path / "jobs.log").read_bytes(), complete)
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-2\n")

    def test_interrupted_replay_retries_the_whole_record(self):
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-1\n")
        self.stop_server()
        (self.path / ".journal-read-fault").write_text("eintr")
        self.start_server()
        self.assertFalse((self.path / ".journal-read-fault").exists())
        self.assertEqual(self.request(b"STATUS T5-1"), b"0 T5-1 QUEUED\n")

    def test_actual_replay_read_error_aborts_startup(self):
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-1\n")
        self.stop_server()
        (self.path / ".journal-read-fault").write_text("error")
        before = self.contents().count(b"server: listening on port")
        self.process = subprocess.Popen([self.executable, str(self.port)],
                                        cwd=self.path, stdout=self.log, stderr=self.log)
        self.process.wait(timeout=2)
        self.assertEqual(self.process.returncode, 1)
        self.assertEqual(self.contents().count(b"server: listening on port"), before)
        self.assertIn(b"server: jobs.log:", self.contents())

    def test_interrupted_torn_tail_open_is_retried_before_appending(self):
        complete = b"SUBMIT T5-1 10 0 true\n"
        self.stop_server()
        (self.path / "jobs.log").write_bytes(complete + b"SUBMIT T5-2 unfinished")
        (self.path / ".journal-open-fault").write_text("eintr")
        self.start_server()
        self.assertEqual((self.path / "jobs.log").read_bytes(), complete)
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-2\n")
        self.stop_server()
        self.start_server()
        self.assertEqual(self.request(b"STATUS T5-2"), b"0 T5-2 QUEUED\n")

    def test_actual_torn_tail_open_read_error_aborts_startup(self):
        self.stop_server()
        (self.path / "jobs.log").write_bytes(b"SUBMIT T5-1 10 0 true\npartial")
        (self.path / ".journal-open-fault").write_text("error")
        self.process = subprocess.Popen([self.executable, str(self.port)],
                                        cwd=self.path, stdout=self.log, stderr=self.log)
        self.process.wait(timeout=2)
        self.assertEqual(self.process.returncode, 1)

    def test_second_server_cannot_trim_locked_journal(self):
        # The guard lock must precede the header's tail repair.
        with (self.path / "jobs.log").open("ab") as journal:
            journal.write(b"unfinished tail")
        before = (self.path / "jobs.log").read_bytes()
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            other_port = probe.getsockname()[1]
        second = subprocess.run([self.executable, str(other_port)], cwd=self.path,
                                capture_output=True, timeout=2)
        self.assertEqual(second.returncode, 1)
        self.assertEqual((self.path / "jobs.log").read_bytes(), before)
        self.assertIsNone(self.process.poll())

    def test_short_journal_write_is_completed(self):
        self.fault("short-write")
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-1\n")
        self.stop_server()
        self.start_server()
        self.assertEqual(self.request(b"STATUS T5-1"), b"0 T5-1 QUEUED\n")

    def test_interrupted_journal_write_is_retried(self):
        self.fault("eintr")
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-1\n")

    def test_failed_append_with_safe_rollback_does_not_consume_id(self):
        self.fault("sync-error")
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"4 ERR cannot create job\n")
        self.assertEqual((self.path / "jobs.log").read_bytes(), b"")
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-1\n")

    def check_failed_repair(self, mode):
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-1\n")
        self.fault(mode)
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"4 ERR cannot create job\n")
        damaged = (self.path / "jobs.log").read_bytes()
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"4 ERR cannot create job\n")
        self.assertEqual(self.request(b"CANCEL T5-1"), b"4 ERR cannot cancel\n")
        self.assertEqual((self.path / "jobs.log").read_bytes(), damaged)
        self.assertEqual(self.request(b"STATUS T5-1"), b"0 T5-1 QUEUED\n")
        self.stop_server()
        self.start_server()
        self.assertEqual(self.request(b"STATUS T5-1"), b"0 T5-1 QUEUED\n")
        self.assertEqual(self.request(b"SUBMIT 10 0 true"), b"0 T5-2\n")

    def test_failed_tail_repair_disables_later_changes_until_restart(self):
        self.check_failed_repair("repair-error")

    def test_unsynced_tail_repair_disables_later_changes_until_restart(self):
        self.check_failed_repair("repair-sync-error")


if __name__ == "__main__":
    unittest.main()
