"""Client framing and exit-code checks against a tiny scripted TCP peer."""

from pathlib import Path
import os
import shlex
import socket
import subprocess
import tempfile
import threading
import unittest


ROOT = Path(__file__).resolve().parents[1]
EXTRA_CFLAGS = shlex.split(os.environ.get("JOB_RUNNER_TEST_CFLAGS", ""))


class ClientTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = tempfile.TemporaryDirectory(prefix="job-runner-client-")
        cls.addClassCleanup(cls.build.cleanup)
        cls.client = str(Path(cls.build.name) / "client")
        subprocess.run(
            ["cc", "-std=c11", "-Wall", "-Wextra", "-Wpedantic", "-Werror",
             *EXTRA_CFLAGS,
             str(ROOT / "src/client.c"), str(ROOT / "src/net_utils.c"),
             "-o", cls.client], check=True,
        )

    def scripted(self, response, action="fetch", arguments=("T5-1",)):
        requests = []
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            listener.settimeout(3)
            port = listener.getsockname()[1]

            def peer():
                with listener.accept()[0] as connection:
                    connection.settimeout(3)
                    request = bytearray()
                    while not request.endswith(b"\n"):
                        byte = connection.recv(1)
                        if not byte:
                            break
                        request.extend(byte)
                    requests.append(bytes(request))
                    try:
                        connection.sendall(response)
                    except (BrokenPipeError, ConnectionResetError):
                        pass

            thread = threading.Thread(target=peer, daemon=True)
            thread.start()
            result = subprocess.run(
                [self.client, "127.0.0.1", str(port), action, *arguments],
                capture_output=True, timeout=3,
            )
            thread.join(timeout=3)
            self.assertFalse(thread.is_alive())
        self.assertEqual(len(requests), 1)
        return result, requests[0]

    def test_fetch_binary_empty_and_maximum_output(self):
        for body in (b"", b"hello\n", b"a\x00b", bytes(range(256)) * 256):
            with self.subTest(length=len(body)):
                response = f"0 OUTPUT {len(body)}\n".encode() + body
                result, request = self.scripted(response)
                self.assertEqual(request, b"FETCH T5-1\n")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout, body)
                self.assertEqual(result.stderr, b"")

    def test_fetch_reply_routing_and_spec_codes(self):
        for code, text in ((1, b"T5-1 NOT FINISHED"), (2, b"T5-99 UNKNOWN"),
                           (4, b"ERR output unavailable")):
            result, _ = self.scripted(str(code).encode() + b" " + text + b"\n")
            self.assertEqual(result.returncode, code)
            self.assertEqual(result.stdout, text + b"\n" if code == 2 else b"")
            self.assertEqual(result.stderr, b"" if code == 2 else text + b"\n")

    def test_bad_fetch_headers_and_truncated_bodies_are_protocol_errors(self):
        cases = [b"", b"0 OUTPUT 3\n", b"0 OUTPUT 3\nab", b"0 OUTPUT -1\n",
                 b"0 OUTPUT 65537\n", b"0 OUTPUT 999999999999999999999999\n",
                 b"0 OUTPUT \n", b"0 OUTPUT 1 extra\n", b"0 WRONG 0\n",
                 b"9 UNKNOWN\n", b"3 cannot connect\n", b"no code\n", b"0 OUTPUT 0\x00hidden\n",
                 b"0 OUTPUT 0", b"x" * 4096 + b"\n"]
        for response in cases:
            with self.subTest(response=response[:60]):
                result, _ = self.scripted(response)
                self.assertEqual(result.returncode, 4)
                self.assertEqual(result.stdout, b"")
                self.assertNotEqual(result.stderr, b"")

    def test_submit_and_status_use_line_replies(self):
        result, request = self.scripted(b"0 T5-1\n", "submit", ("echo hello", "10"))
        self.assertEqual(request, b"SUBMIT 10 0 echo hello\n")
        self.assertEqual((result.returncode, result.stdout, result.stderr),
                         (0, b"T5-1\n", b""))
        result, request = self.scripted(b"0 T5-1 KILLED SIGNAL 9\n", "status")
        self.assertEqual(request, b"STATUS T5-1\n")
        self.assertEqual((result.returncode, result.stdout, result.stderr),
                         (0, b"T5-1 KILLED SIGNAL 9\n", b""))
        result, _ = self.scripted(b"1 T5-1 ALREADY FINISHED\n", "cancel")
        self.assertEqual((result.returncode, result.stdout, result.stderr),
                         (1, b"T5-1 ALREADY FINISHED\n", b""))

    def test_ordinary_reply_codes_one_and_two_use_stdout(self):
        for code, text, action in ((1, b"T5-1 ALREADY FINISHED", "cancel"),
                                   (2, b"T5-99 UNKNOWN", "status")):
            result, _ = self.scripted(str(code).encode() + b" " + text + b"\n", action)
            self.assertEqual((result.returncode, result.stdout, result.stderr),
                             (code, text + b"\n", b""))
        result, _ = self.scripted(b"4 ERR bad id\n", "status")
        self.assertEqual((result.returncode, result.stdout, result.stderr),
                         (4, b"", b"ERR bad id\n"))

    def test_code_three_is_not_a_server_reply(self):
        result, _ = self.scripted(b"3 cannot connect\n", "status")
        self.assertEqual(result.returncode, 4)
        self.assertEqual(result.stdout, b"")
        self.assertIn(b"malformed reply", result.stderr)

    def test_cannot_connect_uses_exact_message_and_code_three(self):
        # Reserve a port without listening, so connect must fail.
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            port = reserved.getsockname()[1]
            result = subprocess.run(
                [self.client, "127.0.0.1", str(port), "status", "T5-1"],
                capture_output=True, timeout=3,
            )
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr, f"client: cannot connect to 127.0.0.1:{port}\n".encode())

    def test_usage_and_command_errors_are_code_four_before_connecting(self):
        cases = [[], ["127.0.0.1", "bad", "status", "T5-1"],
                 ["127.0.0.1", "1", "submit", "true", "0"],
                 ["127.0.0.1", "1", "submit", "true", "1", "10"],
                 ["127.0.0.1", "1", "submit", "echo\nhello", "1"],
                 ["127.0.0.1", "1", "submit", "x" * 2049, "1"],
                 ["127.0.0.1", "1", "status", "T5-1\nFETCH T5-1"]]
        for arguments in cases:
            result = subprocess.run([self.client, *arguments], capture_output=True, timeout=3)
            self.assertEqual(result.returncode, 4)
            self.assertEqual(result.stdout, b"")
            self.assertNotEqual(result.stderr, b"")


if __name__ == "__main__":
    unittest.main()
