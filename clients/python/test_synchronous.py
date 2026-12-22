"""Tests of the client against a primary that waits for a synchronous follower, whose binary GOLOGDB_BINARY names."""

import os
import pty
import signal
import subprocess
import tempfile
import time
import unittest
from typing import final, override

import gologdb

ADMIN_PASSWORD = "the administrative password"
REPLICATION_PASSWORD = "the replication password"


def _hash(password: str, destination: str) -> None:
    """Writes the hash of a password to a file, which "gologdb hash" reads from a terminal alone."""
    typing_end, terminal = pty.openpty()
    _ = os.write(typing_end, (password + "\n").encode())
    with open(destination, "w") as hash_file:
        _ = subprocess.run(
            [os.environ["GOLOGDB_BINARY"], "hash"],
            stdin=terminal,
            stdout=hash_file,
            stderr=subprocess.DEVNULL,
            check=True,
        )
    os.close(terminal)
    os.close(typing_end)


@final
class SynchronousTest(unittest.TestCase):
    directory = ""
    port = 0

    @override
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        _ = self.addCleanup(directory.cleanup)
        self.directory = directory.name
        for name in ("data", "follower"):
            os.mkdir(self.path(name))
        _hash(ADMIN_PASSWORD, self.path("admin-hash"))
        _hash(REPLICATION_PASSWORD, self.path("replication-hash"))
        with open(self.path("password"), "w") as password_file:
            _ = password_file.write(REPLICATION_PASSWORD + "\n")
        os.chmod(self.path("password"), 0o600)
        _ = subprocess.run(
            [
                "openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-days", "1",
                "-subj", "/CN=gologdb test", "-addext", "subjectAltName=IP:127.0.0.1",
                "-keyout", self.path("key.pem"), "-out", self.path("certificate.pem"),
            ],
            check=True,
            capture_output=True,
        )  # fmt: skip
        _, self.port = self.start(
            "-data-directory", self.path("data"), "-admin-password-hash", self.path("admin-hash"),
            "-certificate", self.path("certificate.pem"), "-key", self.path("key.pem"),
            "-replication-password-hash", self.path("replication-hash"),
            "-synchronous-followers", "1", "-synchronous-timeout", "1s",
        )  # fmt: skip
        with self.connect("admin", ADMIN_PASSWORD) as admin:
            with self.assertRaises(gologdb.TooFewFollowers):
                admin.set_credential("one", "the password of one")

    def path(self, name: str) -> str:
        return os.path.join(self.directory, name)

    def start(self, *arguments: str) -> tuple[subprocess.Popen[bytes], int]:
        """Starts the server and returns its process and the port that its first log line names."""
        log_end, server_end = os.pipe()
        process = subprocess.Popen(
            [os.environ["GOLOGDB_BINARY"], *arguments, "-listen", "127.0.0.1:0"], stderr=server_end
        )
        os.close(server_end)
        _ = self.addCleanup(lambda: (process.kill(), process.wait()))
        log = os.fdopen(log_end)
        _ = self.addCleanup(log.close)
        return process, int(log.readline().rstrip(".\n").rsplit(":", 1)[1])

    def connect(self, name: str, password: str) -> gologdb.Client:
        return gologdb.Client(
            "127.0.0.1", self.port, name, password, certificate_authority_file=self.path("certificate.pem")
        )

    def test_too_few_followers_then_unconfirmed_write(self) -> None:
        follower, _ = self.start(
            "-data-directory", self.path("follower"), "-admin-password-hash", self.path("admin-hash"),
            "-follow", "127.0.0.1:%d" % self.port, "-follow-password-file", self.path("password"),
            "-follow-certificate-authority-file", self.path("certificate.pem"), "-follow-synchronous",
        )  # fmt: skip
        deadline = time.monotonic() + 20
        with self.connect("admin", ADMIN_PASSWORD) as admin:
            while True:
                try:
                    admin.set_credential("one", "the password of one")
                    break
                except gologdb.TooFewFollowers as refused:
                    self.assertEqual(refused.status, 10)
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(0.05)
        with self.connect("one", "the password of one") as client:
            _ = client.put(b"confirmed", b"1")
            follower.send_signal(signal.SIGSTOP)
            with self.assertRaises(gologdb.UnconfirmedWrite) as raised:
                _ = client.put(b"unconfirmed", b"2")
            self.assertEqual(raised.exception.status, 11)
            self.assertEqual(raised.exception.sequence, client.sequence())
            self.assertEqual(client.get(b"unconfirmed"), gologdb.Entry(b"unconfirmed", b"2", raised.exception.sequence))
            follower.send_signal(signal.SIGCONT)
