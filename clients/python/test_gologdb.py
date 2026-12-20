"""Tests of the client against a gologdb server, whose binary GOLOGDB_BINARY names."""

import os
import pty
import ssl
import subprocess
import tempfile
import time
import unittest

import gologdb

ADMIN_PASSWORD = "the administrative password"


# setUpModule sets the server's port and the files that hold its certificate and another certificate.
port: int
ca_file: str
other_ca_file: str


def setUpModule() -> None:
    """Starts the server that every test connects to and creates the credentials of two projects."""
    global port, ca_file, other_ca_file
    directory = tempfile.TemporaryDirectory()
    unittest.addModuleCleanup(directory.cleanup)

    def path(name: str) -> str:
        return os.path.join(directory.name, name)

    os.mkdir(path("data"))
    # "gologdb hash" reads the password from a terminal alone, which a pseudoterminal's line stands for.
    typing_end, terminal = pty.openpty()
    _ = os.write(typing_end, (ADMIN_PASSWORD + "\n").encode())
    with open(path("hash"), "w") as hash_file:
        _ = subprocess.run(
            [os.environ["GOLOGDB_BINARY"], "hash"],
            stdin=terminal,
            stdout=hash_file,
            stderr=subprocess.DEVNULL,
            check=True,
        )
    os.close(terminal)
    os.close(typing_end)
    for name in ("certificate", "other"):
        _ = subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=gologdb test",
                "-addext",
                "subjectAltName=IP:127.0.0.1",
                "-keyout",
                path(name + "-key.pem"),
                "-out",
                path(name + ".pem"),
            ],
            check=True,
            capture_output=True,
        )
    ca_file = path("certificate.pem")
    other_ca_file = path("other.pem")
    log_end, server_end = os.pipe()
    server = subprocess.Popen(
        [
            os.environ["GOLOGDB_BINARY"],
            "-data",
            path("data"),
            "-admin-password-hash",
            path("hash"),
            "-certificate",
            ca_file,
            "-key",
            path("certificate-key.pem"),
            "-listen",
            "127.0.0.1:0",
        ],
        stderr=server_end,
    )
    os.close(server_end)
    log = open(log_end)
    # The cleanups run in the reverse of this order, so the server ends before its directory goes.
    unittest.addModuleCleanup(log.close)
    unittest.addModuleCleanup(server.wait)
    unittest.addModuleCleanup(server.kill)
    # The server's first log line ends with its address and a period.
    port = int(log.readline().rstrip(".\n").rsplit(":", 1)[1])
    with connect("admin", ADMIN_PASSWORD) as admin:
        admin.set_credential("one", "the password of one")
        admin.set_credential("two", "the password of two")


def connect(name: str, password: str) -> gologdb.Client:
    return gologdb.Client("127.0.0.1", port, name, password, ca_file=ca_file)


class ClientTest(unittest.TestCase):
    def connect_to_emptied_project(self) -> gologdb.Client:
        """Returns a connection as the project one, whose keys it deletes first."""
        client = connect("one", "the password of one")
        self.addCleanup(client.close)
        for entry in list(client.scan(keys_only=True)):
            _ = client.delete(entry.key)
        return client

    def test_get_put_delete(self) -> None:
        c = self.connect_to_emptied_project()
        self.assertIsNone(c.get(b"k"))
        self.assertIsNone(c.version(b"k"))
        first = c.put(b"k", b"v")
        self.assertEqual(c.get(b"k"), gologdb.Entry(b"k", b"v", first))
        self.assertEqual(c.version(b"k"), first)
        self.assertEqual(c.get_if_version_differs(b"k", first), gologdb.Entry(b"k", None, first))
        second = c.put(b"k", b"")
        self.assertEqual(second, first + 1)
        self.assertEqual(c.get_if_version_differs(b"k", first), gologdb.Entry(b"k", b"", second))
        self.assertIsNone(c.get_if_version_differs(b"absent", first))
        self.assertEqual(c.delete(b"k"), second + 1)
        self.assertIsNone(c.get(b"k"))

    def test_multi_get_and_scan_across_pages(self) -> None:
        c = self.connect_to_emptied_project()
        megabyte = b"v" * (1 << 20)
        keys = [b"k%02d" % number for number in range(20)]
        versions = c.put_many([(key, megabyte) for key in keys])
        self.assertEqual(versions, list(range(versions[0], versions[0] + 20)))
        expected = [gologdb.Entry(key, megabyte, version) for key, version in zip(keys, versions)]
        self.assertEqual(c.multi_get(keys + [b"absent"]), expected + [None])
        self.assertEqual(c.multi_get([]), [])
        self.assertEqual(list(c.scan()), expected)
        self.assertEqual(list(c.scan(reverse=True)), expected[::-1])
        self.assertEqual(list(c.scan(b"k1", limit=3)), expected[10:13])
        self.assertEqual(list(c.scan(b"k1", reverse=True, limit=11)), expected[19:9:-1])
        self.assertEqual(
            list(c.scan(keys_only=True)), [gologdb.Entry(key, None, version) for key, version in zip(keys, versions)]
        )
        self.assertEqual(list(c.scan(b"x")), [])
        self.assertEqual(list(c.scan(limit=0)), [])

    def test_counts(self) -> None:
        c = self.connect_to_emptied_project()
        _ = c.put_many([(b"a/1", b""), (b"a/2", b""), (b"b/1", b""), (b"c", b"")])
        self.assertEqual(c.count(), 4)
        self.assertEqual(c.count(b"a/"), 2)
        self.assertEqual(c.count_by_delimiter(b"", ord("/")), [(b"a/", 2), (b"b/", 1), (b"c", 1)])
        self.assertEqual(c.count_by_length(b"", 1), [(b"a", 2), (b"b", 1), (b"c", 1)])

    def test_transaction(self) -> None:
        c = self.connect_to_emptied_project()
        first = c.put(b"k", b"v")
        self.assertIsNone(c.transaction([gologdb.AtVersion(b"k", first + 1)], [gologdb.Delete(b"k")]))
        self.assertIsNone(c.transaction([gologdb.Absent(b"k")], [gologdb.Delete(b"k")]))
        applied = c.transaction(
            [gologdb.AtVersion(b"k", first), gologdb.Absent(b"n")],
            [
                gologdb.Put(b"p", b"q"),
                gologdb.Delete(b"k"),
                gologdb.Add(b"n", 5),
                gologdb.Add(b"n", -7),
                gologdb.Add(b"m", -(1 << 62)),
            ],
        )
        self.assertEqual(applied, (first + 1, [5, -2, -(1 << 62)]))
        self.assertEqual(
            [(entry.key, entry.value) for entry in c.scan()],
            [(b"m", b"-4611686018427387904"), (b"n", b"-2"), (b"p", b"q")],
        )
        with self.assertRaises(gologdb.ServerError) as raised:
            _ = c.transaction([], [gologdb.Put(b"z", b""), gologdb.Add(b"p", 1)])
        self.assertEqual(raised.exception.status, 7)
        self.assertIsNone(c.get(b"z"))

    def test_lease(self) -> None:
        c = self.connect_to_emptied_project()
        before = time.time_ns()
        taken = c.lease(b"lease", b"me", 60_000)
        self.assertTrue(taken.taken)
        self.assertTrue(before + 60 * 10**9 <= taken.expiry <= time.time_ns() + 60 * 10**9)
        self.assertEqual(c.lease(b"lease", b"you", 1), gologdb.Lease(False, taken.expiry))
        self.assertTrue(c.lease(b"lease", b"me", 1).taken)
        time.sleep(0.01)
        self.assertTrue(c.lease(b"lease", b"you", 1).taken)

    def test_projects_and_credentials(self) -> None:
        c = self.connect_to_emptied_project()
        version_of_one = c.put(b"k", b"of one")
        with connect("two", "the password of two") as two:
            self.assertIsNone(two.get(b"k"))
            self.assertEqual(list(two.scan()), [])
            with self.assertRaises(gologdb.ServerError) as raised:
                _ = two.list_credentials()
            self.assertEqual(raised.exception.status, 3)
        for name, password in (("one", "the password of two"), ("three", "the password of one"), ("admin", "")):
            with self.assertRaises(gologdb.ServerError) as raised:
                _ = connect(name, password)
            self.assertEqual(raised.exception.status, 4)
        with connect("admin", ADMIN_PASSWORD) as admin:
            self.assertEqual(admin.list_credentials(), ["one", "two"])
            admin.set_credential("three", "first")
            with connect("three", "first") as replaced:
                version_of_three = replaced.put(b"k", b"of three")
                admin.set_credential("three", "second")
                with self.assertRaises(OSError):
                    _ = replaced.get(b"k")
            with connect("three", "second") as three:
                self.assertEqual(three.get(b"k"), gologdb.Entry(b"k", b"of three", version_of_three))
            with self.assertRaises(gologdb.ServerError) as raised:
                _ = admin.delete_project_keys("three")
            self.assertEqual(raised.exception.status, 7)
            self.assertTrue(admin.delete_credential("three"))
            self.assertFalse(admin.delete_credential("three"))
            self.assertEqual(admin.delete_project_keys("three"), 1)
            self.assertEqual(admin.list_credentials(), ["one", "two"])
        self.assertEqual(c.get(b"k"), gologdb.Entry(b"k", b"of one", version_of_one))

    def test_certificate_checks(self) -> None:
        with self.assertRaises(ssl.SSLCertVerificationError):
            _ = gologdb.Client("127.0.0.1", port, "one", "the password of one", ca_file=other_ca_file)
        with self.assertRaises(ssl.SSLCertVerificationError):
            _ = gologdb.Client("localhost", port, "one", "the password of one", ca_file=ca_file)


if __name__ == "__main__":
    _ = unittest.main()
