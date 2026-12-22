"""Tests of the client against a gologdb server, whose binary GOLOGDB_BINARY names."""

import os
import pty
import ssl
import subprocess
import tempfile
import time
import unittest
from typing import final, override

import gologdb
import test_read_set

ADMIN_PASSWORD = "the administrative password"


@final
class ClientTest(unittest.TestCase):
    @classmethod
    @override
    def setUpClass(cls) -> None:
        """Starts the server that every test connects to, creates two credentials, and connects with one."""
        cls.directory = tempfile.TemporaryDirectory()

        def path(name: str) -> str:
            return os.path.join(cls.directory.name, name)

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
        cls.certificate_authority_file = path("certificate.pem")
        cls.other_certificate_authority_file = path("other.pem")
        log_end, server_end = os.pipe()
        cls.server = subprocess.Popen(
            [
                os.environ["GOLOGDB_BINARY"],
                "-data-directory",
                path("data"),
                "-admin-password-hash",
                path("hash"),
                "-certificate",
                cls.certificate_authority_file,
                "-key",
                path("certificate-key.pem"),
                "-listen",
                "127.0.0.1:0",
            ],
            stderr=server_end,
        )
        os.close(server_end)
        cls.log = open(log_end)
        # The server's first log line ends with its address and a period.
        cls.port = int(cls.log.readline().rstrip(".\n").rsplit(":", 1)[1])
        with cls.connect("admin", ADMIN_PASSWORD) as admin:
            admin.set_credential("one", "the password of one")
            admin.set_credential("two", "the password of two")
        cls.client = cls.connect("one", "the password of one")

    @classmethod
    @override
    def tearDownClass(cls) -> None:
        cls.client.close()
        cls.server.kill()
        _ = cls.server.wait()
        cls.log.close()
        cls.directory.cleanup()

    @classmethod
    def connect(cls, name: str, password: str) -> gologdb.Client:
        return gologdb.Client(
            "127.0.0.1", cls.port, name, password, certificate_authority_file=cls.certificate_authority_file
        )

    @override
    def setUp(self) -> None:
        """Deletes the keys of the project one, as which every test shares one connection."""
        for entry in list(self.client.scan(keys_only=True)):
            _ = self.client.delete(entry.key)

    def test_get_put_delete(self) -> None:
        client = self.client
        self.assertIsNone(client.get(b"k"))
        self.assertIsNone(client.version(b"k"))
        first = client.put(b"k", b"v")
        self.assertEqual(client.get(b"k"), gologdb.Entry(b"k", b"v", first))
        self.assertEqual(client.version(b"k"), first)
        self.assertEqual(client.get_if_version_differs(b"k", first), gologdb.Entry(b"k", None, first))
        second = client.put(b"k", b"")
        self.assertEqual(second, first + 1)
        self.assertEqual(client.get_if_version_differs(b"k", first), gologdb.Entry(b"k", b"", second))
        self.assertIsNone(client.get_if_version_differs(b"absent", first))
        self.assertEqual(client.delete(b"k"), second + 1)
        self.assertIsNone(client.get(b"k"))

    def test_multi_get_and_scan_across_pages(self) -> None:
        client = self.client
        megabyte = b"v" * (1 << 20)
        keys = [b"k%02d" % number for number in range(20)]
        versions = client.put_many([(key, megabyte) for key in keys])
        self.assertEqual(versions, list(range(versions[0], versions[0] + 20)))
        expected = [gologdb.Entry(key, megabyte, version) for key, version in zip(keys, versions)]
        self.assertEqual(client.multi_get(keys + [b"absent"]), expected + [None])
        self.assertEqual(client.multi_get([]), [])
        self.assertEqual(list(client.scan()), expected)
        self.assertEqual(list(client.scan(reverse=True)), expected[::-1])
        self.assertEqual(list(client.scan(b"k1", limit=3)), expected[10:13])
        self.assertEqual(list(client.scan(b"k1", reverse=True, limit=11)), expected[19:9:-1])
        self.assertEqual(
            list(client.scan(keys_only=True)),
            [gologdb.Entry(key, None, version) for key, version in zip(keys, versions)],
        )
        self.assertEqual(list(client.scan(b"x")), [])
        self.assertEqual(list(client.scan(limit=0)), [])

    def test_range_scan(self) -> None:
        client = self.client
        megabyte = b"v" * (1 << 20)
        keys = [b"k%02d" % number for number in range(20)] + [b"\xff", b"\xff\xff"]
        versions = client.put_many([(key, megabyte) for key in keys])
        expected = [gologdb.Entry(key, megabyte, version) for key, version in zip(keys, versions)]
        self.assertEqual(list(client.scan_range()), expected)
        self.assertEqual(list(client.scan_range(b"k05", b"k08")), expected[5:8])
        self.assertEqual(list(client.scan_range(b"k18")), expected[18:])
        self.assertEqual(list(client.scan_range(b"k18", reverse=True)), expected[:17:-1])
        self.assertEqual(list(client.scan_range(b"k05", b"k08", reverse=True)), expected[7:4:-1])
        self.assertEqual(list(client.scan_range(b"k05", b"k15", limit=3)), expected[5:8])
        self.assertEqual(list(client.scan_range(b"k08", b"k05")), [])
        self.assertEqual(list(client.scan_range(b"k05", b"k05")), [])
        self.assertEqual(list(client.scan_range(b"\xff")), expected[20:])
        self.assertEqual(
            list(client.scan_range(b"k19", b"\xff\xff", keys_only=True))[:2],
            [gologdb.Entry(b"k19", None, versions[19]), gologdb.Entry(b"\xff", None, versions[20])],
        )
        self.assertEqual(list(client.scan_range(limit=0)), [])
        for prefix in (b"k1", b"k", b"\xff", b"", b"k1\xff"):
            self.assertEqual(list(client.scan_range(prefix, gologdb.prefix_end(prefix))), list(client.scan(prefix)))
        self.assertEqual(
            [gologdb.prefix_end(prefix) for prefix in (b"a", b"a\xff", b"\xff", b"")], [b"b", b"b", None, None]
        )

    def test_delete_range(self) -> None:
        client = self.client
        keys = [b"k%02d" % number for number in range(25)]
        _ = client.put_many([(key, b"") for key in keys])
        self.assertEqual(client.delete_range(b"k20", b"k10"), 0)
        self.assertEqual(client.delete_range(b"k05", b"k10", limit=2), 5)
        self.assertEqual([entry.key for entry in client.scan()], keys[:5] + keys[10:])
        self.assertEqual(client.delete_range(b"k15", limit=4), 10)
        self.assertEqual([entry.key for entry in client.scan()], keys[:5] + keys[10:15])
        self.assertEqual(client.delete_range(), 10)
        self.assertEqual(list(client.scan()), [])
        self.assertEqual(client.delete_range(), 0)
        with self.assertRaises(ValueError):
            _ = client.delete_range(limit=0)
        _ = client.put_many(
            [(b"", b""), (b"\x00", b""), (b"a", b""), (b"a\x00", b""), (b"a\x00\x00", b""), (b"b", b"")]
        )
        self.assertEqual(client.delete_range(limit=1), 6)
        self.assertEqual(list(client.scan()), [])

    def test_range_delete_stays_in_its_project(self) -> None:
        _ = self.client.put_many([(b"a", b""), (b"\xff", b"")])
        with self.connect("two", "the password of two") as two:
            _ = two.put_many([(b"a", b""), (b"\xff", b"")])
            self.assertEqual(two.delete_range(), 2)
        self.assertEqual([entry.key for entry in self.client.scan_range(b"")], [b"a", b"\xff"])
        self.assertEqual(self.client.delete_range(b"\xff"), 1)

    def test_counts(self) -> None:
        client = self.client
        _ = client.put_many([(b"a/1", b""), (b"a/2", b""), (b"b/1", b""), (b"c", b"")])
        self.assertEqual(client.count(), 4)
        self.assertEqual(client.count(b"a/"), 2)
        self.assertEqual(client.count_by_delimiter(b"", ord("/")), [(b"a/", 2), (b"b/", 1), (b"c", 1)])
        self.assertEqual(client.count_by_length(b"", 1), [(b"a", 2), (b"b", 1), (b"c", 1)])

    def test_transaction(self) -> None:
        client = self.client
        first = client.put(b"k", b"v")
        self.assertIsNone(client.transaction([gologdb.AtVersion(b"k", first + 1)], [gologdb.Delete(b"k")]))
        self.assertIsNone(client.transaction([gologdb.Absent(b"k")], [gologdb.Delete(b"k")]))
        applied = client.transaction(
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
            [(entry.key, entry.value) for entry in client.scan()],
            [(b"m", b"-4611686018427387904"), (b"n", b"-2"), (b"p", b"q")],
        )
        with self.assertRaises(gologdb.ServerError) as raised:
            _ = client.transaction([], [gologdb.Put(b"z", b""), gologdb.Add(b"p", 1)])
        self.assertEqual(raised.exception.status, 7)
        self.assertIsNone(client.get(b"z"))

    def test_value_conditions(self) -> None:
        client = self.client
        _ = client.put(b"k", b"one")
        self.assertIsNone(client.transaction([gologdb.AtValue(b"k", b"two")], [gologdb.Delete(b"k")]))
        self.assertIsNone(client.transaction([gologdb.AtValue(b"k", b"on")], [gologdb.Delete(b"k")]))
        self.assertIsNone(client.transaction([gologdb.AtValue(b"absent", b"")], []))
        self.assertIsNotNone(client.transaction([gologdb.AtValue(b"k", b"one")], [gologdb.Put(b"k", b"")]))
        self.assertIsNotNone(client.transaction([gologdb.AtValue(b"k", b"")], [gologdb.Delete(b"k")]))
        self.assertIsNone(client.get(b"k"))

    def test_previous_values(self) -> None:
        client = self.client
        first = client.put_returning_previous(b"k", b"one")
        self.assertIsNone(first.entry)
        second = client.put_returning_previous(b"k", b"two")
        self.assertEqual(second, gologdb.Previous(first.version + 1, gologdb.Entry(b"k", b"one", first.version)))
        removed = client.delete_returning_previous(b"k")
        self.assertEqual(removed, gologdb.Previous(second.version + 1, gologdb.Entry(b"k", b"two", second.version)))
        self.assertIsNone(client.get(b"k"))
        self.assertIsNone(client.delete_returning_previous(b"k").entry)
        _ = client.put(b"empty", b"")
        self.assertEqual(
            client.delete_returning_previous(b"empty").entry, gologdb.Entry(b"empty", b"", removed.version + 2)
        )

    def test_read_set(self) -> None:
        client = self.client
        with self.connect("one", "the password of one") as other:
            test_read_set.check_every_kind_of_change_refuses(self, client, other)
            test_read_set.check_the_retry_loop(self, client, other)
            _ = client.put_many([(b"a", b""), (b"k1", b""), (b"k2", b"")])
            self.assertEqual(client.sequence(), other.sequence())
            with self.assertRaises(gologdb.ReadSetChanged):
                with client.read_set_transaction() as read_set:
                    _ = read_set.get(b"a")
                    _ = other.put(b"a", b"changed")
                    read_set.put(b"out", b"")
            with client.read_set_transaction() as read_set:
                _ = list(read_set.scan_range(b"k", b"l", limit=1))
                _ = other.put(b"k2", b"outside the range that was read")
                read_set.put(b"out", b"")
            with self.assertRaises(gologdb.ServerError) as raised:
                _ = client.transaction(
                    [gologdb.RangeCondition(b"", None, client.sequence())] * (gologdb.MAX_RANGE_CONDITIONS + 1), []
                )
            self.assertEqual(raised.exception.status, 7)
            with self.assertRaises(gologdb.ServerError) as raised:
                _ = client.transaction([gologdb.RangeCondition(b"", None, client.sequence() + 1)], [])
            self.assertEqual(raised.exception.status, 7)

    def test_lease(self) -> None:
        client = self.client
        before = time.time_ns()
        taken = client.lease(b"lease", b"me", 60_000)
        self.assertTrue(taken.taken)
        self.assertTrue(before + 60 * 10**9 <= taken.expiry <= time.time_ns() + 60 * 10**9)
        self.assertEqual(client.lease(b"lease", b"you", 1), gologdb.Lease(False, taken.expiry))
        self.assertTrue(client.lease(b"lease", b"me", 1).taken)
        time.sleep(0.01)
        self.assertTrue(client.lease(b"lease", b"you", 1).taken)

    def test_projects_and_credentials(self) -> None:
        client = self.client
        version_of_one = client.put(b"k", b"of one")
        with self.connect("two", "the password of two") as two:
            self.assertIsNone(two.get(b"k"))
            self.assertEqual(list(two.scan()), [])
            with self.assertRaises(gologdb.ServerError) as raised:
                _ = two.list_credentials()
            self.assertEqual(raised.exception.status, 3)
        for name, password in (("one", "the password of two"), ("three", "the password of one"), ("admin", "")):
            with self.assertRaises(gologdb.ServerError) as raised:
                _ = self.connect(name, password)
            self.assertEqual(raised.exception.status, 4)
        with self.connect("admin", ADMIN_PASSWORD) as admin:
            self.assertEqual(admin.list_credentials(), ["one", "two"])
            admin.set_credential("three", "first")
            with self.connect("three", "first") as replaced:
                version_of_three = replaced.put(b"k", b"of three")
                admin.set_credential("three", "second")
                with self.assertRaises(OSError):
                    _ = replaced.get(b"k")
            with self.connect("three", "second") as three:
                self.assertEqual(three.get(b"k"), gologdb.Entry(b"k", b"of three", version_of_three))
            with self.assertRaises(gologdb.ServerError) as raised:
                _ = admin.delete_project_keys("three")
            self.assertEqual(raised.exception.status, 7)
            self.assertTrue(admin.delete_credential("three"))
            self.assertFalse(admin.delete_credential("three"))
            self.assertEqual(admin.delete_project_keys("three"), 1)
            self.assertEqual(admin.list_credentials(), ["one", "two"])
        self.assertEqual(client.get(b"k"), gologdb.Entry(b"k", b"of one", version_of_one))

    def test_compression_dictionary(self) -> None:
        sample = b'{"id":1,"status":"active","labels":["alpha","beta"]},' * 20
        with self.connect("admin", ADMIN_PASSWORD) as admin:
            admin.set_compression_dictionary(1, sample)
            for number, dictionary in ((1, sample), (0, sample), (2, b""), (2, bytes(32 * 1024 + 1))):
                with self.assertRaises(gologdb.ServerError) as raised:
                    admin.set_compression_dictionary(number, dictionary)
                self.assertEqual(raised.exception.status, 7)
        with self.assertRaises(gologdb.ServerError) as raised:
            self.client.set_compression_dictionary(2, sample)
        self.assertEqual(raised.exception.status, 3)
        value = sample.replace(b"alpha", b"gamma") * 3
        version = self.client.put(b"shaped", value)
        self.assertEqual(self.client.get(b"shaped"), gologdb.Entry(b"shaped", value, version))

    def test_certificate_checks(self) -> None:
        with self.assertRaises(ssl.SSLCertVerificationError):
            _ = gologdb.Client(
                "127.0.0.1",
                self.port,
                "one",
                "the password of one",
                certificate_authority_file=self.other_certificate_authority_file,
            )
        with self.assertRaises(ssl.SSLCertVerificationError):
            _ = gologdb.Client(
                "localhost",
                self.port,
                "one",
                "the password of one",
                certificate_authority_file=self.certificate_authority_file,
            )


if __name__ == "__main__":
    _ = unittest.main()
