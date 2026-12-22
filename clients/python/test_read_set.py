"""Tests of the client's read set against a stub server, which answers the requests that the read set sends: operations
1, 2, 4, 5, 6, 7, 9, and 11, with the range condition as condition byte 2 in operation 7."""

import io
import random
import socketserver
import struct
import threading
import unittest
from collections.abc import Callable
from typing import final, override

import gologdb

_OK, _REFUSED, _INVALID = 0, 1, 7
_ACCOUNTS = 4


class _Fields:
    """The fields of one request, read from its start."""

    body: bytes
    at: int

    def __init__(self, body: bytes) -> None:
        self.body, self.at = body, 0

    def take(self, length: int) -> bytes:
        self.at += length
        return self.body[self.at - length : self.at]

    def byte(self) -> int:
        return self.take(1)[0]

    def uint32(self) -> int:
        return int.from_bytes(self.take(4), "big")

    def uint64(self) -> int:
        return int.from_bytes(self.take(8), "big")

    def bytes(self) -> bytes:
        return self.take(self.uint32())


def _bytes(content: bytes) -> bytes:
    return struct.pack(">I", len(content)) + content


def _in_range(key: bytes, start: bytes, end: bytes | None) -> bool:
    return start <= key and (end is None or key < end)


@final
class StubServer:
    """One project's store in memory, with sequence numbers, versions, and a table of deleted keys. Every request runs
    under one lock, so each reply reads one state."""

    values: dict[bytes, tuple[bytes, int]]
    sequence: int
    deleted: dict[bytes, int]
    minimum: int
    transactions: list[list[tuple[object, ...]]]
    page_size: int
    port: int
    _lock: threading.Lock
    _server: socketserver.ThreadingTCPServer

    def __init__(self) -> None:
        self.values, self.sequence, self.deleted, self.minimum = {}, 0, {}, 0
        self.transactions, self.page_size = [], 1000
        self._lock = threading.Lock()
        stub = self

        class Handler(socketserver.StreamRequestHandler):
            @override
            def handle(self) -> None:
                stub.serve(self.rfile, self.wfile)

        self._server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self.port = int(self._server.server_address[1])
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def serve(self, requests: io.BufferedIOBase, replies: io.BufferedIOBase) -> None:
        while True:
            header = requests.read(4)
            if len(header) != 4:
                return
            body = requests.read(int.from_bytes(header, "big"))
            with self._lock:
                reply = self._answer(body)
            _ = replies.write(struct.pack(">I", len(reply)) + reply)
            replies.flush()

    def _write(self, key: bytes, value: bytes | None) -> None:
        if value is None:
            if key in self.values:
                del self.values[key]
                self.deleted[key] = self.sequence
        else:
            self.values[key] = (value, self.sequence)

    def _changed_since(self, start: bytes, end: bytes | None, since: int) -> bool:
        if since < self.minimum:
            return True
        keys = [key for key, (_, version) in self.values.items() if version > since]
        keys += [key for key, sequence in self.deleted.items() if sequence > since]
        return any(_in_range(key, start, end) for key in keys)

    def _transaction(self, request: _Fields) -> bytes:
        recorded: list[tuple[object, ...]] = []
        versions: list[tuple[bytes, int | None]] = []
        ranges: list[tuple[bytes, bytes | None, int]] = []
        for _ in range(request.uint32()):
            key, kind, number = request.bytes(), request.byte(), request.uint64()
            if kind == 2:
                end = request.bytes() or None
                ranges.append((key, end, number))
                recorded.append(("range", key, end, number))
            else:
                versions.append((key, None if kind == 1 else number))
                recorded.append(("absent", key) if kind == 1 else ("version", key, number))
        if len(ranges) > gologdb.MAX_RANGE_CONDITIONS or len(versions) > gologdb.MAX_KEY_CONDITIONS:
            return bytes([_INVALID]) + b"Too many conditions."
        self.transactions.append(recorded)
        if any(since > self.sequence for _, _, since in ranges):
            return bytes([_INVALID]) + b"The sequence is in the future."
        held = all((self.values[key][1] if key in self.values else None) == version for key, version in versions)
        if not held or any(self._changed_since(start, end, since) for start, end, since in ranges):
            return bytes([_REFUSED])
        effects: list[tuple[int, bytes, bytes | int]] = []
        for _ in range(request.uint32()):
            kind, key = request.byte(), request.bytes()
            effects.append((kind, key, request.bytes() if kind == 0 else request.uint64() if kind == 2 else b""))
        if not effects:
            return bytes([_OK]) + struct.pack(">QI", self.sequence + 1, 0)
        self.sequence += 1
        sums: list[int] = []
        for kind, key, field in effects:
            if kind == 2:
                assert isinstance(field, int)
                signed = field - (1 << 64) if field >= 1 << 63 else field
                total = int(self.values[key][0] if key in self.values else b"0") + signed
                sums.append(total)
                self._write(key, b"%d" % total)
            else:
                assert isinstance(field, bytes)
                self._write(key, field if kind == 0 else None)
        return (
            bytes([_OK]) + struct.pack(">QI", self.sequence, len(sums)) + b"".join(struct.pack(">q", n) for n in sums)
        )

    def _scan(self, request: _Fields) -> bytes:
        start, end = request.bytes(), request.bytes() or None
        flags, cursor, limit = request.byte(), request.bytes(), request.uint32()
        keys = sorted(key for key in self.values if _in_range(key, start, end))
        if flags & 2:
            keys.reverse()
        if flags & 4:
            keys = [key for key in keys if (key < cursor if flags & 2 else key > cursor)]
        page = keys[: min(limit, self.page_size)]
        reply = bytes([_OK]) + struct.pack(">QBI", self.sequence, 1 if len(page) < len(keys) else 0, len(page))
        for key in page:
            value, version = self.values[key]
            reply += _bytes(key) + struct.pack(">Q", version) + (b"" if flags & 1 else _bytes(value))
        return reply

    def _count(self, request: _Fields) -> bytes:
        prefix, grouping, parameter = request.bytes(), request.byte(), request.uint32()
        keys = sorted(key for key in self.values if key.startswith(prefix))
        if grouping == 0:
            return bytes([_OK]) + struct.pack(">Q", len(keys))
        groups: dict[bytes, int] = {}
        for key in keys:
            if grouping == 2:
                group = key[:parameter]
            else:
                found = key.find(bytes([parameter]), len(prefix))
                group = key if found < 0 else key[: found + 1]
            groups[group] = groups.get(group, 0) + 1
        reply = bytes([_OK]) + struct.pack(">I", len(groups))
        return reply + b"".join(_bytes(group) + struct.pack(">Q", count) for group, count in groups.items())

    def _answer(self, body: bytes) -> bytes:
        request = _Fields(body)
        operation = request.byte()
        if operation == 1:
            key, flags, known = request.bytes(), request.byte(), request.uint64()
            if key not in self.values:
                return bytes([_OK, 0])
            value, version = self.values[key]
            reply = bytes([_OK, 1]) + struct.pack(">Q", version)
            if flags & 1:
                return reply
            return reply + (b"\x00" if known == version else b"\x01" + _bytes(value))
        if operation == 2:
            keys = [request.bytes() for _ in range(request.uint32())]
            reply = bytes([_OK, 0]) + struct.pack(">I", len(keys))
            for key in keys:
                value, version = self.values.get(key, (b"", 0))
                reply += b"\x00" if key not in self.values else b"\x01" + struct.pack(">Q", version) + _bytes(value)
            return reply
        if operation == 4:
            return self._count(request)
        if operation in (5, 6):
            key = request.bytes()
            if operation == 6 and key not in self.values:
                return bytes([_OK]) + struct.pack(">Q", self.sequence)
            self.sequence += 1
            self._write(key, request.bytes() if operation == 5 else None)
            return bytes([_OK]) + struct.pack(">Q", self.sequence)
        if operation == 7:
            return self._transaction(request)
        if operation == 9:
            return self._scan(request)
        if operation == 11:
            return bytes([_OK]) + struct.pack(">Q", self.sequence)
        return bytes([_OK])


class _Model:
    """A sequential model of the store whose log of changes decides which reads a later write invalidates."""

    values: dict[bytes, tuple[bytes, int]]
    sequence: int
    log: list[tuple[int, bytes]]

    def __init__(self) -> None:
        self.values, self.sequence, self.log = {}, 0, []

    def put(self, key: bytes, value: bytes) -> None:
        self.sequence += 1
        self.values[key] = (value, self.sequence)
        self.log.append((self.sequence, key))

    def delete(self, key: bytes) -> None:
        if key in self.values:
            self.sequence += 1
            del self.values[key]
            self.log.append((self.sequence, key))

    def version(self, key: bytes) -> int | None:
        return self.values[key][1] if key in self.values else None

    def changed_since(self, since: int, seen: Callable[[bytes], bool]) -> bool:
        return any(sequence > since and seen(key) for sequence, key in self.log)

    def keys_after(self, last: bytes, start: bytes, end: bytes | None, reverse: bool) -> bool:
        return any(_in_range(key, start, end) and (key < last if reverse else key > last) for key in self.values)


def check_every_kind_of_change_refuses(test: unittest.TestCase, client: gologdb.Client, other: gologdb.Client) -> None:
    """Checks that a scan, a count, and a grouped count each refuse after an insert into the range, a re-put, and a
    delete, and accept after a write outside the range. Both clients log in as one project."""

    def scan(read_set: gologdb.ReadSetTransaction) -> object:
        return list(read_set.scan(b"k"))

    def count(read_set: gologdb.ReadSetTransaction) -> object:
        return read_set.count(b"k")

    def count_by_delimiter(read_set: gologdb.ReadSetTransaction) -> object:
        return read_set.count_by_delimiter(b"k", 1)

    changes = {
        "insert into the range": lambda: other.put(b"k15", b""),
        "re-put": lambda: other.put(b"k1", b"new"),
        "delete": lambda: other.delete(b"k2"),
    }
    for name, change in changes.items():
        for read in (scan, count, count_by_delimiter):
            _ = other.delete(b"k15")
            _ = other.put_many([(b"k1", b""), (b"k2", b"")])
            with test.subTest(change=name, read=read.__name__), test.assertRaises(gologdb.ReadSetChanged):
                with client.read_set_transaction() as read_set:
                    _ = read(read_set)
                    _ = change()
                    read_set.put(b"out", b"")
    with client.read_set_transaction() as read_set:
        _ = scan(read_set)
        _ = other.put(b"elsewhere", b"")
        read_set.put(b"out", b"")


def check_the_retry_loop(test: unittest.TestCase, client: gologdb.Client, other: gologdb.Client) -> None:
    """Checks that a function whose first two calls meet a change commits on its third call, and that two attempts
    raise ReadSetChanged. Both clients log in as one project."""
    _ = client.put(b"counter", b"0")
    calls: list[int] = []

    def increment(read_set: gologdb.ReadSetTransaction) -> int:
        calls.append(1)
        entry = read_set.get(b"counter")
        assert entry is not None and entry.value is not None
        if len(calls) < 3:
            _ = other.put(b"counter", entry.value)
        read_set.put(b"counter", b"%d" % (int(entry.value) + 1))
        return len(calls)

    test.assertEqual(client.run_read_set_transaction(increment, 5), 3)
    calls.clear()
    with test.assertRaises(gologdb.ReadSetChanged):
        _ = client.run_read_set_transaction(increment, 2)
    test.assertEqual(len(calls), 2)
    with test.assertRaises(ValueError):
        _ = client.run_read_set_transaction(increment, 0)


@final
class ReadSetTest(unittest.TestCase):
    server: StubServer
    clients: list[gologdb.Client]

    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.server, self.clients = StubServer(), []
        self.addCleanup(self.server.close)

    @override
    def tearDown(self) -> None:
        for client in self.clients:
            client.close()

    def connect(self) -> gologdb.Client:
        client = gologdb.Client("127.0.0.1", self.server.port, "project", "password")
        self.clients.append(client)
        return client

    def test_each_read_records_its_condition(self) -> None:
        client, other = self.connect(), self.connect()
        _ = client.put_many([(b"a", b""), (b"p/1", b""), (b"p/2", b""), (b"s/1", b""), (b"s/2", b""), (b"s/3", b"")])
        start = self.server.sequence
        with client.read_set_transaction() as read_set:
            self.assertIsNotNone(read_set.get(b"a"))
            self.assertIsNone(read_set.get(b"absent"))
            self.assertEqual(len(read_set.multi_get([b"p/1", b"absent 2"])), 2)
            self.assertEqual(read_set.count(b"p/"), 2)
            self.assertEqual(read_set.count_by_length(b"s/", 3), [(b"s/1", 1), (b"s/2", 1), (b"s/3", 1)])
            self.assertEqual(len(list(read_set.scan(b"s/"))), 3)
            self.assertEqual([entry.key for entry in read_set.scan_range(b"s/2", b"t", limit=1)], [b"s/2"])
            self.assertEqual(read_set.read_sequence, start)
            read_set.put(b"out", b"")
        expected: list[tuple[object, ...]] = [
            ("version", b"a", other.version(b"a")),
            ("absent", b"absent"),
            ("version", b"p/1", client.version(b"p/1")),
            ("absent", b"absent 2"),
            ("range", b"p/", b"p0", start),
            ("range", b"s/", b"s0", start),
            ("range", b"s/2", b"s/2\x00", start),
        ]
        self.assertEqual(self.server.transactions[-1], expected)

    def test_a_scan_that_stops_records_what_it_took(self) -> None:
        client = self.connect()
        _ = client.put_many([(b"k%d" % number, b"") for number in range(6)])
        sequence = self.server.sequence
        with client.read_set_transaction() as read_set:
            _ = list(read_set.scan_range(b"k1", b"k5", reverse=True, limit=2))
            iterator = read_set.scan(b"k", keys_only=True)
            _ = next(iterator)
            _ = read_set.scan(b"never read")
            _ = list(read_set.scan_range(b"k0", b"k5"))
            read_set.put(b"out", b"")
        self.assertEqual(
            self.server.transactions[-1],
            [
                ("range", b"k3", b"k5", sequence),
                ("range", b"k", b"k0\x00", sequence),
                ("range", b"k0", b"k5", sequence),
            ],
        )

    def test_a_read_of_a_written_key_records_nothing(self) -> None:
        client = self.connect()
        with client.read_set_transaction() as read_set:
            read_set.put(b"k", b"v")
            self.assertEqual(read_set.get(b"k"), gologdb.Entry(b"k", b"v", 0))
            self.assertEqual(read_set.version(b"k"), 0)
            read_set.delete(b"gone")
            self.assertIsNone(read_set.get(b"gone"))
            self.assertEqual(read_set.multi_get([b"k", b"gone"]), [gologdb.Entry(b"k", b"v", 0), None])
            read_set.add(b"counter", 1)
            with self.assertRaises(ValueError):
                _ = read_set.get(b"counter")
        self.assertEqual(self.server.transactions[-1], [])
        self.assertEqual(client.get(b"k"), gologdb.Entry(b"k", b"v", self.server.sequence))
        self.assertEqual(client.get(b"counter"), gologdb.Entry(b"counter", b"1", self.server.sequence))

    def test_commit_sends_only_what_a_check_needs(self) -> None:
        client, other = self.connect(), self.connect()
        _ = client.put(b"k", b"")
        with client.read_set_transaction() as read_set:
            _ = read_set.get(b"k")
        self.assertEqual(self.server.transactions, [])
        _ = other.put(b"k", b"changed")
        with client.read_set_transaction() as read_set:
            _ = read_set.get(b"k")
            read_set.commit(check_reads=True)
            self.assertEqual(read_set.result, (self.server.sequence + 1, []))
        self.assertEqual(len(self.server.transactions), 1)
        with client.read_set_transaction() as read_set:
            _ = read_set.get(b"k")
            _ = other.put(b"k", b"again")
            with self.assertRaises(gologdb.ReadSetChanged):
                read_set.commit(check_reads=True)
            with self.assertRaises(ValueError):
                read_set.commit()

    def test_every_kind_of_change_refuses(self) -> None:
        check_every_kind_of_change_refuses(self, self.connect(), self.connect())

    def test_a_sequence_below_the_minimum_refuses(self) -> None:
        client = self.connect()
        _ = client.put(b"k", b"")
        with self.assertRaises(gologdb.ReadSetChanged):
            with client.read_set_transaction() as read_set:
                _ = read_set.count(b"k")
                self.server.minimum = self.server.sequence + 1
                read_set.put(b"out", b"")

    def test_a_key_that_changes_between_two_reads_stops_the_read_set(self) -> None:
        client, other = self.connect(), self.connect()
        _ = client.put(b"k", b"")
        with self.assertRaises(gologdb.ReadSetChanged):
            with client.read_set_transaction() as read_set:
                _ = read_set.get(b"k")
                _ = other.put(b"k", b"changed")
                _ = read_set.get(b"k")

    def test_paged_scans_record_the_first_pages_sequence(self) -> None:
        client, other = self.connect(), self.connect()
        _ = client.put_many([(b"k%d" % number, b"") for number in range(5)])
        self.server.page_size = 2
        first = self.server.sequence
        with client.read_set_transaction() as read_set:
            iterator = read_set.scan(b"k")
            _ = next(iterator)
            _ = other.put(b"z", b"")
            self.assertEqual(len(list(iterator)), 4)
            self.assertEqual(read_set.read_sequence, first)
            read_set.put(b"out", b"")
        self.assertEqual(self.server.transactions[-1], [("range", b"k", b"l", first)])

    def test_limits(self) -> None:
        client = self.connect()
        with client.read_set_transaction() as read_set:
            for number in range(gologdb.MAX_RANGE_CONDITIONS):
                _ = read_set.count(b"%d" % number)
            read_set.put(b"out", b"")
        self.assertEqual(len(self.server.transactions[-1]), 16)
        with self.assertRaises(ValueError) as raised:
            with client.read_set_transaction() as read_set:
                for number in range(gologdb.MAX_RANGE_CONDITIONS + 1):
                    _ = read_set.count(b"%d" % number)
                read_set.put(b"out", b"")
        self.assertIn("17 ranges", str(raised.exception))
        keys = [b"k%d" % number for number in range(gologdb.MAX_KEY_CONDITIONS)]
        with client.read_set_transaction() as read_set:
            _ = read_set.multi_get(keys)
            read_set.put(b"out", b"")
        self.assertEqual(len(self.server.transactions[-1]), 10_000)
        sent = len(self.server.transactions)
        with self.assertRaises(ValueError) as raised:
            with client.read_set_transaction() as read_set:
                _ = read_set.multi_get([*keys, b"one more"])
                read_set.put(b"out", b"")
        self.assertIn("10001 keys", str(raised.exception))
        self.assertEqual(len(self.server.transactions), sent)
        with self.assertRaises(gologdb.ServerError) as server_raised:
            _ = client.transaction([gologdb.RangeCondition(b"", None, 0)] * 17, [])
        self.assertEqual(server_raised.exception.status, _INVALID)

    def test_the_retry_loop(self) -> None:
        client = self.connect()
        check_the_retry_loop(self, client, self.connect())
        self.assertEqual(client.get(b"counter"), gologdb.Entry(b"counter", b"1", self.server.sequence))

        def fail(read_set: gologdb.ReadSetTransaction) -> None:
            read_set.put(b"never", b"")
            raise KeyError

        sent = len(self.server.transactions)
        with self.assertRaises(KeyError):
            client.run_read_set_transaction(fail, 3)
        self.assertEqual(len(self.server.transactions), sent)
        self.assertIsNone(client.get(b"never"))

    def test_against_a_sequential_model(self) -> None:
        generator = random.Random(2026)
        client, other = self.connect(), self.connect()
        model = _Model()
        universe = [b"k%02d" % number for number in range(12)]
        outcomes = {True: 0, False: 0}

        def write_by_other_client() -> None:
            for _ in range(generator.randrange(3)):
                key = generator.choice(universe)
                if generator.random() < 0.5:
                    _ = other.put(key, b"v")
                    model.put(key, b"v")
                else:
                    _ = other.delete(key)
                    model.delete(key)

        def version_changed(key: bytes, version: int | None) -> Callable[[], bool]:
            return lambda: model.version(key) != version

        def range_changed(
            since: int, start: bytes, end: bytes | None, last: bytes | None, reverse: bool
        ) -> Callable[[], bool]:
            def seen(key: bytes) -> bool:
                return _in_range(key, start, end) and (last is None or (key >= last if reverse else key <= last))

            return lambda: model.changed_since(since, seen)

        for _ in range(200):
            write_by_other_client()
            reads: list[Callable[[], bool]] = []
            unread = list(universe)
            try:
                with client.read_set_transaction() as read_set:
                    for _ in range(generator.randrange(1, 5)):
                        choice = generator.randrange(4)
                        start = generator.choice(universe)
                        end = generator.choice([*universe, None])
                        if choice == 0 and unread:
                            key = unread.pop(generator.randrange(len(unread)))
                            entry = read_set.get(key)
                            reads.append(version_changed(key, None if entry is None else entry.version))
                        elif choice == 1:
                            since = model.sequence
                            _ = read_set.count(start[:2])
                            reads.append(range_changed(since, start[:2], gologdb.prefix_end(start[:2]), None, False))
                        else:
                            since, limit = model.sequence, generator.choice([None, 1, 3])
                            reverse = generator.random() < 0.5
                            entries = list(read_set.scan_range(start, end, reverse=reverse, limit=limit))
                            last = entries[-1].key if entries and len(entries) == limit else None
                            if last is not None and not model.keys_after(last, start, end, reverse):
                                last = None
                            reads.append(range_changed(since, start, end, last, reverse))
                        write_by_other_client()
                    read_set.put(b"out", b"")
            except gologdb.ReadSetChanged:
                refused = True
            else:
                refused = False
            self.assertEqual(refused, any(changed() for changed in reads))
            outcomes[refused] += 1
            if not refused:
                model.put(b"out", b"")
        self.assertGreater(min(outcomes.values()), 40)
        self.assertEqual(self.server.sequence, model.sequence)

    def test_concurrent_transfers_keep_the_total(self) -> None:
        setup = self.connect()
        _ = setup.put_many([(b"account/%d" % number, b"100") for number in range(_ACCOUNTS)])
        failures: list[Exception] = []

        def transfer(seed: int) -> None:
            generator = random.Random(seed)
            try:
                with gologdb.Client("127.0.0.1", self.server.port, "project", "password") as client:
                    for _ in range(25):
                        source, target = generator.sample(range(_ACCOUNTS), 2)

                        def move(read_set: gologdb.ReadSetTransaction) -> None:
                            balances = {entry.key: int(entry.value or b"0") for entry in read_set.scan(b"account/")}
                            if read_set.count(b"account/") != _ACCOUNTS:
                                raise ValueError("An account is missing.")
                            names = [b"account/%d" % source, b"account/%d" % target]
                            read_set.put(names[0], b"%d" % (balances[names[0]] - 1))
                            read_set.put(names[1], b"%d" % (balances[names[1]] + 1))

                        client.run_read_set_transaction(move, 10_000)
            except Exception as raised:
                failures.append(raised)

        threads = [threading.Thread(target=transfer, args=(seed,)) for seed in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(failures, [])
        self.assertEqual(
            sum(int(entry.value or b"0") for entry in setup.scan_range(b"account/", b"account0")), 100 * _ACCOUNTS
        )


if __name__ == "__main__":
    _ = unittest.main()
