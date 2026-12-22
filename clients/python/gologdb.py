"""A client of a gologdb server on Python's standard library, by docs/protocol.md of gologdb's repository."""

import io
import os
import socket
import ssl
import struct
from collections.abc import Callable, Collection, Iterator, Sequence
from types import TracebackType
from typing import Literal, NamedTuple, Self

PROTOCOL_VERSION = 1

_GET, _MULTI_GET, _SCAN, _COUNT, _PUT, _DELETE, _TRANSACTION, _LEASE, _RANGE_SCAN, _RANGE_DELETE, _SEQUENCE = range(
    1, 12
)
_PUT_RETURNING_PREVIOUS, _DELETE_RETURNING_PREVIOUS = 12, 13
_SET_CREDENTIAL, _DELETE_CREDENTIAL, _LIST_CREDENTIALS, _DELETE_PROJECT_KEYS = range(16, 20)
_SET_COMPRESSION_DICTIONARY = 22
_OK, _REFUSED = 0, 1
_TOO_FEW_FOLLOWERS, _UNCONFIRMED = 10, 11
_KEYS_ONLY, _REVERSE, _RESUME = 1, 2, 4
_AT_VERSION, _ABSENT, _RANGE_CONDITION, _AT_VALUE = 0, 1, 2, 3
# The most conditions of each kind that one transaction request may hold.
MAX_RANGE_CONDITIONS = 16
MAX_KEY_CONDITIONS = 10_000


class Entry(NamedTuple):
    key: bytes
    value: bytes | None
    version: int


class Previous(NamedTuple):
    """The reply of a write that returns the previous value: the write's version, or sequence number for a delete, and
    the entry that the write replaced, or None when the key held no value."""

    version: int
    entry: Entry | None


class AtVersion(NamedTuple):
    key: bytes
    version: int


class Absent(NamedTuple):
    key: bytes


class AtValue(NamedTuple):
    """Holds when the key is present with exactly this value, which an absent key never has."""

    key: bytes
    value: bytes


class RangeCondition(NamedTuple):
    """Holds when no key from start up to but not including end, or without an upper bound when end is None, was put or
    deleted after the sequence number."""

    start: bytes
    end: bytes | None
    sequence: int


class Put(NamedTuple):
    key: bytes
    value: bytes


class Delete(NamedTuple):
    key: bytes


class Add(NamedTuple):
    key: bytes
    amount: int


class Lease(NamedTuple):
    taken: bool
    expiry: int


class ReadSetChanged(Exception):
    """The server refused a read set's transaction, because a recorded read changed or its sequence number is below the
    server's minimum accepted sequence."""


class ServerError(Exception):
    """A reply whose status is another one than OK or Refused, such as 9 from a follower."""

    status: int

    def __init__(self, status: int, text: str) -> None:
        super().__init__("The server answered the status %d. %s" % (status, text))
        self.status = status


class TooFewFollowers(ServerError):
    """The primary refused a write before it committed it, because fewer followers are up to date than its
    -synchronous-followers flag requires."""

    def __init__(self, text: str) -> None:
        super().__init__(_TOO_FEW_FOLLOWERS, text)


class UnconfirmedWrite(ServerError):
    """The primary committed a write, and the required followers did not confirm it within -synchronous-timeout.
    The write stays committed, and a failover may lose it. sequence is the commit's sequence number."""

    sequence: int

    def __init__(self, sequence: int) -> None:
        super().__init__(_UNCONFIRMED, "The write is committed through sequence number %d." % sequence)
        self.sequence = sequence


def _bytes(content: bytes) -> bytes:
    return struct.pack(">I", len(content)) + content


def _range(start: bytes, end: bytes | None) -> bytes:
    return _bytes(start) + _bytes(b"" if end is None else end)


def prefix_end(prefix: bytes) -> bytes | None:
    """Returns the end key of the range of the keys that start with prefix, or None for the range of an empty
    prefix or of a prefix of 0xff bytes alone, which has no upper bound."""
    bound = prefix.rstrip(b"\xff")
    return bound[:-1] + bytes([bound[-1] + 1]) if bound else None


def _count_body(prefix: bytes, grouping: int, parameter: int) -> bytes:
    return bytes([_COUNT]) + _bytes(prefix) + bytes([grouping]) + struct.pack(">I", parameter)


class _ScanRecord:
    """What one range scan of a read set has read: the sequence number of its first reply, the key it read last, and
    whether it read to the end of its range."""

    start: bytes
    end: bytes | None
    reverse: bool
    sequence: int | None
    last: bytes | None
    finished: bool

    def __init__(self, start: bytes, end: bytes | None, reverse: bool) -> None:
        self.start, self.end, self.reverse = start, end, reverse
        self.sequence, self.last, self.finished = None, None, False


class _Fields:
    """The fields of one reply, read from its start."""

    reply: bytes
    at: int

    def __init__(self, reply: bytes) -> None:
        self.reply, self.at = reply, 1

    def take(self, length: int) -> bytes:
        taken = self.reply[self.at : self.at + length]
        if len(taken) != length:
            raise ValueError("The reply ends inside a field.")
        self.at += length
        return taken

    def byte(self) -> int:
        return self.take(1)[0]

    def uint32(self) -> int:
        return int.from_bytes(self.take(4), "big")

    def uint64(self) -> int:
        return int.from_bytes(self.take(8), "big")

    def int64(self) -> int:
        return int.from_bytes(self.take(8), "big", signed=True)

    def bytes(self) -> bytes:
        return self.take(self.uint32())


def _groups(fields: _Fields) -> list[tuple[bytes, int]]:
    groups: list[tuple[bytes, int]] = []
    for _ in range(fields.uint32()):
        group = fields.bytes()
        groups.append((group, fields.uint64()))
    return groups


class Client:
    """A Client is one connection that logs in with one credential, with the password that the caller's code passes.
    Keys and values are bytes. With certificate_authority_file the connection is TLS, and the server's certificate must chain to that
    file and name host."""

    _socket: socket.socket
    _reader: io.BufferedReader

    def __init__(
        self,
        host: str,
        port: int,
        name: str,
        password: str,
        certificate_authority_file: str | os.PathLike[str] | None = None,
        timeout: float | None = 60,
    ) -> None:
        self._socket = socket.create_connection((host, port), timeout=timeout)
        try:
            if certificate_authority_file is not None:
                self._socket = ssl.create_default_context(cafile=certificate_authority_file).wrap_socket(
                    self._socket, server_hostname=host
                )
            self._reader = self._socket.makefile("rb")
            _ = self._call(bytes([PROTOCOL_VERSION]) + _bytes(name.encode()) + _bytes(password.encode()))
        except BaseException:
            self._socket.close()
            raise

    def close(self) -> None:
        self._reader.close()
        self._socket.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *raised: object) -> None:
        self.close()

    def _receive(self) -> _Fields:
        header = self._reader.read(4)
        if len(header) != 4:
            raise ConnectionError("The server ended the connection.")
        length = int.from_bytes(header, "big")
        reply = self._reader.read(length)
        if length < 1 or len(reply) != length:
            raise ConnectionError("The server ended the connection inside a reply.")
        if reply[0] == _TOO_FEW_FOLLOWERS:
            raise TooFewFollowers(reply[1:].decode(errors="replace"))
        if reply[0] == _UNCONFIRMED:
            raise UnconfirmedWrite(int.from_bytes(reply[1:9], "big"))
        if reply[0] > _REFUSED:
            raise ServerError(reply[0], reply[1:].decode(errors="replace"))
        return _Fields(reply)

    def _call(self, body: bytes) -> _Fields:
        self._socket.sendall(struct.pack(">I", len(body)) + body)
        return self._receive()

    def get(self, key: bytes) -> Entry | None:
        """Returns the key's Entry, or None for a key that the project lacks."""
        fields = self._call(bytes([_GET]) + _bytes(key) + bytes([0]) + struct.pack(">Q", 0))
        if fields.byte() == 0:
            return None
        version = fields.uint64()
        _ = fields.byte()
        return Entry(key, fields.bytes(), version)

    def version(self, key: bytes) -> int | None:
        """Returns the key's version without its value, or None for a key that the project lacks."""
        fields = self._call(bytes([_GET]) + _bytes(key) + bytes([_KEYS_ONLY]) + struct.pack(">Q", 0))
        return fields.uint64() if fields.byte() == 1 else None

    def get_if_version_differs(self, key: bytes, version: int) -> Entry | None:
        """Returns the key's Entry, whose value is None while the key is at the caller's version."""
        fields = self._call(bytes([_GET]) + _bytes(key) + bytes([0]) + struct.pack(">Q", version))
        if fields.byte() == 0:
            return None
        current = fields.uint64()
        return Entry(key, fields.bytes() if fields.byte() == 1 else None, current)

    def multi_get(self, keys: Sequence[bytes]) -> list[Entry | None]:
        """Returns one Entry or None for each key, in the keys' order."""
        entries: list[Entry | None] = []
        while len(entries) < len(keys):
            remaining = keys[len(entries) :]
            fields = self._call(
                bytes([_MULTI_GET]) + struct.pack(">I", len(remaining)) + b"".join(_bytes(key) for key in remaining)
            )
            _ = fields.byte()
            for key in remaining[: fields.uint32()]:
                if fields.byte() == 1:
                    version = fields.uint64()
                    entries.append(Entry(key, fields.bytes(), version))
                else:
                    entries.append(None)
        return entries

    def _entries(
        self,
        opening: bytes,
        skipped: int,
        reverse: bool,
        keys_only: bool,
        limit: int | None,
        record: _ScanRecord | None = None,
    ) -> Iterator[Entry]:
        """Yields a scan's entries a page at a time. The request's opening holds the operation and its range, and
        skipped is the length of the reply's fields before the more byte. A range scan's record takes the sequence
        number of the first reply and the last key that the caller takes."""
        flags = (_KEYS_ONLY if keys_only else 0) | (_REVERSE if reverse else 0)
        after, more, yielded = b"", True, 0
        while more and yielded != limit:
            fields = self._call(
                opening
                + bytes([flags])
                + _bytes(after)
                + struct.pack(">I", 0xFFFFFFFF if limit is None else min(limit - yielded, 0xFFFFFFFF))
            )
            sequence = fields.take(skipped)
            if record is not None and record.sequence is None:
                record.sequence = int.from_bytes(sequence, "big")
            more = fields.byte() == 1
            for _ in range(fields.uint32()):
                key = fields.bytes()
                version = fields.uint64()
                if record is not None:
                    record.last = key
                yield Entry(key, None if keys_only else fields.bytes(), version)
                after, yielded = key, yielded + 1
            if record is not None and not more:
                record.finished = True
            flags |= _RESUME

    def scan(
        self, prefix: bytes = b"", reverse: bool = False, keys_only: bool = False, limit: int | None = None
    ) -> Iterator[Entry]:
        """Yields the entries whose keys start with prefix, in key order or its reverse, and at most limit of them
        when limit is set. A keys-only scan yields each value as None. Each page reads the store at its own request."""
        return self._entries(bytes([_SCAN]) + _bytes(prefix), 0, reverse, keys_only, limit)

    def _range_entries(
        self,
        start: bytes,
        end: bytes | None,
        reverse: bool,
        keys_only: bool,
        limit: int | None,
        record: _ScanRecord | None,
    ) -> Iterator[Entry]:
        return self._entries(bytes([_RANGE_SCAN]) + _range(start, end), 8, reverse, keys_only, limit, record)

    def scan_range(
        self,
        start: bytes = b"",
        end: bytes | None = None,
        reverse: bool = False,
        keys_only: bool = False,
        limit: int | None = None,
    ) -> Iterator[Entry]:
        """Yields the entries whose keys lie from start up to but not including end, where None leaves the range
        without an upper bound, and otherwise as scan does."""
        return self._range_entries(start, end, reverse, keys_only, limit, None)

    def count(self, prefix: bytes = b"") -> int:
        """Returns the number of keys that start with prefix."""
        return self._call(_count_body(prefix, 0, 0)).uint64()

    def sequence(self) -> int:
        """Returns the sequence number of the state that the server holds now. A follower returns its own."""
        return self._call(bytes([_SEQUENCE])).uint64()

    def _sequence_and_call(self, body: bytes) -> tuple[int, _Fields]:
        """Sends the Sequence request and the body's request together and returns the sequence number and the reply."""
        self._socket.sendall(struct.pack(">I", 1) + bytes([_SEQUENCE]) + struct.pack(">I", len(body)) + body)
        return self._receive().uint64(), self._receive()

    def read_set_transaction(self) -> "ReadSetTransaction":
        """Returns a ReadSetTransaction, a context manager over this connection."""
        return ReadSetTransaction(self, self._range_entries, self._sequence_and_call)

    def run_read_set_transaction[Result](
        self, function: Callable[["ReadSetTransaction"], Result], attempts: int
    ) -> Result:
        """Calls the function with a new read set until its commit succeeds and returns the function's result. It
        raises ReadSetChanged after attempts failed calls, and any other exception at once."""
        if attempts < 1:
            raise ValueError("attempts is at least 1.")
        attempt = 0
        while True:
            attempt += 1
            try:
                with self.read_set_transaction() as read_set:
                    return function(read_set)
            except ReadSetChanged:
                if attempt == attempts:
                    raise

    def _grouped_count(self, prefix: bytes, grouping: Literal[1, 2], parameter: int) -> list[tuple[bytes, int]]:
        return _groups(self._call(_count_body(prefix, grouping, parameter)))

    def count_by_delimiter(self, prefix: bytes, delimiter: int) -> list[tuple[bytes, int]]:
        """Returns (group, count) pairs. A key's group is the key through the first delimiter byte after prefix."""
        return self._grouped_count(prefix, 1, delimiter)

    def count_by_length(self, prefix: bytes, length: int) -> list[tuple[bytes, int]]:
        """Returns (group, count) pairs. A key's group is its first length bytes."""
        return self._grouped_count(prefix, 2, length)

    def put(self, key: bytes, value: bytes) -> int:
        """Sets the key's value and returns the key's new version."""
        return self._call(bytes([_PUT]) + _bytes(key) + _bytes(value)).uint64()

    def put_many(self, pairs: Collection[tuple[bytes, bytes]]) -> list[int]:
        """Sends every put before it reads a reply, and returns the versions in the pairs' order."""
        self._socket.sendall(
            b"".join(
                struct.pack(">I", 9 + len(key) + len(value)) + bytes([_PUT]) + _bytes(key) + _bytes(value)
                for key, value in pairs
            )
        )
        return [self._receive().uint64() for _ in pairs]

    def _previous(self, key: bytes, body: bytes) -> Previous:
        fields = self._call(body)
        version = fields.uint64()
        if fields.byte() == 0:
            return Previous(version, None)
        previous_version = fields.uint64()
        return Previous(version, Entry(key, fields.bytes(), previous_version))

    def put_returning_previous(self, key: bytes, value: bytes) -> Previous:
        """Sets the key's value and returns the new version with the entry that the put replaced."""
        return self._previous(key, bytes([_PUT_RETURNING_PREVIOUS]) + _bytes(key) + _bytes(value))

    def delete_returning_previous(self, key: bytes) -> Previous:
        """Removes the key and returns the sequence number of the removal with the entry that the delete removed."""
        return self._previous(key, bytes([_DELETE_RETURNING_PREVIOUS]) + _bytes(key))

    def delete(self, key: bytes) -> int:
        """Removes the key and returns the sequence number of the removal."""
        return self._call(bytes([_DELETE]) + _bytes(key)).uint64()

    def delete_range(self, start: bytes = b"", end: bytes | None = None, limit: int | None = None) -> int:
        """Removes the keys from start up to but not including end, and returns their number. It sends requests that
        each delete at most limit keys, at least 1 and by default the server's cap, each starting after the last key
        deleted."""
        if limit is not None and limit < 1:
            raise ValueError("limit is at least 1.")
        deleted, more = 0, True
        while more:
            fields = self._call(
                bytes([_RANGE_DELETE])
                + _range(start, end)
                + struct.pack(">I", 0xFFFFFFFF if limit is None else min(limit, 0xFFFFFFFF))
            )
            _ = fields.uint64()
            deleted += fields.uint64()
            more = fields.byte() == 1
            start = fields.bytes() + b"\x00"
        return deleted

    def transaction(
        self,
        conditions: Sequence[AtVersion | Absent | AtValue | RangeCondition],
        effects: Sequence[Put | Delete | Add],
    ) -> tuple[int, list[int]] | None:
        """Applies the Put, Delete, and Add effects when every AtVersion, Absent, AtValue, and RangeCondition holds.
        Returns None when a condition fails, and otherwise the sequence number and the sum of each Add."""
        body = bytes([_TRANSACTION]) + struct.pack(">I", len(conditions))
        for condition in conditions:
            if isinstance(condition, Absent):
                body += _bytes(condition.key) + bytes([_ABSENT]) + struct.pack(">Q", 0)
            elif isinstance(condition, AtValue):
                body += _bytes(condition.key) + bytes([_AT_VALUE]) + struct.pack(">Q", 0) + _bytes(condition.value)
            elif isinstance(condition, RangeCondition):
                body += _bytes(condition.start) + bytes([_RANGE_CONDITION]) + struct.pack(">Q", condition.sequence)
                body += _bytes(b"" if condition.end is None else condition.end)
            else:
                body += _bytes(condition.key) + bytes([_AT_VERSION]) + struct.pack(">Q", condition.version)
        body += struct.pack(">I", len(effects))
        for effect in effects:
            if isinstance(effect, Put):
                body += bytes([0]) + _bytes(effect.key) + _bytes(effect.value)
            elif isinstance(effect, Delete):
                body += bytes([1]) + _bytes(effect.key)
            else:
                body += bytes([2]) + _bytes(effect.key) + struct.pack(">q", effect.amount)
        fields = self._call(body)
        if fields.reply[0] == _REFUSED:
            return None
        version = fields.uint64()
        return version, [fields.int64() for _ in range(fields.uint32())]

    def lease(self, key: bytes, owner: bytes, milliseconds: int) -> Lease:
        """Asks for the key's lease and returns whether the owner holds it and the holder's expiry. The expiry is on
        the server's clock, in nanoseconds since the Unix epoch."""
        fields = self._call(bytes([_LEASE]) + _bytes(key) + _bytes(owner) + struct.pack(">Q", milliseconds))
        return Lease(fields.reply[0] == _OK, fields.uint64())

    def set_credential(self, name: str, password: str) -> None:
        """Creates or replaces a project's credential. The administrative credential alone may call this."""
        _ = self._call(bytes([_SET_CREDENTIAL]) + _bytes(name.encode()) + _bytes(password.encode()))

    def delete_credential(self, name: str) -> bool:
        """Deletes a project's credential and returns whether it existed. The project's keys stay."""
        return self._call(bytes([_DELETE_CREDENTIAL]) + _bytes(name.encode())).byte() == 1

    def list_credentials(self) -> list[str]:
        """Returns the names of the projects that have a credential, in order."""
        fields = self._call(bytes([_LIST_CREDENTIALS]))
        return [fields.bytes().decode() for _ in range(fields.uint32())]

    def set_compression_dictionary(self, number: int, dictionary: bytes) -> None:
        """Stores a compression dictionary that the server's later commits use (see docs/format.md). The administrative
        credential alone may call this."""
        _ = self._call(bytes([_SET_COMPRESSION_DICTIONARY]) + struct.pack(">I", number) + _bytes(dictionary))

    def delete_project_keys(self, name: str) -> int:
        """Deletes every key of a project whose credential is deleted, and returns their number."""
        return self._call(bytes([_DELETE_PROJECT_KEYS]) + _bytes(name.encode())).uint64()


_RangeEntriesCall = Callable[[bytes, bytes | None, bool, bool, int | None, _ScanRecord | None], Iterator[Entry]]
_SequenceCall = Callable[[bytes], tuple[int, _Fields]]


class ReadSetTransaction:
    """A read set records its reads and holds back its writes. Its commit applies the writes when no key that it read
    changed and no scanned or counted range had a put or a delete since the read. A scan or a count reads the server's
    committed state and leaves out the writes that the read set holds."""

    result: tuple[int, list[int]] | None
    _client: Client
    _range_entries: _RangeEntriesCall
    _sequence_and_call: _SequenceCall
    _keys: dict[bytes, int | None]
    _scans: list[_ScanRecord]
    _effects: list[Put | Delete | Add]
    _written: dict[bytes, Put | Delete | Add]
    _committed: bool

    def __init__(
        self,
        client: Client,
        range_entries: _RangeEntriesCall,
        sequence_and_call: _SequenceCall,
    ) -> None:
        self.result = None
        self._client, self._range_entries, self._sequence_and_call = client, range_entries, sequence_and_call
        self._keys, self._scans = {}, []
        self._effects, self._written, self._committed = [], {}, False

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, raised: type[BaseException] | None, value: BaseException | None, trace: TracebackType | None
    ) -> None:
        if raised is None and not self._committed:
            self.commit()

    def _record_key(self, key: bytes, version: int | None) -> None:
        if self._keys.setdefault(key, version) != version:
            raise ReadSetChanged("The key %r changed between two reads of the read set." % key)

    @property
    def read_sequence(self) -> int | None:
        """Returns the lowest sequence number that a scan or a count of the read set read at, or None before the first."""
        return min((scan.sequence for scan in self._scans if scan.sequence is not None), default=None)

    def _held(self, key: bytes) -> tuple[bool, Entry | None]:
        """Returns whether the read set holds a write of the key, and the Entry that reading the key would give, which
        has version 0 because the write has no version before the commit."""
        write = self._written.get(key)
        if isinstance(write, Add):
            raise ValueError("The key %r holds an add whose sum the server computes at the commit." % key)
        return write is not None, Entry(key, write.value, 0) if isinstance(write, Put) else None

    def get(self, key: bytes) -> Entry | None:
        """Returns the key's Entry, as Client.get does, and records the key's version or its absence."""
        held, entry = self._held(key)
        if held:
            return entry
        entry = self._client.get(key)
        self._record_key(key, None if entry is None else entry.version)
        return entry

    def version(self, key: bytes) -> int | None:
        """Returns the key's version, as Client.version does, and records it."""
        held, entry = self._held(key)
        if held:
            return None if entry is None else 0
        version = self._client.version(key)
        self._record_key(key, version)
        return version

    def multi_get(self, keys: Sequence[bytes]) -> list[Entry | None]:
        """Returns one Entry or None for each key, as Client.multi_get does, and records each key."""
        held = {key: self._held(key)[1] for key in keys if key in self._written}
        fetched = iter(self._client.multi_get([key for key in keys if key not in held]))
        entries: list[Entry | None] = []
        for key in keys:
            if key in held:
                entries.append(held[key])
                continue
            entry = next(fetched)
            self._record_key(key, None if entry is None else entry.version)
            entries.append(entry)
        return entries

    def scan_range(
        self,
        start: bytes = b"",
        end: bytes | None = None,
        reverse: bool = False,
        keys_only: bool = False,
        limit: int | None = None,
    ) -> Iterator[Entry]:
        """Yields the entries of Client.scan_range. The range that the read set records ends at the last key that the
        caller took, unless the caller took the scan to its end."""
        record = _ScanRecord(start, end, reverse)
        self._scans.append(record)
        return self._range_entries(start, end, reverse, keys_only, limit, record)

    def scan(
        self, prefix: bytes = b"", reverse: bool = False, keys_only: bool = False, limit: int | None = None
    ) -> Iterator[Entry]:
        """Yields the entries of Client.scan, through a range scan that records the prefix's range as scan_range does."""
        return self.scan_range(prefix, prefix_end(prefix), reverse, keys_only, limit)

    def _counted(self, prefix: bytes, grouping: int, parameter: int) -> _Fields:
        sequence, fields = self._sequence_and_call(_count_body(prefix, grouping, parameter))
        record = _ScanRecord(prefix, prefix_end(prefix), False)
        record.sequence, record.finished = sequence, True
        self._scans.append(record)
        return fields

    def count(self, prefix: bytes = b"") -> int:
        """Returns the number of keys that start with prefix and records the prefix's range."""
        return self._counted(prefix, 0, 0).uint64()

    def count_by_delimiter(self, prefix: bytes, delimiter: int) -> list[tuple[bytes, int]]:
        """Returns the groups of Client.count_by_delimiter and records the prefix's range."""
        return _groups(self._counted(prefix, 1, delimiter))

    def count_by_length(self, prefix: bytes, length: int) -> list[tuple[bytes, int]]:
        """Returns the groups of Client.count_by_length and records the prefix's range."""
        return _groups(self._counted(prefix, 2, length))

    def _write(self, effect: Put | Delete | Add) -> None:
        self._effects.append(effect)
        self._written[effect.key] = effect

    def put(self, key: bytes, value: bytes) -> None:
        """Holds back the put, like delete and add, until the commit, which applies the writes in the order of the calls."""
        self._write(Put(key, value))

    def delete(self, key: bytes) -> None:
        self._write(Delete(key))

    def add(self, key: bytes, amount: int) -> None:
        self._write(Add(key, amount))

    def conditions(self) -> list[AtVersion | Absent | RangeCondition]:
        """Returns the conditions that the reads so far make, and raises ValueError when they pass the server's caps."""
        keys: list[AtVersion | Absent | RangeCondition] = [
            Absent(key) if version is None else AtVersion(key, version) for key, version in self._keys.items()
        ]
        ranges: dict[tuple[bytes, bytes | None], int] = {}
        for scan in self._scans:
            # A scan has seen its whole range once it read to the end, and otherwise the keys through the last one taken.
            if scan.sequence is None or (scan.last is None and not scan.finished):
                continue
            if scan.finished or scan.last is None:
                seen = scan.start, scan.end
            else:
                seen = (scan.last, scan.end) if scan.reverse else (scan.start, scan.last + b"\x00")
            ranges[seen] = min(scan.sequence, ranges.get(seen, scan.sequence))
        if len(keys) > MAX_KEY_CONDITIONS:
            raise ValueError(
                "The read set holds %d keys, and a transaction takes at most %d." % (len(keys), MAX_KEY_CONDITIONS)
            )
        if len(ranges) > MAX_RANGE_CONDITIONS:
            raise ValueError(
                "The read set holds %d ranges, and a transaction takes at most %d."
                % (len(ranges), MAX_RANGE_CONDITIONS)
            )
        return keys + [RangeCondition(start, end, sequence) for (start, end), sequence in ranges.items()]

    def commit(self, check_reads: bool = False) -> None:
        """Sends the writes with the conditions of the reads, and raises ReadSetChanged when the server refuses them.
        Without writes, it sends only when check_reads is True and the read set holds a read."""
        if self._committed:
            raise ValueError("The read set committed already.")
        conditions = self.conditions()
        self._committed = True
        if not self._effects and not (check_reads and conditions):
            return
        self.result = self._client.transaction(conditions, self._effects)
        if self.result is None:
            raise ReadSetChanged("A key or range that the read set read changed, or the server cannot tell.")
