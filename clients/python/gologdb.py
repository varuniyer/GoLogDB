"""A client of a gologdb server on Python's standard library, by docs/protocol.md of gologdb's repository."""

import io
import os
import socket
import ssl
import struct
from collections.abc import Collection, Iterator, Sequence
from typing import Literal, NamedTuple, Self

PROTOCOL_VERSION = 1

_GET, _MULTI_GET, _SCAN, _COUNT, _PUT, _DELETE, _TRANSACTION, _LEASE, _RANGE_SCAN, _RANGE_DELETE = range(1, 11)
_SET_CREDENTIAL, _DELETE_CREDENTIAL, _LIST_CREDENTIALS, _DELETE_PROJECT_KEYS = range(16, 20)
_OK, _REFUSED = 0, 1
_KEYS_ONLY, _REVERSE, _RESUME = 1, 2, 4


class Entry(NamedTuple):
    key: bytes
    value: bytes | None
    version: int


class AtVersion(NamedTuple):
    key: bytes
    version: int


class Absent(NamedTuple):
    key: bytes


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


class ServerError(Exception):
    """A reply whose status is another one than OK or Refused, such as 9 from a follower."""

    status: int

    def __init__(self, status: int, text: str) -> None:
        super().__init__("The server answered the status %d. %s" % (status, text))
        self.status = status


def _bytes(content: bytes) -> bytes:
    return struct.pack(">I", len(content)) + content


def _range(start: bytes, end: bytes | None) -> bytes:
    return _bytes(start) + _bytes(b"" if end is None else end)


def prefix_end(prefix: bytes) -> bytes | None:
    """Returns the end key of the range of the keys that start with prefix, or None for the range of an empty
    prefix or of a prefix of 0xff bytes alone, which has no upper bound."""
    bound = prefix.rstrip(b"\xff")
    return bound[:-1] + bytes([bound[-1] + 1]) if bound else None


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


class Client:
    """A Client is one connection that logs in with one credential, with the password that the caller's code passes.
    Keys and values are bytes. With ca_file the connection is TLS, and the server's certificate must chain to that
    file and name host."""

    _socket: socket.socket
    _reader: io.BufferedReader

    def __init__(
        self,
        host: str,
        port: int,
        name: str,
        password: str,
        ca_file: str | os.PathLike[str] | None = None,
        timeout: float | None = 60,
    ) -> None:
        self._socket = socket.create_connection((host, port), timeout=timeout)
        try:
            if ca_file is not None:
                self._socket = ssl.create_default_context(cafile=ca_file).wrap_socket(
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
        if reply[0] > _REFUSED:
            raise ServerError(reply[0], reply[1:].decode(errors="replace"))
        return _Fields(reply)

    def _call(self, body: bytes) -> _Fields:
        self._socket.sendall(struct.pack(">I", len(body)) + body)
        return self._receive()

    def get(self, key: bytes) -> Entry | None:
        """Returns the key's Entry, or None for a key that the project lacks."""
        f = self._call(bytes([_GET]) + _bytes(key) + bytes([0]) + struct.pack(">Q", 0))
        if f.byte() == 0:
            return None
        version = f.uint64()
        _ = f.byte()
        return Entry(key, f.bytes(), version)

    def version(self, key: bytes) -> int | None:
        """Returns the key's version without its value, or None for a key that the project lacks."""
        f = self._call(bytes([_GET]) + _bytes(key) + bytes([_KEYS_ONLY]) + struct.pack(">Q", 0))
        return f.uint64() if f.byte() == 1 else None

    def get_if_version_differs(self, key: bytes, version: int) -> Entry | None:
        """Returns the key's Entry, whose value is None while the key is at the caller's version."""
        f = self._call(bytes([_GET]) + _bytes(key) + bytes([0]) + struct.pack(">Q", version))
        if f.byte() == 0:
            return None
        current = f.uint64()
        return Entry(key, f.bytes() if f.byte() == 1 else None, current)

    def multi_get(self, keys: Sequence[bytes]) -> list[Entry | None]:
        """Returns one Entry or None for each key, in the keys' order."""
        entries: list[Entry | None] = []
        while len(entries) < len(keys):
            remaining = keys[len(entries) :]
            f = self._call(
                bytes([_MULTI_GET]) + struct.pack(">I", len(remaining)) + b"".join(_bytes(key) for key in remaining)
            )
            _ = f.byte()
            for key in remaining[: f.uint32()]:
                if f.byte() == 1:
                    version = f.uint64()
                    entries.append(Entry(key, f.bytes(), version))
                else:
                    entries.append(None)
        return entries

    def _entries(
        self, opening: bytes, skipped: int, reverse: bool, keys_only: bool, limit: int | None
    ) -> Iterator[Entry]:
        """Yields a scan's entries a page at a time. The request's opening holds the operation and its range, and
        skipped is the length of the reply's fields before the more byte."""
        flags = (_KEYS_ONLY if keys_only else 0) | (_REVERSE if reverse else 0)
        after, more, yielded = b"", True, 0
        while more and yielded != limit:
            f = self._call(
                opening
                + bytes([flags])
                + _bytes(after)
                + struct.pack(">I", 0xFFFFFFFF if limit is None else min(limit - yielded, 0xFFFFFFFF))
            )
            _ = f.take(skipped)
            more = f.byte() == 1
            for _ in range(f.uint32()):
                key = f.bytes()
                version = f.uint64()
                yield Entry(key, None if keys_only else f.bytes(), version)
                after, yielded = key, yielded + 1
            flags |= _RESUME

    def scan(
        self, prefix: bytes = b"", reverse: bool = False, keys_only: bool = False, limit: int | None = None
    ) -> Iterator[Entry]:
        """Yields the entries whose keys start with prefix, in key order or its reverse, and at most limit of them
        when limit is set. A keys-only scan yields each value as None. Each page reads the store at its own request."""
        return self._entries(bytes([_SCAN]) + _bytes(prefix), 0, reverse, keys_only, limit)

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
        return self._entries(bytes([_RANGE_SCAN]) + _range(start, end), 8, reverse, keys_only, limit)

    def count(self, prefix: bytes = b"") -> int:
        """Returns the number of keys that start with prefix."""
        return self._call(bytes([_COUNT]) + _bytes(prefix) + bytes([0]) + struct.pack(">I", 0)).uint64()

    def _grouped_count(self, prefix: bytes, grouping: Literal[1, 2], parameter: int) -> list[tuple[bytes, int]]:
        f = self._call(bytes([_COUNT]) + _bytes(prefix) + bytes([grouping]) + struct.pack(">I", parameter))
        groups: list[tuple[bytes, int]] = []
        for _ in range(f.uint32()):
            group = f.bytes()
            groups.append((group, f.uint64()))
        return groups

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
            f = self._call(
                bytes([_RANGE_DELETE])
                + _range(start, end)
                + struct.pack(">I", 0xFFFFFFFF if limit is None else min(limit, 0xFFFFFFFF))
            )
            _ = f.uint64()
            deleted += f.uint64()
            more = f.byte() == 1
            start = f.bytes() + b"\x00"
        return deleted

    def transaction(
        self, conditions: Sequence[AtVersion | Absent], effects: Sequence[Put | Delete | Add]
    ) -> tuple[int, list[int]] | None:
        """Applies the Put, Delete, and Add effects when every AtVersion and Absent condition holds. Returns None when
        a condition fails, and otherwise the sequence number and the sum of each Add."""
        body = bytes([_TRANSACTION]) + struct.pack(">I", len(conditions))
        for condition in conditions:
            if isinstance(condition, Absent):
                body += _bytes(condition.key) + bytes([1]) + struct.pack(">Q", 0)
            else:
                body += _bytes(condition.key) + bytes([0]) + struct.pack(">Q", condition.version)
        body += struct.pack(">I", len(effects))
        for effect in effects:
            if isinstance(effect, Put):
                body += bytes([0]) + _bytes(effect.key) + _bytes(effect.value)
            elif isinstance(effect, Delete):
                body += bytes([1]) + _bytes(effect.key)
            else:
                body += bytes([2]) + _bytes(effect.key) + struct.pack(">q", effect.amount)
        f = self._call(body)
        if f.reply[0] == _REFUSED:
            return None
        version = f.uint64()
        return version, [f.int64() for _ in range(f.uint32())]

    def lease(self, key: bytes, owner: bytes, milliseconds: int) -> Lease:
        """Asks for the key's lease and returns whether the owner holds it and the holder's expiry. The expiry is on
        the server's clock, in nanoseconds since the Unix epoch."""
        f = self._call(bytes([_LEASE]) + _bytes(key) + _bytes(owner) + struct.pack(">Q", milliseconds))
        return Lease(f.reply[0] == _OK, f.uint64())

    def set_credential(self, name: str, password: str) -> None:
        """Creates or replaces a project's credential. The administrative credential alone may call this."""
        _ = self._call(bytes([_SET_CREDENTIAL]) + _bytes(name.encode()) + _bytes(password.encode()))

    def delete_credential(self, name: str) -> bool:
        """Deletes a project's credential and returns whether it existed. The project's keys stay."""
        return self._call(bytes([_DELETE_CREDENTIAL]) + _bytes(name.encode())).byte() == 1

    def list_credentials(self) -> list[str]:
        """Returns the names of the projects that have a credential, in order."""
        f = self._call(bytes([_LIST_CREDENTIALS]))
        return [f.bytes().decode() for _ in range(f.uint32())]

    def delete_project_keys(self, name: str) -> int:
        """Deletes every key of a project whose credential is deleted, and returns their number."""
        return self._call(bytes([_DELETE_PROJECT_KEYS]) + _bytes(name.encode())).uint64()
