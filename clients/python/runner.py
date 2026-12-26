"""Runs gologdb.Client for the Go tests. Each line of standard input is a Request in JSON, and each line of standard
output is a Reply."""

import base64
import itertools
import ssl
import sys
from collections.abc import Iterator
from typing import Annotated, ClassVar, Literal

import gologdb
from pydantic import BaseModel, ConfigDict, PlainSerializer


# Go's encoding/json reads the standard alphabet, and pydantic's own base64 output uses the URL-safe one.
_Blob = Annotated[bytes, PlainSerializer(base64.standard_b64encode, when_used="json")]


class _Message(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(strict=True, extra="forbid", val_json_bytes="base64")


class _Condition(_Message):
    kind: Literal["version", "absent", "value", "range"]
    key: _Blob = b""
    end: _Blob | None = None
    value: _Blob = b""
    version: int = 0
    sequence: int = 0


class _Effect(_Message):
    kind: Literal["put", "delete", "add"]
    key: _Blob = b""
    value: _Blob = b""
    amount: int = 0


class _Pair(_Message):
    key: _Blob = b""
    value: _Blob = b""


class _Request(_Message):
    op: str
    in_read_set: bool = False
    host: str = ""
    port: int = 0
    name: str = ""
    password: str = ""
    certificate_authority_file: str | None = None
    key: _Blob = b""
    value: _Blob = b""
    end: _Blob | None = None
    keys: list[_Blob] = []
    pairs: list[_Pair] = []
    conditions: list[_Condition] = []
    effects: list[_Effect] = []
    ranged: bool = False
    reverse: bool = False
    keys_only: bool = False
    limit: int | None = None
    check_reads: bool = False
    version: int = 0
    handle: int = 0
    delimiter: int = 0
    length: int = 0
    attempts: int = 0
    amount: int = 0
    milliseconds: int = 0
    dictionary_number: int = 0
    cause: str = ""
    message: str = ""


class _Entry(_Message):
    key: _Blob
    value: _Blob | None
    version: int


class _Group(_Message):
    key: _Blob
    count: int


class _Reply(_Message):
    error: str | None = None
    message: str = ""
    status: int = 0
    sequence: int = 0
    attempt: bool = False
    found: bool = False
    version: int = 0
    handle: int = 0
    count: int = 0
    expiry: int = 0
    entries: list[_Entry | None] = []
    groups: list[_Group] = []
    versions: list[int] = []
    sums: list[int] = []
    names: list[str] = []


class _Abort(Exception):
    """The Go function of a read set run failed with an error that the run passes on."""


def _entry(entry: gologdb.Entry | None) -> _Entry | None:
    return None if entry is None else _Entry(key=entry.key, value=entry.value, version=entry.version)


def _found(entry: gologdb.Entry | None) -> _Reply:
    return _Reply(found=entry is not None, entries=[_entry(entry)])


def _groups(groups: list[tuple[bytes, int]]) -> _Reply:
    return _Reply(groups=[_Group(key=key, count=count) for key, count in groups])


def _failure(raised: Exception) -> _Reply:
    match raised:
        case gologdb.UnconfirmedWrite():
            return _Reply(error="unconfirmed", message=str(raised), status=raised.status, sequence=raised.sequence)
        case gologdb.TooFewReplicas():
            return _Reply(error="too_few_replicas", message=str(raised), status=raised.status)
        case gologdb.ServerError():
            return _Reply(error="server", message=str(raised), status=raised.status)
        case gologdb.ReadSetChanged():
            return _Reply(error="read_set_changed", message=str(raised))
        case ssl.SSLCertVerificationError():
            return _Reply(error="certificate", message=str(raised))
        case OSError():
            return _Reply(error="connection", message=str(raised))
        case ValueError():
            return _Reply(error="value", message=str(raised))
        case _Abort():
            return _Reply(error="abort", message=str(raised))
        case _:
            raise raised


def _receive() -> _Request:
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    return _Request.model_validate_json(line)


def _send(reply: _Reply) -> None:
    print(reply.model_dump_json(exclude_defaults=True), flush=True)


class _Runner:
    """One connection with its read set and its open scans."""

    client: gologdb.Client
    read_set: gologdb.ReadSetTransaction
    scans: list[Iterator[gologdb.Entry]]

    def __init__(self, request: _Request) -> None:
        self.client = gologdb.Client(
            request.host, request.port, request.name, request.password, request.certificate_authority_file
        )
        self.read_set, self.scans = self.client.read_set_transaction(), []

    def answer(self, request: _Request) -> _Reply:
        client = self.client
        source = self.read_set if request.in_read_set else client
        match request.op:
            case "get":
                return _found(source.get(request.key))
            case "get_if_version_differs":
                return _found(client.get_if_version_differs(request.key, request.version))
            case "version":
                version = source.version(request.key)
                return _Reply(found=version is not None, version=version or 0)
            case "multi_get":
                return _Reply(entries=[_entry(entry) for entry in source.multi_get(request.keys)])
            case "open_scan":
                if request.ranged:
                    scan = source.scan_range(
                        request.key, request.end, request.reverse, request.keys_only, request.limit
                    )
                else:
                    scan = source.scan(request.key, request.reverse, request.keys_only, request.limit)
                self.scans.append(scan)
                return _Reply(handle=len(self.scans) - 1)
            case "take":
                taken = self.scans[request.handle]
                if request.limit is not None:
                    taken = itertools.islice(taken, request.limit)
                return _Reply(entries=[_entry(entry) for entry in taken])
            case "count":
                return _Reply(count=source.count(request.key))
            case "count_by_delimiter":
                return _groups(source.count_by_delimiter(request.key, request.delimiter))
            case "count_by_length":
                return _groups(source.count_by_length(request.key, request.length))
            case "put" if request.in_read_set:
                self.read_set.put(request.key, request.value)
                return _Reply()
            case "delete" if request.in_read_set:
                self.read_set.delete(request.key)
                return _Reply()
            case "add":
                self.read_set.add(request.key, request.amount)
                return _Reply()
            case "begin_read_set":
                self.read_set = client.read_set_transaction()
                return _Reply()
            case "commit":
                self.read_set.commit(request.check_reads)
                return _Reply()
            case "result":
                result = self.read_set.result
                if result is None:
                    return _Reply()
                return _Reply(found=True, sequence=result[0], sums=result[1])
            case "read_sequence":
                sequence = self.read_set.read_sequence
                return _Reply(found=sequence is not None, sequence=sequence or 0)
            case "run":
                client.run_read_set_transaction(self.attempt, request.attempts)
                return _Reply()
            case "sequence":
                return _Reply(sequence=client.sequence())
            case "put":
                return _Reply(version=client.put(request.key, request.value))
            case "put_many":
                return _Reply(versions=client.put_many([(pair.key, pair.value) for pair in request.pairs]))
            case "delete":
                return _Reply(sequence=client.delete(request.key))
            case "put_returning_previous":
                previous = client.put_returning_previous(request.key, request.value)
                return _Reply(version=previous.version, entries=[_entry(previous.entry)])
            case "delete_returning_previous":
                previous = client.delete_returning_previous(request.key)
                return _Reply(version=previous.version, entries=[_entry(previous.entry)])
            case "delete_range":
                return _Reply(count=client.delete_range(request.key, request.end, request.limit))
            case "transaction":
                conditions: list[gologdb.AtVersion | gologdb.Absent | gologdb.AtValue | gologdb.RangeCondition] = []
                for condition in request.conditions:
                    match condition.kind:
                        case "version":
                            conditions.append(gologdb.AtVersion(condition.key, condition.version))
                        case "absent":
                            conditions.append(gologdb.Absent(condition.key))
                        case "value":
                            conditions.append(gologdb.AtValue(condition.key, condition.value))
                        case "range":
                            conditions.append(gologdb.RangeCondition(condition.key, condition.end, condition.sequence))
                effects: list[gologdb.Put | gologdb.Delete | gologdb.Add] = []
                for effect in request.effects:
                    match effect.kind:
                        case "put":
                            effects.append(gologdb.Put(effect.key, effect.value))
                        case "delete":
                            effects.append(gologdb.Delete(effect.key))
                        case "add":
                            effects.append(gologdb.Add(effect.key, effect.amount))
                applied = client.transaction(conditions, effects)
                if applied is None:
                    return _Reply()
                return _Reply(found=True, sequence=applied[0], sums=applied[1])
            case "lease":
                lease = client.lease(request.key, request.value, request.milliseconds)
                return _Reply(found=lease.taken, expiry=lease.expiry)
            case "set_credential":
                client.set_credential(request.name, request.password)
                return _Reply()
            case "delete_credential":
                return _Reply(found=client.delete_credential(request.name))
            case "list_credentials":
                return _Reply(names=client.list_credentials())
            case "set_compression_dictionary":
                client.set_compression_dictionary(request.dictionary_number, request.value)
                return _Reply()
            case "delete_project_keys":
                return _Reply(count=client.delete_project_keys(request.name))
            case _:
                raise AssertionError("The request names the unknown operation %s." % request.op)

    def serve(self, request: _Request) -> None:
        try:
            reply = self.answer(request)
        except Exception as raised:
            reply = _failure(raised)
        _send(reply)

    def attempt(self, read_set: gologdb.ReadSetTransaction) -> None:
        """Serves the requests of one call of the Go function, which ends with a return or an abort."""
        self.read_set = read_set
        _send(_Reply(attempt=True))
        while True:
            request = _receive()
            match request.op:
                case "return":
                    return
                case "abort" if request.cause == "read_set_changed":
                    raise gologdb.ReadSetChanged(request.message)
                case "abort":
                    raise _Abort(request.message)
                case _:
                    self.serve(request)


def main() -> None:
    connect = _receive()
    try:
        runner = _Runner(connect)
    except Exception as raised:
        _send(_failure(raised))
        return
    _send(_Reply())
    while True:
        runner.serve(_receive())


if __name__ == "__main__":
    main()
