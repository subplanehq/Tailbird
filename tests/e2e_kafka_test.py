#!/usr/bin/env python3

from __future__ import annotations

import functools
import argparse
import json
import math
import socket
import struct
import sys
import time
import traceback
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

API_PRODUCE = 0
API_FETCH = 1
API_LIST_OFFSETS = 2
API_METADATA = 3
API_OFFSET_COMMIT = 8
API_OFFSET_FETCH = 9
API_FIND_COORDINATOR = 10
API_JOIN_GROUP = 11
API_LEAVE_GROUP = 13
API_SYNC_GROUP = 14
API_LIST_GROUPS = 16
API_API_VERSIONS = 18
API_CREATE_TOPICS = 19
API_DELETE_TOPICS = 20
API_INIT_PRODUCER_ID = 22
API_OFFSET_FOR_LEADER_EPOCH = 23
API_ADD_PARTITIONS_TO_TXN = 24
API_END_TXN = 26
API_DESCRIBE_ACLS = 29
API_CREATE_ACLS = 30
API_DELETE_ACLS = 31
API_DESCRIBE_CONFIGS = 32
API_DESCRIBE_LOG_DIRS = 35
API_CREATE_DELEGATION_TOKEN = 38
API_RENEW_DELEGATION_TOKEN = 39
API_EXPIRE_DELEGATION_TOKEN = 40
API_DESCRIBE_DELEGATION_TOKEN = 41
API_ELECT_LEADERS = 43
API_ALTER_PARTITION_REASSIGNMENTS = 45
API_LIST_PARTITION_REASSIGNMENTS = 46
API_DESCRIBE_CLIENT_QUOTAS = 48
API_ALTER_CLIENT_QUOTAS = 49
API_DESCRIBE_USER_SCRAM_CREDENTIALS = 50
API_ALTER_USER_SCRAM_CREDENTIALS = 51
API_DESCRIBE_QUORUM = 55
API_DESCRIBE_PRODUCERS = 61
API_DESCRIBE_TRANSACTIONS = 65
API_LIST_TRANSACTIONS = 66
API_CONSUMER_GROUP_DESCRIBE = 69
API_GET_TELEMETRY_SUBSCRIPTIONS = 71
API_PUSH_TELEMETRY = 72
API_LIST_CLIENT_METRICS_RESOURCES = 74
API_DESCRIBE_TOPIC_PARTITIONS = 75
API_SHARE_GROUP_HEARTBEAT = 76
API_SHARE_GROUP_DESCRIBE = 77
API_ADD_RAFT_VOTER = 80
API_REMOVE_RAFT_VOTER = 81
API_DESCRIBE_SHARE_GROUP_OFFSETS = 90
API_ALTER_SHARE_GROUP_OFFSETS = 91
API_DELETE_SHARE_GROUP_OFFSETS = 92

FIRST_FLEXIBLE_VERSION: Dict[int, int] = {
    API_PRODUCE: 9,
    API_FETCH: 12,
    API_LIST_OFFSETS: 6,
    API_METADATA: 9,
    API_OFFSET_COMMIT: 8,
    API_OFFSET_FETCH: 6,
    API_FIND_COORDINATOR: 3,
    API_JOIN_GROUP: 6,
    API_LEAVE_GROUP: 4,
    API_SYNC_GROUP: 4,
    API_LIST_GROUPS: 3,
    API_API_VERSIONS: 3,
    API_CREATE_TOPICS: 5,
    API_DELETE_TOPICS: 4,
    API_INIT_PRODUCER_ID: 2,
    API_OFFSET_FOR_LEADER_EPOCH: 4,
    API_ADD_PARTITIONS_TO_TXN: 3,
    API_END_TXN: 3,
    API_DESCRIBE_ACLS: 2,
    API_CREATE_ACLS: 2,
    API_DELETE_ACLS: 2,
    API_DESCRIBE_CONFIGS: 4,
    API_DESCRIBE_LOG_DIRS: 2,
    API_CREATE_DELEGATION_TOKEN: 2,
    API_RENEW_DELEGATION_TOKEN: 2,
    API_EXPIRE_DELEGATION_TOKEN: 2,
    API_DESCRIBE_DELEGATION_TOKEN: 2,
    API_ELECT_LEADERS: 2,
    API_ALTER_PARTITION_REASSIGNMENTS: 0,
    API_LIST_PARTITION_REASSIGNMENTS: 0,
    API_DESCRIBE_CLIENT_QUOTAS: 1,
    API_ALTER_CLIENT_QUOTAS: 1,
    API_DESCRIBE_USER_SCRAM_CREDENTIALS: 0,
    API_ALTER_USER_SCRAM_CREDENTIALS: 0,
    API_DESCRIBE_QUORUM: 0,
    API_DESCRIBE_PRODUCERS: 0,
    API_DESCRIBE_TRANSACTIONS: 0,
    API_LIST_TRANSACTIONS: 0,
    API_CONSUMER_GROUP_DESCRIBE: 0,
    API_GET_TELEMETRY_SUBSCRIPTIONS: 0,
    API_PUSH_TELEMETRY: 0,
    API_LIST_CLIENT_METRICS_RESOURCES: 0,
    API_DESCRIBE_TOPIC_PARTITIONS: 0,
    API_SHARE_GROUP_HEARTBEAT: 0,
    API_SHARE_GROUP_DESCRIBE: 0,
    API_ADD_RAFT_VOTER: 0,
    API_REMOVE_RAFT_VOTER: 0,
    API_DESCRIBE_SHARE_GROUP_OFFSETS: 0,
    API_ALTER_SHARE_GROUP_OFFSETS: 0,
    API_DELETE_SHARE_GROUP_OFFSETS: 0,
}

DEFAULT_CLIENT_ID = "tailbird-e2e"
ERR_UNKNOWN_TOPIC_OR_PARTITION = 3
ERR_INVALID_REQUIRED_ACKS = 21
ERR_UNSUPPORTED_VERSION = 35
ERR_INVALID_REPLICA_ASSIGNMENT = 39
ERR_DUPLICATE_SEQUENCE_NUMBER = 46
ERR_GROUP_ID_NOT_FOUND = 69
ERR_MEMBER_ID_REQUIRED = 79
ERR_RESOURCE_NOT_FOUND = 91
ERR_UNKNOWN_TOPIC_ID = 100
ERR_VOTER_NOT_FOUND = 121
ERR_DUPLICATE_VOTER = 122
MAX_FRAME_BYTES = 256 * 1024 * 1024
DETAIL_WIDTH = 64


class ProtocolError(Exception):
    pass


class KafkaTransportError(Exception):
    pass


class CheckError(Exception):
    pass


@dataclass
class CheckResult:
    name: str
    passed: bool
    duration_ms: float
    detail: str
    traceback: str = ""


@dataclass
class SuiteConfig:
    host: str
    kafka_port: int
    http_port: int
    timeout: float
    fixed_voters: bool = False


def encode_uvarint(value: int) -> bytes:
    if value < 0:
        raise ValueError(f"uvarint value must be non-negative, got {value}")
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def decode_zigzag(value: int) -> int:
    return (value >> 1) ^ -(value & 1)


class Writer:
    __slots__ = ("_buf",)

    def __init__(self) -> None:
        self._buf = bytearray()

    def raw(self, data: bytes) -> Writer:
        self._buf.extend(data)
        return self

    def _pack(self, fmt: str, value: int) -> Writer:
        self._buf.extend(struct.pack(fmt, value))
        return self

    def i8(self, value: int) -> Writer:
        return self._pack(">b", value)

    def i16(self, value: int) -> Writer:
        return self._pack(">h", value)

    def u16(self, value: int) -> Writer:
        return self._pack(">H", value)

    def i32(self, value: int) -> Writer:
        return self._pack(">i", value)

    def i64(self, value: int) -> Writer:
        return self._pack(">q", value)

    def f64(self, value: float) -> Writer:
        return self._pack(">d", value)

    def u32(self, value: int) -> Writer:
        return self._pack(">I", value)

    def boolean(self, value: bool) -> Writer:
        self._buf.append(1 if value else 0)
        return self

    def uvarint(self, value: int) -> Writer:
        return self.raw(encode_uvarint(value))

    def zigzag_i32(self, value: int) -> Writer:
        return self.uvarint(((value << 1) ^ (value >> 31)) & 0xFFFFFFFF)

    def zigzag_i64(self, value: int) -> Writer:
        return self.uvarint(((value << 1) ^ (value >> 63)) & 0xFFFFFFFFFFFFFFFF)

    def string(self, value: str) -> Writer:
        encoded = value.encode("utf-8")
        if len(encoded) > 0x7FFF:
            raise ValueError(f"non-compact string too long: {len(encoded)} bytes")
        return self.i16(len(encoded)).raw(encoded)

    def nullable_string(self, value: Optional[str]) -> Writer:
        return self.i16(-1) if value is None else self.string(value)

    def nullable_bytes(self, data: Optional[bytes]) -> Writer:
        return self.i32(-1) if data is None else self.i32(len(data)).raw(data)

    def compact_bytes(self, data: bytes) -> Writer:
        return self.uvarint(len(data) + 1).raw(data)

    def compact_nullable_bytes(self, data: Optional[bytes]) -> Writer:
        return self.uvarint(0) if data is None else self.compact_bytes(data)

    def compact_string(self, value: str) -> Writer:
        return self.compact_bytes(value.encode("utf-8"))

    def compact_nullable_string(self, value: Optional[str]) -> Writer:
        return self.uvarint(0) if value is None else self.compact_string(value)

    def nullable_zigzag_bytes(self, data: Optional[bytes]) -> Writer:
        return self.zigzag_i32(-1) if data is None else self.zigzag_i32(len(data)).raw(data)

    def compact_array_len(self, count: int) -> Writer:
        if count < 0:
            raise ValueError(f"array length must be >= 0, got {count}")
        return self.uvarint(count + 1)

    def tags(self) -> Writer:
        return self.uvarint(0)

    def to_bytes(self) -> bytes:
        return bytes(self._buf)


class Reader:
    __slots__ = ("_data", "_pos", "_context")

    def __init__(self, data: bytes, context: str = "payload") -> None:
        self._data = data
        self._pos = 0
        self._context = context

    @property
    def pos(self) -> int:
        return self._pos

    @property
    def remaining(self) -> int:
        return len(self._data) - self._pos

    def _fail(self, message: str) -> ProtocolError:
        return ProtocolError(f"{self._context}: {message} at offset {self._pos}")

    def _take(self, size: int) -> bytes:
        if size < 0:
            raise self._fail(f"negative length {size}")
        if size > self.remaining:
            raise self._fail(f"truncated: need {size} bytes, {self.remaining} remaining")
        start = self._pos
        self._pos = start + size
        return self._data[start:self._pos]

    def _unpack(self, fmt: str, size: int) -> int:
        return struct.unpack(fmt, self._take(size))[0]

    def read_raw(self, size: int) -> bytes:
        return self._take(size)

    def read_i8(self) -> int:
        return self._unpack(">b", 1)

    def read_u8(self) -> int:
        return self._take(1)[0]

    def read_u16(self) -> int:
        return self._unpack(">H", 2)

    def read_i16(self) -> int:
        return self._unpack(">h", 2)

    def read_i32(self) -> int:
        return self._unpack(">i", 4)

    def read_i64(self) -> int:
        return self._unpack(">q", 8)

    def read_u32(self) -> int:
        return self._unpack(">I", 4)

    def read_f64(self) -> float:
        return struct.unpack(">d", self._take(8))[0]

    def read_bool(self) -> bool:
        value = self.read_u8()
        if value in (0, 1):
            return value == 1
        raise self._fail(f"invalid boolean byte 0x{value:02x}")

    def _read_uvarint(self, max_bytes: int, last_max: int, label: str) -> int:
        result = 0
        for index in range(max_bytes):
            byte = self.read_u8()
            if index == max_bytes - 1 and byte > last_max:
                raise self._fail(f"{label} overflow")
            result |= (byte & 0x7F) << (index * 7)
            if byte < 0x80:
                return result
        raise self._fail(f"invalid {label}")

    def read_uvarint32(self) -> int:
        return self._read_uvarint(5, 0x0F, "uvarint32")

    def read_uvarint64(self) -> int:
        return self._read_uvarint(10, 0x01, "uvarint64")

    def read_zigzag_i32(self) -> int:
        return decode_zigzag(self.read_uvarint32())

    def read_zigzag_i64(self) -> int:
        return decode_zigzag(self.read_uvarint64())

    def _decode_utf8(self, raw: bytes) -> str:
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise self._fail(f"invalid UTF-8: {exc}") from exc

    def read_string(self) -> str:
        length = self.read_i16()
        if length < 0:
            raise self._fail(f"negative non-nullable string length {length}")
        return self._decode_utf8(self._take(length))

    def read_nullable_bytes(self) -> Optional[bytes]:
        length = self.read_i32()
        if length == -1:
            return None
        if length < -1:
            raise self._fail(f"invalid nullable bytes length {length}")
        return self._take(length)

    def read_i32_array(self) -> List[int]:
        return [self.read_i32() for _ in range(self.read_array_len())]

    def read_compact_nullable_bytes(self) -> Optional[bytes]:
        raw_length = self.read_uvarint32()
        return None if raw_length == 0 else self._take(raw_length - 1)

    def read_compact_bytes(self) -> bytes:
        data = self.read_compact_nullable_bytes()
        if data is None:
            raise self._fail("null compact bytes where non-null bytes required")
        return data

    def read_compact_nullable_string(self) -> Optional[str]:
        data = self.read_compact_nullable_bytes()
        return None if data is None else self._decode_utf8(data)

    def read_compact_string(self) -> str:
        data = self.read_compact_nullable_bytes()
        if data is None:
            raise self._fail("null compact string where non-null string required")
        return self._decode_utf8(data)

    def read_nullable_zigzag_bytes(self) -> Optional[bytes]:
        length = self.read_zigzag_i32()
        if length == -1:
            return None
        if length < -1:
            raise self._fail(f"invalid nullable ZigZag bytes length {length}")
        return self._take(length)

    def read_compact_nullable_array_len(self) -> Optional[int]:
        raw = self.read_uvarint32()
        return None if raw == 0 else raw - 1

    def read_compact_array_len(self) -> int:
        count = self.read_compact_nullable_array_len()
        if count is None:
            raise self._fail("null compact array where non-null array required")
        return count

    def read_array_len(self) -> int:
        count = self.read_i32()
        if count < 0:
            raise self._fail(f"negative non-compact array length {count}")
        return count

    def read_compact_i32_array(self) -> List[int]:
        return [self.read_i32() for _ in range(self.read_compact_array_len())]

    def read_compact_nullable_i32_array(self) -> Optional[List[int]]:
        count = self.read_compact_nullable_array_len()
        if count is None:
            return None
        return [self.read_i32() for _ in range(count)]

    def read_tagged_array(self, parse_item: Callable[[], Any]) -> List[Any]:
        items: List[Any] = []
        for _ in range(self.read_compact_array_len()):
            items.append(parse_item())
            self.skip_tagged_fields()
        return items

    def read_nullable_tagged_array(
        self, parse_item: Callable[[], Any]
    ) -> Optional[List[Any]]:
        count = self.read_compact_nullable_array_len()
        if count is None:
            return None
        items: List[Any] = []
        for _ in range(count):
            items.append(parse_item())
            self.skip_tagged_fields()
        return items

    def skip_tagged_fields(self) -> Dict[int, bytes]:
        fields: Dict[int, bytes] = {}
        for _ in range(self.read_uvarint32()):
            tag = self.read_uvarint32()
            size = self.read_uvarint32()
            if tag in fields:
                raise self._fail(f"duplicate tagged field {tag}")
            fields[tag] = self._take(size)
        return fields

    def ensure_end(self) -> None:
        if self.remaining != 0:
            raise self._fail(f"{self.remaining} trailing byte(s) after message body")

    def finish_tagged(self) -> None:
        self.skip_tagged_fields()
        self.ensure_end()


def _build_crc32c_table() -> Tuple[int, ...]:
    table: List[int] = []
    for byte in range(256):
        crc = byte
        for _ in range(8):
            crc = ((crc >> 1) ^ 0x82F63B78) if (crc & 1) else (crc >> 1)
        table.append(crc)
    return tuple(table)


_CRC32C_TABLE = _build_crc32c_table()


@functools.lru_cache(maxsize=32)
def crc32c(data: bytes) -> int:
    crc = 0xFFFFFFFF
    for byte in data:
        crc = _CRC32C_TABLE[(crc ^ byte) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def encode_record(
    key: Optional[bytes],
    value: Optional[bytes],
    offset_delta: int,
    timestamp_delta: int = 0,
    attributes: int = 0,
    headers: Sequence[Tuple[bytes, Optional[bytes]]] = (),
) -> bytes:
    body = (
        Writer()
        .i8(attributes)
        .zigzag_i64(timestamp_delta)
        .zigzag_i32(offset_delta)
        .nullable_zigzag_bytes(key)
        .nullable_zigzag_bytes(value)
        .zigzag_i32(len(headers))
    )
    for header_key, header_value in headers:
        body.zigzag_i32(len(header_key)).raw(header_key).nullable_zigzag_bytes(header_value)
    body_bytes = body.to_bytes()
    return Writer().zigzag_i32(len(body_bytes)).raw(body_bytes).to_bytes()


def build_record_batch(
    records: Sequence[Tuple[Optional[bytes], Optional[bytes]]],
    *,
    base_offset: int = 0,
    producer_id: int = -1,
    producer_epoch: int = -1,
    base_sequence: int = -1,
    base_timestamp: Optional[int] = None,
    attributes: int = 0,
) -> bytes:
    if base_timestamp is None:
        base_timestamp = int(time.time() * 1000)
    encoded_records = b"".join(
        encode_record(key, value, offset_delta=index)
        for index, (key, value) in enumerate(records)
    )
    tail_bytes = (
        Writer()
        .i16(attributes)
        .i32(len(records) - 1 if records else 0)
        .i64(base_timestamp)
        .i64(base_timestamp)
        .i64(producer_id)
        .i16(producer_epoch)
        .i32(base_sequence)
        .i32(len(records))
        .raw(encoded_records)
        .to_bytes()
    )
    return (
        Writer()
        .i64(base_offset)
        .i32(9 + len(tail_bytes))
        .i32(-1)
        .i8(2)
        .u32(crc32c(tail_bytes))
        .raw(tail_bytes)
        .to_bytes()
    )


def decode_record_batches(
    raw_bytes: bytes,
) -> List[Tuple[int, Optional[bytes], Optional[bytes]]]:
    data = bytes(raw_bytes)
    records: List[Tuple[int, Optional[bytes], Optional[bytes]]] = []
    pos = 0
    total = len(data)
    while pos < total:
        remaining = total - pos
        if remaining < 12:
            raise ProtocolError(
                f"record batch at offset {pos}: truncated header ({remaining} bytes)"
            )
        batch_length = struct.unpack_from(">i", data, pos + 8)[0]
        if batch_length < 49:
            raise ProtocolError(
                f"record batch at offset {pos}: invalid batch_length {batch_length}"
            )
        batch_end = pos + 12 + batch_length
        if batch_end > total:
            raise ProtocolError(
                f"record batch at offset {pos}: batch_length {batch_length} exceeds "
                f"the {remaining - 12} available bytes"
            )
        batch = data[pos:batch_end]
        reader = Reader(batch, context=f"record batch at offset {pos}")
        base_offset = reader.read_i64()
        reader.read_i32()
        reader.read_i32()
        magic = reader.read_i8()
        if magic != 2:
            raise ProtocolError(
                f"record batch at offset {pos}: unsupported magic {magic} (expected 2)"
            )
        expected_crc = reader.read_u32()
        actual_crc = crc32c(batch[reader.pos:])
        if actual_crc != expected_crc:
            raise ProtocolError(
                f"record batch at offset {pos}: CRC-32C mismatch "
                f"(expected 0x{expected_crc:08x}, computed 0x{actual_crc:08x})"
            )
        codec = reader.read_i16() & 0x07
        if codec != 0:
            raise ProtocolError(
                f"record batch at offset {pos}: unsupported compression codec {codec}"
            )
        reader.read_i32()
        reader.read_i64()
        reader.read_i64()
        reader.read_i64()
        reader.read_i16()
        reader.read_i32()
        records_count = reader.read_i32()
        if records_count < 0:
            raise ProtocolError(
                f"record batch at offset {pos}: negative records_count {records_count}"
            )
        for record_index in range(records_count):
            record_length = reader.read_zigzag_i32()
            if record_length < 0:
                raise ProtocolError(
                    f"record batch at offset {pos}: record {record_index} has "
                    f"negative length {record_length}"
                )
            record_reader = Reader(
                reader.read_raw(record_length),
                context=f"record batch at offset {pos}, record {record_index}",
            )
            record_reader.read_i8()
            record_reader.read_zigzag_i64()
            offset_delta = record_reader.read_zigzag_i32()
            key = record_reader.read_nullable_zigzag_bytes()
            value = record_reader.read_nullable_zigzag_bytes()
            header_count = record_reader.read_zigzag_i32()
            if header_count < 0:
                raise ProtocolError(
                    f"record batch at offset {pos}, record {record_index}: "
                    f"negative header count {header_count}"
                )
            for _ in range(header_count):
                header_key_length = record_reader.read_zigzag_i32()
                if header_key_length < 0:
                    raise ProtocolError(
                        f"record batch at offset {pos}, record {record_index}: "
                        f"negative header key length {header_key_length}"
                    )
                record_reader.read_raw(header_key_length)
                record_reader.read_nullable_zigzag_bytes()
            record_reader.ensure_end()
            records.append((base_offset + offset_delta, key, value))
        reader.ensure_end()
        pos = batch_end
    return records


def is_flexible_version(api_key: int, api_version: int) -> bool:
    first = FIRST_FLEXIBLE_VERSION.get(api_key)
    return first is not None and api_version >= first


def encode_consumer_subscription(
    topics: Sequence[str], user_data: Optional[bytes] = None
) -> bytes:
    writer = Writer().i16(0).i32(len(topics))
    for topic in topics:
        writer.string(topic)
    return writer.nullable_bytes(user_data).to_bytes()


def parse_consumer_subscription(
    data: bytes,
) -> Tuple[int, List[str], Optional[bytes]]:
    reader = Reader(data, "ConsumerProtocolSubscription")
    version = reader.read_i16()
    if version != 0:
        raise ProtocolError(
            f"ConsumerProtocolSubscription: unsupported version {version}"
        )
    topics = [reader.read_string() for _ in range(reader.read_array_len())]
    user_data = reader.read_nullable_bytes()
    reader.ensure_end()
    return version, topics, user_data


def encode_consumer_assignment(
    assignments: Sequence[Tuple[str, Sequence[int]]],
    user_data: Optional[bytes] = None,
) -> bytes:
    writer = Writer().i16(0).i32(len(assignments))
    for topic, partitions in assignments:
        writer.string(topic).i32(len(partitions))
        for partition in partitions:
            writer.i32(partition)
    return writer.nullable_bytes(user_data).to_bytes()


def parse_consumer_assignment(
    data: bytes,
) -> Tuple[int, List[Tuple[str, List[int]]], Optional[bytes]]:
    reader = Reader(data, "ConsumerProtocolAssignment")
    version = reader.read_i16()
    assignments: List[Tuple[str, List[int]]] = []
    for _ in range(reader.read_array_len()):
        topic = reader.read_string()
        assignments.append((topic, reader.read_i32_array()))
    user_data = reader.read_nullable_bytes()
    reader.ensure_end()
    return version, assignments, user_data


class KafkaClient:
    def __init__(
        self,
        host: str,
        port: int,
        timeout: float,
        client_id: str = DEFAULT_CLIENT_ID,
    ) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.client_id = client_id
        self.last_error: Optional[str] = None
        self._sock: Optional[socket.socket] = None
        self._correlation_id = 0
        self._broken = False

    @property
    def connected(self) -> bool:
        return self._sock is not None and not self._broken

    def connect(self) -> None:
        try:
            sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        except OSError as exc:
            self.last_error = f"connect to {self.host}:{self.port} failed: {exc}"
            raise KafkaTransportError(self.last_error) from exc
        try:
            sock.settimeout(self.timeout)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError as exc:
            sock.close()
            self.last_error = f"configuring socket to {self.host}:{self.port} failed: {exc}"
            raise KafkaTransportError(self.last_error) from exc
        self._sock = sock
        self._broken = False

    def close(self) -> None:
        sock, self._sock = self._sock, None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def _transport_failure(self, message: str) -> KafkaTransportError:
        self._broken = True
        self.last_error = message
        return KafkaTransportError(message)

    def _recv_exact(self, size: int) -> bytes:
        sock = self._sock
        if sock is None:
            raise self._transport_failure("Kafka connection is not open")
        buf = bytearray()
        while len(buf) < size:
            chunk = sock.recv(size - len(buf))
            if not chunk:
                raise self._transport_failure(
                    f"connection closed by peer after {len(buf)}/{size} bytes"
                )
            buf.extend(chunk)
        return bytes(buf)

    def _build_frame(
        self, api_key: int, api_version: int, body: bytes
    ) -> Tuple[int, bytes]:
        self._correlation_id += 1
        correlation_id = self._correlation_id
        header = (
            Writer()
            .i16(api_key)
            .i16(api_version)
            .i32(correlation_id)
            .nullable_string(self.client_id)
        )
        if is_flexible_version(api_key, api_version):
            header.tags()
        payload = header.to_bytes() + body
        return correlation_id, struct.pack(">I", len(payload)) + payload

    def _sendall(self, frame: bytes) -> None:
        if self._broken:
            raise KafkaTransportError(self.last_error or "Kafka connection is broken")
        sock = self._sock
        if sock is None:
            raise KafkaTransportError("Kafka connection is not open")
        try:
            sock.sendall(frame)
        except socket.timeout as exc:
            raise self._transport_failure(
                f"timed out after {self.timeout}s while sending request"
            ) from exc
        except OSError as exc:
            raise self._transport_failure(
                f"socket error while sending request: {exc}"
            ) from exc

    def send(self, api_key: int, api_version: int, body: bytes) -> None:
        _, frame = self._build_frame(api_key, api_version, body)
        self._sendall(frame)

    def request(self, api_key: int, api_version: int, body: bytes) -> Reader:
        correlation_id, frame = self._build_frame(api_key, api_version, body)
        self._sendall(frame)
        context = (
            f"response(api_key={api_key}, api_version={api_version}, "
            f"correlation_id={correlation_id})"
        )
        try:
            (length,) = struct.unpack(">I", self._recv_exact(4))
            if length > MAX_FRAME_BYTES:
                raise self._transport_failure(
                    f"{context}: frame length {length} exceeds limit {MAX_FRAME_BYTES}"
                )
            response = self._recv_exact(length)
        except KafkaTransportError:
            raise
        except socket.timeout as exc:
            raise self._transport_failure(
                f"timed out after {self.timeout}s while waiting for {context}"
            ) from exc
        except OSError as exc:
            raise self._transport_failure(
                f"socket error while waiting for {context}: {exc}"
            ) from exc

        reader = Reader(response, context=context)
        try:
            actual_correlation_id = reader.read_i32()
            if actual_correlation_id != correlation_id:
                raise ProtocolError(
                    f"{context}: correlation id mismatch: expected {correlation_id}, "
                    f"got {actual_correlation_id}"
                )
            if api_key != API_API_VERSIONS and is_flexible_version(api_key, api_version):
                reader.skip_tagged_fields()
        except ProtocolError as exc:
            self._broken = True
            self.last_error = str(exc)
            raise
        return reader


def encode_api_versions_request(version: int = 4) -> bytes:
    if version < 3:
        return b""
    return Writer().compact_string("tailbird-e2e").compact_string("1.0").tags().to_bytes()


def parse_api_versions_response(
    reader: Reader, version: int = 4
) -> Tuple[int, List[Tuple[int, int, int]], int]:
    error_code = reader.read_i16()
    if version >= 3:
        api_keys = reader.read_tagged_array(
            lambda: (reader.read_i16(), reader.read_i16(), reader.read_i16())
        )
    else:
        api_keys = [
            (reader.read_i16(), reader.read_i16(), reader.read_i16())
            for _ in range(reader.read_array_len())
        ]
    throttle_ms = reader.read_i32() if version >= 1 else 0
    if version >= 3:
        reader.finish_tagged()
    else:
        reader.ensure_end()
    return error_code, api_keys, throttle_ms


def encode_create_topics_request(
    topics: Sequence[Tuple[str, int, int]],
    timeout_ms: int = 5000,
    validate_only: bool = False,
    settings: Optional[Dict[str, str]] = None,
) -> bytes:
    writer = Writer().compact_array_len(len(topics))
    for name, num_partitions, rf in topics:
        (
            writer.compact_string(name)
            .i32(num_partitions)
            .i16(rf)
            .compact_array_len(0)
            .compact_array_len(len(settings or {}))
        )
        for key, value in (settings or {}).items():
            writer.compact_string(key).compact_string(value).tags()
        writer.tags()
    return writer.i32(timeout_ms).boolean(validate_only).tags().to_bytes()


def parse_create_topics_response(reader: Reader) -> Tuple[int, List[Dict[str, Any]]]:
    throttle_ms = reader.read_i32()
    results = reader.read_tagged_array(
        lambda: {
            "name": reader.read_compact_string(),
            "error_code": reader.read_i16(),
            "error_message": reader.read_compact_nullable_string(),
            "num_partitions": reader.read_i32(),
            "replication_factor": reader.read_i16(),
            "configs": reader.read_nullable_tagged_array(
                lambda: {
                    "name": reader.read_compact_string(),
                    "value": reader.read_compact_nullable_string(),
                    "read_only": reader.read_bool(),
                    "config_source": reader.read_i8(),
                    "is_sensitive": reader.read_bool(),
                }
            ),
        }
    )
    reader.finish_tagged()
    return throttle_ms, results


def encode_metadata_request(
    topic_names: Sequence[str],
    allow_auto_topic_creation: bool = False,
    include_cluster_authorized_operations: bool = False,
    include_topic_authorized_operations: bool = False,
) -> bytes:
    writer = Writer().compact_array_len(len(topic_names))
    for name in topic_names:
        writer.compact_string(name).tags()
    return (
        writer.boolean(allow_auto_topic_creation)
        .boolean(include_cluster_authorized_operations)
        .boolean(include_topic_authorized_operations)
        .tags()
        .to_bytes()
    )


def parse_metadata_response(reader: Reader, version: int = 9) -> Dict[str, Any]:
    def parse_topic() -> Dict[str, Any]:
        topic: Dict[str, Any] = {
            "error_code": reader.read_i16(),
            "name": (
                reader.read_compact_nullable_string()
                if version >= 12
                else reader.read_compact_string()
            ),
        }
        if version >= 10:
            topic["topic_id"] = reader.read_raw(16)
        topic["is_internal"] = reader.read_bool()
        topic["partitions"] = reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "partition_index": reader.read_i32(),
                "leader_id": reader.read_i32(),
                "leader_epoch": reader.read_i32(),
                "replica_nodes": reader.read_compact_i32_array(),
                "isr_nodes": reader.read_compact_i32_array(),
                "offline_replicas": reader.read_compact_i32_array(),
            }
        )
        topic["topic_authorized_operations"] = (
            reader.read_i32() if version >= 8 else -2147483648
        )
        return topic

    response = {
        "throttle_time_ms": reader.read_i32(),
        "brokers": reader.read_tagged_array(
            lambda: {
                "node_id": reader.read_i32(),
                "host": reader.read_compact_string(),
                "port": reader.read_i32(),
                "rack": reader.read_compact_nullable_string(),
            }
        ),
        "cluster_id": reader.read_compact_nullable_string(),
        "controller_id": reader.read_i32(),
        "topics": reader.read_tagged_array(parse_topic),
        "cluster_authorized_operations": (
            reader.read_i32() if 8 <= version <= 10 else -2147483648
        ),
    }
    reader.finish_tagged()
    return response


def encode_describe_configs_v4_request(
    resource_type: int, resource_name: str
) -> bytes:
    return (
        Writer()
        .compact_array_len(1)
        .i8(resource_type)
        .compact_string(resource_name)
        .uvarint(0)
        .tags()
        .boolean(False)
        .boolean(False)
        .tags()
        .to_bytes()
    )


def parse_describe_configs_v4_response(
    reader: Reader,
) -> Tuple[int, List[Dict[str, Any]]]:
    throttle_ms = reader.read_i32()
    results = reader.read_tagged_array(
        lambda: {
            "error_code": reader.read_i16(),
            "error_message": reader.read_compact_nullable_string(),
            "resource_type": reader.read_i8(),
            "resource_name": reader.read_compact_string(),
            "configs": reader.read_tagged_array(
                lambda: {
                    "name": reader.read_compact_string(),
                    "value": reader.read_compact_nullable_string(),
                    "read_only": reader.read_bool(),
                    "config_source": reader.read_i8(),
                    "is_sensitive": reader.read_bool(),
                    "synonyms": reader.read_tagged_array(
                        lambda: {
                            "name": reader.read_compact_string(),
                            "value": reader.read_compact_nullable_string(),
                            "source": reader.read_i8(),
                        }
                    ),
                    "config_type": reader.read_i8(),
                    "documentation": reader.read_compact_nullable_string(),
                }
            ),
        }
    )
    reader.finish_tagged()
    return throttle_ms, results


def encode_list_groups_v4_request(states_filter: Sequence[str]) -> bytes:
    writer = Writer().compact_array_len(len(states_filter))
    for state in states_filter:
        writer.compact_string(state)
    return writer.tags().to_bytes()


def parse_list_groups_v4_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "groups": reader.read_tagged_array(
            lambda: {
                "group_id": reader.read_compact_string(),
                "protocol_type": reader.read_compact_string(),
                "group_state": reader.read_compact_string(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_leave_group_v1_request(group_id: str, member_id: str) -> bytes:
    return Writer().string(group_id).string(member_id).to_bytes()


def parse_leave_group_v1_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
    }
    reader.ensure_end()
    return response


def encode_produce_request(
    topic: str,
    partition: int,
    records: bytes,
    acks: int = -1,
    timeout_ms: int = 5000,
) -> bytes:
    return (
        Writer()
        .compact_nullable_string(None)
        .i16(acks)
        .i32(timeout_ms)
        .compact_array_len(1)
        .compact_string(topic)
        .compact_array_len(1)
        .i32(partition)
        .compact_nullable_bytes(records)
        .tags()
        .tags()
        .tags()
        .to_bytes()
    )


def parse_produce_response(reader: Reader) -> Tuple[List[Dict[str, Any]], int]:
    partitions: List[Dict[str, Any]] = []
    for _ in range(reader.read_compact_array_len()):
        topic_name = reader.read_compact_string()
        partitions.extend(
            reader.read_tagged_array(
                lambda tn=topic_name: {
                    "topic": tn,
                    "partition": reader.read_i32(),
                    "error_code": reader.read_i16(),
                    "base_offset": reader.read_i64(),
                    "log_append_time_ms": reader.read_i64(),
                    "log_start_offset": reader.read_i64(),
                    "record_errors": reader.read_tagged_array(
                        lambda: {
                            "batch_index": reader.read_i32(),
                            "message": reader.read_compact_nullable_string(),
                        }
                    ),
                    "error_message": reader.read_compact_nullable_string(),
                }
            )
        )
        reader.skip_tagged_fields()
    throttle_ms = reader.read_i32()
    reader.finish_tagged()
    return partitions, throttle_ms


def encode_list_offsets_request(topic: str, partition: int, timestamp: int) -> bytes:
    return (
        Writer()
        .i32(-1).i8(0).i32(1).string(topic)
        .i32(1).i32(partition).i32(-1).i64(timestamp)
        .to_bytes()
    )


def parse_list_offsets_response(reader: Reader) -> Tuple[int, List[Dict[str, Any]]]:
    throttle_ms = reader.read_i32()
    results: List[Dict[str, Any]] = []
    for _ in range(reader.read_array_len()):
        topic_name = reader.read_string()
        for _ in range(reader.read_array_len()):
            results.append(
                {
                    "topic": topic_name,
                    "partition_index": reader.read_i32(),
                    "error_code": reader.read_i16(),
                    "timestamp": reader.read_i64(),
                    "offset": reader.read_i64(),
                    "leader_epoch": reader.read_i32(),
                }
            )
    reader.ensure_end()
    return throttle_ms, results


def encode_fetch_request(
    topic: Optional[str],
    partition: int,
    fetch_offset: int,
    *,
    version: int = 12,
    topic_id: Optional[bytes] = None,
    max_wait_ms: int = 500,
    min_bytes: int = 1,
    max_bytes: int = 1048576,
    partition_max_bytes: int = 1048576,
) -> bytes:
    writer = (
        Writer()
        .compact_nullable_string(None)
        .i32(-1).i32(max_wait_ms).i32(min_bytes).i32(max_bytes)
        .i8(0).i32(0).i32(-1)
        .compact_array_len(1)
    )
    if version >= 13:
        if topic_id is None or len(topic_id) != 16:
            raise ValueError("Fetch v13+ requires a 16-byte topic_id")
        writer.raw(topic_id)
    else:
        if topic is None:
            raise ValueError("Fetch v12 requires a topic name")
        writer.compact_string(topic)
    return (
        writer.compact_array_len(1).i32(partition).i32(-1).i64(fetch_offset)
        .i32(-1).i64(-1).i32(partition_max_bytes)
        .tags().tags()
        .compact_array_len(0).compact_string("")
        .tags()
        .to_bytes()
    )


def parse_fetch_response(reader: Reader, version: int = 12) -> Dict[str, Any]:
    def parse_partition() -> Dict[str, Any]:
        return {
            "partition_index": reader.read_i32(),
            "error_code": reader.read_i16(),
            "high_watermark": reader.read_i64(),
            "last_stable_offset": reader.read_i64(),
            "log_start_offset": reader.read_i64(),
            "aborted_transactions": reader.read_nullable_tagged_array(
                lambda: {
                    "producer_id": reader.read_i64(),
                    "first_offset": reader.read_i64(),
                }
            ),
            "preferred_read_replica": reader.read_i32(),
            "records": reader.read_compact_nullable_bytes(),
        }

    def parse_topic() -> Dict[str, Any]:
        topic: Dict[str, Any] = (
            {"topic_id": reader.read_raw(16)}
            if version >= 13
            else {"topic": reader.read_compact_string()}
        )
        topic["partitions"] = reader.read_tagged_array(parse_partition)
        return topic

    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "session_id": reader.read_i32(),
        "responses": reader.read_tagged_array(parse_topic),
    }
    reader.finish_tagged()
    return response


def encode_init_producer_id_request(
    transactional_id: Optional[str] = None,
    transaction_timeout_ms: int = 60000,
    producer_id: int = -1,
    producer_epoch: int = -1,
) -> bytes:
    return (
        Writer()
        .compact_nullable_string(transactional_id)
        .i32(transaction_timeout_ms)
        .i64(producer_id)
        .i16(producer_epoch)
        .tags()
        .to_bytes()
    )


def parse_init_producer_id_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "producer_id": reader.read_i64(),
        "producer_epoch": reader.read_i16(),
    }
    reader.finish_tagged()
    return response


def encode_add_partitions_to_txn_v3_request(
    transactional_id: str,
    producer_id: int,
    producer_epoch: int,
    topics: Sequence[Tuple[str, Sequence[int]]],
) -> bytes:
    writer = (
        Writer()
        .compact_string(transactional_id)
        .i64(producer_id)
        .i16(producer_epoch)
        .compact_array_len(len(topics))
    )
    for name, partitions in topics:
        writer.compact_string(name).compact_array_len(len(partitions))
        for partition in partitions:
            writer.i32(partition)
        writer.tags()
    return writer.tags().to_bytes()


def parse_add_partitions_to_txn_v3_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "results_by_topic": reader.read_tagged_array(
            lambda: {
                "name": reader.read_compact_string(),
                "results": reader.read_tagged_array(
                    lambda: {
                        "partition_index": reader.read_i32(),
                        "error_code": reader.read_i16(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_end_txn_v3_request(
    transactional_id: str,
    producer_id: int,
    producer_epoch: int,
    committed: bool,
) -> bytes:
    return (
        Writer()
        .compact_string(transactional_id)
        .i64(producer_id)
        .i16(producer_epoch)
        .boolean(committed)
        .tags()
        .to_bytes()
    )


def parse_end_txn_v3_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
    }
    reader.finish_tagged()
    return response


def encode_list_transactions_v0_request(
    state_filters: Sequence[str],
    producer_id_filters: Sequence[int] = (),
) -> bytes:
    writer = Writer().compact_array_len(len(state_filters))
    for state in state_filters:
        writer.compact_string(state)
    writer.compact_array_len(len(producer_id_filters))
    for producer_id in producer_id_filters:
        writer.i64(producer_id)
    return writer.tags().to_bytes()


def parse_list_transactions_v0_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "unknown_state_filters": [
            reader.read_compact_string()
            for _ in range(reader.read_compact_array_len())
        ],
        "transaction_states": reader.read_tagged_array(
            lambda: {
                "transactional_id": reader.read_compact_string(),
                "producer_id": reader.read_i64(),
                "transaction_state": reader.read_compact_string(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_describe_transactions_v0_request(
    transactional_ids: Sequence[str],
) -> bytes:
    writer = Writer().compact_array_len(len(transactional_ids))
    for transactional_id in transactional_ids:
        writer.compact_string(transactional_id)
    return writer.tags().to_bytes()


def parse_describe_transactions_v0_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "transaction_states": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "transactional_id": reader.read_compact_string(),
                "transaction_state": reader.read_compact_string(),
                "transaction_timeout_ms": reader.read_i32(),
                "transaction_start_time_ms": reader.read_i64(),
                "producer_id": reader.read_i64(),
                "producer_epoch": reader.read_i16(),
                "topics": reader.read_tagged_array(
                    lambda: {
                        "topic": reader.read_compact_string(),
                        "partitions": [
                            reader.read_i32()
                            for _ in range(reader.read_compact_array_len())
                        ],
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_find_coordinator_request(key: str, key_type: int = 0) -> bytes:
    return Writer().compact_string(key).i8(key_type).tags().to_bytes()


def parse_find_coordinator_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "node_id": reader.read_i32(),
        "host": reader.read_compact_string(),
        "port": reader.read_i32(),
    }
    reader.finish_tagged()
    return response


def encode_join_group_request(
    group_id: str,
    member_id: str = "",
    *,
    session_timeout_ms: int = 10000,
    rebalance_timeout_ms: int = 10000,
    protocol_type: str = "consumer",
    protocols: Sequence[Tuple[str, bytes]] = (("range", b""),),
) -> bytes:
    writer = (
        Writer()
        .compact_string(group_id)
        .i32(session_timeout_ms)
        .i32(rebalance_timeout_ms)
        .compact_string(member_id)
        .compact_nullable_string(None)
        .compact_string(protocol_type)
        .compact_array_len(len(protocols))
    )
    for name, metadata in protocols:
        writer.compact_string(name).compact_bytes(metadata).tags()
    return writer.tags().to_bytes()


def parse_join_group_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "generation_id": reader.read_i32(),
        "protocol_type": reader.read_compact_nullable_string(),
        "protocol_name": reader.read_compact_nullable_string(),
        "leader": reader.read_compact_string(),
        "member_id": reader.read_compact_string(),
        "members": reader.read_tagged_array(
            lambda: {
                "member_id": reader.read_compact_string(),
                "group_instance_id": reader.read_compact_nullable_string(),
                "metadata": reader.read_compact_bytes(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_sync_group_request(
    group_id: str,
    generation_id: int,
    member_id: str,
    *,
    group_instance_id: Optional[str] = None,
    protocol_type: Optional[str] = "consumer",
    protocol_name: Optional[str] = "range",
    assignments: Sequence[Tuple[str, bytes]] = (),
) -> bytes:
    writer = (
        Writer()
        .compact_string(group_id)
        .i32(generation_id)
        .compact_string(member_id)
        .compact_nullable_string(group_instance_id)
        .compact_nullable_string(protocol_type)
        .compact_nullable_string(protocol_name)
        .compact_array_len(len(assignments))
    )
    for assignment_member_id, assignment in assignments:
        writer.compact_string(assignment_member_id).compact_bytes(assignment).tags()
    return writer.tags().to_bytes()


def parse_sync_group_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "protocol_type": reader.read_compact_nullable_string(),
        "protocol_name": reader.read_compact_nullable_string(),
        "assignment": reader.read_compact_bytes(),
    }
    reader.finish_tagged()
    return response


def encode_offset_commit_request(
    group_id: str,
    generation_id: int,
    member_id: str,
    topic: str,
    partition: int,
    offset: int,
    *,
    metadata: Optional[str] = "e2e",
    group_instance_id: Optional[str] = None,
) -> bytes:
    return (
        Writer()
        .compact_string(group_id)
        .i32(generation_id)
        .compact_string(member_id)
        .compact_nullable_string(group_instance_id)
        .compact_array_len(1).compact_string(topic)
        .compact_array_len(1).i32(partition).i64(offset).i32(-1)
        .compact_nullable_string(metadata)
        .tags().tags().tags()
        .to_bytes()
    )


def parse_offset_commit_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "topics": reader.read_tagged_array(
            lambda: {
                "name": reader.read_compact_string(),
                "partitions": reader.read_tagged_array(
                    lambda: {
                        "partition_index": reader.read_i32(),
                        "error_code": reader.read_i16(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_offset_fetch_request(
    group_id: str,
    topics: Sequence[Tuple[str, Sequence[int]]],
    require_stable: bool = False,
) -> bytes:
    writer = Writer().compact_string(group_id).compact_array_len(len(topics))
    for name, partition_indexes in topics:
        writer.compact_string(name).compact_array_len(len(partition_indexes))
        for partition_index in partition_indexes:
            writer.i32(partition_index)
        writer.tags()
    return writer.boolean(require_stable).tags().to_bytes()


def parse_offset_fetch_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "topics": reader.read_tagged_array(
            lambda: {
                "name": reader.read_compact_string(),
                "partitions": reader.read_tagged_array(
                    lambda: {
                        "partition_index": reader.read_i32(),
                        "committed_offset": reader.read_i64(),
                        "committed_leader_epoch": reader.read_i32(),
                        "metadata": reader.read_compact_nullable_string(),
                        "error_code": reader.read_i16(),
                    }
                ),
            }
        ),
        "error_code": reader.read_i16(),
    }
    reader.finish_tagged()
    return response


def encode_delete_topics_request(
    topic_names: Sequence[str], timeout_ms: int = 5000
) -> bytes:
    writer = Writer().compact_array_len(len(topic_names))
    for name in topic_names:
        writer.compact_string(name)
    return writer.i32(timeout_ms).tags().to_bytes()


def parse_delete_topics_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "responses": reader.read_tagged_array(
            lambda: {
                "name": reader.read_compact_string(),
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_create_acls_v3_request(
    creations: Sequence[Tuple[int, str, int, str, str, int, int]],
) -> bytes:
    writer = Writer().compact_array_len(len(creations))
    for (
        resource_type,
        resource_name,
        pattern_type,
        principal,
        host,
        operation,
        permission_type,
    ) in creations:
        (
            writer.i8(resource_type)
            .compact_string(resource_name)
            .i8(pattern_type)
            .compact_string(principal)
            .compact_string(host)
            .i8(operation)
            .i8(permission_type)
            .tags()
        )
    return writer.tags().to_bytes()


def parse_create_acls_v3_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "results": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_describe_acls_v3_request(
    resource_type_filter: int,
    resource_name_filter: Optional[str],
    pattern_type_filter: int,
    principal_filter: Optional[str],
    host_filter: Optional[str],
    operation: int,
    permission_type: int,
) -> bytes:
    return (
        Writer()
        .i8(resource_type_filter)
        .compact_nullable_string(resource_name_filter)
        .i8(pattern_type_filter)
        .compact_nullable_string(principal_filter)
        .compact_nullable_string(host_filter)
        .i8(operation)
        .i8(permission_type)
        .tags()
        .to_bytes()
    )


def parse_describe_acls_v3_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "resources": reader.read_tagged_array(
            lambda: {
                "resource_type": reader.read_i8(),
                "resource_name": reader.read_compact_string(),
                "pattern_type": reader.read_i8(),
                "acls": reader.read_tagged_array(
                    lambda: {
                        "principal": reader.read_compact_string(),
                        "host": reader.read_compact_string(),
                        "operation": reader.read_i8(),
                        "permission_type": reader.read_i8(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_delete_acls_v3_request(
    resource_type_filter: int,
    resource_name_filter: Optional[str],
    pattern_type_filter: int,
    principal_filter: Optional[str],
    host_filter: Optional[str],
    operation: int,
    permission_type: int,
) -> bytes:
    return (
        Writer()
        .compact_array_len(1)
        .i8(resource_type_filter)
        .compact_nullable_string(resource_name_filter)
        .i8(pattern_type_filter)
        .compact_nullable_string(principal_filter)
        .compact_nullable_string(host_filter)
        .i8(operation)
        .i8(permission_type)
        .tags()
        .tags()
        .to_bytes()
    )


def parse_delete_acls_v3_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "filter_results": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
                "matching_acls": reader.read_tagged_array(
                    lambda: {
                        "error_code": reader.read_i16(),
                        "error_message": reader.read_compact_nullable_string(),
                        "resource_type": reader.read_i8(),
                        "resource_name": reader.read_compact_string(),
                        "pattern_type": reader.read_i8(),
                        "principal": reader.read_compact_string(),
                        "host": reader.read_compact_string(),
                        "operation": reader.read_i8(),
                        "permission_type": reader.read_i8(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_describe_log_dirs_v4_request(
    topics: Optional[Sequence[Tuple[str, Sequence[int]]]],
) -> bytes:
    writer = Writer()
    if topics is None:
        writer.uvarint(0)
    else:
        writer.compact_array_len(len(topics))
        for name, partitions in topics:
            writer.compact_string(name).compact_array_len(len(partitions))
            for partition in partitions:
                writer.i32(partition)
            writer.tags()
    return writer.tags().to_bytes()


def parse_describe_log_dirs_v4_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "results": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "log_dir": reader.read_compact_string(),
                "topics": reader.read_tagged_array(
                    lambda: {
                        "name": reader.read_compact_string(),
                        "partitions": reader.read_tagged_array(
                            lambda: {
                                "partition_index": reader.read_i32(),
                                "partition_size": reader.read_i64(),
                                "offset_lag": reader.read_i64(),
                                "is_future_key": reader.read_bool(),
                            }
                        ),
                    }
                ),
                "total_bytes": reader.read_i64(),
                "usable_bytes": reader.read_i64(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def parse_quota_entity(reader: Reader) -> Dict[str, Any]:
    return {
        "entity_type": reader.read_compact_string(),
        "entity_name": reader.read_compact_nullable_string(),
    }


def encode_describe_client_quotas_v1_request(
    components: Sequence[Tuple[str, int, Optional[str]]],
    strict: bool = True,
) -> bytes:
    writer = Writer().compact_array_len(len(components))
    for entity_type, match_type, match_value in components:
        (
            writer.compact_string(entity_type)
            .i8(match_type)
            .compact_nullable_string(match_value)
            .tags()
        )
    return writer.boolean(strict).tags().to_bytes()


def parse_describe_client_quotas_v1_response(
    reader: Reader,
) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "entries": reader.read_nullable_tagged_array(
            lambda: {
                "entity": reader.read_tagged_array(
                    lambda: parse_quota_entity(reader)
                ),
                "values": reader.read_tagged_array(
                    lambda: {
                        "key": reader.read_compact_string(),
                        "value": reader.read_f64(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_alter_client_quotas_v1_request(
    client_id: str,
    key: str,
    value: float,
    remove: bool = False,
    validate_only: bool = False,
) -> bytes:
    return (
        Writer()
        .compact_array_len(1)
        .compact_array_len(1)
        .compact_string("client-id")
        .compact_nullable_string(client_id)
        .tags()
        .compact_array_len(1)
        .compact_string(key)
        .f64(value)
        .boolean(remove)
        .tags()
        .tags()
        .boolean(validate_only)
        .tags()
        .to_bytes()
    )


def parse_alter_client_quotas_v1_response(
    reader: Reader,
) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "entries": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
                "entity": reader.read_tagged_array(
                    lambda: parse_quota_entity(reader)
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_describe_producers_v0_request(
    topics: Sequence[Tuple[str, Sequence[int]]],
) -> bytes:
    writer = Writer().compact_array_len(len(topics))
    for name, partition_indexes in topics:
        writer.compact_string(name).compact_array_len(len(partition_indexes))
        for partition_index in partition_indexes:
            writer.i32(partition_index)
        writer.tags()
    return writer.tags().to_bytes()


def parse_describe_producers_v0_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "topics": reader.read_tagged_array(
            lambda: {
                "name": reader.read_compact_string(),
                "partitions": reader.read_tagged_array(
                    lambda: {
                        "partition_index": reader.read_i32(),
                        "error_code": reader.read_i16(),
                        "error_message": reader.read_compact_nullable_string(),
                        "active_producers": reader.read_tagged_array(
                            lambda: {
                                "producer_id": reader.read_i64(),
                                "producer_epoch": reader.read_i32(),
                                "last_sequence": reader.read_i32(),
                                "last_timestamp": reader.read_i64(),
                                "coordinator_epoch": reader.read_i32(),
                                "current_txn_start_offset": reader.read_i64(),
                            }
                        ),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_describe_topic_partitions_v0_request(
    topics: Sequence[str],
    response_partition_limit: int = 2000,
    cursor: Optional[Dict[str, Any]] = None,
) -> bytes:
    writer = Writer().compact_array_len(len(topics))
    for name in topics:
        writer.compact_string(name).tags()
    writer.i32(response_partition_limit)
    if cursor is None:
        writer.i8(-1)
    else:
        (
            writer.i8(1)
            .compact_string(cursor["topic_name"])
            .i32(cursor["partition_index"])
            .tags()
        )
    return writer.tags().to_bytes()


def parse_describe_topic_partitions_v0_response(
    reader: Reader,
) -> Dict[str, Any]:
    def parse_partition() -> Dict[str, Any]:
        return {
            "error_code": reader.read_i16(),
            "partition_index": reader.read_i32(),
            "leader_id": reader.read_i32(),
            "leader_epoch": reader.read_i32(),
            "replica_nodes": reader.read_compact_i32_array(),
            "isr_nodes": reader.read_compact_i32_array(),
            "eligible_leader_replicas": reader.read_compact_nullable_i32_array(),
            "last_known_elr": reader.read_compact_nullable_i32_array(),
            "offline_replicas": reader.read_compact_i32_array(),
        }

    response: Dict[str, Any] = {
        "throttle_time_ms": reader.read_i32(),
        "topics": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "name": reader.read_compact_nullable_string(),
                "topic_id": reader.read_raw(16),
                "is_internal": reader.read_bool(),
                "partitions": reader.read_tagged_array(parse_partition),
                "topic_authorized_operations": reader.read_i32(),
            }
        ),
    }
    if reader.read_i8() < 0:
        response["next_cursor"] = None
    else:
        cursor = {
            "topic_name": reader.read_compact_string(),
            "partition_index": reader.read_i32(),
        }
        reader.skip_tagged_fields()
        response["next_cursor"] = cursor
    reader.finish_tagged()
    return response


def encode_offset_for_leader_epoch_v4_request(
    topics: Sequence[Tuple[str, Sequence[Tuple[int, int, int]]]],
    replica_id: int = -2,
) -> bytes:
    writer = Writer().i32(replica_id).compact_array_len(len(topics))
    for topic, partitions in topics:
        writer.compact_string(topic).compact_array_len(len(partitions))
        for partition, current_leader_epoch, leader_epoch in partitions:
            (
                writer.i32(partition)
                .i32(current_leader_epoch)
                .i32(leader_epoch)
                .tags()
            )
        writer.tags()
    return writer.tags().to_bytes()


def parse_offset_for_leader_epoch_v4_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "topics": reader.read_tagged_array(
            lambda: {
                "topic": reader.read_compact_string(),
                "partitions": reader.read_tagged_array(
                    lambda: {
                        "error_code": reader.read_i16(),
                        "partition": reader.read_i32(),
                        "leader_epoch": reader.read_i32(),
                        "end_offset": reader.read_i64(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_elect_leaders_v2_request(
    topics: Optional[Sequence[Tuple[str, Sequence[int]]]],
    election_type: int = 0,
    timeout_ms: int = 5000,
) -> bytes:
    writer = Writer().i8(election_type)
    if topics is None:
        writer.uvarint(0)
    else:
        writer.compact_array_len(len(topics))
        for topic, partitions in topics:
            writer.compact_string(topic).compact_array_len(len(partitions))
            for partition in partitions:
                writer.i32(partition)
            writer.tags()
    return writer.i32(timeout_ms).tags().to_bytes()


def parse_elect_leaders_v2_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "replica_election_results": reader.read_tagged_array(
            lambda: {
                "topic": reader.read_compact_string(),
                "partition_result": reader.read_tagged_array(
                    lambda: {
                        "partition_id": reader.read_i32(),
                        "error_code": reader.read_i16(),
                        "error_message": reader.read_compact_nullable_string(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_alter_partition_reassignments_v0_request(
    topics: Sequence[Tuple[str, Sequence[Tuple[int, Optional[Sequence[int]]]]]],
    timeout_ms: int = 5000,
) -> bytes:
    writer = Writer().i32(timeout_ms).compact_array_len(len(topics))
    for name, partitions in topics:
        writer.compact_string(name).compact_array_len(len(partitions))
        for partition_index, replicas in partitions:
            writer.i32(partition_index)
            if replicas is None:
                writer.uvarint(0)
            else:
                writer.compact_array_len(len(replicas))
                for replica in replicas:
                    writer.i32(replica)
            writer.tags()
        writer.tags()
    return writer.tags().to_bytes()


def parse_alter_partition_reassignments_v0_response(
    reader: Reader,
) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "responses": reader.read_tagged_array(
            lambda: {
                "name": reader.read_compact_string(),
                "partitions": reader.read_tagged_array(
                    lambda: {
                        "partition_index": reader.read_i32(),
                        "error_code": reader.read_i16(),
                        "error_message": reader.read_compact_nullable_string(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_list_partition_reassignments_v0_request(
    topics: Optional[Sequence[Tuple[str, Sequence[int]]]],
    timeout_ms: int = 5000,
) -> bytes:
    writer = Writer().i32(timeout_ms)
    if topics is None:
        writer.uvarint(0)
    else:
        writer.compact_array_len(len(topics))
        for name, partition_indexes in topics:
            writer.compact_string(name).compact_array_len(len(partition_indexes))
            for partition_index in partition_indexes:
                writer.i32(partition_index)
            writer.tags()
    return writer.tags().to_bytes()


def parse_list_partition_reassignments_v0_response(
    reader: Reader,
) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "topics": reader.read_tagged_array(
            lambda: {
                "name": reader.read_compact_string(),
                "partitions": reader.read_tagged_array(
                    lambda: {
                        "partition_index": reader.read_i32(),
                        "replicas": reader.read_compact_i32_array(),
                        "adding_replicas": reader.read_compact_i32_array(),
                        "removing_replicas": reader.read_compact_i32_array(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_describe_user_scram_credentials_v0_request(
    users: Optional[Sequence[str]] = None,
) -> bytes:
    writer = Writer()
    if users is None:
        writer.uvarint(0)
    else:
        writer.compact_array_len(len(users))
        for name in users:
            writer.compact_string(name).tags()
    return writer.tags().to_bytes()


def parse_describe_user_scram_credentials_v0_response(
    reader: Reader,
) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "results": reader.read_tagged_array(
            lambda: {
                "user": reader.read_compact_string(),
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
                "credential_infos": reader.read_tagged_array(
                    lambda: {
                        "mechanism": reader.read_i8(),
                        "iterations": reader.read_i32(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_alter_user_scram_credentials_v0_request(
    deletions: Sequence[Tuple[str, int]] = (),
    upsertions: Sequence[Tuple[str, int, int, bytes, bytes]] = (),
) -> bytes:
    writer = Writer().compact_array_len(len(deletions))
    for name, mechanism in deletions:
        writer.compact_string(name).i8(mechanism).tags()
    writer.compact_array_len(len(upsertions))
    for name, mechanism, iterations, salt, salted_password in upsertions:
        (
            writer.compact_string(name)
            .i8(mechanism)
            .i32(iterations)
            .compact_bytes(salt)
            .compact_bytes(salted_password)
            .tags()
        )
    return writer.tags().to_bytes()


def parse_alter_user_scram_credentials_v0_response(
    reader: Reader,
) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "results": reader.read_tagged_array(
            lambda: {
                "user": reader.read_compact_string(),
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_describe_quorum_v2_request(
    topics: Sequence[Tuple[str, Sequence[int]]],
) -> bytes:
    writer = Writer().compact_array_len(len(topics))
    for topic_name, partitions in topics:
        writer.compact_string(topic_name).compact_array_len(len(partitions))
        for partition_index in partitions:
            writer.i32(partition_index).tags()
        writer.tags()
    return writer.tags().to_bytes()


def parse_describe_quorum_v2_response(reader: Reader) -> Dict[str, Any]:
    def parse_replica_state() -> Dict[str, Any]:
        return {
            "replica_id": reader.read_i32(),
            "replica_directory_id": reader.read_raw(16),
            "log_end_offset": reader.read_i64(),
            "last_fetch_timestamp": reader.read_i64(),
            "last_caught_up_timestamp": reader.read_i64(),
        }

    def parse_partition() -> Dict[str, Any]:
        return {
            "partition_index": reader.read_i32(),
            "error_code": reader.read_i16(),
            "error_message": reader.read_compact_nullable_string(),
            "leader_id": reader.read_i32(),
            "leader_epoch": reader.read_i32(),
            "high_watermark": reader.read_i64(),
            "current_voters": reader.read_tagged_array(parse_replica_state),
            "observers": reader.read_tagged_array(parse_replica_state),
        }

    response = {
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "topics": reader.read_tagged_array(
            lambda: {
                "topic_name": reader.read_compact_string(),
                "partitions": reader.read_tagged_array(parse_partition),
            }
        ),
        "nodes": reader.read_tagged_array(
            lambda: {
                "node_id": reader.read_i32(),
                "listeners": reader.read_tagged_array(
                    lambda: {
                        "name": reader.read_compact_string(),
                        "host": reader.read_compact_string(),
                        "port": reader.read_u16(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_consumer_group_describe_v1_request(
    group_ids: Sequence[str],
    include_authorized_operations: bool = False,
) -> bytes:
    writer = Writer().compact_array_len(len(group_ids))
    for group_id in group_ids:
        writer.compact_string(group_id)
    return (
        writer.boolean(include_authorized_operations).tags().to_bytes()
    )


def parse_consumer_group_describe_assignment(reader: Reader) -> Dict[str, Any]:
    assignment = {
        "topic_partitions": reader.read_tagged_array(
            lambda: {
                "topic_id": reader.read_raw(16),
                "topic_name": reader.read_compact_string(),
                "partitions": reader.read_compact_i32_array(),
            }
        )
    }
    reader.skip_tagged_fields()
    return assignment


def parse_consumer_group_describe_v1_response(
    reader: Reader, version: int = 1
) -> Dict[str, Any]:
    def parse_member() -> Dict[str, Any]:
        member: Dict[str, Any] = {
            "member_id": reader.read_compact_string(),
            "instance_id": reader.read_compact_nullable_string(),
            "rack_id": reader.read_compact_nullable_string(),
            "member_epoch": reader.read_i32(),
            "client_id": reader.read_compact_string(),
            "client_host": reader.read_compact_string(),
            "subscribed_topic_names": [
                reader.read_compact_string()
                for _ in range(reader.read_compact_array_len())
            ],
            "subscribed_topic_regex": reader.read_compact_nullable_string(),
            "assignment": parse_consumer_group_describe_assignment(reader),
            "target_assignment": parse_consumer_group_describe_assignment(reader),
        }
        member["member_type"] = reader.read_i8() if version >= 1 else -1
        return member

    response = {
        "throttle_time_ms": reader.read_i32(),
        "groups": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
                "group_id": reader.read_compact_string(),
                "group_state": reader.read_compact_string(),
                "group_epoch": reader.read_i32(),
                "assignment_epoch": reader.read_i32(),
                "assignor_name": reader.read_compact_string(),
                "members": reader.read_tagged_array(parse_member),
                "authorized_operations": reader.read_i32(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_get_telemetry_subscriptions_v0_request(
    client_instance_id: bytes,
) -> bytes:
    if len(client_instance_id) != 16:
        raise ValueError("client_instance_id must be 16 bytes")
    return Writer().raw(client_instance_id).tags().to_bytes()


def parse_get_telemetry_subscriptions_v0_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "client_instance_id": reader.read_raw(16),
        "subscription_id": reader.read_i32(),
        "accepted_compression_types": [
            reader.read_i8() for _ in range(reader.read_compact_array_len())
        ],
        "push_interval_ms": reader.read_i32(),
        "telemetry_max_bytes": reader.read_i32(),
        "delta_temporality": reader.read_bool(),
        "requested_metrics": [
            reader.read_compact_string()
            for _ in range(reader.read_compact_array_len())
        ],
    }
    reader.finish_tagged()
    return response


def encode_push_telemetry_v0_request(
    client_instance_id: bytes,
    subscription_id: int,
    terminating: bool = False,
    compression_type: int = 0,
    metrics: bytes = b"",
) -> bytes:
    if len(client_instance_id) != 16:
        raise ValueError("client_instance_id must be 16 bytes")
    return (
        Writer()
        .raw(client_instance_id)
        .i32(subscription_id)
        .boolean(terminating)
        .i8(compression_type)
        .compact_bytes(metrics)
        .tags()
        .to_bytes()
    )


def parse_push_telemetry_v0_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
    }
    reader.finish_tagged()
    return response


def encode_share_group_describe_v0_request(
    group_ids: Sequence[str],
    include_authorized_operations: bool = False,
) -> bytes:
    writer = Writer().compact_array_len(len(group_ids))
    for group_id in group_ids:
        writer.compact_string(group_id)
    return (
        writer.boolean(include_authorized_operations).tags().to_bytes()
    )


def parse_share_group_describe_assignment(reader: Reader) -> Dict[str, Any]:
    assignment = {
        "topic_partitions": reader.read_tagged_array(
            lambda: {
                "topic_id": reader.read_raw(16),
                "topic_name": reader.read_compact_string(),
                "partitions": reader.read_compact_i32_array(),
            }
        )
    }
    reader.skip_tagged_fields()
    return assignment


def parse_share_group_describe_v0_response(reader: Reader) -> Dict[str, Any]:
    def parse_member() -> Dict[str, Any]:
        return {
            "member_id": reader.read_compact_string(),
            "rack_id": reader.read_compact_nullable_string(),
            "member_epoch": reader.read_i32(),
            "client_id": reader.read_compact_string(),
            "client_host": reader.read_compact_string(),
            "subscribed_topic_names": [
                reader.read_compact_string()
                for _ in range(reader.read_compact_array_len())
            ],
            "assignment": parse_share_group_describe_assignment(reader),
        }

    response = {
        "throttle_time_ms": reader.read_i32(),
        "groups": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
                "group_id": reader.read_compact_string(),
                "group_state": reader.read_compact_string(),
                "group_epoch": reader.read_i32(),
                "assignment_epoch": reader.read_i32(),
                "assignor_name": reader.read_compact_string(),
                "members": reader.read_tagged_array(parse_member),
                "authorized_operations": reader.read_i32(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_create_delegation_token_v3_request(
    owner_principal_type: Optional[str],
    owner_principal_name: Optional[str],
    renewers: Sequence[Tuple[str, str]],
    max_lifetime_ms: int,
) -> bytes:
    writer = (
        Writer()
        .compact_nullable_string(owner_principal_type)
        .compact_nullable_string(owner_principal_name)
        .compact_array_len(len(renewers))
    )
    for principal_type, principal_name in renewers:
        writer.compact_string(principal_type).compact_string(principal_name).tags()
    return writer.i64(max_lifetime_ms).tags().to_bytes()


def parse_create_delegation_token_v3_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "error_code": reader.read_i16(),
        "principal_type": reader.read_compact_string(),
        "principal_name": reader.read_compact_string(),
        "token_requester_principal_type": reader.read_compact_string(),
        "token_requester_principal_name": reader.read_compact_string(),
        "issue_timestamp_ms": reader.read_i64(),
        "expiry_timestamp_ms": reader.read_i64(),
        "max_timestamp_ms": reader.read_i64(),
        "token_id": reader.read_compact_string(),
        "hmac": reader.read_compact_bytes(),
        "throttle_time_ms": reader.read_i32(),
    }
    reader.finish_tagged()
    return response


def encode_describe_delegation_token_v3_request(
    owners: Optional[Sequence[Tuple[str, str]]],
) -> bytes:
    writer = Writer()
    if owners is None:
        writer.uvarint(0)
    else:
        writer.compact_array_len(len(owners))
        for principal_type, principal_name in owners:
            writer.compact_string(principal_type).compact_string(principal_name).tags()
    return writer.tags().to_bytes()


def parse_describe_delegation_token_v3_response(reader: Reader) -> Dict[str, Any]:
    error_code = reader.read_i16()
    tokens = reader.read_tagged_array(
        lambda: {
            "principal_type": reader.read_compact_string(),
            "principal_name": reader.read_compact_string(),
            "token_requester_principal_type": reader.read_compact_string(),
            "token_requester_principal_name": reader.read_compact_string(),
            "issue_timestamp": reader.read_i64(),
            "expiry_timestamp": reader.read_i64(),
            "max_timestamp": reader.read_i64(),
            "token_id": reader.read_compact_string(),
            "hmac": reader.read_compact_bytes(),
            "renewers": reader.read_tagged_array(
                lambda: {
                    "principal_type": reader.read_compact_string(),
                    "principal_name": reader.read_compact_string(),
                }
            ),
        }
    )
    response = {
        "error_code": error_code,
        "tokens": tokens,
        "throttle_time_ms": reader.read_i32(),
    }
    reader.finish_tagged()
    return response


def encode_renew_delegation_token_v2_request(
    hmac: bytes, renew_period_ms: int
) -> bytes:
    return (
        Writer()
        .compact_bytes(hmac)
        .i64(renew_period_ms)
        .tags()
        .to_bytes()
    )


def parse_renew_delegation_token_v2_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "error_code": reader.read_i16(),
        "expiry_timestamp_ms": reader.read_i64(),
        "throttle_time_ms": reader.read_i32(),
    }
    reader.finish_tagged()
    return response


def encode_expire_delegation_token_v2_request(
    hmac: bytes, expiry_time_period_ms: int
) -> bytes:
    return (
        Writer()
        .compact_bytes(hmac)
        .i64(expiry_time_period_ms)
        .tags()
        .to_bytes()
    )


def parse_expire_delegation_token_v2_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "error_code": reader.read_i16(),
        "expiry_timestamp_ms": reader.read_i64(),
        "throttle_time_ms": reader.read_i32(),
    }
    reader.finish_tagged()
    return response


def encode_list_client_metrics_resources_v0_request() -> bytes:
    return Writer().tags().to_bytes()


def parse_list_client_metrics_resources_v0_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "client_metrics_resources": reader.read_tagged_array(
            lambda: {"name": reader.read_compact_string()}
        ),
    }
    reader.finish_tagged()
    return response


def encode_add_raft_voter_v0_request(
    voter_id: int,
    cluster_id: Optional[str] = None,
    timeout_ms: int = 5000,
    voter_directory_id: bytes = b"\x00" * 16,
    listeners: Sequence[Tuple[str, str, int]] = (
        ("PLAINTEXT", "127.0.0.1", 9092),
    ),
) -> bytes:
    if len(voter_directory_id) != 16:
        raise ValueError("voter_directory_id must be 16 bytes")
    writer = (
        Writer()
        .compact_nullable_string(cluster_id)
        .i32(timeout_ms)
        .i32(voter_id)
        .raw(voter_directory_id)
        .compact_array_len(len(listeners))
    )
    for name, host, port in listeners:
        writer.compact_string(name).compact_string(host).u16(port).tags()
    return writer.tags().to_bytes()


def parse_add_raft_voter_v0_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
    }
    reader.finish_tagged()
    return response


def encode_remove_raft_voter_v0_request(
    voter_id: int,
    cluster_id: Optional[str] = None,
    timeout_ms: int = 5000,
    voter_directory_id: bytes = b"\x00" * 16,
) -> bytes:
    if len(voter_directory_id) != 16:
        raise ValueError("voter_directory_id must be 16 bytes")
    return (
        Writer()
        .compact_nullable_string(cluster_id)
        .i32(timeout_ms)
        .i32(voter_id)
        .raw(voter_directory_id)
        .tags()
        .to_bytes()
    )


def parse_remove_raft_voter_v0_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
    }
    reader.finish_tagged()
    return response


def encode_share_group_heartbeat_v0_request(
    group_id: str,
    member_id: str = "",
    member_epoch: int = 0,
    *,
    rack_id: Optional[str] = None,
    subscribed_topic_names: Optional[Sequence[str]] = None,
) -> bytes:
    writer = (
        Writer()
        .compact_string(group_id)
        .compact_string(member_id)
        .i32(member_epoch)
        .compact_nullable_string(rack_id)
    )
    if subscribed_topic_names is None:
        writer.uvarint(0)
    else:
        writer.compact_array_len(len(subscribed_topic_names))
        for name in subscribed_topic_names:
            writer.compact_string(name)
    return writer.tags().to_bytes()


def parse_share_group_heartbeat_v0_response(reader: Reader) -> Dict[str, Any]:
    throttle_time_ms = reader.read_i32()
    error_code = reader.read_i16()
    error_message = reader.read_compact_nullable_string()
    member_id = reader.read_compact_nullable_string()
    member_epoch = reader.read_i32()
    heartbeat_interval_ms = reader.read_i32()
    present = reader.read_i8()
    assignment = None
    if present >= 0:
        topic_partitions = []
        for _ in range(reader.read_compact_array_len()):
            topic_id = reader.read_raw(16)
            partitions = [
                reader.read_i32() for _ in range(reader.read_compact_array_len())
            ]
            reader.skip_tagged_fields()
            topic_partitions.append({"topic_id": topic_id, "partitions": partitions})
        reader.skip_tagged_fields()
        assignment = topic_partitions
    response = {
        "throttle_time_ms": throttle_time_ms,
        "error_code": error_code,
        "error_message": error_message,
        "member_id": member_id,
        "member_epoch": member_epoch,
        "heartbeat_interval_ms": heartbeat_interval_ms,
        "assignment": assignment,
    }
    reader.finish_tagged()
    return response


def encode_alter_share_group_offsets_v0_request(
    group_id: str,
    topic: str,
    partition_offsets: Sequence[Tuple[int, int]],
) -> bytes:
    writer = (
        Writer()
        .compact_string(group_id)
        .compact_array_len(1)
        .compact_string(topic)
        .compact_array_len(len(partition_offsets))
    )
    for partition_index, start_offset in partition_offsets:
        writer.i32(partition_index).i64(start_offset).tags()
    return writer.tags().tags().to_bytes()


def parse_alter_share_group_offsets_v0_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "responses": reader.read_tagged_array(
            lambda: {
                "topic_name": reader.read_compact_string(),
                "topic_id": reader.read_raw(16),
                "partitions": reader.read_tagged_array(
                    lambda: {
                        "partition_index": reader.read_i32(),
                        "error_code": reader.read_i16(),
                        "error_message": reader.read_compact_nullable_string(),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_describe_share_group_offsets_v0_request(
    groups: Sequence[Tuple[str, Sequence[Tuple[str, Sequence[int]]]]],
) -> bytes:
    writer = Writer().compact_array_len(len(groups))
    for group_id, topics in groups:
        writer.compact_string(group_id).compact_array_len(len(topics))
        for topic_name, partitions in topics:
            writer.compact_string(topic_name).compact_array_len(len(partitions))
            for partition in partitions:
                writer.i32(partition)
            writer.tags()
        writer.tags()
    return writer.tags().to_bytes()


def parse_describe_share_group_offsets_v0_response(
    reader: Reader,
) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "groups": reader.read_tagged_array(
            lambda: {
                "group_id": reader.read_compact_string(),
                "responses": reader.read_tagged_array(
                    lambda: {
                        "topic_name": reader.read_compact_string(),
                        "topic_id": reader.read_raw(16),
                        "partitions": reader.read_tagged_array(
                            lambda: {
                                "partition_index": reader.read_i32(),
                                "start_offset": reader.read_i64(),
                                "leader_epoch": reader.read_i32(),
                                "error_code": reader.read_i16(),
                                "error_message": reader.read_compact_nullable_string(),
                            }
                        ),
                    }
                ),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_delete_share_group_offsets_v0_request(
    group_id: str, topics: Sequence[str]
) -> bytes:
    writer = Writer().compact_string(group_id).compact_array_len(len(topics))
    for topic in topics:
        writer.compact_string(topic).tags()
    return writer.tags().to_bytes()


def parse_delete_share_group_offsets_v0_response(
    reader: Reader,
) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "responses": reader.read_tagged_array(
            lambda: {
                "topic_name": reader.read_compact_string(),
                "topic_id": reader.read_raw(16),
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
            }
        ),
    }
    reader.finish_tagged()
    return response


def _url_host(host: str) -> str:
    return f"[{host}]" if ":" in host and not host.startswith("[") else host


class HttpClient:
    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.base_url = f"http://{_url_host(host)}:{port}"
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def request(
        self,
        method: str,
        path: str,
        *,
        body: Optional[bytes] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Tuple[int, Dict[str, str], bytes]:
        url = self.base_url + path
        req = urllib.request.Request(url, data=body, headers=headers or {}, method=method)
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                return (
                    int(resp.getcode()),
                    {k.lower(): v for k, v in resp.headers.items()},
                    resp.read(),
                )
        except urllib.error.HTTPError as exc:
            try:
                data = exc.read()
            except OSError:
                data = b""
            finally:
                exc.close()
            resp_headers = (
                {k.lower(): v for k, v in exc.headers.items()}
                if exc.headers is not None
                else {}
            )
            return int(exc.code), resp_headers, data
        except urllib.error.URLError as exc:
            raise CheckError(f"{method} {url} failed: {exc.reason}") from exc
        except (TimeoutError, socket.timeout) as exc:
            raise CheckError(f"{method} {url} timed out after {self.timeout}s") from exc
        except OSError as exc:
            raise CheckError(f"{method} {url} failed: {exc}") from exc

    def raw_request(
        self, request_bytes: bytes
    ) -> Tuple[int, str, Dict[str, str], bytes]:
        try:
            with socket.create_connection(
                (self.host, self.port), timeout=self.timeout
            ) as sock:
                sock.settimeout(self.timeout)
                sock.sendall(request_bytes)
                chunks: List[bytes] = []
                while True:
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    chunks.append(chunk)
        except (TimeoutError, socket.timeout) as exc:
            raise CheckError(
                f"raw HTTP request to {self.host}:{self.port} "
                f"timed out after {self.timeout}s"
            ) from exc
        except OSError as exc:
            raise CheckError(
                f"raw HTTP request to {self.host}:{self.port} failed: {exc}"
            ) from exc
        response = b"".join(chunks)
        head, separator, body = response.partition(b"\r\n\r\n")
        if not separator:
            raise CheckError(
                f"raw HTTP response missing header terminator: {_preview(response)}"
            )
        lines = head.decode("latin-1").split("\r\n")
        if not lines or not lines[0].startswith("HTTP/"):
            raise CheckError(
                f"raw HTTP response has invalid status line: {_preview(head)}"
            )
        status_parts = lines[0].split(" ", 2)
        if len(status_parts) < 2:
            raise CheckError(f"raw HTTP status line missing code: {lines[0]!r}")
        try:
            status = int(status_parts[1])
        except ValueError as exc:
            raise CheckError(
                f"raw HTTP status code is not an integer: {lines[0]!r}"
            ) from exc
        reason = status_parts[2] if len(status_parts) > 2 else ""
        headers: Dict[str, str] = {}
        for line in lines[1:]:
            name, colon, value = line.partition(":")
            if not colon:
                continue
            headers[name.strip().lower()] = value.strip()
        return status, reason, headers, body


def _shorten(text: str, width: int) -> str:
    single = " ".join(text.split())
    if len(single) <= width:
        return single
    return single[:width] if width <= 3 else single[: width - 3] + "..."


def _preview(data: bytes, limit: int = 120) -> str:
    return _shorten(data.decode("utf-8", "replace"), limit)


def _find_one(items: Sequence[Dict[str, Any]], label: str, **match: Any) -> Dict[str, Any]:
    for item in items:
        if all(item.get(k) == v for k, v in match.items()):
            return item
    keys = tuple(match)
    found = [
        item.get(keys[0]) if len(keys) == 1 else tuple(item.get(k) for k in keys)
        for item in items
    ]
    raise CheckError(f"{label} missing from response (got {found!r})")


def _extract_topic_names(payload: Any) -> List[str]:
    items: Any = payload
    if isinstance(payload, dict):
        if "topics" not in payload:
            raise CheckError(
                f"topics response object has no 'topics' key (keys={sorted(payload)!r})"
            )
        items = payload["topics"]
    if not isinstance(items, list):
        raise CheckError(f"topics response is not a list (got {type(items).__name__})")
    names: List[str] = []
    for item in items:
        if isinstance(item, str):
            names.append(item)
        elif isinstance(item, dict):
            name = item.get("name", item.get("topic"))
            if not isinstance(name, str):
                raise CheckError(f"topic object has no string 'name' field: {item!r}")
            names.append(name)
        else:
            raise CheckError(f"unexpected topic entry type: {type(item).__name__}")
    return names


def print_report(results: Sequence[CheckResult]) -> None:
    if not results:
        print("No checks were run.")
        return
    index_width = max(1, len(str(len(results))))
    time_width = max(
        len("TIME (ms)"), *(len(f"{result.duration_ms:.3f}") for result in results)
    )
    check_width = max(len("CHECK"), *(len(result.name) for result in results))
    header = (
        f"{'#':>{index_width}}  {'RESULT':<6}  {'TIME (ms)':>{time_width}}  "
        f"{'CHECK':<{check_width}}  {'DETAIL':<{DETAIL_WIDTH}}"
    )
    border = "=" * len(header)

    print(border)
    print(header)
    print(border)
    for index, result in enumerate(results, 1):
        status = "PASS" if result.passed else "FAIL"
        detail = _shorten(result.detail, DETAIL_WIDTH)
        print(
            f"{index:>{index_width}}  {status:<6}  {result.duration_ms:>{time_width}.3f}  "
            f"{result.name:<{check_width}}  {detail}"
        )
    print(border)

    passed = sum(1 for result in results if result.passed)
    failed = len(results) - passed
    elapsed_ms = sum(result.duration_ms for result in results)
    print(
        f"TOTAL: {len(results)} checks, {passed} passed, {failed} failed, "
        f"{elapsed_ms:.1f} ms"
    )

    failures = [(i, r) for i, r in enumerate(results, 1) if not r.passed]
    if failures:
        print()
        print("FAILURE DETAILS")
        print("-" * len(header))
        for index, result in failures:
            print(f"[{index}] FAIL  {result.name}  ({result.duration_ms:.3f} ms)")
            for line in result.detail.splitlines() or [""]:
                print(f"    {line}")
            if result.traceback:
                print("    Unexpected exception traceback:")
                for line in result.traceback.rstrip().splitlines():
                    print(f"    {line}")


class E2ESuite:
    def __init__(self, config: SuiteConfig) -> None:
        self.config = config
        self.kafka = KafkaClient(config.host, config.kafka_port, config.timeout)
        self.http = HttpClient(config.host, config.http_port, config.timeout)
        self.results: List[CheckResult] = []
        self.kafka_connect_error: Optional[str] = None
        self.producer_id: Optional[int] = None

    def run(self) -> List[CheckResult]:
        try:
            self.kafka.connect()
        except Exception as exc:
            self.kafka_connect_error = str(exc)
        try:
            for name, check in self._checks():
                self._run_check(name, check)
        finally:
            self.kafka.close()
        return self.results

    def _checks(self) -> List[Tuple[str, Callable[[], str]]]:
        return [
            ("ApiVersions (key 18, v4)", self.test_api_versions),
            ("ApiVersions KIP-35 v0 fallback", self.test_api_versions_fallback),
            ("CreateTopics (key 19, v5)", self.test_create_topics),
            ("Metadata (key 3, v9)", self.test_metadata),
            ("Produce (key 0, v9) two batches", self.test_produce),
            ("Produce multi-batch", self.test_multi_batch_produce),
            ("Produce acks=0 fire-and-forget", self.test_produce_acks_zero),
            ("Produce invalid acks", self.test_produce_invalid_acks),
            ("ListOffsets (key 2, v5, non-flexible)", self.test_list_offsets),
            ("Fetch (key 1, v12) RecordBatch v2", self.test_fetch),
            ("Fetch (key 1, v13) unknown topic_id", self.test_fetch_unknown_topic_id),
            ("InitProducerId (key 22, v4)", self.test_init_producer_id),
            ("Idempotent produce retry", self.test_idempotent_retry),
            ("Consumer group flow (e2e-group)", self.test_consumer_group_flow),
            ("DeleteTopics (key 20, v5)", self.test_delete_topics),
            ("GET /health", self.test_http_health),
            ("GET / (console HTML)", self.test_http_root),
            ("GET /metrics", self.test_http_metrics),
            ("GET /api/v1/topics lists orders", self.test_http_topics),
            ("Schema Registry register and fetch", self.test_http_schema_registry),
            ("DescribeConfigs broker (key 32, v4)", self.test_describe_configs_broker),
            ("ListGroups v4 state filters", self.test_list_groups_state_filters),
            ("Metadata v12 all-topics compat", self.test_metadata_v12_compat),
            ("HEAD /health", self.test_http_head_health),
            ("HTTP duplicate Content-Length", self.test_http_duplicate_content_length),
            (
                "HTTP Transfer-Encoding chunked",
                self.test_http_transfer_encoding_chunked,
            ),
            (
                "ACL lifecycle CreateAcls/DescribeAcls/DeleteAcls v3",
                self.test_acl_lifecycle,
            ),
            (
                "Transaction inspection ListTransactions/DescribeTransactions v0",
                self.test_transaction_inspection,
            ),
            ("DescribeLogDirs (key 35, v4)", self.test_describe_log_dirs),
            (
                "AlterClientQuotas/DescribeClientQuotas (keys 49/48, v1)",
                self.test_quota_lifecycle,
            ),
            (
                "DescribeProducers/DescribeTopicPartitions (keys 61/75, v0)",
                self.test_producers_and_topic_partitions,
            ),
            (
                "OffsetForLeaderEpoch (key 23, v4)",
                self.test_offset_for_leader_epoch,
            ),
            ("ElectLeaders (key 43, v2)", self.test_elect_leaders),
            (
                "AlterPartitionReassignments/ListPartitionReassignments (keys 45/46, v0)",
                self.test_partition_reassignments,
            ),
            (
                "AlterUserScramCredentials/DescribeUserScramCredentials (keys 51/50, v0)",
                self.test_scram_credentials,
            ),
            ("DescribeQuorum (key 55, v2)", self.test_describe_quorum),
            (
                "ConsumerGroupDescribe (key 69, v1)",
                self.test_consumer_group_describe,
            ),
            (
                "GetTelemetrySubscriptions/PushTelemetry (keys 71/72, v0)",
                self.test_telemetry,
            ),
            ("ShareGroupDescribe (key 77, v0)", self.test_share_group_describe),
            (
                "Delegation token lifecycle Create/Describe/Renew/Expire "
                "(keys 38/41/39/40)",
                self.test_delegation_token_lifecycle,
            ),
            (
                "ListClientMetricsResources (key 74, v0)",
                self.test_list_client_metrics_resources,
            ),
            (
                "AddRaftVoter/RemoveRaftVoter (keys 80/81, v0)",
                self.test_raft_voters,
            ),
            (
                "ShareGroupOffsets Alter/Describe/Delete (keys 91/90/92, v0)",
                self.test_share_group_offsets,
            ),
        ]

    def _run_check(self, name: str, check: Callable[[], str]) -> None:
        started = time.perf_counter()
        trace = ""
        try:
            detail = check()
            passed = True
        except CheckError as exc:
            passed = False
            detail = str(exc)
        except (ProtocolError, KafkaTransportError) as exc:
            passed = False
            detail = f"{type(exc).__name__}: {exc}"
        except Exception as exc:
            passed = False
            detail = f"{type(exc).__name__}: {exc}"
            trace = traceback.format_exc()
        self.results.append(
            CheckResult(
                name=name,
                passed=passed,
                duration_ms=(time.perf_counter() - started) * 1000.0,
                detail=detail or "ok",
                traceback=trace,
            )
        )

    def _require_kafka(self) -> None:
        if self.kafka_connect_error is not None:
            raise CheckError(f"Kafka connection unavailable: {self.kafka_connect_error}")
        if not self.kafka.connected:
            reason = self.kafka.last_error or "connection closed"
            raise CheckError(f"Kafka connection is not usable: {reason}")

    def _kafka_call(self, api_key: int, api_version: int, body: bytes) -> Reader:
        self._require_kafka()
        return self.kafka.request(api_key, api_version, body)

    def _kafka_send(self, api_key: int, api_version: int, body: bytes) -> None:
        self._require_kafka()
        self.kafka.send(api_key, api_version, body)

    @staticmethod
    def _expect_ok(error_code: int, label: str, message: Optional[str] = None) -> None:
        if error_code != 0:
            suffix = f" ({message})" if message else " (expected 0)"
            raise CheckError(f"{label} error_code={error_code}{suffix}")

    def _produce(
        self,
        topic: str,
        partition: int,
        records: bytes,
        *,
        acks: int = -1,
        timeout_ms: int = 5000,
    ) -> Dict[str, Any]:
        reader = self._kafka_call(
            API_PRODUCE,
            9,
            encode_produce_request(
                topic, partition, records, acks=acks, timeout_ms=timeout_ms
            ),
        )
        partitions, throttle_ms = parse_produce_response(reader)
        result = dict(
            _find_one(
                partitions,
                f"produce response {topic}[{partition}]",
                topic=topic,
                partition=partition,
            )
        )
        result["throttle_time_ms"] = throttle_ms
        return result

    @staticmethod
    def _expect_produce(
        label: str, result: Dict[str, Any], expected_offset: int
    ) -> None:
        if result["error_code"] != 0 or result["base_offset"] != expected_offset:
            message = (
                f"{label}: error_code={result['error_code']}, "
                f"base_offset={result['base_offset']} "
                f"(expected error_code=0, base_offset={expected_offset})"
            )
            if result.get("error_message"):
                message += f", error_message={result['error_message']!r}"
            raise CheckError(message)

    def _list_offsets(self, topic: str, partition: int, timestamp: int) -> Dict[str, Any]:
        reader = self._kafka_call(
            API_LIST_OFFSETS,
            5,
            encode_list_offsets_request(topic, partition, timestamp),
        )
        _, results = parse_list_offsets_response(reader)
        return _find_one(
            results,
            f"ListOffsets {topic}[{partition}]",
            topic=topic,
            partition_index=partition,
        )

    def _fetch_partition(
        self,
        topic: Optional[str],
        partition: int,
        fetch_offset: int = 0,
        *,
        version: int = 12,
        topic_id: Optional[bytes] = None,
    ) -> Dict[str, Any]:
        response = parse_fetch_response(
            self._kafka_call(
                API_FETCH,
                version,
                encode_fetch_request(
                    topic,
                    partition,
                    fetch_offset,
                    version=version,
                    topic_id=topic_id,
                ),
            ),
            version,
        )
        self._expect_ok(response["error_code"], f"Fetch v{version} top-level")
        if version >= 13:
            if topic_id is None:
                raise CheckError("Fetch v13 requires topic_id")
            topic_entry = _find_one(
                response["responses"],
                f"Fetch topic_id {topic_id.hex()}",
                topic_id=topic_id,
            )
            label = f"Fetch topic_id {topic_id.hex()}[{partition}]"
        else:
            topic_entry = _find_one(
                response["responses"],
                f"Fetch topic '{topic}'",
                topic=topic,
            )
            label = f"Fetch {topic}[{partition}]"
        return _find_one(
            topic_entry["partitions"], label, partition_index=partition
        )

    def _http_ok(
        self,
        method: str,
        path: str,
        *,
        body: Optional[bytes] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Tuple[Dict[str, str], bytes]:
        status, resp_headers, resp_body = self.http.request(
            method, path, body=body, headers=headers
        )
        if status != 200:
            raise CheckError(
                f"{method} {path} returned HTTP {status} (body: {_preview(resp_body)})"
            )
        return resp_headers, resp_body

    def _http_json(
        self,
        method: str,
        path: str,
        *,
        body: Optional[bytes] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Any:
        _, resp_body = self._http_ok(method, path, body=body, headers=headers)
        try:
            return json.loads(resp_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CheckError(
                f"{method} {path} returned invalid JSON: {exc} (body: {_preview(resp_body)})"
            ) from exc

    def test_api_versions(self) -> str:
        error_code, api_keys, throttle_ms = parse_api_versions_response(
            self._kafka_call(API_API_VERSIONS, 4, encode_api_versions_request(4)),
            4,
        )
        self._expect_ok(error_code, "ApiVersions")
        if len(api_keys) != 66:
            raise CheckError(f"expected 66 API keys, got {len(api_keys)}")
        ranges = {
            key: (min_version, max_version)
            for key, min_version, max_version in api_keys
        }
        required = {
            API_PRODUCE: 9,
            API_FETCH: 13,
            API_LIST_OFFSETS: 5,
            API_METADATA: 9,
            API_OFFSET_COMMIT: 8,
            API_OFFSET_FETCH: 7,
            API_FIND_COORDINATOR: 3,
            API_JOIN_GROUP: 7,
            API_SYNC_GROUP: 5,
            API_API_VERSIONS: 4,
            API_CREATE_TOPICS: 5,
            API_DELETE_TOPICS: 5,
            API_INIT_PRODUCER_ID: 4,
            API_OFFSET_FOR_LEADER_EPOCH: 4,
            API_ELECT_LEADERS: 2,
            API_ALTER_PARTITION_REASSIGNMENTS: 0,
            API_LIST_PARTITION_REASSIGNMENTS: 0,
            API_DESCRIBE_USER_SCRAM_CREDENTIALS: 0,
            API_ALTER_USER_SCRAM_CREDENTIALS: 0,
            API_DESCRIBE_QUORUM: 2,
            API_CONSUMER_GROUP_DESCRIBE: 1,
            API_GET_TELEMETRY_SUBSCRIPTIONS: 0,
            API_PUSH_TELEMETRY: 0,
            API_SHARE_GROUP_DESCRIBE: 0,
            API_CREATE_DELEGATION_TOKEN: 3,
            API_RENEW_DELEGATION_TOKEN: 2,
            API_EXPIRE_DELEGATION_TOKEN: 2,
            API_DESCRIBE_DELEGATION_TOKEN: 3,
            API_LIST_CLIENT_METRICS_RESOURCES: 0,
            API_ADD_RAFT_VOTER: 0,
            API_REMOVE_RAFT_VOTER: 0,
            API_DESCRIBE_SHARE_GROUP_OFFSETS: 0,
            API_ALTER_SHARE_GROUP_OFFSETS: 0,
            API_DELETE_SHARE_GROUP_OFFSETS: 0,
        }
        for key, version in required.items():
            min_version, max_version = ranges.get(key, (-1, -1))
            if not min_version <= version <= max_version:
                raise CheckError(
                    f"ApiVersions key {key} range {min_version}..{max_version} "
                    f"does not include v{version}"
                )
        return (
            f"{len(api_keys)} APIs advertised with valid ranges, "
            f"throttle_ms={throttle_ms}"
        )

    def test_api_versions_fallback(self) -> str:
        error_code, v0_fallback_keys, _ = parse_api_versions_response(
            self._kafka_call(API_API_VERSIONS, 5, encode_api_versions_request(4)),
            0,
        )
        if error_code != ERR_UNSUPPORTED_VERSION:
            raise CheckError(
                f"ApiVersions v5 fallback error_code={error_code} "
                f"(expected {ERR_UNSUPPORTED_VERSION})"
            )
        if not v0_fallback_keys:
            raise CheckError("ApiVersions v0 fallback response advertised no APIs")
        fallback_error, v0_keys, _ = parse_api_versions_response(
            self._kafka_call(API_API_VERSIONS, 0, encode_api_versions_request(0)),
            0,
        )
        self._expect_ok(fallback_error, "ApiVersions v0 fallback")
        if v0_keys != v0_fallback_keys:
            raise CheckError("ApiVersions v0 retry returned a different API list")
        required_keys = {
            API_OFFSET_FOR_LEADER_EPOCH,
            API_ELECT_LEADERS,
            API_ALTER_PARTITION_REASSIGNMENTS,
            API_LIST_PARTITION_REASSIGNMENTS,
            API_DESCRIBE_USER_SCRAM_CREDENTIALS,
            API_ALTER_USER_SCRAM_CREDENTIALS,
            API_DESCRIBE_QUORUM,
            API_CONSUMER_GROUP_DESCRIBE,
            API_GET_TELEMETRY_SUBSCRIPTIONS,
            API_PUSH_TELEMETRY,
            API_SHARE_GROUP_DESCRIBE,
            API_CREATE_DELEGATION_TOKEN,
            API_RENEW_DELEGATION_TOKEN,
            API_EXPIRE_DELEGATION_TOKEN,
            API_DESCRIBE_DELEGATION_TOKEN,
            API_LIST_CLIENT_METRICS_RESOURCES,
            API_ADD_RAFT_VOTER,
            API_REMOVE_RAFT_VOTER,
            API_DESCRIBE_SHARE_GROUP_OFFSETS,
            API_ALTER_SHARE_GROUP_OFFSETS,
            API_DELETE_SHARE_GROUP_OFFSETS,
        }
        for label, keys in (
            ("v5 error response", v0_fallback_keys),
            ("v0 retry", v0_keys),
        ):
            if len(keys) != 66:
                raise CheckError(
                    f"ApiVersions {label} advertised {len(keys)} APIs (expected 66)"
                )
            present = {key for key, _, _ in keys}
            missing = sorted(required_keys - present)
            if missing:
                raise CheckError(
                    f"ApiVersions {label} missing API keys {missing!r}"
                )
        return (
            f"v5 rejected with error_code={ERR_UNSUPPORTED_VERSION} in v0 response, "
            f"v0 retry advertised {len(v0_keys)} APIs"
        )

    def test_create_topics(self) -> str:
        throttle_ms, results = parse_create_topics_response(
            self._kafka_call(
                API_CREATE_TOPICS,
                5,
                encode_create_topics_request([("orders", 3, 1), ("payments", 1, 1)]),
            )
        )
        by_name = {result["name"]: result for result in results}
        problems: List[str] = []
        for name in ("orders", "payments"):
            result = by_name.get(name)
            if result is None:
                problems.append(f"{name}: missing from response")
            elif result["error_code"] != 0:
                detail = f"error_code={result['error_code']}"
                if result.get("error_message"):
                    detail += f" ({result['error_message']})"
                problems.append(f"{name}: {detail}")
        if problems:
            raise CheckError("; ".join(problems))
        orders, payments = by_name["orders"], by_name["payments"]
        return (
            f"orders={orders['num_partitions']}p rf={orders['replication_factor']}, "
            f"payments={payments['num_partitions']}p rf={payments['replication_factor']}, "
            f"throttle_ms={throttle_ms}"
        )

    def test_metadata(self) -> str:
        response = parse_metadata_response(
            self._kafka_call(
                API_METADATA, 9, encode_metadata_request(["orders", "payments"])
            )
        )
        if not response["brokers"]:
            raise CheckError("Metadata response contained no brokers")
        orders = _find_one(response["topics"], "Metadata topic 'orders'", name="orders")
        self._expect_ok(orders["error_code"], "Metadata for 'orders'")
        partition_count = len(orders["partitions"])
        if partition_count != 3:
            raise CheckError(
                f"Metadata for 'orders' has {partition_count} partitions (expected 3)"
            )
        return (
            f"brokers={len(response['brokers'])}, controller_id={response['controller_id']}, "
            f"orders partitions={partition_count}"
        )

    def test_produce(self) -> str:
        batch1 = build_record_batch([(b"tailbird", b"order-0"), (b"k1", b"order-1")])
        self._expect_produce("first produce", self._produce("orders", 0, batch1), 0)
        batch2 = build_record_batch([(b"k2", b"order-2"), (b"k3", b"order-3")])
        self._expect_produce("second produce", self._produce("orders", 0, batch2), 2)
        return "batch1 base_offset=0, batch2 base_offset=2"

    def test_multi_batch_produce(self) -> str:
        batch1 = build_record_batch([(b"m0", b"v0"), (b"m1", b"v1")])
        batch2 = build_record_batch([(b"m2", b"v2"), (b"m3", b"v3")])
        self._expect_produce(
            "multi-batch produce",
            self._produce("orders", 2, batch1 + batch2),
            0,
        )
        latest = self._list_offsets("orders", 2, -1)
        if latest["error_code"] != 0 or latest["offset"] != 4:
            raise CheckError(
                f"latest offset on orders[2]: error_code={latest['error_code']}, "
                f"offset={latest['offset']} (expected 0, 4)"
            )
        partition = self._fetch_partition("orders", 2, 0)
        self._expect_ok(partition["error_code"], "Fetch orders[2]")
        records_bytes = partition["records"]
        if records_bytes is None:
            raise CheckError("Fetch orders[2] returned null records (expected 4 records)")
        expected = [
            (0, b"m0", b"v0"),
            (1, b"m1", b"v1"),
            (2, b"m2", b"v2"),
            (3, b"m3", b"v3"),
        ]
        decoded = decode_record_batches(records_bytes)
        if decoded != expected:
            raise CheckError(
                f"multi-batch decoded records mismatch: expected {expected!r}, got {decoded!r}"
            )
        return "2 batches in one ProduceRequest stored as offsets 0..3"

    def test_produce_acks_zero(self) -> str:
        before = self._list_offsets("payments", 0, -1)
        if before["error_code"] != 0:
            raise CheckError(
                f"ListOffsets payments[0]: error_code={before['error_code']} (expected 0)"
            )
        batch = build_record_batch([(b"fire", b"forget")])
        self._kafka_send(
            API_PRODUCE,
            9,
            encode_produce_request("payments", 0, batch, acks=0),
        )
        # nobody says when it is safe, and only then readers see it
        for _ in range(100):
            after = self._list_offsets("payments", 0, -1)
            if after["error_code"] != 0 or after["offset"] != before["offset"]:
                break
            time.sleep(0.02)
        if after["error_code"] != 0 or after["offset"] != before["offset"] + 1:
            raise CheckError(
                f"acks=0 produce latest offset on payments[0]: "
                f"error_code={after['error_code']}, offset={after['offset']} "
                f"(expected 0, {before['offset'] + 1})"
            )
        return f"acks=0 stored without response, latest offset={after['offset']}"

    def test_produce_invalid_acks(self) -> str:
        before = self._list_offsets("payments", 0, -1)
        if before["error_code"] != 0:
            raise CheckError(
                f"ListOffsets payments[0]: error_code={before['error_code']} (expected 0)"
            )
        batch = build_record_batch([(b"bad", b"acks")])
        result = self._produce("payments", 0, batch, acks=2)
        if result["error_code"] != ERR_INVALID_REQUIRED_ACKS:
            raise CheckError(
                f"invalid acks=2: error_code={result['error_code']} "
                f"(expected {ERR_INVALID_REQUIRED_ACKS})"
            )
        after = self._list_offsets("payments", 0, -1)
        if after["error_code"] != 0 or after["offset"] != before["offset"]:
            raise CheckError(
                f"invalid acks changed payments[0] offset: "
                f"error_code={after['error_code']}, offset={after['offset']} "
                f"(expected 0, {before['offset']})"
            )
        return (
            f"acks=2 rejected with error_code={ERR_INVALID_REQUIRED_ACKS}, "
            f"offset unchanged at {after['offset']}"
        )

    def test_list_offsets(self) -> str:
        for label, ts, expected in (("earliest", -2, 0), ("latest", -1, 4)):
            item = self._list_offsets("orders", 0, ts)
            if item["error_code"] != 0 or item["offset"] != expected:
                raise CheckError(
                    f"{label} offset on orders[0]: error_code={item['error_code']}, "
                    f"offset={item['offset']} (expected 0, {expected})"
                )
        return "earliest=0, latest=4"

    def test_fetch(self) -> str:
        partition = self._fetch_partition("orders", 0, 0)
        self._expect_ok(partition["error_code"], "Fetch orders[0]")
        records_bytes = partition["records"]
        if records_bytes is None:
            raise CheckError("Fetch orders[0] returned null records (expected 4 records)")
        decoded = decode_record_batches(records_bytes)
        expected = [
            (0, b"tailbird", b"order-0"),
            (1, b"k1", b"order-1"),
            (2, b"k2", b"order-2"),
            (3, b"k3", b"order-3"),
        ]
        if decoded != expected:
            raise CheckError(f"decoded records mismatch: expected {expected!r}, got {decoded!r}")
        return (
            f"4 records decoded from {len(records_bytes)} bytes, "
            f"high_watermark={partition['high_watermark']}"
        )

    def test_fetch_unknown_topic_id(self) -> str:
        unknown_id = bytes(range(16))
        partition = self._fetch_partition(
            None, 0, 0, version=13, topic_id=unknown_id
        )
        if partition["error_code"] != ERR_UNKNOWN_TOPIC_ID:
            raise CheckError(
                f"Fetch unknown topic_id: error_code={partition['error_code']} "
                f"(expected {ERR_UNKNOWN_TOPIC_ID})"
            )
        return (
            f"unknown topic_id {unknown_id.hex()} rejected with "
            f"error_code={ERR_UNKNOWN_TOPIC_ID}"
        )

    def test_init_producer_id(self) -> str:
        response = parse_init_producer_id_response(
            self._kafka_call(
                API_INIT_PRODUCER_ID, 4, encode_init_producer_id_request()
            )
        )
        self._expect_ok(response["error_code"], "InitProducerId")
        if response["producer_id"] < 0:
            raise CheckError(
                f"InitProducerId producer_id={response['producer_id']} (expected >= 0)"
            )
        if response["producer_epoch"] != 0:
            raise CheckError(
                f"InitProducerId producer_epoch={response['producer_epoch']} (expected 0)"
            )
        self.producer_id = response["producer_id"]
        return (
            f"producer_id={response['producer_id']}, "
            f"producer_epoch={response['producer_epoch']}"
        )

    def test_idempotent_retry(self) -> str:
        if self.producer_id is None:
            raise CheckError(
                "no producer id available: InitProducerId check did not succeed"
            )
        batch = build_record_batch(
            [(b"idem-k", b"idem-v")],
            producer_id=self.producer_id,
            producer_epoch=0,
            base_sequence=0,
        )
        self._expect_produce(
            "first idempotent produce", self._produce("orders", 1, batch), 0
        )

        retry = self._produce("orders", 1, batch)
        if retry["error_code"] not in (0, ERR_DUPLICATE_SEQUENCE_NUMBER):
            raise CheckError(
                f"retry produce: error_code={retry['error_code']} "
                f"(expected 0 or {ERR_DUPLICATE_SEQUENCE_NUMBER}), "
                f"error_message={retry.get('error_message')!r}"
            )
        latest = self._list_offsets("orders", 1, -1)
        if latest["error_code"] != 0 or latest["offset"] != 1:
            raise CheckError(
                f"latest offset on orders[1]: error_code={latest['error_code']}, "
                f"offset={latest['offset']} (expected 0, 1)"
            )
        return (
            f"first base_offset=0, retry error_code={retry['error_code']}, "
            f"latest offset=1"
        )

    def test_consumer_group_flow(self) -> str:
        group_id = "e2e-group"
        subscription_metadata = encode_consumer_subscription(
            ["orders"], user_data=b"e2e-subscription"
        )

        coordinator = parse_find_coordinator_response(
            self._kafka_call(
                API_FIND_COORDINATOR, 3, encode_find_coordinator_request(group_id)
            )
        )
        self._expect_ok(
            coordinator["error_code"],
            "FindCoordinator",
            coordinator.get("error_message") or "no message",
        )

        join = parse_join_group_response(
            self._kafka_call(
                API_JOIN_GROUP,
                7,
                encode_join_group_request(
                    group_id,
                    "",
                    protocols=[("range", subscription_metadata)],
                ),
            )
        )
        rejoined = False
        if join["error_code"] == ERR_MEMBER_ID_REQUIRED:
            if not join["member_id"]:
                raise CheckError(
                    "JoinGroup returned MEMBER_ID_REQUIRED (79) without a member_id"
                )
            join = parse_join_group_response(
                self._kafka_call(
                    API_JOIN_GROUP,
                    7,
                    encode_join_group_request(
                        group_id,
                        join["member_id"],
                        protocols=[("range", subscription_metadata)],
                    ),
                )
            )
            rejoined = True
        self._expect_ok(join["error_code"], "JoinGroup")
        member_id = join["member_id"]
        if not member_id:
            raise CheckError("JoinGroup returned an empty member_id")
        generation_id = join["generation_id"]
        if join["leader"] != member_id:
            raise CheckError(
                f"JoinGroup leader={join['leader']!r} (expected {member_id!r})"
            )
        if not join["members"]:
            raise CheckError("JoinGroup leader response contained no members")
        member_metadata = join["members"][0]["metadata"]
        sub_version, sub_topics, sub_user_data = parse_consumer_subscription(
            member_metadata
        )
        if (
            sub_version != 0
            or sub_topics != ["orders"]
            or sub_user_data != b"e2e-subscription"
        ):
            raise CheckError(
                f"ConsumerProtocolSubscription mismatch: version={sub_version}, "
                f"topics={sub_topics!r}, user_data={sub_user_data!r}"
            )

        assignment_bytes = encode_consumer_assignment(
            [("orders", [0, 1, 2])], user_data=b"e2e-assignment"
        )
        encoded_assignment = parse_consumer_assignment(assignment_bytes)
        if encoded_assignment != (
            0,
            [("orders", [0, 1, 2])],
            b"e2e-assignment",
        ):
            raise CheckError(
                f"ConsumerProtocolAssignment encode/decode mismatch: "
                f"{encoded_assignment!r}"
            )
        sync = parse_sync_group_response(
            self._kafka_call(
                API_SYNC_GROUP,
                5,
                encode_sync_group_request(
                    group_id,
                    generation_id,
                    member_id,
                    assignments=[(member_id, assignment_bytes)],
                ),
            )
        )
        self._expect_ok(sync["error_code"], "SyncGroup")
        assign_version, assigned, assign_user_data = parse_consumer_assignment(
            sync["assignment"]
        )
        if (
            assign_version != 0
            or assigned != [("orders", [0, 1, 2])]
            or assign_user_data != b"e2e-assignment"
        ):
            raise CheckError(
                f"ConsumerProtocolAssignment mismatch: version={assign_version}, "
                f"assigned={assigned!r}, user_data={assign_user_data!r}"
            )

        commit = parse_offset_commit_response(
            self._kafka_call(
                API_OFFSET_COMMIT,
                8,
                encode_offset_commit_request(
                    group_id, generation_id, member_id, "orders", 0, 4, metadata="e2e"
                ),
            )
        )
        commit_topic = _find_one(
            commit["topics"], "OffsetCommit topic 'orders'", name="orders"
        )
        commit_partition = _find_one(
            commit_topic["partitions"], "OffsetCommit orders[0]", partition_index=0
        )
        self._expect_ok(commit_partition["error_code"], "OffsetCommit orders[0]")

        offset_fetch = parse_offset_fetch_response(
            self._kafka_call(
                API_OFFSET_FETCH,
                7,
                encode_offset_fetch_request(
                    group_id, [("orders", [0])], require_stable=False
                ),
            )
        )
        self._expect_ok(offset_fetch["error_code"], "OffsetFetch top-level")
        fetch_topic = _find_one(
            offset_fetch["topics"], "OffsetFetch topic 'orders'", name="orders"
        )
        fetch_partition = _find_one(
            fetch_topic["partitions"], "OffsetFetch orders[0]", partition_index=0
        )
        self._expect_ok(fetch_partition["error_code"], "OffsetFetch orders[0]")
        if fetch_partition["committed_offset"] != 4:
            raise CheckError(
                f"OffsetFetch orders[0] committed_offset="
                f"{fetch_partition['committed_offset']} (expected 4)"
            )
        return (
            f"coordinator={coordinator['node_id']}, member={member_id}, "
            f"generation={generation_id}, rejoined={rejoined}, "
            f"assignment=orders[0,1,2], committed_offset=4"
        )

    def test_delete_topics(self) -> str:
        response = parse_delete_topics_response(
            self._kafka_call(
                API_DELETE_TOPICS, 5, encode_delete_topics_request(["payments"])
            )
        )
        result = _find_one(
            response["responses"], "DeleteTopics 'payments'", name="payments"
        )
        self._expect_ok(
            result["error_code"],
            "DeleteTopics 'payments'",
            result.get("error_message") or "no message",
        )
        return f"payments deleted, throttle_ms={response['throttle_time_ms']}"

    def test_http_health(self) -> str:
        _, body = self._http_ok("GET", "/health")
        return f"HTTP 200, body={_preview(body)}"

    def test_http_root(self) -> str:
        headers, body = self._http_ok("GET", "/")
        if "tailbird" not in body.decode("utf-8", "replace"):
            raise CheckError("GET / body does not contain 'tailbird'")
        return (
            f"HTTP 200, {len(body)} bytes, "
            f"content-type={headers.get('content-type', 'unknown')}"
        )

    def test_http_metrics(self) -> str:
        headers, body = self._http_ok("GET", "/metrics")
        text = body.decode("utf-8", "replace")
        if "tailbird_" not in text:
            raise CheckError("GET /metrics body does not contain 'tailbird_'")
        return (
            f"HTTP 200, {len(text.splitlines())} lines, "
            f"content-type={headers.get('content-type', 'unknown')}"
        )

    def test_http_topics(self) -> str:
        names = _extract_topic_names(self._http_json("GET", "/api/v1/topics"))
        if "orders" not in names:
            raise CheckError(f"GET /api/v1/topics did not list 'orders' (names={names!r})")
        return f"HTTP 200, topics={names}"

    def test_http_schema_registry(self) -> str:
        schema = (
            '{"type":"record","name":"Order","fields":[{"name":"id","type":"int"}]}'
        )
        payload = json.dumps({"schema": schema, "schemaType": "AVRO"}).encode("utf-8")
        registered = self._http_json(
            "POST",
            "/subjects/orders-value/versions",
            body=payload,
            headers={"Content-Type": "application/json"},
        )
        if not isinstance(registered, dict) or registered.get("id") != 1:
            raise CheckError(
                f"POST /subjects/orders-value/versions: expected JSON containing "
                f"{{'id': 1}}, got {registered!r}"
            )
        fetched = self._http_json("GET", "/schemas/ids/1")
        actual_schema = fetched.get("schema") if isinstance(fetched, dict) else None
        if actual_schema != schema:
            raise CheckError(
                f"GET /schemas/ids/1 schema mismatch: expected {schema!r}, "
                f"got {actual_schema!r}"
            )
        return "registered id=1, fetched schema matches"

    def test_describe_configs_broker(self) -> str:
        throttle_ms, results = parse_describe_configs_v4_response(
            self._kafka_call(
                API_DESCRIBE_CONFIGS,
                4,
                encode_describe_configs_v4_request(4, "1"),
            )
        )
        result = _find_one(
            results,
            "DescribeConfigs broker '1'",
            resource_type=4,
            resource_name="1",
        )
        self._expect_ok(
            result["error_code"],
            "DescribeConfigs broker '1'",
            result.get("error_message") or "no message",
        )
        configs = {entry["name"]: entry["value"] for entry in result["configs"]}
        if not configs:
            raise CheckError("DescribeConfigs broker '1' returned no configs")
        required = ("auto.create.topics.enable", "message.max.bytes")
        missing = [name for name in required if name not in configs]
        if missing:
            raise CheckError(
                f"DescribeConfigs broker '1' missing configs {missing!r} "
                f"(got {sorted(configs)!r})"
            )
        for name in required:
            value = configs[name]
            if value is None or not value:
                raise CheckError(
                    f"DescribeConfigs broker '1' config {name!r} "
                    f"has empty value {value!r}"
                )
        return (
            f"{len(configs)} configs, auto.create.topics.enable="
            f"{configs['auto.create.topics.enable']}, "
            f"message.max.bytes={configs['message.max.bytes']}, "
            f"throttle_ms={throttle_ms}"
        )

    def test_list_groups_state_filters(self) -> str:
        timestamp = time.time_ns()
        stable_group_id = f"e2e-stable-{timestamp}"
        empty_group_id = f"e2e-empty-{timestamp}"
        subscription_metadata = encode_consumer_subscription(["orders"])

        def join_member(group_id: str) -> str:
            join = parse_join_group_response(
                self._kafka_call(
                    API_JOIN_GROUP,
                    7,
                    encode_join_group_request(
                        group_id,
                        "",
                        protocols=[("range", subscription_metadata)],
                    ),
                )
            )
            if join["error_code"] == ERR_MEMBER_ID_REQUIRED:
                if not join["member_id"]:
                    raise CheckError(
                        f"JoinGroup '{group_id}' returned MEMBER_ID_REQUIRED "
                        f"without member_id"
                    )
                join = parse_join_group_response(
                    self._kafka_call(
                        API_JOIN_GROUP,
                        7,
                        encode_join_group_request(
                            group_id,
                            join["member_id"],
                            protocols=[("range", subscription_metadata)],
                        ),
                    )
                )
            self._expect_ok(join["error_code"], f"JoinGroup '{group_id}'")
            member_id = join["member_id"]
            if not member_id:
                raise CheckError(f"JoinGroup '{group_id}' returned empty member_id")
            sync = parse_sync_group_response(
                self._kafka_call(
                    API_SYNC_GROUP,
                    5,
                    encode_sync_group_request(
                        group_id,
                        join["generation_id"],
                        member_id,
                        assignments=[(member_id, encode_consumer_assignment([("orders", [0])]))],
                    ),
                )
            )
            self._expect_ok(sync["error_code"], f"SyncGroup '{group_id}'")
            return member_id

        join_member(stable_group_id)
        empty_member_id = join_member(empty_group_id)
        leave = parse_leave_group_v1_response(
            self._kafka_call(
                API_LEAVE_GROUP,
                1,
                encode_leave_group_v1_request(empty_group_id, empty_member_id),
            )
        )
        self._expect_ok(leave["error_code"], f"LeaveGroup '{empty_group_id}'")

        def list_groups(states_filter: Sequence[str]) -> List[Dict[str, Any]]:
            response = parse_list_groups_v4_response(
                self._kafka_call(
                    API_LIST_GROUPS,
                    4,
                    encode_list_groups_v4_request(states_filter),
                )
            )
            self._expect_ok(
                response["error_code"],
                f"ListGroups v4 states_filter={list(states_filter)!r}",
            )
            return response["groups"]

        stable_groups = list_groups(["Stable"])
        empty_groups = list_groups(["Empty"])
        stable_by_id = {group["group_id"]: group for group in stable_groups}
        empty_by_id = {group["group_id"]: group for group in empty_groups}
        wrong_stable = [
            group for group in stable_groups if group["group_state"] != "Stable"
        ]
        if wrong_stable:
            raise CheckError(
                f"states_filter=['Stable'] returned non-Stable groups: "
                f"{wrong_stable!r}"
            )
        wrong_empty = [
            group for group in empty_groups if group["group_state"] != "Empty"
        ]
        if wrong_empty:
            raise CheckError(
                f"states_filter=['Empty'] returned non-Empty groups: {wrong_empty!r}"
            )
        if stable_group_id not in stable_by_id:
            raise CheckError(
                f"states_filter=['Stable'] omitted '{stable_group_id}' "
                f"(got {sorted(stable_by_id)!r})"
            )
        if empty_group_id in stable_by_id:
            raise CheckError(
                f"states_filter=['Stable'] included Empty group '{empty_group_id}'"
            )
        if empty_group_id not in empty_by_id:
            raise CheckError(
                f"states_filter=['Empty'] omitted '{empty_group_id}' "
                f"(got {sorted(empty_by_id)!r})"
            )
        if stable_group_id in empty_by_id:
            raise CheckError(
                f"states_filter=['Empty'] included Stable group '{stable_group_id}'"
            )
        return (
            f"Stable={sorted(stable_by_id)!r}, Empty={sorted(empty_by_id)!r}, "
            f"states matched filters"
        )

    def test_metadata_v12_compat(self) -> str:
        body = b"\x00\x00\x00\x00\x01\x00\x00"
        response = parse_metadata_response(
            self._kafka_call(API_METADATA, 12, body),
            12,
        )
        if not response["brokers"]:
            raise CheckError("Metadata v12 response contained no brokers")
        orders = _find_one(
            response["topics"], "Metadata v12 topic 'orders'", name="orders"
        )
        self._expect_ok(orders["error_code"], "Metadata v12 'orders'")
        partition_count = len(orders["partitions"])
        if partition_count != 3:
            raise CheckError(
                f"Metadata v12 'orders' has {partition_count} partitions (expected 3)"
            )
        return (
            f"body={body.hex()}, brokers={len(response['brokers'])}, "
            f"topics={len(response['topics'])}, "
            f"orders partitions={partition_count}"
        )

    def test_http_head_health(self) -> str:
        status, reason, headers, body = self.http.raw_request(
            (
                f"HEAD /health HTTP/1.1\r\nHost: {self.config.host}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("ascii")
        )
        if status != 200 or reason != "OK":
            raise CheckError(
                f"HEAD /health returned HTTP {status} {reason} "
                f"(expected 200 OK; body={_preview(body)})"
            )
        raw_length = headers.get("content-length")
        if raw_length is None:
            raise CheckError("HEAD /health response missing Content-Length header")
        try:
            content_length = int(raw_length)
        except ValueError as exc:
            raise CheckError(
                f"HEAD /health invalid Content-Length {raw_length!r}"
            ) from exc
        if content_length <= 0:
            raise CheckError(
                f"HEAD /health Content-Length={content_length} (expected > 0)"
            )
        if body:
            raise CheckError(
                f"HEAD /health returned non-empty body ({len(body)} bytes): "
                f"{_preview(body)}"
            )
        return f"HTTP 200 OK, Content-Length={content_length}, body=0 bytes"

    def test_http_duplicate_content_length(self) -> str:
        raw = (
            f"GET /health HTTP/1.1\r\nHost: {self.config.host}\r\n"
            f"Content-Length: 0\r\nContent-Length: 0\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("ascii")
        status, reason, _, body = self.http.raw_request(raw)
        if status != 400 or reason != "Bad Request":
            raise CheckError(
                f"duplicate Content-Length returned HTTP {status} {reason} "
                f"(expected 400 Bad Request; body={_preview(body)})"
            )
        return f"HTTP 400 Bad Request, body={_preview(body)}"

    def test_http_transfer_encoding_chunked(self) -> str:
        raw = (
            f"GET /health HTTP/1.1\r\nHost: {self.config.host}\r\n"
            f"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
        ).encode("ascii")
        status, reason, _, body = self.http.raw_request(raw)
        if status != 501 or reason != "Not Implemented":
            raise CheckError(
                f"Transfer-Encoding: chunked returned HTTP {status} {reason} "
                f"(expected 501 Not Implemented; body={_preview(body)})"
            )
        return f"HTTP 501 Not Implemented, body={_preview(body)}"

    def test_acl_lifecycle(self) -> str:
        created = parse_create_acls_v3_response(
            self._kafka_call(
                API_CREATE_ACLS,
                3,
                encode_create_acls_v3_request(
                    [(2, "orders", 3, "User:e2e-alice", "*", 3, 3)]
                ),
            )
        )
        if len(created["results"]) != 1:
            raise CheckError(
                f"CreateAcls returned {len(created['results'])} results (expected 1)"
            )
        create_result = created["results"][0]
        self._expect_ok(
            create_result["error_code"],
            "CreateAcls",
            create_result.get("error_message") or "no message",
        )

        def describe() -> Dict[str, Any]:
            response = parse_describe_acls_v3_response(
                self._kafka_call(
                    API_DESCRIBE_ACLS,
                    3,
                    encode_describe_acls_v3_request(1, None, 1, None, None, 1, 1),
                )
            )
            self._expect_ok(
                response["error_code"],
                "DescribeAcls",
                response.get("error_message") or "no message",
            )
            return response

        def has_acl(response: Dict[str, Any]) -> bool:
            for resource in response["resources"]:
                if (
                    resource["resource_type"] == 2
                    and resource["resource_name"] == "orders"
                    and resource["pattern_type"] == 3
                ):
                    for acl in resource["acls"]:
                        if (
                            acl["principal"] == "User:e2e-alice"
                            and acl["host"] == "*"
                            and acl["operation"] == 3
                            and acl["permission_type"] == 3
                        ):
                            return True
            return False

        described = describe()
        if not has_acl(described):
            raise CheckError(
                "DescribeAcls did not return User:e2e-alice on orders "
                f"(got {described['resources']!r})"
            )

        deleted = parse_delete_acls_v3_response(
            self._kafka_call(
                API_DELETE_ACLS,
                3,
                encode_delete_acls_v3_request(
                    1, None, 1, "User:e2e-alice", None, 1, 1
                ),
            )
        )
        if len(deleted["filter_results"]) != 1:
            raise CheckError(
                f"DeleteAcls returned {len(deleted['filter_results'])} "
                f"filter results (expected 1)"
            )
        filter_result = deleted["filter_results"][0]
        self._expect_ok(
            filter_result["error_code"],
            "DeleteAcls filter",
            filter_result.get("error_message") or "no message",
        )
        matching = filter_result["matching_acls"]
        if len(matching) != 1:
            raise CheckError(
                f"DeleteAcls matching_acls count={len(matching)} (expected 1)"
            )
        deleted_acl = matching[0]
        self._expect_ok(
            deleted_acl["error_code"],
            "DeleteAcls matching ACL",
            deleted_acl.get("error_message") or "no message",
        )
        if (
            deleted_acl["resource_type"] != 2
            or deleted_acl["resource_name"] != "orders"
            or deleted_acl["pattern_type"] != 3
            or deleted_acl["principal"] != "User:e2e-alice"
            or deleted_acl["host"] != "*"
            or deleted_acl["operation"] != 3
            or deleted_acl["permission_type"] != 3
        ):
            raise CheckError(
                f"DeleteAcls evicted unexpected ACL {deleted_acl!r}"
            )

        after = describe()
        if has_acl(after):
            raise CheckError(
                "DescribeAcls still returned User:e2e-alice on orders after DeleteAcls"
            )
        return (
            f"created User:e2e-alice READ ALLOW on orders, "
            f"matching_acls=1 deleted, remaining_resources={len(after['resources'])}, "
            f"throttle_ms={deleted['throttle_time_ms']}"
        )

    def test_transaction_inspection(self) -> str:
        transactional_id = "e2e-txn-inspect"
        init = parse_init_producer_id_response(
            self._kafka_call(
                API_INIT_PRODUCER_ID,
                4,
                encode_init_producer_id_request(transactional_id),
            )
        )
        self._expect_ok(init["error_code"], "InitProducerId transactional")
        if init["producer_id"] < 0:
            raise CheckError(
                f"InitProducerId transactional producer_id={init['producer_id']} "
                f"(expected >= 0)"
            )
        producer_id = init["producer_id"]
        producer_epoch = init["producer_epoch"]
        try:
            added = parse_add_partitions_to_txn_v3_response(
                self._kafka_call(
                    API_ADD_PARTITIONS_TO_TXN,
                    3,
                    encode_add_partitions_to_txn_v3_request(
                        transactional_id,
                        producer_id,
                        producer_epoch,
                        [("orders", [0])],
                    ),
                )
            )
            topic_result = _find_one(
                added["results_by_topic"],
                "AddPartitionsToTxn topic 'orders'",
                name="orders",
            )
            partition_result = _find_one(
                topic_result["results"],
                "AddPartitionsToTxn orders[0]",
                partition_index=0,
            )
            self._expect_ok(
                partition_result["error_code"], "AddPartitionsToTxn orders[0]"
            )

            listed = parse_list_transactions_v0_response(
                self._kafka_call(
                    API_LIST_TRANSACTIONS,
                    0,
                    encode_list_transactions_v0_request(["Ongoing"]),
                )
            )
            self._expect_ok(listed["error_code"], "ListTransactions")
            if listed["unknown_state_filters"]:
                raise CheckError(
                    f"ListTransactions unknown_state_filters="
                    f"{listed['unknown_state_filters']!r}"
                )
            listed_match = None
            for state in listed["transaction_states"]:
                if state["transactional_id"] == transactional_id:
                    listed_match = state
                    break
            if listed_match is None:
                names = [
                    state["transactional_id"]
                    for state in listed["transaction_states"]
                ]
                raise CheckError(
                    f"ListTransactions state_filters=['Ongoing'] omitted "
                    f"{transactional_id!r} (got {names!r})"
                )
            if listed_match["transaction_state"] != "Ongoing":
                raise CheckError(
                    f"ListTransactions {transactional_id!r} state="
                    f"{listed_match['transaction_state']!r} (expected 'Ongoing')"
                )
            if listed_match["producer_id"] != producer_id:
                raise CheckError(
                    f"ListTransactions {transactional_id!r} producer_id="
                    f"{listed_match['producer_id']} (expected {producer_id})"
                )

            described = parse_describe_transactions_v0_response(
                self._kafka_call(
                    API_DESCRIBE_TRANSACTIONS,
                    0,
                    encode_describe_transactions_v0_request([transactional_id]),
                )
            )
            state = _find_one(
                described["transaction_states"],
                f"DescribeTransactions {transactional_id!r}",
                transactional_id=transactional_id,
            )
            self._expect_ok(
                state["error_code"],
                f"DescribeTransactions {transactional_id!r}",
            )
            if state["transaction_state"] != "Ongoing":
                raise CheckError(
                    f"DescribeTransactions {transactional_id!r} "
                    f"transaction_state={state['transaction_state']!r} "
                    f"(expected 'Ongoing')"
                )
            orders = _find_one(
                state["topics"],
                "DescribeTransactions topic 'orders'",
                topic="orders",
            )
            if 0 not in orders["partitions"]:
                raise CheckError(
                    f"DescribeTransactions {transactional_id!r} orders partitions="
                    f"{orders['partitions']!r} (expected to contain 0)"
                )
            summary = (
                f"producer_id={producer_id}, epoch={producer_epoch}, "
                f"ListTransactions matched Ongoing, "
                f"DescribeTransactions state=Ongoing orders[0] present"
            )
        finally:
            ended = parse_end_txn_v3_response(
                self._kafka_call(
                    API_END_TXN,
                    3,
                    encode_end_txn_v3_request(
                        transactional_id,
                        producer_id,
                        producer_epoch,
                        False,
                    ),
                )
            )
            self._expect_ok(ended["error_code"], "EndTxn abort")
        return f"{summary}, EndTxn abort committed=False"

    def test_describe_log_dirs(self) -> str:
        response = parse_describe_log_dirs_v4_response(
            self._kafka_call(
                API_DESCRIBE_LOG_DIRS,
                4,
                encode_describe_log_dirs_v4_request([("orders", [0])]),
            )
        )
        self._expect_ok(response["error_code"], "DescribeLogDirs")
        results = response["results"]
        if not results:
            raise CheckError("DescribeLogDirs returned no log dir results")
        matching_result = None
        matching_topic = None
        for result in results:
            for topic in result["topics"]:
                if topic["name"] == "orders":
                    matching_result = result
                    matching_topic = topic
                    break
            if matching_topic is not None:
                break
        if matching_result is None or matching_topic is None:
            raise CheckError(
                f"DescribeLogDirs results missing topic 'orders' (got {results!r})"
            )
        self._expect_ok(matching_result["error_code"], "DescribeLogDirs result")
        if not matching_result["log_dir"]:
            raise CheckError("DescribeLogDirs result has an empty log_dir")
        partition = _find_one(
            matching_topic["partitions"],
            "DescribeLogDirs orders[0]",
            partition_index=0,
        )
        if partition["partition_size"] <= 0:
            raise CheckError(
                f"DescribeLogDirs orders[0] partition_size="
                f"{partition['partition_size']} (expected > 0)"
            )
        return (
            f"{len(results)} log dir(s), "
            f"log_dir={matching_result['log_dir']!r}, "
            f"orders[0] partition_size={partition['partition_size']}"
        )

    def test_quota_lifecycle(self) -> str:
        client_id = "e2e-quota-client"
        quota_value = 1048576.0

        def alter(remove: bool) -> Dict[str, Any]:
            response = parse_alter_client_quotas_v1_response(
                self._kafka_call(
                    API_ALTER_CLIENT_QUOTAS,
                    1,
                    encode_alter_client_quotas_v1_request(
                        client_id,
                        "producer_byte_rate",
                        0.0 if remove else quota_value,
                        remove=remove,
                    ),
                )
            )
            entries = response["entries"]
            if len(entries) != 1:
                raise CheckError(
                    f"AlterClientQuotas remove={remove} returned "
                    f"{len(entries)} entries (expected 1)"
                )
            entry = entries[0]
            self._expect_ok(
                entry["error_code"],
                f"AlterClientQuotas remove={remove}",
                entry.get("error_message") or "no message",
            )
            return entry

        def describe() -> List[Dict[str, Any]]:
            response = parse_describe_client_quotas_v1_response(
                self._kafka_call(
                    API_DESCRIBE_CLIENT_QUOTAS,
                    1,
                    encode_describe_client_quotas_v1_request(
                        [("client-id", 0, client_id)], strict=True
                    ),
                )
            )
            self._expect_ok(
                response["error_code"],
                "DescribeClientQuotas",
                response.get("error_message") or "no message",
            )
            entries = response["entries"]
            return entries if entries is not None else []

        alter(False)
        try:
            entries = describe()
            found_value = None
            for entry in entries:
                has_client = any(
                    entity["entity_type"] == "client-id"
                    and entity["entity_name"] == client_id
                    for entity in entry["entity"]
                )
                if not has_client:
                    continue
                for value in entry["values"]:
                    if value["key"] == "producer_byte_rate":
                        found_value = value["value"]
                        break
                if found_value is not None:
                    break
            if found_value is None:
                raise CheckError(
                    f"DescribeClientQuotas did not return producer_byte_rate for "
                    f"client-id={client_id!r} (entries={entries!r})"
                )
            if found_value != quota_value:
                raise CheckError(
                    f"DescribeClientQuotas producer_byte_rate={found_value!r} "
                    f"(expected {quota_value!r})"
                )
        finally:
            alter(True)
        cleanup_entries = describe()
        if cleanup_entries:
            raise CheckError(
                f"DescribeClientQuotas still returned entries after remove: "
                f"{cleanup_entries!r}"
            )
        return (
            f"client-id={client_id!r} producer_byte_rate={found_value}, "
            f"removed and cleanup verified"
        )

    def test_producers_and_topic_partitions(self) -> str:
        if self.producer_id is None:
            raise CheckError(
                "no producer id available: InitProducerId check did not succeed"
            )
        producer_id = self.producer_id
        batch = build_record_batch(
            [(b"describe-producer", b"active")],
            producer_id=producer_id,
            producer_epoch=0,
            base_sequence=0,
        )
        produced = self._produce("orders", 0, batch)
        if produced["error_code"] != 0:
            raise CheckError(
                f"idempotent produce for DescribeProducers: "
                f"error_code={produced['error_code']} "
                f"(expected 0, error_message={produced.get('error_message')!r})"
            )

        producers = parse_describe_producers_v0_response(
            self._kafka_call(
                API_DESCRIBE_PRODUCERS,
                0,
                encode_describe_producers_v0_request([("orders", [0])]),
            )
        )
        producer_topic = _find_one(
            producers["topics"], "DescribeProducers topic 'orders'", name="orders"
        )
        producer_partition = _find_one(
            producer_topic["partitions"],
            "DescribeProducers orders[0]",
            partition_index=0,
        )
        self._expect_ok(
            producer_partition["error_code"],
            "DescribeProducers orders[0]",
            producer_partition.get("error_message") or "no message",
        )
        active = producer_partition["active_producers"]
        if not active:
            raise CheckError(
                "DescribeProducers orders[0] returned no active producers"
            )
        if not any(entry["producer_id"] == producer_id for entry in active):
            raise CheckError(
                f"DescribeProducers orders[0] active producers missing "
                f"producer_id {producer_id} (got {active!r})"
            )

        first_page = parse_describe_topic_partitions_v0_response(
            self._kafka_call(
                API_DESCRIBE_TOPIC_PARTITIONS,
                0,
                encode_describe_topic_partitions_v0_request(
                    ["orders"], response_partition_limit=2
                ),
            )
        )
        first_topic = _find_one(
            first_page["topics"],
            "DescribeTopicPartitions page 1 topic 'orders'",
            name="orders",
        )
        self._expect_ok(
            first_topic["error_code"], "DescribeTopicPartitions page 1 'orders'"
        )
        first_partitions = first_topic["partitions"]
        if len(first_partitions) != 2:
            raise CheckError(
                f"DescribeTopicPartitions page 1 returned "
                f"{len(first_partitions)} partitions (expected 2, got "
                f"{[p['partition_index'] for p in first_partitions]!r})"
            )
        next_cursor = first_page["next_cursor"]
        if next_cursor is None:
            raise CheckError(
                "DescribeTopicPartitions page 1 returned null next_cursor "
                "(expected non-null)"
            )

        second_page = parse_describe_topic_partitions_v0_response(
            self._kafka_call(
                API_DESCRIBE_TOPIC_PARTITIONS,
                0,
                encode_describe_topic_partitions_v0_request(
                    ["orders"],
                    response_partition_limit=2,
                    cursor=next_cursor,
                ),
            )
        )
        second_topic = _find_one(
            second_page["topics"],
            "DescribeTopicPartitions page 2 topic 'orders'",
            name="orders",
        )
        self._expect_ok(
            second_topic["error_code"], "DescribeTopicPartitions page 2 'orders'"
        )
        second_partition = _find_one(
            second_topic["partitions"],
            "DescribeTopicPartitions page 2 orders[2]",
            partition_index=2,
        )
        self._expect_ok(
            second_partition["error_code"],
            "DescribeTopicPartitions page 2 orders[2]",
        )
        if second_page["next_cursor"] is not None:
            raise CheckError(
                f"DescribeTopicPartitions page 2 next_cursor="
                f"{second_page['next_cursor']!r} (expected None)"
            )
        return (
            f"active producer_id={producer_id} on orders[0], "
            f"page1 partitions={[p['partition_index'] for p in first_partitions]}, "
            f"page2 partitions="
            f"{[p['partition_index'] for p in second_topic['partitions']]}, "
            f"next_cursor=None"
        )

    def test_offset_for_leader_epoch(self) -> str:
        response = parse_offset_for_leader_epoch_v4_response(
            self._kafka_call(
                API_OFFSET_FOR_LEADER_EPOCH,
                4,
                encode_offset_for_leader_epoch_v4_request(
                    [
                        ("orders", [(0, 0, 0)]),
                        ("e2e-missing-topic", [(0, 0, 0)]),
                    ]
                ),
            )
        )
        orders_topic = _find_one(
            response["topics"],
            "OffsetForLeaderEpoch topic 'orders'",
            topic="orders",
        )
        orders_partition = _find_one(
            orders_topic["partitions"],
            "OffsetForLeaderEpoch orders[0]",
            partition=0,
        )
        self._expect_ok(
            orders_partition["error_code"], "OffsetForLeaderEpoch orders[0]"
        )
        if orders_partition["leader_epoch"] != 0:
            raise CheckError(
                f"OffsetForLeaderEpoch orders[0] leader_epoch="
                f"{orders_partition['leader_epoch']} (expected 0)"
            )
        if orders_partition["end_offset"] < 1:
            raise CheckError(
                f"OffsetForLeaderEpoch orders[0] end_offset="
                f"{orders_partition['end_offset']} (expected >= 1)"
            )
        missing_topic = _find_one(
            response["topics"],
            "OffsetForLeaderEpoch topic 'e2e-missing-topic'",
            topic="e2e-missing-topic",
        )
        missing_partition = _find_one(
            missing_topic["partitions"],
            "OffsetForLeaderEpoch e2e-missing-topic[0]",
            partition=0,
        )
        if missing_partition["error_code"] != ERR_UNKNOWN_TOPIC_OR_PARTITION:
            raise CheckError(
                f"OffsetForLeaderEpoch unknown topic error_code="
                f"{missing_partition['error_code']} "
                f"(expected {ERR_UNKNOWN_TOPIC_OR_PARTITION})"
            )
        return (
            f"orders[0] leader_epoch=0 "
            f"end_offset={orders_partition['end_offset']}, "
            f"unknown topic error_code={ERR_UNKNOWN_TOPIC_OR_PARTITION}"
        )

    def test_elect_leaders(self) -> str:
        response = parse_elect_leaders_v2_response(
            self._kafka_call(
                API_ELECT_LEADERS,
                2,
                encode_elect_leaders_v2_request(
                    [("orders", [0]), ("e2e-missing-topic", [0])]
                ),
            )
        )
        self._expect_ok(response["error_code"], "ElectLeaders top-level")
        orders_topic = _find_one(
            response["replica_election_results"],
            "ElectLeaders topic 'orders'",
            topic="orders",
        )
        orders_partition = _find_one(
            orders_topic["partition_result"],
            "ElectLeaders orders[0]",
            partition_id=0,
        )
        self._expect_ok(
            orders_partition["error_code"],
            "ElectLeaders orders[0]",
            orders_partition.get("error_message") or "no message",
        )
        missing_topic = _find_one(
            response["replica_election_results"],
            "ElectLeaders topic 'e2e-missing-topic'",
            topic="e2e-missing-topic",
        )
        missing_partition = _find_one(
            missing_topic["partition_result"],
            "ElectLeaders e2e-missing-topic[0]",
            partition_id=0,
        )
        if missing_partition["error_code"] != ERR_UNKNOWN_TOPIC_OR_PARTITION:
            raise CheckError(
                f"ElectLeaders unknown topic error_code="
                f"{missing_partition['error_code']} "
                f"(expected {ERR_UNKNOWN_TOPIC_OR_PARTITION})"
            )
        return (
            f"orders[0] error_code=0, unknown topic "
            f"error_code={ERR_UNKNOWN_TOPIC_OR_PARTITION}"
        )

    def test_partition_reassignments(self) -> str:
        altered = parse_alter_partition_reassignments_v0_response(
            self._kafka_call(
                API_ALTER_PARTITION_REASSIGNMENTS,
                0,
                encode_alter_partition_reassignments_v0_request(
                    [("orders", [(0, [1]), (1, [99])])]
                ),
            )
        )
        self._expect_ok(
            altered["error_code"],
            "AlterPartitionReassignments top-level",
            altered.get("error_message") or "no message",
        )
        orders = _find_one(
            altered["responses"],
            "AlterPartitionReassignments topic 'orders'",
            name="orders",
        )
        valid_partition = _find_one(
            orders["partitions"],
            "AlterPartitionReassignments orders[0]",
            partition_index=0,
        )
        self._expect_ok(
            valid_partition["error_code"],
            "AlterPartitionReassignments orders[0] replicas=[1]",
            valid_partition.get("error_message") or "no message",
        )
        invalid_partition = _find_one(
            orders["partitions"],
            "AlterPartitionReassignments orders[1]",
            partition_index=1,
        )
        if invalid_partition["error_code"] != ERR_INVALID_REPLICA_ASSIGNMENT:
            raise CheckError(
                f"AlterPartitionReassignments orders[1] replicas=[99] "
                f"error_code={invalid_partition['error_code']} "
                f"(expected {ERR_INVALID_REPLICA_ASSIGNMENT})"
            )
        listed = parse_list_partition_reassignments_v0_response(
            self._kafka_call(
                API_LIST_PARTITION_REASSIGNMENTS,
                0,
                encode_list_partition_reassignments_v0_request(None),
            )
        )
        self._expect_ok(
            listed["error_code"],
            "ListPartitionReassignments",
            listed.get("error_message") or "no message",
        )
        if listed["topics"] != []:
            raise CheckError(
                f"ListPartitionReassignments topics={listed['topics']!r} "
                f"(expected [])"
            )
        return (
            f"replicas=[1] error_code=0, replicas=[99] "
            f"error_code={ERR_INVALID_REPLICA_ASSIGNMENT}, "
            f"ListPartitionReassignments topics=[]"
        )

    def test_scram_credentials(self) -> str:
        username = "e2e-scram-user"
        salt = bytes(range(1, 17))
        salted_password = bytes(range(1, 33))
        upserted = parse_alter_user_scram_credentials_v0_response(
            self._kafka_call(
                API_ALTER_USER_SCRAM_CREDENTIALS,
                0,
                encode_alter_user_scram_credentials_v0_request(
                    upsertions=[(username, 1, 4096, salt, salted_password)]
                ),
            )
        )
        upsert_result = _find_one(
            upserted["results"],
            f"AlterUserScramCredentials upsert {username!r}",
            user=username,
        )
        self._expect_ok(
            upsert_result["error_code"],
            f"AlterUserScramCredentials upsert {username!r}",
            upsert_result.get("error_message") or "no message",
        )
        described = parse_describe_user_scram_credentials_v0_response(
            self._kafka_call(
                API_DESCRIBE_USER_SCRAM_CREDENTIALS,
                0,
                encode_describe_user_scram_credentials_v0_request([username]),
            )
        )
        self._expect_ok(
            described["error_code"],
            "DescribeUserScramCredentials top-level",
            described.get("error_message") or "no message",
        )
        described_result = _find_one(
            described["results"],
            f"DescribeUserScramCredentials {username!r}",
            user=username,
        )
        self._expect_ok(
            described_result["error_code"],
            f"DescribeUserScramCredentials {username!r}",
            described_result.get("error_message") or "no message",
        )
        matching_infos = [
            info
            for info in described_result["credential_infos"]
            if info["mechanism"] == 1 and info["iterations"] == 4096
        ]
        if not matching_infos:
            raise CheckError(
                f"DescribeUserScramCredentials {username!r} credential_infos="
                f"{described_result['credential_infos']!r} "
                f"(expected mechanism=1 iterations=4096)"
            )
        deleted = parse_alter_user_scram_credentials_v0_response(
            self._kafka_call(
                API_ALTER_USER_SCRAM_CREDENTIALS,
                0,
                encode_alter_user_scram_credentials_v0_request(
                    deletions=[(username, 1)]
                ),
            )
        )
        delete_result = _find_one(
            deleted["results"],
            f"AlterUserScramCredentials delete {username!r}",
            user=username,
        )
        self._expect_ok(
            delete_result["error_code"],
            f"AlterUserScramCredentials delete {username!r}",
            delete_result.get("error_message") or "no message",
        )
        after = parse_describe_user_scram_credentials_v0_response(
            self._kafka_call(
                API_DESCRIBE_USER_SCRAM_CREDENTIALS,
                0,
                encode_describe_user_scram_credentials_v0_request([username]),
            )
        )
        self._expect_ok(
            after["error_code"],
            "DescribeUserScramCredentials top-level after delete",
            after.get("error_message") or "no message",
        )
        after_result = _find_one(
            after["results"],
            f"DescribeUserScramCredentials {username!r} after delete",
            user=username,
        )
        if after_result["error_code"] != ERR_RESOURCE_NOT_FOUND:
            raise CheckError(
                f"DescribeUserScramCredentials {username!r} after delete "
                f"error_code={after_result['error_code']} "
                f"(expected {ERR_RESOURCE_NOT_FOUND})"
            )
        return (
            f"upserted {username!r} mechanism=1 iterations=4096, "
            f"described ok, deleted, after delete "
            f"error_code={ERR_RESOURCE_NOT_FOUND}"
        )

    def test_describe_quorum(self) -> str:
        response = parse_describe_quorum_v2_response(
            self._kafka_call(
                API_DESCRIBE_QUORUM,
                2,
                encode_describe_quorum_v2_request([("__cluster_metadata", [0])]),
            )
        )
        self._expect_ok(
            response["error_code"],
            "DescribeQuorum top-level",
            response.get("error_message") or "no message",
        )
        metadata_topic = _find_one(
            response["topics"],
            "DescribeQuorum topic '__cluster_metadata'",
            topic_name="__cluster_metadata",
        )
        partition = _find_one(
            metadata_topic["partitions"],
            "DescribeQuorum __cluster_metadata[0]",
            partition_index=0,
        )
        self._expect_ok(
            partition["error_code"],
            "DescribeQuorum __cluster_metadata[0]",
            partition.get("error_message") or "no message",
        )
        if partition["leader_id"] != 1:
            raise CheckError(
                f"DescribeQuorum __cluster_metadata[0] leader_id="
                f"{partition['leader_id']} (expected 1)"
            )
        if not any(
            voter["replica_id"] == 1 for voter in partition["current_voters"]
        ):
            raise CheckError(
                f"DescribeQuorum __cluster_metadata[0] current_voters="
                f"{partition['current_voters']!r} (expected node 1)"
            )
        node = _find_one(response["nodes"], "DescribeQuorum node 1", node_id=1)
        matching_listeners = [
            listener
            for listener in node["listeners"]
            if listener["host"] == self.config.host
            and listener["port"] == self.config.kafka_port
        ]
        if not matching_listeners:
            raise CheckError(
                f"DescribeQuorum node 1 listeners={node['listeners']!r} missing "
                f"host={self.config.host!r} port={self.config.kafka_port}"
            )
        listener = matching_listeners[0]
        return (
            f"leader_id=1, current_voters={len(partition['current_voters'])}, "
            f"listener={listener['name']} {listener['host']}:{listener['port']}"
        )

    def test_consumer_group_describe(self) -> str:
        missing_group_id = "e2e-missing-group"
        response = parse_consumer_group_describe_v1_response(
            self._kafka_call(
                API_CONSUMER_GROUP_DESCRIBE,
                1,
                encode_consumer_group_describe_v1_request(
                    ["e2e-group", missing_group_id],
                    include_authorized_operations=True,
                ),
            )
        )
        described = _find_one(
            response["groups"],
            "ConsumerGroupDescribe 'e2e-group'",
            group_id="e2e-group",
        )
        self._expect_ok(
            described["error_code"],
            "ConsumerGroupDescribe 'e2e-group'",
            described.get("error_message") or "no message",
        )
        valid_states = {
            "Empty",
            "Stable",
            "Dead",
            "PreparingRebalance",
            "CompletingRebalance",
            "Assigning",
            "Reconciling",
        }
        if described["group_state"] not in valid_states:
            raise CheckError(
                f"ConsumerGroupDescribe 'e2e-group' group_state="
                f"{described['group_state']!r} (expected one of "
                f"{sorted(valid_states)!r})"
            )
        missing = _find_one(
            response["groups"],
            f"ConsumerGroupDescribe {missing_group_id!r}",
            group_id=missing_group_id,
        )
        if missing["error_code"] != ERR_GROUP_ID_NOT_FOUND:
            raise CheckError(
                f"ConsumerGroupDescribe {missing_group_id!r} error_code="
                f"{missing['error_code']} (expected {ERR_GROUP_ID_NOT_FOUND})"
            )
        return (
            f"e2e-group state={described['group_state']} "
            f"members={len(described['members'])}, unknown group "
            f"error_code={ERR_GROUP_ID_NOT_FOUND}"
        )

    def test_telemetry(self) -> str:
        zero_uuid = b"\x00" * 16
        subscriptions = parse_get_telemetry_subscriptions_v0_response(
            self._kafka_call(
                API_GET_TELEMETRY_SUBSCRIPTIONS,
                0,
                encode_get_telemetry_subscriptions_v0_request(zero_uuid),
            )
        )
        self._expect_ok(
            subscriptions["error_code"], "GetTelemetrySubscriptions"
        )
        client_instance_id = subscriptions["client_instance_id"]
        if client_instance_id == zero_uuid:
            raise CheckError(
                "GetTelemetrySubscriptions returned an all-zero client_instance_id"
            )
        if subscriptions["subscription_id"] != 1:
            raise CheckError(
                f"GetTelemetrySubscriptions subscription_id="
                f"{subscriptions['subscription_id']} (expected 1)"
            )
        pushed = parse_push_telemetry_v0_response(
            self._kafka_call(
                API_PUSH_TELEMETRY,
                0,
                encode_push_telemetry_v0_request(
                    client_instance_id,
                    subscriptions["subscription_id"],
                    terminating=False,
                    compression_type=0,
                    metrics=b"",
                ),
            )
        )
        self._expect_ok(pushed["error_code"], "PushTelemetry")
        return (
            f"client_instance_id={client_instance_id.hex()}, "
            f"subscription_id={subscriptions['subscription_id']}, "
            f"push error_code=0"
        )

    def test_share_group_describe(self) -> str:
        missing_group_id = "e2e-missing-share-group"
        response = parse_share_group_describe_v0_response(
            self._kafka_call(
                API_SHARE_GROUP_DESCRIBE,
                0,
                encode_share_group_describe_v0_request(
                    [missing_group_id], include_authorized_operations=True
                ),
            )
        )
        group = _find_one(
            response["groups"],
            f"ShareGroupDescribe {missing_group_id!r}",
            group_id=missing_group_id,
        )
        if group["error_code"] != ERR_GROUP_ID_NOT_FOUND:
            raise CheckError(
                f"ShareGroupDescribe {missing_group_id!r} error_code="
                f"{group['error_code']} (expected {ERR_GROUP_ID_NOT_FOUND})"
            )
        if group["group_state"] != "" or group["members"] != []:
            raise CheckError(
                f"ShareGroupDescribe {missing_group_id!r} unexpected body "
                f"group_state={group['group_state']!r} "
                f"members={group['members']!r}"
            )
        return (
            f"unknown share group error_code={ERR_GROUP_ID_NOT_FOUND}, "
            f"wire roundtrip ok, throttle_ms={response['throttle_time_ms']}"
        )

    def test_delegation_token_lifecycle(self) -> str:
        owner_type = "User"
        owner_name = "e2e-delegation-owner"
        renewer = ("User", "e2e-delegation-renewer")
        created = parse_create_delegation_token_v3_response(
            self._kafka_call(
                API_CREATE_DELEGATION_TOKEN,
                3,
                encode_create_delegation_token_v3_request(
                    owner_type,
                    owner_name,
                    [renewer],
                    60000,
                ),
            )
        )
        self._expect_ok(created["error_code"], "CreateDelegationToken")
        if (
            created["principal_type"] != owner_type
            or created["principal_name"] != owner_name
        ):
            raise CheckError(
                f"CreateDelegationToken owner mismatch: "
                f"{created['principal_type']}/{created['principal_name']}"
            )
        if not created["token_id"]:
            raise CheckError("CreateDelegationToken returned an empty token_id")
        if len(created["hmac"]) != 32:
            raise CheckError(
                f"CreateDelegationToken hmac length={len(created['hmac'])} "
                f"(expected 32)"
            )
        expected_expiry = created["issue_timestamp_ms"] + 60000
        if created["expiry_timestamp_ms"] != expected_expiry:
            raise CheckError(
                f"CreateDelegationToken expiry={created['expiry_timestamp_ms']} "
                f"(expected {expected_expiry})"
            )
        token_id = created["token_id"]
        hmac = created["hmac"]
        described = parse_describe_delegation_token_v3_response(
            self._kafka_call(
                API_DESCRIBE_DELEGATION_TOKEN,
                3,
                encode_describe_delegation_token_v3_request(None),
            )
        )
        self._expect_ok(described["error_code"], "DescribeDelegationToken")
        described_token = _find_one(
            described["tokens"],
            f"DescribeDelegationToken token {token_id}",
            token_id=token_id,
        )
        if described_token["hmac"] != hmac:
            raise CheckError("DescribeDelegationToken hmac mismatch")
        if (
            described_token["principal_type"] != owner_type
            or described_token["principal_name"] != owner_name
        ):
            raise CheckError("DescribeDelegationToken owner mismatch")
        expected_renewer = {
            "principal_type": renewer[0],
            "principal_name": renewer[1],
        }
        if expected_renewer not in described_token["renewers"]:
            raise CheckError(
                f"DescribeDelegationToken renewers="
                f"{described_token['renewers']!r} missing {expected_renewer!r}"
            )
        if described_token["expiry_timestamp"] != created["expiry_timestamp_ms"]:
            raise CheckError(
                f"DescribeDelegationToken expiry="
                f"{described_token['expiry_timestamp']} "
                f"(expected {created['expiry_timestamp_ms']})"
            )
        renewed = parse_renew_delegation_token_v2_response(
            self._kafka_call(
                API_RENEW_DELEGATION_TOKEN,
                2,
                encode_renew_delegation_token_v2_request(hmac, 30000),
            )
        )
        self._expect_ok(renewed["error_code"], "RenewDelegationToken")
        if renewed["expiry_timestamp_ms"] <= 0:
            raise CheckError(
                f"RenewDelegationToken expiry_timestamp_ms="
                f"{renewed['expiry_timestamp_ms']}"
            )
        if renewed["expiry_timestamp_ms"] > created["max_timestamp_ms"]:
            raise CheckError(
                f"RenewDelegationToken expiry={renewed['expiry_timestamp_ms']} "
                f"exceeds max={created['max_timestamp_ms']}"
            )
        expired = parse_expire_delegation_token_v2_response(
            self._kafka_call(
                API_EXPIRE_DELEGATION_TOKEN,
                2,
                encode_expire_delegation_token_v2_request(hmac, -1),
            )
        )
        self._expect_ok(expired["error_code"], "ExpireDelegationToken")
        if expired["expiry_timestamp_ms"] != -1:
            raise CheckError(
                f"ExpireDelegationToken expiry_timestamp_ms="
                f"{expired['expiry_timestamp_ms']} (expected -1)"
            )
        after = parse_describe_delegation_token_v3_response(
            self._kafka_call(
                API_DESCRIBE_DELEGATION_TOKEN,
                3,
                encode_describe_delegation_token_v3_request(
                    [(owner_type, owner_name)]
                ),
            )
        )
        self._expect_ok(after["error_code"], "DescribeDelegationToken after expire")
        remaining = [
            token
            for token in after["tokens"]
            if token["token_id"] == token_id or token["hmac"] == hmac
        ]
        if remaining:
            raise CheckError(
                f"expired delegation token {token_id} still present in "
                f"DescribeDelegationToken"
            )
        return (
            f"token_id={token_id}, hmac_len={len(hmac)}, "
            f"renewed_expiry_ms={renewed['expiry_timestamp_ms']}, removed=true"
        )

    def test_list_client_metrics_resources(self) -> str:
        response = parse_list_client_metrics_resources_v0_response(
            self._kafka_call(
                API_LIST_CLIENT_METRICS_RESOURCES,
                0,
                encode_list_client_metrics_resources_v0_request(),
            )
        )
        self._expect_ok(response["error_code"], "ListClientMetricsResources")
        if response["throttle_time_ms"] != 0:
            raise CheckError(
                f"ListClientMetricsResources throttle_time_ms="
                f"{response['throttle_time_ms']} (expected 0)"
            )
        if response["client_metrics_resources"]:
            raise CheckError(
                f"ListClientMetricsResources resources="
                f"{response['client_metrics_resources']!r} (expected [])"
            )
        return "error_code=0, resources=[], throttle_ms=0"

    def test_raft_voters(self) -> str:
        voter_id = 2
        directory_id = bytes(range(16))
        listeners = (("PLAINTEXT", "127.0.0.1", 9092),)
        add_request = encode_add_raft_voter_v0_request(
            voter_id,
            voter_directory_id=directory_id,
            listeners=listeners,
        )
        added = parse_add_raft_voter_v0_response(
            self._kafka_call(API_ADD_RAFT_VOTER, 0, add_request)
        )
        if self.config.fixed_voters:
            if added["error_code"] != 42:
                raise CheckError(f"AddRaftVoter error_code={added['error_code']} (expected 42, as this server has none)")
            return "refused, as it should be"
        self._expect_ok(added["error_code"], "AddRaftVoter id=2")
        duplicate = parse_add_raft_voter_v0_response(
            self._kafka_call(API_ADD_RAFT_VOTER, 0, add_request)
        )
        if duplicate["error_code"] != ERR_DUPLICATE_VOTER:
            raise CheckError(
                f"AddRaftVoter duplicate error_code={duplicate['error_code']} "
                f"(expected {ERR_DUPLICATE_VOTER})"
            )
        remove_request = encode_remove_raft_voter_v0_request(
            voter_id, voter_directory_id=directory_id
        )
        removed = parse_remove_raft_voter_v0_response(
            self._kafka_call(API_REMOVE_RAFT_VOTER, 0, remove_request)
        )
        self._expect_ok(removed["error_code"], "RemoveRaftVoter id=2")
        missing = parse_remove_raft_voter_v0_response(
            self._kafka_call(API_REMOVE_RAFT_VOTER, 0, remove_request)
        )
        if missing["error_code"] != ERR_VOTER_NOT_FOUND:
            raise CheckError(
                f"RemoveRaftVoter missing error_code={missing['error_code']} "
                f"(expected {ERR_VOTER_NOT_FOUND})"
            )
        for label, response in (
            ("AddRaftVoter", added),
            ("RemoveRaftVoter", removed),
        ):
            if response["error_message"] is not None:
                raise CheckError(
                    f"{label} error_message={response['error_message']!r} "
                    f"(expected None)"
                )
        return (
            f"add id=2 error_code=0, duplicate error_code={duplicate['error_code']}, "
            f"remove id=2 error_code=0, missing error_code={missing['error_code']}"
        )

    def test_share_group_offsets(self) -> str:
        group_id = "e2e-share-offsets-group"
        topic = "orders"
        partition = 0
        start_offset = 2
        heartbeat = parse_share_group_heartbeat_v0_response(
            self._kafka_call(
                API_SHARE_GROUP_HEARTBEAT,
                0,
                encode_share_group_heartbeat_v0_request(
                    group_id,
                    subscribed_topic_names=[topic],
                ),
            )
        )
        self._expect_ok(
            heartbeat["error_code"],
            "ShareGroupHeartbeat",
            heartbeat.get("error_message"),
        )
        altered = parse_alter_share_group_offsets_v0_response(
            self._kafka_call(
                API_ALTER_SHARE_GROUP_OFFSETS,
                0,
                encode_alter_share_group_offsets_v0_request(
                    group_id,
                    topic,
                    [(partition, start_offset)],
                ),
            )
        )
        self._expect_ok(
            altered["error_code"],
            "AlterShareGroupOffsets",
            altered.get("error_message"),
        )
        altered_topic = _find_one(
            altered["responses"],
            f"AlterShareGroupOffsets {topic}",
            topic_name=topic,
        )
        altered_partition = _find_one(
            altered_topic["partitions"],
            f"AlterShareGroupOffsets {topic}[{partition}]",
            partition_index=partition,
        )
        self._expect_ok(
            altered_partition["error_code"],
            f"AlterShareGroupOffsets {topic}[{partition}]",
            altered_partition.get("error_message"),
        )
        described = parse_describe_share_group_offsets_v0_response(
            self._kafka_call(
                API_DESCRIBE_SHARE_GROUP_OFFSETS,
                0,
                encode_describe_share_group_offsets_v0_request(
                    [(group_id, [(topic, [partition])])]
                ),
            )
        )
        group = _find_one(
            described["groups"],
            f"DescribeShareGroupOffsets {group_id}",
            group_id=group_id,
        )
        described_topic = _find_one(
            group["responses"],
            f"DescribeShareGroupOffsets {topic}",
            topic_name=topic,
        )
        described_partition = _find_one(
            described_topic["partitions"],
            f"DescribeShareGroupOffsets {topic}[{partition}]",
            partition_index=partition,
        )
        self._expect_ok(
            described_partition["error_code"],
            f"DescribeShareGroupOffsets {topic}[{partition}]",
            described_partition.get("error_message"),
        )
        if described_partition["start_offset"] != start_offset:
            raise CheckError(
                f"DescribeShareGroupOffsets {topic}[{partition}] start_offset="
                f"{described_partition['start_offset']} (expected {start_offset})"
            )
        if altered_topic["topic_id"] != described_topic["topic_id"]:
            raise CheckError(
                "ShareGroupOffsets topic_id mismatch between alter and describe"
            )
        deleted = parse_delete_share_group_offsets_v0_response(
            self._kafka_call(
                API_DELETE_SHARE_GROUP_OFFSETS,
                0,
                encode_delete_share_group_offsets_v0_request(group_id, [topic]),
            )
        )
        self._expect_ok(
            deleted["error_code"],
            "DeleteShareGroupOffsets",
            deleted.get("error_message"),
        )
        deleted_topic = _find_one(
            deleted["responses"],
            f"DeleteShareGroupOffsets {topic}",
            topic_name=topic,
        )
        self._expect_ok(
            deleted_topic["error_code"],
            f"DeleteShareGroupOffsets {topic}",
            deleted_topic.get("error_message"),
        )
        if deleted_topic["topic_id"] != described_topic["topic_id"]:
            raise CheckError(
                "ShareGroupOffsets topic_id mismatch between describe and delete"
            )
        after = parse_describe_share_group_offsets_v0_response(
            self._kafka_call(
                API_DESCRIBE_SHARE_GROUP_OFFSETS,
                0,
                encode_describe_share_group_offsets_v0_request(
                    [(group_id, [(topic, [partition])])]
                ),
            )
        )
        after_group = _find_one(
            after["groups"],
            f"DescribeShareGroupOffsets after delete {group_id}",
            group_id=group_id,
        )
        after_topic = _find_one(
            after_group["responses"],
            f"DescribeShareGroupOffsets after delete {topic}",
            topic_name=topic,
        )
        after_partition = _find_one(
            after_topic["partitions"],
            f"DescribeShareGroupOffsets after delete {topic}[{partition}]",
            partition_index=partition,
        )
        self._expect_ok(
            after_partition["error_code"],
            f"DescribeShareGroupOffsets after delete {topic}[{partition}]",
            after_partition.get("error_message"),
        )
        if after_partition["start_offset"] != 0:
            raise CheckError(
                f"DescribeShareGroupOffsets after delete {topic}[{partition}] "
                f"start_offset={after_partition['start_offset']} (expected 0)"
            )
        return (
            f"{group_id}/{topic}[{partition}] alter={start_offset}, "
            f"describe={described_partition['start_offset']}, "
            f"delete error_code=0, after_delete={after_partition['start_offset']}"
        )


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="End-to-end Kafka wire-protocol and HTTP tests for tailbird.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--host", default="127.0.0.1", help="Server host name or IP address")
    parser.add_argument("--kafka-port", type=int, default=9092, help="Kafka listener port")
    parser.add_argument("--http-port", type=int, default=8080, help="HTTP listener port")
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Socket and HTTP timeout in seconds",
    )
    parser.add_argument("--fixed-voters", action="store_true", help="The server has to refuse new Raft voters")
    args = parser.parse_args(argv)
    if not args.host:
        parser.error("--host must not be empty")
    for flag, value in (("--kafka-port", args.kafka_port), ("--http-port", args.http_port)):
        if not 1 <= value <= 65535:
            parser.error(f"{flag} must be between 1 and 65535 (got {value})")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error(f"--timeout must be a positive finite number (got {args.timeout})")
    return args


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    config = SuiteConfig(
        host=args.host,
        kafka_port=args.kafka_port,
        http_port=args.http_port,
        timeout=args.timeout,
        fixed_voters=args.fixed_voters,
    )
    print("tailbird end-to-end Kafka & HTTP integration suite")
    print(f"  kafka:   {config.host}:{config.kafka_port}")
    print(f"  http:    http://{_url_host(config.host)}:{config.http_port}")
    print(f"  timeout: {config.timeout:g}s")
    print()
    results = E2ESuite(config).run()
    print_report(results)
    return 0 if results and all(result.passed for result in results) else 1


if __name__ == "__main__":
    sys.exit(main())
