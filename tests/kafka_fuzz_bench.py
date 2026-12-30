#!/usr/bin/env python3

from __future__ import annotations

import argparse
import gzip
import math
import os
import random
import socket
import struct
import sys
import threading
import time
import traceback
import zlib
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

try:
    import zstandard as zstd
except ImportError:
    zstd = None

API_PRODUCE = 0
API_FETCH = 1
API_LIST_OFFSETS = 2
API_METADATA = 3
API_OFFSET_COMMIT = 8
API_OFFSET_FETCH = 9
API_FIND_COORDINATOR = 10
API_JOIN_GROUP = 11
API_HEARTBEAT = 12
API_LEAVE_GROUP = 13
API_SYNC_GROUP = 14
API_DESCRIBE_GROUPS = 15
API_LIST_GROUPS = 16
API_SASL_HANDSHAKE = 17
API_API_VERSIONS = 18
API_CREATE_TOPICS = 19
API_DELETE_TOPICS = 20
API_DELETE_RECORDS = 21
API_INIT_PRODUCER_ID = 22
API_OFFSET_FOR_LEADER_EPOCH = 23
API_ADD_PARTITIONS_TO_TXN = 24
API_ADD_OFFSETS_TO_TXN = 25
API_END_TXN = 26
API_TXN_OFFSET_COMMIT = 28
API_DESCRIBE_ACLS = 29
API_CREATE_ACLS = 30
API_DELETE_ACLS = 31
API_DESCRIBE_CONFIGS = 32
API_ALTER_CONFIGS = 33
API_DESCRIBE_LOG_DIRS = 35
API_SASL_AUTHENTICATE = 36
API_CREATE_PARTITIONS = 37
API_CREATE_DELEGATION_TOKEN = 38
API_RENEW_DELEGATION_TOKEN = 39
API_EXPIRE_DELEGATION_TOKEN = 40
API_DESCRIBE_DELEGATION_TOKEN = 41
API_DELETE_GROUPS = 42
API_ELECT_LEADERS = 43
API_INCREMENTAL_ALTER_CONFIGS = 44
API_ALTER_PARTITION_REASSIGNMENTS = 45
API_LIST_PARTITION_REASSIGNMENTS = 46
API_OFFSET_DELETE = 47
API_DESCRIBE_CLIENT_QUOTAS = 48
API_ALTER_CLIENT_QUOTAS = 49
API_DESCRIBE_USER_SCRAM_CREDENTIALS = 50
API_ALTER_USER_SCRAM_CREDENTIALS = 51
API_DESCRIBE_QUORUM = 55
API_DESCRIBE_CLUSTER = 60
API_DESCRIBE_PRODUCERS = 61
API_DESCRIBE_TRANSACTIONS = 65
API_LIST_TRANSACTIONS = 66
API_CONSUMER_GROUP_HEARTBEAT = 68
API_CONSUMER_GROUP_DESCRIBE = 69
API_GET_TELEMETRY_SUBSCRIPTIONS = 71
API_PUSH_TELEMETRY = 72
API_LIST_CLIENT_METRICS_RESOURCES = 74
API_DESCRIBE_TOPIC_PARTITIONS = 75
API_SHARE_GROUP_HEARTBEAT = 76
API_SHARE_GROUP_DESCRIBE = 77
API_SHARE_FETCH = 78
API_SHARE_ACKNOWLEDGE = 79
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
    API_HEARTBEAT: 4,
    API_LEAVE_GROUP: 4,
    API_SYNC_GROUP: 4,
    API_DESCRIBE_GROUPS: 5,
    API_LIST_GROUPS: 3,
    API_API_VERSIONS: 3,
    API_CREATE_TOPICS: 5,
    API_DELETE_TOPICS: 4,
    API_DELETE_RECORDS: 2,
    API_INIT_PRODUCER_ID: 2,
    API_OFFSET_FOR_LEADER_EPOCH: 4,
    API_ADD_PARTITIONS_TO_TXN: 3,
    API_ADD_OFFSETS_TO_TXN: 3,
    API_END_TXN: 3,
    API_TXN_OFFSET_COMMIT: 3,
    API_DESCRIBE_ACLS: 2,
    API_CREATE_ACLS: 2,
    API_DELETE_ACLS: 2,
    API_DESCRIBE_CONFIGS: 4,
    API_ALTER_CONFIGS: 2,
    API_DESCRIBE_LOG_DIRS: 2,
    API_SASL_AUTHENTICATE: 2,
    API_CREATE_PARTITIONS: 2,
    API_CREATE_DELEGATION_TOKEN: 2,
    API_RENEW_DELEGATION_TOKEN: 2,
    API_EXPIRE_DELEGATION_TOKEN: 2,
    API_DESCRIBE_DELEGATION_TOKEN: 2,
    API_DELETE_GROUPS: 2,
    API_ELECT_LEADERS: 2,
    API_INCREMENTAL_ALTER_CONFIGS: 1,
    API_ALTER_PARTITION_REASSIGNMENTS: 0,
    API_LIST_PARTITION_REASSIGNMENTS: 0,
    API_DESCRIBE_CLIENT_QUOTAS: 1,
    API_ALTER_CLIENT_QUOTAS: 1,
    API_DESCRIBE_USER_SCRAM_CREDENTIALS: 0,
    API_ALTER_USER_SCRAM_CREDENTIALS: 0,
    API_DESCRIBE_QUORUM: 0,
    API_DESCRIBE_CLUSTER: 0,
    API_DESCRIBE_PRODUCERS: 0,
    API_DESCRIBE_TRANSACTIONS: 0,
    API_LIST_TRANSACTIONS: 0,
    API_CONSUMER_GROUP_HEARTBEAT: 0,
    API_CONSUMER_GROUP_DESCRIBE: 0,
    API_GET_TELEMETRY_SUBSCRIPTIONS: 0,
    API_PUSH_TELEMETRY: 0,
    API_LIST_CLIENT_METRICS_RESOURCES: 0,
    API_DESCRIBE_TOPIC_PARTITIONS: 0,
    API_SHARE_GROUP_HEARTBEAT: 0,
    API_SHARE_GROUP_DESCRIBE: 0,
    API_SHARE_FETCH: 0,
    API_SHARE_ACKNOWLEDGE: 0,
    API_ADD_RAFT_VOTER: 0,
    API_REMOVE_RAFT_VOTER: 0,
    API_DESCRIBE_SHARE_GROUP_OFFSETS: 0,
    API_ALTER_SHARE_GROUP_OFFSETS: 0,
    API_DELETE_SHARE_GROUP_OFFSETS: 0,
}

DEFAULT_CLIENT_ID = "tailbird-fuzz-bench"
ERR_NONE = 0
ERR_CORRUPT_MESSAGE = 2
ERR_UNKNOWN_TOPIC_OR_PARTITION = 3
ERR_MESSAGE_TOO_LARGE = 10
ERR_UNSUPPORTED_VERSION = 35
ERR_TOPIC_ALREADY_EXISTS = 36
ERR_MEMBER_ID_REQUIRED = 79
MAX_FRAME_BYTES = 256 * 1024 * 1024
MAX_DECOMPRESSED_BYTES = 64 * 1024 * 1024
TARGET_MAX_KAFKA_FRAME = 16 * 1024 * 1024
SNAPPY_XERIAL_MAGIC = b"\x82SNAPPY\x00"
LZ4_FRAME_MAGIC = b"\x04\x22\x4d\x18"
FUZZ_BATCH_SIZE = 8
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
class DecodedBatch:
    base_offset: int
    batch_length: int
    partition_leader_epoch: int
    attributes: int
    codec: int
    crc: int
    computed_crc: int
    last_offset_delta: int
    base_timestamp: int
    max_timestamp: int
    producer_id: int
    producer_epoch: int
    base_sequence: int
    records_count: int
    records: List[Tuple[int, Optional[bytes], Optional[bytes]]]
    raw: bytes


@dataclass
class FuzzCase:
    name: str
    category: str
    payload: bytes
    fresh: bool = True
    trickle: bool = False
    trickle_delay: float = 0.0
    validate: str = "none"
    correlation_id: int = 0
    expected_version: int = 0
    expected_error: int = ERR_UNSUPPORTED_VERSION


@dataclass
class FuzzBatchResult:
    index: int
    cases: int
    fresh: int
    persistent: int
    trickle: int
    health_ok: bool
    health_detail: str
    failures: List[str]
    duration_ms: float


@dataclass
class FuzzReport:
    total_cases: int
    total_batches: int
    total_bytes: int
    categories: Dict[str, int]
    batches: List[FuzzBatchResult]
    setup_failures: List[str]
    cleanup_failures: List[str]
    api_coverage: int = 0
    api_total: int = 0


@dataclass
class BenchPhaseResult:
    phase: str
    workers: int
    requests: int
    records: int
    batches: int
    seconds: float
    request_throughput: float
    message_throughput: float
    batch_throughput: float
    mb_throughput: float
    p50_ms: float
    p95_ms: float
    p99_ms: float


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

    def i32(self, value: int) -> Writer:
        return self._pack(">i", value)

    def i64(self, value: int) -> Writer:
        return self._pack(">q", value)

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

    def compact_nullable_array_len(self, count: Optional[int]) -> Writer:
        return self.uvarint(0) if count is None else self.compact_array_len(count)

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

    def read_i16(self) -> int:
        return self._unpack(">h", 2)

    def read_i32(self) -> int:
        return self._unpack(">i", 4)

    def read_i64(self) -> int:
        return self._unpack(">q", 8)

    def read_u32(self) -> int:
        return self._unpack(">I", 4)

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

    def read_nullable_string(self) -> Optional[str]:
        length = self.read_i16()
        if length == -1:
            return None
        if length < -1:
            raise self._fail(f"invalid nullable string length {length}")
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

    def read_compact_i32_array(self) -> List[int]:
        return [self.read_i32() for _ in range(self.read_compact_array_len())]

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

    def read_tagged_array(self, parse_item: Callable[[], Any]) -> List[Any]:
        items: List[Any] = []
        for _ in range(self.read_compact_array_len()):
            items.append(parse_item())
            self.skip_tagged_fields()
        return items

    def read_nullable_tagged_array(self, parse_item: Callable[[], Any]) -> Optional[List[Any]]:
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


def crc32c(data: bytes) -> int:
    crc = 0xFFFFFFFF
    for byte in data:
        crc = _CRC32C_TABLE[(crc ^ byte) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def is_flexible_version(api_key: int, api_version: int) -> bool:
    first = FIRST_FLEXIBLE_VERSION.get(api_key)
    return first is not None and api_version >= first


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


def snappy_raw_compress(data: bytes) -> bytes:
    n = len(data)
    out = bytearray()
    value = n
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    if n == 0:
        return bytes(out)

    def emit_literal(start: int, length: int) -> None:
        if length <= 0:
            return
        encoded = length - 1
        if encoded < 60:
            out.append(encoded << 2)
        elif encoded < 256:
            out.append(60 << 2)
            out.append(encoded)
        elif encoded < 65536:
            out.append(61 << 2)
            out.extend(struct.pack("<H", encoded))
        elif encoded < (1 << 24):
            out.append(62 << 2)
            out.extend(encoded.to_bytes(3, "little"))
        else:
            out.append(63 << 2)
            out.extend(struct.pack("<I", encoded))
        out.extend(data[start:start + length])

    def emit_copy(offset: int, length: int) -> None:
        while length > 0:
            if length <= 64:
                chunk = length
            elif length - 64 < 4:
                chunk = length - 4
            else:
                chunk = 64
            if 4 <= chunk <= 11 and offset <= 2047:
                out.append(0x01 | ((chunk - 4) << 2) | ((offset >> 8) << 5))
                out.append(offset & 0xFF)
            elif offset <= 65535:
                out.append(0x02 | ((chunk - 1) << 2))
                out.extend(struct.pack("<H", offset))
            else:
                out.append(0x03 | ((chunk - 1) << 2))
                out.extend(struct.pack("<I", offset))
            length -= chunk

    table = [-1] * 16384
    anchor = 0
    pos = 0
    limit = n - 4
    while pos <= limit:
        word = int.from_bytes(data[pos:pos + 4], "little")
        slot = ((word * 0x1E35A7BD) & 0xFFFFFFFF) >> 18
        candidate = table[slot]
        table[slot] = pos
        if candidate >= 0 and pos - candidate <= 0x7FFFFFFF and data[candidate:candidate + 4] == data[pos:pos + 4]:
            match_len = 4
            while pos + match_len < n and data[candidate + match_len] == data[pos + match_len]:
                match_len += 1
            emit_literal(anchor, pos - anchor)
            emit_copy(pos - candidate, match_len)
            new_pos = pos + match_len
            for update_pos in range(pos + 1, min(new_pos, limit + 1)):
                update_word = int.from_bytes(data[update_pos:update_pos + 4], "little")
                update_slot = ((update_word * 0x1E35A7BD) & 0xFFFFFFFF) >> 18
                table[update_slot] = update_pos
            pos = new_pos
            anchor = pos
        else:
            pos += 1
    emit_literal(anchor, n - anchor)
    return bytes(out)


def snappy_raw_decompress(block: bytes, max_output: int) -> bytes:
    pos = 0
    declared = 0
    shift = 0
    while True:
        if pos >= len(block):
            raise ProtocolError("Snappy block: truncated uncompressed length")
        byte = block[pos]
        pos += 1
        declared |= (byte & 0x7F) << shift
        if byte < 0x80:
            break
        shift += 7
        if shift >= 35:
            raise ProtocolError("Snappy block: uncompressed length overflow")
    if declared > max_output:
        raise ProtocolError(f"Snappy block: declared length {declared} exceeds limit {max_output}")
    out = bytearray()
    while pos < len(block):
        tag = block[pos]
        pos += 1
        kind = tag & 0x03
        if kind == 0:
            code = tag >> 2
            if code < 60:
                length = code + 1
            else:
                extra_bytes = code - 59
                if pos + extra_bytes > len(block):
                    raise ProtocolError("Snappy literal: truncated length")
                length = int.from_bytes(block[pos:pos + extra_bytes], "little") + 1
                pos += extra_bytes
            if pos + length > len(block):
                raise ProtocolError("Snappy literal: truncated payload")
            if len(out) + length > declared or len(out) + length > max_output:
                raise ProtocolError("Snappy literal: exceeds declared output length")
            out.extend(block[pos:pos + length])
            pos += length
            continue
        if kind == 1:
            if pos + 1 > len(block):
                raise ProtocolError("Snappy copy1: truncated offset")
            length = 4 + ((tag >> 2) & 0x07)
            offset = ((tag & 0xE0) << 3) | block[pos]
            pos += 1
        elif kind == 2:
            if pos + 2 > len(block):
                raise ProtocolError("Snappy copy2: truncated offset")
            length = 1 + (tag >> 2)
            offset = int.from_bytes(block[pos:pos + 2], "little")
            pos += 2
        else:
            if pos + 4 > len(block):
                raise ProtocolError("Snappy copy4: truncated offset")
            length = 1 + (tag >> 2)
            offset = int.from_bytes(block[pos:pos + 4], "little")
            pos += 4
        if offset <= 0 or offset > len(out):
            raise ProtocolError(f"Snappy copy: invalid offset {offset} at output size {len(out)}")
        if len(out) + length > declared or len(out) + length > max_output:
            raise ProtocolError("Snappy copy: exceeds declared output length")
        for _ in range(length):
            out.append(out[-offset])
    if len(out) != declared:
        raise ProtocolError(f"Snappy block: output length {len(out)} does not match declared {declared}")
    return bytes(out)


def snappy_compress(data: bytes, max_output: int = MAX_DECOMPRESSED_BYTES) -> bytes:
    if len(data) > max_output:
        raise ProtocolError(f"Snappy input length {len(data)} exceeds limit {max_output}")
    out = bytearray(SNAPPY_XERIAL_MAGIC)
    out.extend(struct.pack(">II", 1, 1))
    for start in range(0, len(data), 32768):
        chunk = data[start:start + 32768]
        compressed = snappy_raw_compress(chunk)
        out.extend(struct.pack(">I", len(compressed)))
        out.extend(compressed)
    return bytes(out)


def snappy_decompress(data: bytes, max_output: int = MAX_DECOMPRESSED_BYTES) -> bytes:
    if len(data) < 16 or data[:8] != SNAPPY_XERIAL_MAGIC:
        raise ProtocolError("Snappy frame: missing xerial header")
    version, compatible = struct.unpack_from(">II", data, 8)
    if version != 1 or compatible != 1:
        raise ProtocolError(f"Snappy frame: unsupported version {version}/{compatible}")
    pos = 16
    out = bytearray()
    while pos < len(data):
        if pos + 4 > len(data):
            raise ProtocolError("Snappy frame: truncated chunk length")
        chunk_len = struct.unpack_from(">I", data, pos)[0]
        pos += 4
        if chunk_len == 0 or pos + chunk_len > len(data):
            raise ProtocolError(f"Snappy frame: invalid chunk length {chunk_len}")
        chunk = data[pos:pos + chunk_len]
        pos += chunk_len
        remaining_limit = max_output - len(out)
        if remaining_limit < 0:
            raise ProtocolError(f"Snappy frame: output exceeds limit {max_output}")
        raw = snappy_raw_decompress(chunk, remaining_limit)
        out.extend(raw)
        if len(out) > max_output:
            raise ProtocolError(f"Snappy frame: output exceeds limit {max_output}")
    return bytes(out)


def _rotl32(value: int, bits: int) -> int:
    return ((value << bits) | (value >> (32 - bits))) & 0xFFFFFFFF


def xxhash32(data: bytes, seed: int = 0) -> int:
    prime1 = 0x9E3779B1
    prime2 = 0x85EBCA77
    prime3 = 0xC2B2AE3D
    prime4 = 0x27D4EB2F
    prime5 = 0x165667B1
    length = len(data)
    pos = 0
    if length >= 16:
        v1 = (seed + prime1 + prime2) & 0xFFFFFFFF
        v2 = (seed + prime2) & 0xFFFFFFFF
        v3 = seed & 0xFFFFFFFF
        v4 = (seed - prime1) & 0xFFFFFFFF
        limit = length - 16
        while pos <= limit:
            v1 = (_rotl32((v1 + struct.unpack_from("<I", data, pos)[0] * prime2) & 0xFFFFFFFF, 13) * prime1) & 0xFFFFFFFF
            v2 = (_rotl32((v2 + struct.unpack_from("<I", data, pos + 4)[0] * prime2) & 0xFFFFFFFF, 13) * prime1) & 0xFFFFFFFF
            v3 = (_rotl32((v3 + struct.unpack_from("<I", data, pos + 8)[0] * prime2) & 0xFFFFFFFF, 13) * prime1) & 0xFFFFFFFF
            v4 = (_rotl32((v4 + struct.unpack_from("<I", data, pos + 12)[0] * prime2) & 0xFFFFFFFF, 13) * prime1) & 0xFFFFFFFF
            pos += 16
        value = (_rotl32(v1, 1) + _rotl32(v2, 7) + _rotl32(v3, 12) + _rotl32(v4, 18)) & 0xFFFFFFFF
    else:
        value = (seed + prime5) & 0xFFFFFFFF
    value = (value + length) & 0xFFFFFFFF
    while pos + 4 <= length:
        value = (value + struct.unpack_from("<I", data, pos)[0] * prime3) & 0xFFFFFFFF
        value = (_rotl32(value, 17) * prime4) & 0xFFFFFFFF
        pos += 4
    while pos < length:
        value = (value + data[pos] * prime5) & 0xFFFFFFFF
        value = (_rotl32(value, 11) * prime1) & 0xFFFFFFFF
        pos += 1
    value ^= value >> 15
    value = (value * prime2) & 0xFFFFFFFF
    value ^= value >> 13
    value = (value * prime3) & 0xFFFFFFFF
    value ^= value >> 16
    return value & 0xFFFFFFFF


def lz4_block_compress(data: bytes) -> bytes:
    n = len(data)
    if n == 0:
        return b""
    out = bytearray()

    def emit_extra(length: int) -> None:
        remaining = length
        while remaining >= 255:
            out.append(255)
            remaining -= 255
        out.append(remaining)

    def emit_last(literals: bytes) -> None:
        lit_len = len(literals)
        token_index = len(out)
        if lit_len < 15:
            out.append(lit_len << 4)
        else:
            out.append(0xF0)
            emit_extra(lit_len - 15)
        out.extend(literals)

    def emit_sequence(literals: bytes, offset: int, match_len: int) -> None:
        lit_len = len(literals)
        token_index = len(out)
        token = 0
        if lit_len < 15:
            token |= lit_len << 4
        else:
            token |= 0xF0
        out.append(0)
        if lit_len >= 15:
            emit_extra(lit_len - 15)
        out.extend(literals)
        out.extend(struct.pack("<H", offset))
        match_code = match_len - 4
        if match_code < 15:
            token |= match_code
        else:
            token |= 0x0F
            emit_extra(match_code - 15)
        out[token_index] = token

    anchor = 0
    if n >= 13:
        table = [-1] * 65536
        pos = 0
        match_start_limit = n - 12
        match_end_limit = n - 5
        while pos <= match_start_limit:
            word = int.from_bytes(data[pos:pos + 4], "little")
            slot = ((word * 2654435761) & 0xFFFFFFFF) >> 16
            candidate = table[slot]
            table[slot] = pos
            if candidate >= 0 and pos - candidate <= 65535 and data[candidate:candidate + 4] == data[pos:pos + 4]:
                match_len = 4
                while pos + match_len < match_end_limit and data[candidate + match_len] == data[pos + match_len]:
                    match_len += 1
                emit_sequence(data[anchor:pos], pos - candidate, match_len)
                pos += match_len
                anchor = pos
            else:
                pos += 1
    emit_last(data[anchor:])
    return bytes(out)


def lz4_block_decompress(block: bytes, max_output: int, history: bytes = b"") -> bytes:
    out = bytearray(history[-65536:] if history else b"")
    base = len(out)
    pos = 0
    length = len(block)
    while pos < length:
        token = block[pos]
        pos += 1
        literal_len = token >> 4
        if literal_len == 15:
            while True:
                if pos >= length:
                    raise ProtocolError("LZ4 block: truncated literal length")
                extra = block[pos]
                pos += 1
                literal_len += extra
                if extra != 255:
                    break
        if literal_len:
            if pos + literal_len > length:
                raise ProtocolError("LZ4 block: truncated literals")
            if len(out) - base + literal_len > max_output:
                raise ProtocolError(f"LZ4 block: output exceeds limit {max_output}")
            out.extend(block[pos:pos + literal_len])
            pos += literal_len
        if pos == length:
            break
        if pos + 2 > length:
            raise ProtocolError("LZ4 block: truncated match offset")
        offset = block[pos] | (block[pos + 1] << 8)
        pos += 2
        if offset == 0 or offset > len(out):
            raise ProtocolError(f"LZ4 block: invalid match offset {offset}")
        match_len = token & 0x0F
        if match_len == 15:
            while True:
                if pos >= length:
                    raise ProtocolError("LZ4 block: truncated match length")
                extra = block[pos]
                pos += 1
                match_len += extra
                if extra != 255:
                    break
        match_len += 4
        if len(out) - base + match_len > max_output:
            raise ProtocolError(f"LZ4 block: output exceeds limit {max_output}")
        for _ in range(match_len):
            out.append(out[-offset])
    return bytes(out[base:])


def lz4_frame_compress(data: bytes, max_output: int = MAX_DECOMPRESSED_BYTES) -> bytes:
    if len(data) > max_output:
        raise ProtocolError(f"LZ4 input length {len(data)} exceeds limit {max_output}")
    out = bytearray(LZ4_FRAME_MAGIC)
    flg = 0x40 | 0x20 | 0x08 | 0x04
    bd = 0x40
    descriptor = bytes([flg, bd]) + struct.pack("<Q", len(data))
    header_checksum = (xxhash32(descriptor, 0) >> 8) & 0xFF
    out.extend(descriptor)
    out.append(header_checksum)
    for start in range(0, len(data), 65536):
        chunk = data[start:start + 65536]
        compressed = lz4_block_compress(chunk)
        if len(compressed) < len(chunk):
            out.extend(struct.pack("<I", len(compressed)))
            out.extend(compressed)
        else:
            out.extend(struct.pack("<I", len(chunk) | 0x80000000))
            out.extend(chunk)
    out.extend(b"\x00\x00\x00\x00")
    out.extend(struct.pack("<I", xxhash32(data, 0)))
    return bytes(out)


def lz4_frame_decompress(data: bytes, max_output: int = MAX_DECOMPRESSED_BYTES) -> bytes:
    if len(data) < 7 or data[:4] != LZ4_FRAME_MAGIC:
        raise ProtocolError("LZ4 frame: missing magic")
    flg = data[4]
    bd = data[5]
    version = (flg >> 6) & 0x03
    if version != 1:
        raise ProtocolError(f"LZ4 frame: unsupported version {version}")
    if flg & 0x02:
        raise ProtocolError("LZ4 frame: reserved FLG bit set")
    if bd & 0x8F:
        raise ProtocolError("LZ4 frame: reserved BD bit set")
    block_independent = bool(flg & 0x20)
    block_checksum = bool(flg & 0x10)
    has_content_size = bool(flg & 0x08)
    content_checksum = bool(flg & 0x04)
    has_dict_id = bool(flg & 0x01)
    block_max_code = (bd >> 4) & 0x07
    block_max_map = {4: 64 * 1024, 5: 256 * 1024, 6: 1024 * 1024, 7: 4 * 1024 * 1024}
    if block_max_code not in block_max_map:
        raise ProtocolError(f"LZ4 frame: invalid block max code {block_max_code}")
    block_max = block_max_map[block_max_code]
    pos = 6
    content_size: Optional[int] = None
    if has_content_size:
        if pos + 8 > len(data):
            raise ProtocolError("LZ4 frame: truncated content size")
        content_size = struct.unpack_from("<Q", data, pos)[0]
        pos += 8
        if content_size > max_output:
            raise ProtocolError(f"LZ4 frame: declared content size {content_size} exceeds limit {max_output}")
    if has_dict_id:
        if pos + 4 > len(data):
            raise ProtocolError("LZ4 frame: truncated dictionary id")
        pos += 4
    if pos >= len(data):
        raise ProtocolError("LZ4 frame: missing header checksum")
    expected_hc = (xxhash32(data[4:pos], 0) >> 8) & 0xFF
    if data[pos] != expected_hc:
        raise ProtocolError(f"LZ4 frame: header checksum mismatch 0x{data[pos]:02x} != 0x{expected_hc:02x}")
    pos += 1
    out = bytearray()
    while True:
        if pos + 4 > len(data):
            raise ProtocolError("LZ4 frame: missing end mark")
        block_word = struct.unpack_from("<I", data, pos)[0]
        pos += 4
        if block_word == 0:
            break
        uncompressed = bool(block_word & 0x80000000)
        block_size = block_word & 0x7FFFFFFF
        if block_size == 0 or block_size > block_max:
            raise ProtocolError(f"LZ4 frame: invalid block size {block_size}")
        if pos + block_size > len(data):
            raise ProtocolError("LZ4 frame: truncated block")
        block = data[pos:pos + block_size]
        pos += block_size
        if block_checksum:
            if pos + 4 > len(data):
                raise ProtocolError("LZ4 frame: truncated block checksum")
            stored_block_checksum = struct.unpack_from("<I", data, pos)[0]
            pos += 4
            if stored_block_checksum != xxhash32(block, 0):
                raise ProtocolError("LZ4 frame: block checksum mismatch")
        if uncompressed:
            chunk = block
        else:
            history = b"" if block_independent else bytes(out[-65536:])
            chunk = lz4_block_decompress(block, block_max, history)
        if len(out) + len(chunk) > max_output:
            raise ProtocolError(f"LZ4 frame: output exceeds limit {max_output}")
        out.extend(chunk)
    if content_checksum:
        if pos + 4 > len(data):
            raise ProtocolError("LZ4 frame: truncated content checksum")
        stored_content_checksum = struct.unpack_from("<I", data, pos)[0]
        pos += 4
        if stored_content_checksum != xxhash32(bytes(out), 0):
            raise ProtocolError("LZ4 frame: content checksum mismatch")
    if has_content_size and len(out) != content_size:
        raise ProtocolError(f"LZ4 frame: content size {len(out)} does not match declared {content_size}")
    if pos != len(data):
        raise ProtocolError(f"LZ4 frame: {len(data) - pos} trailing byte(s)")
    return bytes(out)


def gzip_compress(data: bytes) -> bytes:
    return gzip.compress(data, compresslevel=6, mtime=0)


def gzip_decompress(data: bytes, max_output: int = MAX_DECOMPRESSED_BYTES) -> bytes:
    try:
        obj = zlib.decompressobj(16 + zlib.MAX_WBITS)
        out = obj.decompress(data, max_output + 1)
        if len(out) > max_output or obj.unconsumed_tail:
            raise ProtocolError(f"GZIP output exceeds limit {max_output}")
        if not obj.eof:
            remaining = max_output + 1 - len(out)
            if remaining > 0:
                out += obj.flush(remaining)
        if not obj.eof:
            raise ProtocolError("GZIP stream is truncated")
        if len(out) > max_output:
            raise ProtocolError(f"GZIP output exceeds limit {max_output}")
        return out
    except zlib.error as exc:
        raise ProtocolError(f"GZIP decompression failed: {exc}") from exc


def zstd_compress(data: bytes) -> bytes:
    if zstd is None:
        raise CheckError("zstandard module is required for compression codec 4")
    return zstd.ZstdCompressor(level=3).compress(data)


def zstd_decompress(data: bytes, max_output: int = MAX_DECOMPRESSED_BYTES) -> bytes:
    if zstd is None:
        raise ProtocolError("zstandard module is unavailable for compression codec 4")
    try:
        return zstd.ZstdDecompressor().decompress(data, max_output_size=max_output)
    except zstd.ZstdError as exc:
        raise ProtocolError(f"Zstd decompression failed: {exc}") from exc


def compress_records(codec: int, payload: bytes) -> bytes:
    if codec == 0:
        return payload
    if codec == 1:
        return gzip_compress(payload)
    if codec == 2:
        return snappy_compress(payload)
    if codec == 3:
        return lz4_frame_compress(payload)
    if codec == 4:
        return zstd_compress(payload)
    raise ValueError(f"unsupported compression codec {codec}")


def decompress_records(codec: int, payload: bytes, max_output: int = MAX_DECOMPRESSED_BYTES) -> bytes:
    if codec == 0:
        if len(payload) > max_output:
            raise ProtocolError(f"uncompressed payload {len(payload)} exceeds limit {max_output}")
        return payload
    if codec == 1:
        return gzip_decompress(payload, max_output)
    if codec == 2:
        return snappy_decompress(payload, max_output)
    if codec == 3:
        return lz4_frame_decompress(payload, max_output)
    if codec == 4:
        return zstd_decompress(payload, max_output)
    raise ProtocolError(f"unsupported compression codec {codec}")


def build_record_batch(
    records: Sequence[Tuple[Optional[bytes], Optional[bytes]]],
    *,
    base_offset: int = 0,
    producer_id: int = -1,
    producer_epoch: int = -1,
    base_sequence: int = -1,
    base_timestamp: Optional[int] = None,
    attributes: int = 0,
    codec: int = 0,
) -> bytes:
    if base_timestamp is None:
        base_timestamp = int(time.time() * 1000)
    encoded_records = b"".join(
        encode_record(key, value, offset_delta=index)
        for index, (key, value) in enumerate(records)
    )
    compressed_records = compress_records(codec, encoded_records)
    batch_attributes = (attributes & ~0x07) | (codec & 0x07)
    tail_bytes = (
        Writer()
        .i16(batch_attributes)
        .i32(len(records) - 1 if records else 0)
        .i64(base_timestamp)
        .i64(base_timestamp)
        .i64(producer_id)
        .i16(producer_epoch)
        .i32(base_sequence)
        .i32(len(records))
        .raw(compressed_records)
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
    max_decompressed: int = MAX_DECOMPRESSED_BYTES,
) -> List[DecodedBatch]:
    data = bytes(raw_bytes)
    batches: List[DecodedBatch] = []
    pos = 0
    total = len(data)
    while pos < total:
        remaining = total - pos
        if remaining < 12:
            raise ProtocolError(f"record batch at offset {pos}: truncated header ({remaining} bytes)")
        batch_length = struct.unpack_from(">i", data, pos + 8)[0]
        if batch_length < 49:
            raise ProtocolError(f"record batch at offset {pos}: invalid batch_length {batch_length}")
        batch_end = pos + 12 + batch_length
        if batch_end > total:
            raise ProtocolError(
                f"record batch at offset {pos}: batch_length {batch_length} exceeds "
                f"the {remaining - 12} available bytes"
            )
        batch = data[pos:batch_end]
        reader = Reader(batch, context=f"record batch at offset {pos}")
        base_offset = reader.read_i64()
        declared_batch_length = reader.read_i32()
        partition_leader_epoch = reader.read_i32()
        magic = reader.read_i8()
        if magic != 2:
            raise ProtocolError(f"record batch at offset {pos}: unsupported magic {magic} (expected 2)")
        expected_crc = reader.read_u32()
        computed_crc = crc32c(batch[21:])
        if computed_crc != expected_crc:
            raise ProtocolError(
                f"record batch at offset {pos}: CRC-32C mismatch "
                f"(expected 0x{expected_crc:08x}, computed 0x{computed_crc:08x})"
            )
        attributes = reader.read_i16()
        codec = attributes & 0x07
        if codec > 4:
            raise ProtocolError(f"record batch at offset {pos}: unsupported compression codec {codec}")
        last_offset_delta = reader.read_i32()
        base_timestamp = reader.read_i64()
        max_timestamp = reader.read_i64()
        producer_id = reader.read_i64()
        producer_epoch = reader.read_i16()
        base_sequence = reader.read_i32()
        records_count = reader.read_i32()
        if records_count < 0:
            raise ProtocolError(f"record batch at offset {pos}: negative records_count {records_count}")
        compressed_payload = batch[61:]
        if records_count == 0 and compressed_payload:
            raise ProtocolError(f"record batch at offset {pos}: records_count 0 with non-empty payload")
        if records_count > 0 and not compressed_payload:
            raise ProtocolError(f"record batch at offset {pos}: records_count {records_count} with empty payload")
        payload = decompress_records(codec, compressed_payload, max_decompressed) if compressed_payload else b""
        if records_count == 0 and payload:
            raise ProtocolError(f"record batch at offset {pos}: records_count 0 with non-empty decompressed payload")
        payload_reader = Reader(payload, context=f"record batch at offset {pos} records")
        records: List[Tuple[int, Optional[bytes], Optional[bytes]]] = []
        for record_index in range(records_count):
            record_length = payload_reader.read_zigzag_i32()
            if record_length < 0:
                raise ProtocolError(
                    f"record batch at offset {pos}: record {record_index} has negative length {record_length}"
                )
            record_reader = Reader(
                payload_reader.read_raw(record_length),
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
                    f"record batch at offset {pos}, record {record_index}: negative header count {header_count}"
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
        if payload_reader.remaining != 0:
            raise ProtocolError(
                f"record batch at offset {pos}: {payload_reader.remaining} trailing byte(s) after records"
            )
        batches.append(
            DecodedBatch(
                base_offset=base_offset,
                batch_length=declared_batch_length,
                partition_leader_epoch=partition_leader_epoch,
                attributes=attributes,
                codec=codec,
                crc=expected_crc,
                computed_crc=computed_crc,
                last_offset_delta=last_offset_delta,
                base_timestamp=base_timestamp,
                max_timestamp=max_timestamp,
                producer_id=producer_id,
                producer_epoch=producer_epoch,
                base_sequence=base_sequence,
                records_count=records_count,
                records=records,
                raw=batch,
            )
        )
        pos = batch_end
    return batches


def summarize_record_batches(raw_bytes: bytes) -> Tuple[int, int, int]:
    data = bytes(raw_bytes)
    pos = 0
    total = len(data)
    batches = 0
    records = 0
    while pos < total:
        if total - pos < 61:
            raise ProtocolError(f"record batch at offset {pos}: truncated")
        batch_length = struct.unpack_from(">i", data, pos + 8)[0]
        if batch_length < 49:
            raise ProtocolError(f"record batch at offset {pos}: invalid batch_length {batch_length}")
        batch_end = pos + 12 + batch_length
        if batch_end > total:
            raise ProtocolError(f"record batch at offset {pos}: batch_length exceeds available bytes")
        if data[pos + 16] != 2:
            raise ProtocolError(f"record batch at offset {pos}: invalid magic {data[pos + 16]}")
        records_count = struct.unpack_from(">i", data, pos + 57)[0]
        if records_count < 0:
            raise ProtocolError(f"record batch at offset {pos}: negative records_count {records_count}")
        batches += 1
        records += records_count
        pos = batch_end
    return batches, records, total


def encode_request_frame(
    api_key: int,
    api_version: int,
    body: bytes,
    correlation_id: int = 1,
    client_id: Optional[str] = DEFAULT_CLIENT_ID,
) -> bytes:
    header = (
        Writer()
        .i16(api_key)
        .i16(api_version)
        .i32(correlation_id)
        .nullable_string(client_id)
    )
    if is_flexible_version(api_key, api_version):
        header.tags()
    payload = header.to_bytes() + body
    return struct.pack(">I", len(payload)) + payload


def encode_api_versions_request(version: int = 4) -> bytes:
    if version < 3:
        return b""
    return Writer().compact_string("tailbird-fuzz-bench").compact_string("1.0").tags().to_bytes()


def parse_api_versions_response(reader: Reader, version: int = 4) -> Tuple[int, List[Tuple[int, int, int]], int]:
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
    configs: Optional[Sequence[Tuple[str, str]]] = None,
) -> bytes:
    writer = Writer().compact_array_len(len(topics))
    for name, num_partitions, rf in topics:
        writer.compact_string(name).i32(num_partitions).i16(rf).compact_array_len(0)
        if configs:
            writer.compact_array_len(len(configs))
            for config_name, config_value in configs:
                writer.compact_string(config_name).compact_string(config_value).tags()
        else:
            writer.compact_array_len(0)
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
    writer = Writer().compact_nullable_array_len(len(topic_names))
    for name in topic_names:
        writer.compact_string(name).tags()
    return (
        writer.boolean(allow_auto_topic_creation)
        .boolean(include_cluster_authorized_operations)
        .boolean(include_topic_authorized_operations)
        .tags()
        .to_bytes()
    )


def parse_metadata_response(reader: Reader) -> Dict[str, Any]:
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
        "topics": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "name": reader.read_compact_string(),
                "is_internal": reader.read_bool(),
                "partitions": reader.read_tagged_array(
                    lambda: {
                        "error_code": reader.read_i16(),
                        "partition_index": reader.read_i32(),
                        "leader_id": reader.read_i32(),
                        "leader_epoch": reader.read_i32(),
                        "replica_nodes": reader.read_compact_i32_array(),
                        "isr_nodes": reader.read_compact_i32_array(),
                        "offline_replicas": reader.read_compact_i32_array(),
                    }
                ),
                "topic_authorized_operations": reader.read_i32(),
            }
        ),
        "cluster_authorized_operations": reader.read_i32(),
    }
    reader.finish_tagged()
    return response


def encode_produce_request(
    topic: str,
    partition: int,
    records: Optional[bytes],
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


def encode_delete_topics_request(topic_names: Sequence[str], timeout_ms: int = 5000) -> bytes:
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


def encode_offset_commit_request(
    group_id: str,
    generation_id: int,
    member_id: str,
    topic: str,
    partition: int,
    offset: int,
    *,
    metadata: Optional[str] = "tailbird-fuzz-bench",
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


def encode_create_partitions_request(
    topics: Sequence[Tuple[str, int, Optional[Sequence[Sequence[int]]]]],
    timeout_ms: int = 5000,
    validate_only: bool = False,
) -> bytes:
    writer = Writer().compact_array_len(len(topics))
    for name, count, assignments in topics:
        writer.compact_string(name).i32(count)
        writer.compact_nullable_array_len(None if assignments is None else len(assignments))
        if assignments is not None:
            for broker_ids in assignments:
                writer.compact_array_len(len(broker_ids))
                for broker_id in broker_ids:
                    writer.i32(broker_id)
                writer.tags()
        writer.tags()
    return writer.i32(timeout_ms).boolean(validate_only).tags().to_bytes()


def parse_create_partitions_response(reader: Reader) -> Tuple[int, List[Dict[str, Any]]]:
    throttle_ms = reader.read_i32()
    results = reader.read_tagged_array(
        lambda: {
            "name": reader.read_compact_string(),
            "error_code": reader.read_i16(),
            "error_message": reader.read_compact_nullable_string(),
        }
    )
    reader.finish_tagged()
    return throttle_ms, results


def encode_delete_groups_request(group_ids: Sequence[str]) -> bytes:
    writer = Writer().compact_array_len(len(group_ids))
    for group_id in group_ids:
        writer.compact_string(group_id)
    return writer.tags().to_bytes()


def parse_delete_groups_response(reader: Reader) -> Tuple[int, List[Dict[str, Any]]]:
    throttle_ms = reader.read_i32()
    results = reader.read_tagged_array(
        lambda: {
            "group_id": reader.read_compact_string(),
            "error_code": reader.read_i16(),
        }
    )
    reader.finish_tagged()
    return throttle_ms, results


def encode_incremental_alter_configs_request(
    resources: Sequence[Tuple[int, str, Sequence[Tuple[str, int, Optional[str]]]]],
    validate_only: bool = False,
) -> bytes:
    writer = Writer().compact_array_len(len(resources))
    for resource_type, resource_name, configs in resources:
        writer.i8(resource_type).compact_string(resource_name)
        writer.compact_array_len(len(configs))
        for name, operation, value in configs:
            writer.compact_string(name).i8(operation).compact_nullable_string(value).tags()
        writer.tags()
    return writer.boolean(validate_only).tags().to_bytes()


def parse_incremental_alter_configs_response(reader: Reader) -> Tuple[int, List[Dict[str, Any]]]:
    throttle_ms = reader.read_i32()
    responses = reader.read_tagged_array(
        lambda: {
            "error_code": reader.read_i16(),
            "error_message": reader.read_compact_nullable_string(),
            "resource_type": reader.read_i8(),
            "resource_name": reader.read_compact_string(),
        }
    )
    reader.finish_tagged()
    return throttle_ms, responses


def encode_offset_delete_request(
    group_id: str,
    topics: Sequence[Tuple[str, Sequence[int]]],
) -> bytes:
    writer = Writer().string(group_id).i32(len(topics))
    for name, partitions in topics:
        writer.string(name).i32(len(partitions))
        for partition in partitions:
            writer.i32(partition)
    return writer.to_bytes()


def parse_offset_delete_response(reader: Reader) -> Dict[str, Any]:
    error_code = reader.read_i16()
    throttle_ms = reader.read_i32()
    topics: List[Dict[str, Any]] = []
    for _ in range(reader.read_array_len()):
        name = reader.read_string()
        partitions: List[Dict[str, Any]] = []
        for _ in range(reader.read_array_len()):
            partitions.append(
                {
                    "partition_index": reader.read_i32(),
                    "error_code": reader.read_i16(),
                }
            )
        topics.append({"name": name, "partitions": partitions})
    reader.ensure_end()
    return {
        "error_code": error_code,
        "throttle_time_ms": throttle_ms,
        "topics": topics,
    }


def encode_describe_cluster_request(
    include_cluster_authorized_operations: bool = False,
    endpoint_type: int = 1,
) -> bytes:
    return (
        Writer()
        .boolean(include_cluster_authorized_operations)
        .i8(endpoint_type)
        .tags()
        .to_bytes()
    )


def parse_describe_cluster_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "error_message": reader.read_compact_nullable_string(),
        "endpoint_type": reader.read_i8(),
        "cluster_id": reader.read_compact_string(),
        "controller_id": reader.read_i32(),
        "brokers": reader.read_tagged_array(
            lambda: {
                "broker_id": reader.read_i32(),
                "host": reader.read_compact_string(),
                "port": reader.read_i32(),
                "rack": reader.read_compact_nullable_string(),
            }
        ),
        "cluster_authorized_operations": reader.read_i32(),
    }
    reader.finish_tagged()
    return response


def encode_describe_configs_request(
    resource_type: int,
    resource_name: str,
    keys: Optional[Sequence[str]],
    version: int = 4,
) -> bytes:
    writer = Writer().compact_array_len(1)
    writer.i8(resource_type).compact_string(resource_name)
    writer.compact_nullable_array_len(None if keys is None else len(keys))
    if keys is not None:
        for key in keys:
            writer.compact_string(key)
    writer.tags()
    if version >= 1:
        writer.boolean(False)
    if version >= 3:
        writer.boolean(False)
    return writer.tags().to_bytes()


def parse_describe_configs_response(reader: Reader, version: int = 4) -> Dict[str, Any]:
    def parse_synonym() -> Dict[str, Any]:
        return {
            "name": reader.read_compact_string(),
            "value": reader.read_compact_nullable_string(),
            "source": reader.read_i8(),
        }

    def parse_config() -> Dict[str, Any]:
        config: Dict[str, Any] = {
            "name": reader.read_compact_string(),
            "value": reader.read_compact_nullable_string(),
            "read_only": reader.read_bool(),
            "config_source": reader.read_i8() if version >= 1 else -1,
            "is_sensitive": reader.read_bool(),
        }
        if version >= 1:
            config["synonyms"] = reader.read_tagged_array(parse_synonym)
        else:
            config["synonyms"] = []
        config["config_type"] = reader.read_i8() if version >= 3 else 0
        config["documentation"] = reader.read_compact_nullable_string() if version >= 3 else None
        return config

    response = {
        "throttle_time_ms": reader.read_i32(),
        "results": reader.read_tagged_array(
            lambda: {
                "error_code": reader.read_i16(),
                "error_message": reader.read_compact_nullable_string(),
                "resource_type": reader.read_i8(),
                "resource_name": reader.read_compact_string(),
                "configs": reader.read_tagged_array(parse_config),
            }
        ),
    }
    reader.finish_tagged()
    return response


def encode_list_groups_request() -> bytes:
    return Writer().compact_array_len(0).compact_array_len(0).tags().to_bytes()


def encode_list_groups_v4_request(states_filter: Sequence[str]) -> bytes:
    writer = Writer().compact_array_len(len(states_filter))
    for state in states_filter:
        writer.compact_string(state)
    return writer.tags().to_bytes()


def parse_list_groups_response(reader: Reader, version: int = 5) -> Dict[str, Any]:
    def parse_group() -> Dict[str, Any]:
        entry = {
            "group_id": reader.read_compact_string(),
            "protocol_type": reader.read_compact_string(),
            "group_state": reader.read_compact_string() if version >= 4 else "",
            "group_type": reader.read_compact_string() if version >= 5 else "",
        }
        return entry

    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
        "groups": reader.read_tagged_array(parse_group),
    }
    reader.finish_tagged()
    return response


def encode_consumer_subscription(topics: Sequence[str]) -> bytes:
    writer = Writer().i16(0).i32(len(topics))
    for topic in topics:
        writer.string(topic)
    return writer.nullable_bytes(None).to_bytes()


def encode_join_group_v7_request(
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


def parse_join_group_v7_response(reader: Reader) -> Dict[str, Any]:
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


def encode_leave_group_v1_request(group_id: str, member_id: str) -> bytes:
    return Writer().string(group_id).string(member_id).to_bytes()


def parse_leave_group_v1_response(reader: Reader) -> Dict[str, Any]:
    response = {
        "throttle_time_ms": reader.read_i32(),
        "error_code": reader.read_i16(),
    }
    reader.ensure_end()
    return response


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
        frame = encode_request_frame(
            api_key, api_version, body, correlation_id, self.client_id
        )
        return correlation_id, frame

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


def _expect_ok(error_code: int, label: str, message: Optional[str] = None) -> None:
    if error_code != ERR_NONE:
        suffix = f" ({message})" if message else " (expected 0)"
        raise CheckError(f"{label} error_code={error_code}{suffix}")


def create_topic(
    client: KafkaClient,
    topic: str,
    partitions: int = 1,
    replication_factor: int = 1,
    timeout_ms: int = 5000,
    configs: Optional[Sequence[Tuple[str, str]]] = None,
) -> Dict[str, Any]:
    reader = client.request(
        API_CREATE_TOPICS,
        5,
        encode_create_topics_request(
            [(topic, partitions, replication_factor)],
            timeout_ms=timeout_ms,
            configs=configs,
        ),
    )
    _, results = parse_create_topics_response(reader)
    return _find_one(results, f"CreateTopics '{topic}'", name=topic)


def delete_topics(client: KafkaClient, topics: Sequence[str], timeout_ms: int = 5000) -> List[Dict[str, Any]]:
    reader = client.request(
        API_DELETE_TOPICS, 5, encode_delete_topics_request(topics, timeout_ms=timeout_ms)
    )
    return parse_delete_topics_response(reader)["responses"]


def fetch_metadata(client: KafkaClient, topics: Sequence[str]) -> Dict[str, Any]:
    return parse_metadata_response(
        client.request(API_METADATA, 9, encode_metadata_request(topics))
    )


def wait_for_topic(
    client: KafkaClient,
    topic: str,
    expected_partitions: int,
    timeout: float = 5.0,
) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_problem = "no metadata response"
    while True:
        try:
            metadata = fetch_metadata(client, [topic])
            topic_meta = _find_one(
                metadata["topics"], f"Metadata topic '{topic}'", name=topic
            )
            if topic_meta["error_code"] != ERR_NONE:
                last_problem = f"topic error_code={topic_meta['error_code']}"
            elif len(topic_meta["partitions"]) != expected_partitions:
                last_problem = (
                    f"{len(topic_meta['partitions'])} partitions "
                    f"(expected {expected_partitions})"
                )
            else:
                bad = [
                    partition
                    for partition in topic_meta["partitions"]
                    if partition["error_code"] != ERR_NONE or partition["leader_id"] < 0
                ]
                if not bad:
                    return topic_meta
                last_problem = f"partition unavailable: {bad[0]}"
        except (CheckError, ProtocolError, KafkaTransportError) as exc:
            last_problem = str(exc)
        if time.monotonic() >= deadline:
            raise CheckError(f"topic '{topic}' not ready within {timeout:g}s: {last_problem}")
        time.sleep(0.05)


def produce_batch(
    client: KafkaClient,
    topic: str,
    partition: int,
    records: bytes,
    *,
    acks: int = 1,
    timeout_ms: int = 10000,
) -> Dict[str, Any]:
    reader = client.request(
        API_PRODUCE,
        9,
        encode_produce_request(topic, partition, records, acks=acks, timeout_ms=timeout_ms),
    )
    partitions, throttle_ms = parse_produce_response(reader)
    result = dict(
        _find_one(
            partitions,
            f"Produce response {topic}[{partition}]",
            topic=topic,
            partition=partition,
        )
    )
    result["throttle_time_ms"] = throttle_ms
    return result


def fetch_partition(
    client: KafkaClient,
    topic: str,
    partition: int,
    offset: int,
    *,
    max_wait_ms: int = 1000,
    max_bytes: int = 16 * 1024 * 1024,
    partition_max_bytes: int = 16 * 1024 * 1024,
) -> Dict[str, Any]:
    response = parse_fetch_response(
        client.request(
            API_FETCH,
            12,
            encode_fetch_request(
                topic,
                partition,
                offset,
                max_wait_ms=max_wait_ms,
                min_bytes=1,
                max_bytes=max_bytes,
                partition_max_bytes=partition_max_bytes,
            ),
        ),
        12,
    )
    _expect_ok(response["error_code"], "Fetch v12 top-level")
    topic_entry = _find_one(
        response["responses"], f"Fetch topic '{topic}'", topic=topic
    )
    return _find_one(
        topic_entry["partitions"],
        f"Fetch {topic}[{partition}]",
        partition_index=partition,
    )


def list_offset(client: KafkaClient, topic: str, partition: int, timestamp: int) -> Dict[str, Any]:
    _, results = parse_list_offsets_response(
        client.request(API_LIST_OFFSETS, 5, encode_list_offsets_request(topic, partition, timestamp))
    )
    return _find_one(
        results,
        f"ListOffsets {topic}[{partition}]",
        topic=topic,
        partition_index=partition,
    )


def print_check_report(results: Sequence[CheckResult]) -> None:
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
    failures = [(i, result) for i, result in enumerate(results, 1) if not result.passed]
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


class InteropSuite:
    def __init__(self, host: str, port: int, timeout: float, seed: int) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        run_rng = random.Random(seed)
        token = f"{os.getpid():x}-{int(time.time() * 1000):x}-{run_rng.getrandbits(16):04x}"
        self.topic = f"tailbird-iop-{token}"
        self.offset_group = f"tailbird-iop-offset-{token}"
        self.delete_group = f"tailbird-iop-delete-{token}"
        self.max_topic = f"tailbird-iop-max-{token}"
        self.retention_topic = f"tailbird-iop-ret-{token}"
        self.empty_filter_group = f"tailbird-iop-emptyf-{token}"
        self.stable_filter_group = f"tailbird-iop-stablef-{token}"
        self.stable_member_id: Optional[str] = None
        self.extra_topics: List[str] = []
        self.kafka = KafkaClient(host, port, timeout)
        self.results: List[CheckResult] = []
        self.connect_error: Optional[str] = None
        self.topic_ready = False
        self.created_topic = False
        self.next_offset = 0
        self.expected_batches: List[Tuple[int, int, List[Tuple[Optional[bytes], Optional[bytes]]]]] = []
        self.partition_count = 1

    def run(self) -> List[CheckResult]:
        try:
            self.kafka.connect()
        except Exception as exc:
            self.connect_error = str(exc)
        try:
            for name, check in self._checks():
                self._run_check(name, check)
        finally:
            self.kafka.close()
        return self.results

    def _checks(self) -> List[Tuple[str, Callable[[], str]]]:
        return [
            ("ApiVersions (key 18, v4)", self.test_api_versions),
            ("Interop topic setup + warmup", self.test_setup_topic),
            ("Compression codec 0 (none)", lambda: self.test_codec(0)),
            ("Compression codec 1 (gzip)", lambda: self.test_codec(1)),
            ("Compression codec 2 (snappy)", lambda: self.test_codec(2)),
            ("Compression codec 3 (lz4)", lambda: self.test_codec(3)),
            ("Compression codec 4 (zstd)", lambda: self.test_codec(4)),
            ("Fetch all compressed batches", self.test_fetch_all),
            ("DescribeCluster (key 60, v1)", self.test_describe_cluster),
            ("IncrementalAlterConfigs (key 44, v1)", self.test_incremental_alter_configs),
            ("CreatePartitions (key 37, v3)", self.test_create_partitions),
            ("OffsetDelete (key 47, v0)", self.test_offset_delete),
            ("DeleteGroups (key 42, v2)", self.test_delete_groups),
            ("DescribeConfigs broker (key 32, v4)", self.test_describe_configs_broker),
            ("max.message.bytes enforcement", self.test_max_message_bytes),
            ("retention.bytes pruning via ListOffsets", self.test_retention_bytes_pruning),
            ("ListGroups v4 states_filter Empty", self.test_list_groups_empty_filter),
            ("Cleanup interop topic", self.test_cleanup),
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
        if self.connect_error is not None:
            raise CheckError(f"Kafka connection unavailable: {self.connect_error}")
        if not self.kafka.connected:
            reason = self.kafka.last_error or "connection closed"
            raise CheckError(f"Kafka connection is not usable: {reason}")

    def _require_topic(self) -> None:
        self._require_kafka()
        if not self.topic_ready:
            raise CheckError("interop topic is not ready: setup check did not succeed")

    def _create_extra_topic(
        self,
        name: str,
        configs: Optional[Sequence[Tuple[str, str]]] = None,
    ) -> None:
        self._require_kafka()
        result = create_topic(
            self.kafka,
            name,
            partitions=1,
            replication_factor=1,
            configs=configs,
        )
        _expect_ok(
            result["error_code"],
            f"CreateTopics '{name}'",
            result.get("error_message"),
        )
        self.extra_topics.append(name)
        wait_for_topic(self.kafka, name, 1)

    def test_api_versions(self) -> str:
        self._require_kafka()
        error_code, api_keys, throttle_ms = parse_api_versions_response(
            self.kafka.request(API_API_VERSIONS, 4, encode_api_versions_request(4)),
            4,
        )
        _expect_ok(error_code, "ApiVersions")
        ranges = {
            key: (min_version, max_version)
            for key, min_version, max_version in api_keys
        }
        required = {
            API_PRODUCE: 9,
            API_FETCH: 12,
            API_CREATE_PARTITIONS: 3,
            API_DELETE_GROUPS: 2,
            API_INCREMENTAL_ALTER_CONFIGS: 1,
            API_OFFSET_DELETE: 0,
            API_DESCRIBE_CLUSTER: 1,
        }
        for key, version in required.items():
            min_version, max_version = ranges.get(key, (-1, -1))
            if not min_version <= version <= max_version:
                raise CheckError(
                    f"ApiVersions key {key} range {min_version}..{max_version} does not include v{version}"
                )
        new_keys = (
            API_CREATE_PARTITIONS,
            API_DELETE_GROUPS,
            API_INCREMENTAL_ALTER_CONFIGS,
            API_OFFSET_DELETE,
            API_DESCRIBE_CLUSTER,
        )
        advertised = ", ".join(
            f"{key}:v{ranges[key][0]}..v{ranges[key][1]}" for key in new_keys
        )
        return f"{len(api_keys)} APIs advertised; new admin: {advertised}; throttle_ms={throttle_ms}"

    def test_setup_topic(self) -> str:
        self._require_kafka()
        result = create_topic(self.kafka, self.topic, partitions=1, replication_factor=1)
        _expect_ok(result["error_code"], f"CreateTopics '{self.topic}'", result.get("error_message"))
        self.created_topic = True
        wait_for_topic(self.kafka, self.topic, 1)
        warmup_records = [(b"warmup", b"tailbird-interop-warmup")]
        batch = build_record_batch(warmup_records, base_offset=0, codec=0)
        produced = produce_batch(self.kafka, self.topic, 0, batch, acks=1)
        _expect_ok(produced["error_code"], "warmup Produce", produced.get("error_message"))
        if produced["base_offset"] != 0:
            raise CheckError(f"warmup base_offset={produced['base_offset']} (expected 0)")
        partition = fetch_partition(self.kafka, self.topic, 0, 0)
        _expect_ok(partition["error_code"], "warmup Fetch")
        decoded = decode_record_batches(partition["records"] or b"")
        if len(decoded) != 1:
            raise CheckError(f"warmup fetch returned {len(decoded)} batches (expected 1)")
        self._verify_batch(decoded[0], 0, 0, warmup_records)
        self.expected_batches.append((0, 0, warmup_records))
        self.next_offset = 1
        self.topic_ready = True
        return f"topic={self.topic}, partitions=1, warmup offset=0 crc=0x{decoded[0].crc:08x}"

    @staticmethod
    def _interop_records(codec: int) -> List[Tuple[bytes, bytes]]:
        records: List[Tuple[bytes, bytes]] = []
        for index in range(4):
            key = f"codec-{codec}-key-{index}".encode() + bytes([0, codec, index, 0xFE, 0xFF])
            unit = (
                f"codec={codec};record={index};tailbird-compression-interop;".encode()
                + bytes(range(256))
            )
            value = unit * 8 + struct.pack(">II", codec, index)
            records.append((key, value))
        return records

    @staticmethod
    def _verify_batch(
        batch: DecodedBatch,
        expected_base_offset: int,
        expected_codec: int,
        expected_records: Sequence[Tuple[Optional[bytes], Optional[bytes]]],
    ) -> None:
        if batch.base_offset != expected_base_offset:
            raise CheckError(
                f"batch base_offset={batch.base_offset} (expected {expected_base_offset})"
            )
        if struct.unpack_from(">q", batch.raw, 0)[0] != expected_base_offset:
            raise CheckError("raw RecordBatch base_offset field was not patched")
        if batch.codec != expected_codec:
            raise CheckError(f"batch codec={batch.codec} (expected {expected_codec})")
        if batch.crc != batch.computed_crc or batch.crc != crc32c(batch.raw[21:]):
            raise CheckError("batch CRC-32C verification failed")
        if batch.batch_length != len(batch.raw) - 12:
            raise CheckError(f"batch_length={batch.batch_length} does not match {len(batch.raw) - 12}")
        if batch.raw[16] != 2:
            raise CheckError("RecordBatch magic is not 2")
        if batch.records_count != len(expected_records):
            raise CheckError(
                f"records_count={batch.records_count} (expected {len(expected_records)})"
            )
        if batch.records_count > 0 and batch.last_offset_delta != batch.records_count - 1:
            raise CheckError(
                f"last_offset_delta={batch.last_offset_delta} (expected {batch.records_count - 1})"
            )
        expected = [
            (expected_base_offset + index, key, value)
            for index, (key, value) in enumerate(expected_records)
        ]
        if batch.records != expected:
            raise CheckError(
                f"decoded records mismatch for batch at {expected_base_offset}: "
                f"expected {len(expected)} records, got {len(batch.records)}"
            )

    def test_codec(self, codec: int) -> str:
        self._require_topic()
        codec_names = {0: "none", 1: "gzip", 2: "snappy", 3: "lz4", 4: "zstd"}
        if codec == 4 and zstd is None:
            raise CheckError("zstandard module is not installed; codec 4 interop cannot run")
        records = self._interop_records(codec)
        raw_records = b"".join(
            encode_record(key, value, offset_delta=index)
            for index, (key, value) in enumerate(records)
        )
        compressed = compress_records(codec, raw_records)
        decompressed = decompress_records(codec, compressed)
        if decompressed != raw_records:
            raise CheckError(f"local {codec_names[codec]} round-trip failed")
        expected_offset = self.next_offset
        batch = build_record_batch(
            records,
            base_offset=0,
            codec=codec,
            base_timestamp=int(time.time() * 1000),
        )
        produced = produce_batch(self.kafka, self.topic, 0, batch, acks=1)
        _expect_ok(
            produced["error_code"],
            f"Produce codec {codec_names[codec]}",
            produced.get("error_message"),
        )
        if produced["base_offset"] != expected_offset:
            raise CheckError(
                f"codec {codec_names[codec]} base_offset={produced['base_offset']} "
                f"(expected {expected_offset})"
            )
        partition = fetch_partition(self.kafka, self.topic, 0, expected_offset)
        _expect_ok(partition["error_code"], f"Fetch codec {codec_names[codec]}")
        records_bytes = partition["records"]
        if not records_bytes:
            raise CheckError(f"Fetch codec {codec_names[codec]} returned empty records")
        decoded = decode_record_batches(records_bytes)
        if len(decoded) != 1:
            raise CheckError(
                f"Fetch codec {codec_names[codec]} returned {len(decoded)} batches (expected 1)"
            )
        self._verify_batch(decoded[0], expected_offset, codec, records)
        self.expected_batches.append((expected_offset, codec, list(records)))
        self.next_offset += len(records)
        return (
            f"codec={codec_names[codec]} offset={expected_offset}..{self.next_offset - 1}, "
            f"records={len(records)}, payload={len(raw_records)}B compressed={len(compressed)}B, "
            f"crc=0x{decoded[0].crc:08x}"
        )

    def test_fetch_all(self) -> str:
        self._require_topic()
        if not self.expected_batches:
            raise CheckError("no compressed batches were produced")
        partition = fetch_partition(self.kafka, self.topic, 0, 0, max_bytes=32 * 1024 * 1024, partition_max_bytes=32 * 1024 * 1024)
        _expect_ok(partition["error_code"], "Fetch all batches")
        records_bytes = partition["records"] or b""
        decoded = decode_record_batches(records_bytes)
        if len(decoded) != len(self.expected_batches):
            raise CheckError(
                f"combined fetch returned {len(decoded)} batches (expected {len(self.expected_batches)})"
            )
        total_records = 0
        for batch, (offset, codec, records) in zip(decoded, self.expected_batches):
            self._verify_batch(batch, offset, codec, records)
            total_records += len(records)
        codecs = sorted({codec for _, codec, _ in self.expected_batches})
        return (
            f"batches={len(decoded)}, records={total_records}, bytes={len(records_bytes)}, "
            f"codecs={','.join(str(codec) for codec in codecs)} verified in order"
        )

    def test_describe_cluster(self) -> str:
        self._require_kafka()
        response = parse_describe_cluster_response(
            self.kafka.request(API_DESCRIBE_CLUSTER, 1, encode_describe_cluster_request(False, 1))
        )
        _expect_ok(response["error_code"], "DescribeCluster", response.get("error_message"))
        if response["endpoint_type"] != 1:
            raise CheckError(
                f"DescribeCluster endpoint_type={response['endpoint_type']} (expected 1)"
            )
        if not response["cluster_id"]:
            raise CheckError("DescribeCluster returned an empty cluster_id")
        if not response["brokers"]:
            raise CheckError("DescribeCluster returned no brokers")
        broker_ids = {broker["broker_id"] for broker in response["brokers"]}
        if response["controller_id"] not in broker_ids:
            raise CheckError(
                f"controller_id={response['controller_id']} is not in broker list {sorted(broker_ids)}"
            )
        for broker in response["brokers"]:
            if not broker["host"] or not 1 <= broker["port"] <= 65535:
                raise CheckError(f"invalid broker endpoint: {broker!r}")
        return (
            f"cluster_id={response['cluster_id']}, controller={response['controller_id']}, "
            f"endpoint_type={response['endpoint_type']}, brokers={response['brokers']!r}"
        )

    def test_incremental_alter_configs(self) -> str:
        self._require_topic()
        retention_ms = "604800000"
        throttle_ms, responses = parse_incremental_alter_configs_response(
            self.kafka.request(
                API_INCREMENTAL_ALTER_CONFIGS,
                1,
                encode_incremental_alter_configs_request(
                    [(2, self.topic, [("retention.ms", 0, retention_ms)])]
                ),
            )
        )
        resource = _find_one(
            responses,
            f"IncrementalAlterConfigs '{self.topic}'",
            resource_name=self.topic,
            resource_type=2,
        )
        _expect_ok(
            resource["error_code"],
            f"IncrementalAlterConfigs '{self.topic}'",
            resource.get("error_message"),
        )
        described = parse_describe_configs_response(
            self.kafka.request(
                API_DESCRIBE_CONFIGS,
                4,
                encode_describe_configs_request(2, self.topic, ["retention.ms"], 4),
            ),
            4,
        )
        result = _find_one(
            described["results"],
            f"DescribeConfigs '{self.topic}'",
            resource_name=self.topic,
            resource_type=2,
        )
        _expect_ok(result["error_code"], f"DescribeConfigs '{self.topic}'", result.get("error_message"))
        config = _find_one(
            result["configs"], "DescribeConfigs retention.ms", name="retention.ms"
        )
        if config["value"] != retention_ms:
            raise CheckError(
                f"retention.ms={config['value']!r} (expected {retention_ms!r})"
            )
        return (
            f"SET retention.ms={retention_ms} verified via DescribeConfigs v4, "
            f"throttle_ms={throttle_ms}"
        )

    def test_create_partitions(self) -> str:
        self._require_topic()
        expected_partitions = 3
        throttle_ms, results = parse_create_partitions_response(
            self.kafka.request(
                API_CREATE_PARTITIONS,
                3,
                encode_create_partitions_request(
                    [(self.topic, expected_partitions, None)], timeout_ms=10000
                ),
            )
        )
        result = _find_one(results, f"CreatePartitions '{self.topic}'", name=self.topic)
        _expect_ok(
            result["error_code"],
            f"CreatePartitions '{self.topic}'",
            result.get("error_message"),
        )
        metadata = wait_for_topic(self.kafka, self.topic, expected_partitions)
        indexes = sorted(partition["partition_index"] for partition in metadata["partitions"])
        if indexes != [0, 1, 2]:
            raise CheckError(f"partition indexes after expansion={indexes} (expected [0, 1, 2])")
        self.partition_count = expected_partitions
        new_partition = 2
        records = [(b"post-expand", b"partition-2-ready")]
        batch = build_record_batch(records, base_offset=0)
        produced = produce_batch(self.kafka, self.topic, new_partition, batch, acks=1)
        _expect_ok(produced["error_code"], "Produce to new partition 2", produced.get("error_message"))
        if produced["base_offset"] != 0:
            raise CheckError(
                f"new partition 2 base_offset={produced['base_offset']} (expected 0)"
            )
        fetched = fetch_partition(self.kafka, self.topic, new_partition, 0)
        _expect_ok(fetched["error_code"], "Fetch from new partition 2")
        decoded = decode_record_batches(fetched["records"] or b"")
        if len(decoded) != 1:
            raise CheckError(f"new partition fetch returned {len(decoded)} batches (expected 1)")
        self._verify_batch(decoded[0], 0, 0, records)
        return (
            f"partitions 1 -> {expected_partitions} verified via Metadata, "
            f"new partition 2 produce/fetch ok, throttle_ms={throttle_ms}"
        )

    def test_offset_delete(self) -> str:
        self._require_topic()
        group_id = self.offset_group
        topic = self.topic
        partition = 0
        commit = parse_offset_commit_response(
            self.kafka.request(
                API_OFFSET_COMMIT,
                8,
                encode_offset_commit_request(
                    group_id, -1, "", topic, partition, 42, metadata="offset-delete"
                ),
            )
        )
        commit_topic = _find_one(commit["topics"], f"OffsetCommit topic '{topic}'", name=topic)
        commit_partition = _find_one(
            commit_topic["partitions"],
            f"OffsetCommit {topic}[{partition}]",
            partition_index=partition,
        )
        _expect_ok(commit_partition["error_code"], "OffsetCommit for OffsetDelete")
        before = parse_offset_fetch_response(
            self.kafka.request(
                API_OFFSET_FETCH,
                7,
                encode_offset_fetch_request(group_id, [(topic, [partition])]),
            )
        )
        _expect_ok(before["error_code"], "OffsetFetch before OffsetDelete")
        before_topic = _find_one(before["topics"], f"OffsetFetch topic '{topic}'", name=topic)
        before_partition = _find_one(
            before_topic["partitions"],
            f"OffsetFetch {topic}[{partition}]",
            partition_index=partition,
        )
        _expect_ok(before_partition["error_code"], "OffsetFetch before delete partition")
        if before_partition["committed_offset"] != 42:
            raise CheckError(
                f"committed_offset before delete={before_partition['committed_offset']} (expected 42)"
            )
        deleted = parse_offset_delete_response(
            self.kafka.request(
                API_OFFSET_DELETE,
                0,
                encode_offset_delete_request(group_id, [(topic, [partition])]),
            )
        )
        _expect_ok(deleted["error_code"], "OffsetDelete top-level")
        deleted_topic = _find_one(deleted["topics"], f"OffsetDelete topic '{topic}'", name=topic)
        deleted_partition = _find_one(
            deleted_topic["partitions"],
            f"OffsetDelete {topic}[{partition}]",
            partition_index=partition,
        )
        _expect_ok(deleted_partition["error_code"], "OffsetDelete partition")
        after = parse_offset_fetch_response(
            self.kafka.request(
                API_OFFSET_FETCH,
                7,
                encode_offset_fetch_request(group_id, [(topic, [partition])]),
            )
        )
        _expect_ok(after["error_code"], "OffsetFetch after OffsetDelete")
        after_topic = next((entry for entry in after["topics"] if entry["name"] == topic), None)
        after_partition = None
        if after_topic is not None:
            after_partition = next(
                (
                    entry
                    for entry in after_topic["partitions"]
                    if entry["partition_index"] == partition
                ),
                None,
            )
        if after_partition is not None:
            _expect_ok(after_partition["error_code"], "OffsetFetch after delete partition")
            if after_partition["committed_offset"] != -1:
                raise CheckError(
                    f"committed_offset after OffsetDelete={after_partition['committed_offset']} "
                    f"(expected -1)"
                )
        return (
            f"group={group_id}, committed 42 -> deleted -> committed_offset=-1 "
            f"(throttle_ms={deleted['throttle_time_ms']})"
        )

    def test_delete_groups(self) -> str:
        self._require_topic()
        group_id = self.delete_group
        topic = self.topic
        commit = parse_offset_commit_response(
            self.kafka.request(
                API_OFFSET_COMMIT,
                8,
                encode_offset_commit_request(
                    group_id, -1, "", topic, 0, 7, metadata="delete-group"
                ),
            )
        )
        commit_topic = _find_one(commit["topics"], f"OffsetCommit topic '{topic}'", name=topic)
        commit_partition = _find_one(
            commit_topic["partitions"], f"OffsetCommit {topic}[0]", partition_index=0
        )
        _expect_ok(commit_partition["error_code"], "OffsetCommit for DeleteGroups")
        before = parse_list_groups_response(
            self.kafka.request(API_LIST_GROUPS, 5, encode_list_groups_request())
        )
        _expect_ok(before["error_code"], "ListGroups before DeleteGroups")
        before_ids = {group["group_id"] for group in before["groups"]}
        if group_id not in before_ids:
            raise CheckError(f"group {group_id!r} missing from ListGroups before deletion")
        throttle_ms, results = parse_delete_groups_response(
            self.kafka.request(API_DELETE_GROUPS, 2, encode_delete_groups_request([group_id]))
        )
        result = _find_one(results, f"DeleteGroups '{group_id}'", group_id=group_id)
        _expect_ok(result["error_code"], f"DeleteGroups '{group_id}'")
        after = parse_list_groups_response(
            self.kafka.request(API_LIST_GROUPS, 5, encode_list_groups_request())
        )
        _expect_ok(after["error_code"], "ListGroups after DeleteGroups")
        after_ids = {group["group_id"] for group in after["groups"]}
        if group_id in after_ids:
            raise CheckError(f"group {group_id!r} still present after DeleteGroups")
        return (
            f"group={group_id}, listed before -> DeleteGroups v2 -> absent after, "
            f"throttle_ms={throttle_ms}"
        )

    def test_describe_configs_broker(self) -> str:
        self._require_kafka()
        response = parse_describe_configs_response(
            self.kafka.request(
                API_DESCRIBE_CONFIGS,
                4,
                encode_describe_configs_request(4, "1", None, 4),
            ),
            4,
        )
        result = _find_one(
            response["results"],
            "DescribeConfigs broker '1'",
            resource_type=4,
            resource_name="1",
        )
        _expect_ok(
            result["error_code"],
            "DescribeConfigs broker '1'",
            result.get("error_message"),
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
                    f"DescribeConfigs broker '1' config {name!r} has empty value {value!r}"
                )
        return (
            f"{len(configs)} broker configs, auto.create.topics.enable="
            f"{configs['auto.create.topics.enable']}, "
            f"message.max.bytes={configs['message.max.bytes']}, "
            f"throttle_ms={response['throttle_time_ms']}"
        )

    def test_max_message_bytes(self) -> str:
        self._require_topic()
        topic = self.max_topic
        self._create_extra_topic(topic)
        throttle_ms, responses = parse_incremental_alter_configs_response(
            self.kafka.request(
                API_INCREMENTAL_ALTER_CONFIGS,
                1,
                encode_incremental_alter_configs_request(
                    [(2, topic, [("max.message.bytes", 0, "256")])]
                ),
            )
        )
        resource = _find_one(
            responses,
            f"IncrementalAlterConfigs '{topic}'",
            resource_name=topic,
            resource_type=2,
        )
        _expect_ok(
            resource["error_code"],
            f"IncrementalAlterConfigs '{topic}'",
            resource.get("error_message"),
        )
        described = parse_describe_configs_response(
            self.kafka.request(
                API_DESCRIBE_CONFIGS,
                4,
                encode_describe_configs_request(2, topic, ["max.message.bytes"], 4),
            ),
            4,
        )
        config_result = _find_one(
            described["results"],
            f"DescribeConfigs '{topic}'",
            resource_type=2,
            resource_name=topic,
        )
        _expect_ok(
            config_result["error_code"],
            f"DescribeConfigs '{topic}'",
            config_result.get("error_message"),
        )
        config = _find_one(
            config_result["configs"],
            "DescribeConfigs max.message.bytes",
            name="max.message.bytes",
        )
        if config["value"] != "256":
            raise CheckError(
                f"max.message.bytes={config['value']!r} (expected '256')"
            )
        before = list_offset(self.kafka, topic, 0, -1)
        _expect_ok(before["error_code"], "ListOffsets latest before oversized Produce")
        batch = build_record_batch([(None, b"x" * 442)], base_offset=0)
        if len(batch) != 512:
            raise CheckError(f"oversized test batch length={len(batch)} (expected 512)")
        rejected = produce_batch(self.kafka, topic, 0, batch, acks=1)
        if rejected["error_code"] != ERR_MESSAGE_TOO_LARGE:
            raise CheckError(
                f"oversized Produce error_code={rejected['error_code']} "
                f"(expected {ERR_MESSAGE_TOO_LARGE} ERR_MESSAGE_TOO_LARGE)"
            )
        if rejected["base_offset"] != -1:
            raise CheckError(
                f"oversized Produce base_offset={rejected['base_offset']} (expected -1)"
            )
        after = list_offset(self.kafka, topic, 0, -1)
        _expect_ok(after["error_code"], "ListOffsets latest after oversized Produce")
        if after["offset"] != before["offset"]:
            raise CheckError(
                f"offset changed after rejected Produce: {before['offset']} -> {after['offset']}"
            )
        accepted = produce_batch(
            self.kafka,
            topic,
            0,
            build_record_batch([(b"small", b"fits")], base_offset=0),
            acks=1,
        )
        _expect_ok(
            accepted["error_code"],
            "Produce after rejected oversized batch",
            accepted.get("error_message"),
        )
        if accepted["base_offset"] != before["offset"]:
            raise CheckError(
                f"next Produce base_offset={accepted['base_offset']} "
                f"(expected {before['offset']})"
            )
        return (
            f"max.message.bytes=256 rejected 512B RecordBatch with error_code=10, "
            f"latest offset={after['offset']} unchanged, next base_offset="
            f"{accepted['base_offset']}, throttle_ms={throttle_ms}"
        )

    def test_retention_bytes_pruning(self) -> str:
        self._require_topic()
        topic = self.retention_topic
        self._create_extra_topic(topic, configs=[("retention.bytes", "512")])
        described = parse_describe_configs_response(
            self.kafka.request(
                API_DESCRIBE_CONFIGS,
                4,
                encode_describe_configs_request(2, topic, ["retention.bytes"], 4),
            ),
            4,
        )
        config_result = _find_one(
            described["results"],
            f"DescribeConfigs '{topic}'",
            resource_type=2,
            resource_name=topic,
        )
        _expect_ok(
            config_result["error_code"],
            f"DescribeConfigs '{topic}'",
            config_result.get("error_message"),
        )
        config = _find_one(
            config_result["configs"],
            "DescribeConfigs retention.bytes",
            name="retention.bytes",
        )
        if config["value"] != "512":
            raise CheckError(
                f"retention.bytes={config['value']!r} (expected '512')"
            )
        batch_count = 8
        expected_total = 0
        for index in range(batch_count):
            batch = build_record_batch(
                [(None, b"p" * 230)],
                base_offset=0,
                base_timestamp=int(time.time() * 1000) + index,
            )
            if len(batch) != 300:
                raise CheckError(
                    f"retention test batch {index} length={len(batch)} (expected 300)"
                )
            produced = produce_batch(self.kafka, topic, 0, batch, acks=1)
            _expect_ok(
                produced["error_code"],
                f"retention Produce batch {index}",
                produced.get("error_message"),
            )
            if produced["base_offset"] != expected_total:
                raise CheckError(
                    f"retention batch {index} base_offset={produced['base_offset']} "
                    f"(expected {expected_total})"
                )
            expected_total += 1
        earliest = list_offset(self.kafka, topic, 0, -2)
        _expect_ok(earliest["error_code"], "ListOffsets earliest")
        latest = list_offset(self.kafka, topic, 0, -1)
        _expect_ok(latest["error_code"], "ListOffsets latest")
        if earliest["offset"] <= 0:
            raise CheckError(
                f"earliest log_start_offset={earliest['offset']} (expected > 0)"
            )
        if latest["offset"] != expected_total:
            raise CheckError(
                f"latest offset={latest['offset']} (expected {expected_total})"
            )
        return (
            f"retention.bytes=512 pruned {batch_count}x300B batches: "
            f"log_start_offset={earliest['offset']}, latest_offset={latest['offset']} "
            f"(expected {expected_total})"
        )

    def test_list_groups_empty_filter(self) -> str:
        self._require_topic()
        empty_group_id = self.empty_filter_group
        stable_group_id = self.stable_filter_group
        commit = parse_offset_commit_response(
            self.kafka.request(
                API_OFFSET_COMMIT,
                8,
                encode_offset_commit_request(
                    empty_group_id,
                    -1,
                    "",
                    self.topic,
                    0,
                    17,
                    metadata="empty-filter",
                ),
            )
        )
        commit_topic = _find_one(
            commit["topics"], f"OffsetCommit topic '{self.topic}'", name=self.topic
        )
        commit_partition = _find_one(
            commit_topic["partitions"],
            f"OffsetCommit {self.topic}[0]",
            partition_index=0,
        )
        _expect_ok(
            commit_partition["error_code"],
            "OffsetCommit for Empty filter group",
        )
        subscription = encode_consumer_subscription([self.topic])
        member_id = ""
        join: Dict[str, Any] = {}
        for attempt in range(2):
            join = parse_join_group_v7_response(
                self.kafka.request(
                    API_JOIN_GROUP,
                    7,
                    encode_join_group_v7_request(
                        stable_group_id,
                        member_id,
                        protocols=[("range", subscription)],
                    ),
                )
            )
            if (
                join["error_code"] == ERR_MEMBER_ID_REQUIRED
                and attempt == 0
                and join["member_id"]
            ):
                member_id = join["member_id"]
                continue
            break
        _expect_ok(join["error_code"], f"JoinGroup '{stable_group_id}'")
        if not join["member_id"]:
            raise CheckError(f"JoinGroup '{stable_group_id}' returned empty member_id")
        self.stable_member_id = join["member_id"]
        sync = self.kafka.request(
            API_SYNC_GROUP,
            1,
            Writer()
            .string(stable_group_id)
            .i32(join["generation_id"])
            .string(join["member_id"])
            .i32(1)
            .string(join["member_id"])
            .nullable_bytes(b"part")
            .to_bytes(),
        )
        sync.read_i32()
        _expect_ok(sync.read_i16(), f"SyncGroup '{stable_group_id}'")

        def list_groups(states_filter: Sequence[str]) -> List[Dict[str, Any]]:
            response = parse_list_groups_response(
                self.kafka.request(
                    API_LIST_GROUPS,
                    4,
                    encode_list_groups_v4_request(states_filter),
                ),
                4,
            )
            _expect_ok(
                response["error_code"],
                f"ListGroups v4 states_filter={list(states_filter)!r}",
            )
            return response["groups"]

        unfiltered = list_groups([])
        unfiltered_ids = {group["group_id"] for group in unfiltered}
        if empty_group_id not in unfiltered_ids:
            raise CheckError(f"unfiltered ListGroups v4 omitted Empty group {empty_group_id!r}")
        if stable_group_id not in unfiltered_ids:
            raise CheckError(f"unfiltered ListGroups v4 omitted Stable group {stable_group_id!r}")
        empty_groups = list_groups(["Empty"])
        wrong_empty = [
            group for group in empty_groups if group["group_state"] != "Empty"
        ]
        if wrong_empty:
            raise CheckError(
                f"states_filter=['Empty'] returned non-Empty groups: {wrong_empty!r}"
            )
        empty_ids = {group["group_id"] for group in empty_groups}
        if empty_group_id not in empty_ids:
            raise CheckError(
                f"states_filter=['Empty'] omitted '{empty_group_id}' "
                f"(got {sorted(empty_ids)!r})"
            )
        if stable_group_id in empty_ids:
            raise CheckError(
                f"states_filter=['Empty'] included Stable group '{stable_group_id}'"
            )
        stable_groups = list_groups(["Stable"])
        wrong_stable = [
            group for group in stable_groups if group["group_state"] != "Stable"
        ]
        if wrong_stable:
            raise CheckError(
                f"states_filter=['Stable'] returned non-Stable groups: {wrong_stable!r}"
            )
        stable_ids = {group["group_id"] for group in stable_groups}
        if stable_group_id not in stable_ids:
            raise CheckError(
                f"states_filter=['Stable'] omitted '{stable_group_id}' "
                f"(got {sorted(stable_ids)!r})"
            )
        if empty_group_id in stable_ids:
            raise CheckError(
                f"states_filter=['Stable'] included Empty group '{empty_group_id}'"
            )
        leave = parse_leave_group_v1_response(
            self.kafka.request(
                API_LEAVE_GROUP,
                1,
                encode_leave_group_v1_request(stable_group_id, self.stable_member_id),
            )
        )
        _expect_ok(leave["error_code"], f"LeaveGroup '{stable_group_id}'")
        self.stable_member_id = None
        return (
            f"Empty filter returned {len(empty_ids)} group(s) incl '{empty_group_id}' "
            f"and excluded Stable '{stable_group_id}'; Stable filter returned "
            f"{len(stable_ids)} group(s) and excluded Empty"
        )

    def test_cleanup(self) -> str:
        if self.connect_error is not None or not self.kafka.connected:
            if not self.created_topic and not self.extra_topics:
                return "no interop topic created"
            raise CheckError("cannot clean up interop topic: Kafka connection unavailable")
        for group_id in (
            self.offset_group,
            self.delete_group,
            self.empty_filter_group,
            self.stable_filter_group,
        ):
            if group_id == self.stable_filter_group and self.stable_member_id:
                try:
                    self.kafka.request(
                        API_LEAVE_GROUP,
                        1,
                        encode_leave_group_v1_request(group_id, self.stable_member_id),
                    )
                    self.stable_member_id = None
                except Exception:
                    pass
            try:
                self.kafka.request(API_DELETE_GROUPS, 2, encode_delete_groups_request([group_id]))
            except Exception:
                pass
        topics: List[str] = []
        if self.created_topic:
            topics.append(self.topic)
        topics.extend(self.extra_topics)
        if not topics:
            return "no interop topic created"
        results = delete_topics(self.kafka, topics)
        for topic_name in topics:
            result = _find_one(results, f"DeleteTopics '{topic_name}'", name=topic_name)
            _expect_ok(
                result["error_code"],
                f"DeleteTopics '{topic_name}'",
                result.get("error_message"),
            )
        if len(topics) == 1:
            return f"deleted topic={topics[0]}"
        return f"deleted topics={','.join(topics)}"


def run_interop(host: str, port: int, timeout: float, seed: int) -> int:
    print("Compression and new Admin API interop")
    print(f"  broker: {host}:{port}")
    print(f"  seed:   {seed}")
    print()
    suite = InteropSuite(host, port, timeout, seed)
    results = suite.run()
    print_check_report(results)
    return 0 if results and all(result.passed for result in results) else 1


NEWER_API_ANCHORS: Tuple[Tuple[str, int], ...] = (
    ("create_delegation_token", API_CREATE_DELEGATION_TOKEN),
    ("renew_delegation_token", API_RENEW_DELEGATION_TOKEN),
    ("expire_delegation_token", API_EXPIRE_DELEGATION_TOKEN),
    ("describe_delegation_token", API_DESCRIBE_DELEGATION_TOKEN),
    ("list_client_metrics_resources", API_LIST_CLIENT_METRICS_RESOURCES),
    ("add_raft_voter", API_ADD_RAFT_VOTER),
    ("remove_raft_voter", API_REMOVE_RAFT_VOTER),
    ("describe_share_group_offsets", API_DESCRIBE_SHARE_GROUP_OFFSETS),
    ("alter_share_group_offsets", API_ALTER_SHARE_GROUP_OFFSETS),
    ("delete_share_group_offsets", API_DELETE_SHARE_GROUP_OFFSETS),
    ("describe_quorum", API_DESCRIBE_QUORUM),
    ("consumer_group_describe", API_CONSUMER_GROUP_DESCRIBE),
    ("get_telemetry_subscriptions", API_GET_TELEMETRY_SUBSCRIPTIONS),
    ("push_telemetry", API_PUSH_TELEMETRY),
    ("share_group_describe", API_SHARE_GROUP_DESCRIBE),
    ("offset_for_leader_epoch", API_OFFSET_FOR_LEADER_EPOCH),
    ("describe_acls", API_DESCRIBE_ACLS),
    ("create_acls", API_CREATE_ACLS),
    ("delete_acls", API_DELETE_ACLS),
    ("describe_log_dirs", API_DESCRIBE_LOG_DIRS),
    ("elect_leaders", API_ELECT_LEADERS),
    ("alter_partition_reassignments", API_ALTER_PARTITION_REASSIGNMENTS),
    ("list_partition_reassignments", API_LIST_PARTITION_REASSIGNMENTS),
    ("describe_client_quotas", API_DESCRIBE_CLIENT_QUOTAS),
    ("alter_client_quotas", API_ALTER_CLIENT_QUOTAS),
    ("describe_user_scram_credentials", API_DESCRIBE_USER_SCRAM_CREDENTIALS),
    ("alter_user_scram_credentials", API_ALTER_USER_SCRAM_CREDENTIALS),
    ("describe_producers", API_DESCRIBE_PRODUCERS),
    ("describe_transactions", API_DESCRIBE_TRANSACTIONS),
    ("list_transactions", API_LIST_TRANSACTIONS),
    ("describe_topic_partitions", API_DESCRIBE_TOPIC_PARTITIONS),
)

EXTRA_MISSING_API_ANCHORS: Tuple[Tuple[str, int], ...] = (
    ("add_partitions_to_txn", API_ADD_PARTITIONS_TO_TXN),
    ("add_offsets_to_txn", API_ADD_OFFSETS_TO_TXN),
    ("end_txn", API_END_TXN),
    ("txn_offset_commit", API_TXN_OFFSET_COMMIT),
    ("sasl_authenticate", API_SASL_AUTHENTICATE),
    ("consumer_group_heartbeat", API_CONSUMER_GROUP_HEARTBEAT),
    ("share_group_heartbeat", API_SHARE_GROUP_HEARTBEAT),
    ("share_fetch", API_SHARE_FETCH),
    ("share_acknowledge", API_SHARE_ACKNOWLEDGE),
)

OLD_EXTRA_API_ANCHORS: Tuple[Tuple[str, int], ...] = (
    ("list_offsets", API_LIST_OFFSETS),
    ("offset_commit", API_OFFSET_COMMIT),
    ("offset_fetch", API_OFFSET_FETCH),
    ("find_coordinator", API_FIND_COORDINATOR),
    ("join_group", API_JOIN_GROUP),
    ("heartbeat", API_HEARTBEAT),
    ("leave_group", API_LEAVE_GROUP),
    ("sync_group", API_SYNC_GROUP),
    ("list_groups", API_LIST_GROUPS),
    ("sasl_handshake", API_SASL_HANDSHAKE),
    ("delete_topics", API_DELETE_TOPICS),
    ("delete_records", API_DELETE_RECORDS),
    ("init_producer_id", API_INIT_PRODUCER_ID),
    ("describe_configs", API_DESCRIBE_CONFIGS),
    ("alter_configs", API_ALTER_CONFIGS),
    ("incremental_alter_configs", API_INCREMENTAL_ALTER_CONFIGS),
    ("offset_delete", API_OFFSET_DELETE),
    ("describe_cluster", API_DESCRIBE_CLUSTER),
)

FLEX_LENGTH_TARGETS: Dict[int, Tuple[int, bytes]] = {
    API_CREATE_DELEGATION_TOKEN: (2, b""),
    API_RENEW_DELEGATION_TOKEN: (2, b""),
    API_EXPIRE_DELEGATION_TOKEN: (2, b""),
    API_DESCRIBE_DELEGATION_TOKEN: (2, b""),
    API_LIST_CLIENT_METRICS_RESOURCES: (0, b""),
    API_ADD_RAFT_VOTER: (
        0,
        Writer()
        .compact_nullable_string(None)
        .i32(5000)
        .i32(2)
        .raw(b"\x00" * 16)
        .to_bytes(),
    ),
    API_REMOVE_RAFT_VOTER: (
        0,
        Writer()
        .compact_nullable_string(None)
        .i32(5000)
        .i32(2)
        .raw(b"\x00" * 16)
        .to_bytes(),
    ),
    API_DESCRIBE_SHARE_GROUP_OFFSETS: (0, b""),
    API_ALTER_SHARE_GROUP_OFFSETS: (
        0,
        Writer().compact_string("tailbird-fuzz-group").to_bytes(),
    ),
    API_DELETE_SHARE_GROUP_OFFSETS: (
        0,
        Writer().compact_string("tailbird-fuzz-group").to_bytes(),
    ),
    API_DESCRIBE_QUORUM: (0, b""),
    API_CONSUMER_GROUP_DESCRIBE: (0, b""),
    API_GET_TELEMETRY_SUBSCRIPTIONS: (0, b"\x00" * 16),
    API_PUSH_TELEMETRY: (
        0,
        b"\x00" * 16 + Writer().i32(0).boolean(False).i8(0).to_bytes(),
    ),
    API_SHARE_GROUP_DESCRIBE: (0, b""),
    API_OFFSET_FOR_LEADER_EPOCH: (4, Writer().i32(-2).to_bytes()),
    API_ADD_PARTITIONS_TO_TXN: (
        3,
        Writer().compact_string("tailbird-fuzz-txn").i64(1).i16(0).to_bytes(),
    ),
    API_ADD_OFFSETS_TO_TXN: (3, b""),
    API_END_TXN: (3, b""),
    API_TXN_OFFSET_COMMIT: (
        3,
        Writer()
        .compact_string("tailbird-fuzz-txn")
        .compact_string("tailbird-fuzz-group")
        .i64(1)
        .i16(0)
        .i32(-1)
        .compact_string("")
        .compact_nullable_string(None)
        .to_bytes(),
    ),
    API_DESCRIBE_ACLS: (2, Writer().i8(0).to_bytes()),
    API_CREATE_ACLS: (2, b""),
    API_DELETE_ACLS: (2, b""),
    API_DESCRIBE_LOG_DIRS: (2, b""),
    API_SASL_AUTHENTICATE: (2, b""),
    API_ELECT_LEADERS: (2, Writer().i8(0).to_bytes()),
    API_ALTER_PARTITION_REASSIGNMENTS: (0, Writer().i32(60000).to_bytes()),
    API_LIST_PARTITION_REASSIGNMENTS: (0, Writer().i32(60000).to_bytes()),
    API_DESCRIBE_CLIENT_QUOTAS: (1, b""),
    API_ALTER_CLIENT_QUOTAS: (1, b""),
    API_DESCRIBE_USER_SCRAM_CREDENTIALS: (0, b""),
    API_ALTER_USER_SCRAM_CREDENTIALS: (0, b""),
    API_DESCRIBE_PRODUCERS: (0, b""),
    API_DESCRIBE_TRANSACTIONS: (0, b""),
    API_LIST_TRANSACTIONS: (0, b""),
    API_CONSUMER_GROUP_HEARTBEAT: (
        0,
        Writer()
        .compact_string("tailbird-fuzz-group")
        .compact_string("")
        .i32(0)
        .compact_nullable_string(None)
        .compact_nullable_string(None)
        .i32(1000)
        .to_bytes(),
    ),
    API_DESCRIBE_TOPIC_PARTITIONS: (0, b""),
    API_SHARE_GROUP_HEARTBEAT: (
        0,
        Writer()
        .compact_string("tailbird-fuzz-group")
        .compact_string("")
        .i32(0)
        .compact_nullable_string(None)
        .to_bytes(),
    ),
    API_SHARE_FETCH: (
        0,
        Writer()
        .compact_nullable_string(None)
        .compact_nullable_string(None)
        .i32(0)
        .i32(0)
        .i32(1)
        .i32(1024)
        .to_bytes(),
    ),
    API_SHARE_ACKNOWLEDGE: (
        0,
        Writer()
        .compact_nullable_string(None)
        .compact_nullable_string(None)
        .i32(0)
        .to_bytes(),
    ),
}

FUZZ_WEIGHTS: Tuple[Tuple[str, int], ...] = (
    ("truncated_frames", 21),
    ("length_prefixes", 7),
    ("truncated_headers", 7),
    ("invalid_api_keys", 7),
    ("unsupported_versions", 49),
    ("malformed_varints", 35),
    ("compact_lengths", 31),
    ("allocation_bombs", 49),
    ("tagged_fields", 7),
    ("record_batch_faults", 69),
    ("trickle", 7),
)


def _allocate_quotas(total: int, weights: Sequence[int]) -> List[int]:
    count = len(weights)
    if total < count:
        return [1 if index < total else 0 for index in range(count)]
    quotas = [1] * count
    remaining = total - count
    weight_sum = sum(weights)
    fractions: List[Tuple[int, float, int]] = []
    assigned = 0
    for index, weight in enumerate(weights):
        exact = remaining * weight / weight_sum
        whole = int(exact)
        quotas[index] += whole
        assigned += whole
        fractions.append((exact - whole, index))
    leftover = remaining - assigned
    for _, index in sorted(fractions, key=lambda item: (-item[0], item[1]))[:leftover]:
        quotas[index] += 1
    return quotas


def _declared_frame(payload: bytes, declared_length: Optional[int] = None) -> bytes:
    length = len(payload) if declared_length is None else declared_length
    return struct.pack(">I", length) + payload


def _raw_header_payload(
    api_key: int,
    api_version: int,
    correlation_id: int,
    client_id: Optional[str],
    header_tags: Optional[bytes] = None,
    force_header_tags: bool = False,
) -> bytes:
    header = (
        Writer()
        .i16(api_key)
        .i16(api_version)
        .i32(correlation_id)
        .nullable_string(client_id)
    )
    if is_flexible_version(api_key, api_version) or force_header_tags:
        header.raw(b"\x00" if header_tags is None else header_tags)
    return header.to_bytes()


def _request_with_raw_header(
    api_key: int,
    api_version: int,
    correlation_id: int,
    body: bytes,
    *,
    client_id: Optional[str] = DEFAULT_CLIENT_ID,
    header_tags: Optional[bytes] = None,
    force_header_tags: bool = False,
) -> bytes:
    payload = (
        _raw_header_payload(
            api_key,
            api_version,
            correlation_id,
            client_id,
            header_tags=header_tags,
            force_header_tags=force_header_tags,
        )
        + body
    )
    return _declared_frame(payload)


def _tags_payload(fields: Sequence[Tuple[int, bytes]], count_override: Optional[int] = None) -> bytes:
    writer = Writer().uvarint(len(fields) if count_override is None else count_override)
    for tag, data in fields:
        writer.uvarint(tag).uvarint(len(data)).raw(data)
    return writer.to_bytes()


def _flip_byte(data: bytes, offset: int, mask: int = 0xFF) -> bytes:
    mutable = bytearray(data)
    mutable[offset % len(mutable)] ^= mask
    return bytes(mutable)


def _custom_batch(
    template: bytes,
    payload: bytes,
    *,
    base_offset: Optional[int] = None,
    batch_length: Optional[int] = None,
    leader_epoch: Optional[int] = None,
    magic: Optional[int] = None,
    attributes: Optional[int] = None,
    last_offset_delta: Optional[int] = None,
    base_timestamp: Optional[int] = None,
    max_timestamp: Optional[int] = None,
    producer_id: Optional[int] = None,
    producer_epoch: Optional[int] = None,
    base_sequence: Optional[int] = None,
    records_count: Optional[int] = None,
    crc_override: Optional[int] = None,
) -> bytes:
    actual_base_offset = struct.unpack_from(">q", template, 0)[0] if base_offset is None else base_offset
    actual_leader_epoch = struct.unpack_from(">i", template, 12)[0] if leader_epoch is None else leader_epoch
    actual_magic = template[16] if magic is None else magic
    actual_attributes = struct.unpack_from(">h", template, 21)[0] if attributes is None else attributes
    actual_last_delta = struct.unpack_from(">i", template, 23)[0] if last_offset_delta is None else last_offset_delta
    actual_base_ts = struct.unpack_from(">q", template, 27)[0] if base_timestamp is None else base_timestamp
    actual_max_ts = struct.unpack_from(">q", template, 35)[0] if max_timestamp is None else max_timestamp
    actual_producer_id = struct.unpack_from(">q", template, 43)[0] if producer_id is None else producer_id
    actual_producer_epoch = struct.unpack_from(">h", template, 51)[0] if producer_epoch is None else producer_epoch
    actual_base_sequence = struct.unpack_from(">i", template, 53)[0] if base_sequence is None else base_sequence
    actual_records_count = struct.unpack_from(">i", template, 57)[0] if records_count is None else records_count
    tail = (
        Writer()
        .i16(actual_attributes)
        .i32(actual_last_delta)
        .i64(actual_base_ts)
        .i64(actual_max_ts)
        .i64(actual_producer_id)
        .i16(actual_producer_epoch)
        .i32(actual_base_sequence)
        .i32(actual_records_count)
        .raw(payload)
        .to_bytes()
    )
    actual_crc = crc32c(tail) if crc_override is None else crc_override
    actual_batch_length = 9 + len(tail) if batch_length is None else batch_length
    return (
        Writer()
        .i64(actual_base_offset)
        .i32(actual_batch_length)
        .i32(actual_leader_epoch)
        .i8(actual_magic)
        .u32(actual_crc)
        .raw(tail)
        .to_bytes()
    )


def _gen_truncated_frames(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    target_topic = ctx["target_topic"]
    corr_base = 10000
    cases: List[FuzzCase] = []
    for position, (label, api_key) in enumerate(NEWER_API_ANCHORS):
        if len(cases) >= quota:
            break
        version, prefix = FLEX_LENGTH_TARGETS[api_key]
        corr = corr_base + position
        header = _raw_header_payload(
            api_key,
            version,
            corr,
            DEFAULT_CLIENT_ID,
            header_tags=b"\x00" if is_flexible_version(api_key, version) else None,
        )
        body = prefix + encode_uvarint(1) + b"\x00" * 12
        cuts = (0, 1, 2, max(1, len(body) // 3), max(1, len(body) // 2), max(1, len(body) - 1))
        cut = min(cuts[position % len(cuts)], len(body) - 1)
        payload = header + body[:cut]
        cases.append(
            FuzzCase(
                name=f"truncated_{position:03d}_{label}_body_cut_{cut}",
                category="truncated_frames",
                payload=_declared_frame(payload),
                fresh=True,
            )
        )
    valid_frames = [
        encode_request_frame(API_API_VERSIONS, 4, encode_api_versions_request(4), corr_base + 1),
        encode_request_frame(API_METADATA, 9, encode_metadata_request([target_topic]), corr_base + 2),
        encode_request_frame(
            API_PRODUCE,
            9,
            encode_produce_request(
                target_topic,
                0,
                build_record_batch(
                    [(b"trunc-k", b"trunc-v")],
                    base_offset=0,
                    base_timestamp=1700000000000,
                ),
                acks=1,
            ),
            corr_base + 3,
        ),
        encode_request_frame(
            API_FETCH,
            12,
            encode_fetch_request(target_topic, 0, 0, max_wait_ms=10),
            corr_base + 4,
        ),
    ]
    labels = [
        "length_prefix_1",
        "length_prefix_2",
        "length_prefix_3",
        "declared_zero_payload",
        "partial_fixed_header",
        "partial_body",
        "declared_longer_than_sent",
    ]
    start = len(cases)
    for offset in range(quota - start):
        index = start + offset
        frame = valid_frames[offset % len(valid_frames)]
        payload = frame[4:]
        kind = offset % len(labels)
        if kind == 0:
            data = frame[:1]
        elif kind == 1:
            data = frame[:2]
        elif kind == 2:
            data = frame[:3]
        elif kind == 3:
            data = struct.pack(">I", len(payload))
        elif kind == 4:
            limit = min(len(payload), 16)
            data = struct.pack(">I", len(payload)) + payload[: rng.randrange(1, limit + 1)]
        elif kind == 5:
            low = max(1, len(payload) // 2)
            data = struct.pack(">I", len(payload)) + payload[: rng.randrange(low, len(payload))]
        else:
            extra = rng.randrange(1, 5000)
            data = struct.pack(">I", len(payload) + extra) + payload[: min(len(payload), 40)]
        cases.append(
            FuzzCase(
                name=f"truncated_{index:03d}_{labels[kind]}",
                category="truncated_frames",
                payload=data,
                fresh=True,
            )
        )
    return cases


def _gen_length_prefixes(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    valid_payload = encode_request_frame(
        API_API_VERSIONS, 4, encode_api_versions_request(4), 15000
    )[4:]
    cases: List[FuzzCase] = []
    for index in range(quota):
        kind = index % 12
        if kind == 0:
            label = "zero_length_only"
            data = struct.pack(">I", 0)
        elif kind == 1:
            label = "zero_length_with_payload"
            data = struct.pack(">I", 0) + valid_payload[:40]
        elif kind == 2:
            label = "negative_one_length"
            data = struct.pack(">i", -1)
        elif kind == 3:
            label = "negative_two_with_trailing"
            data = struct.pack(">i", -2) + b"tailbird-fuzz"
        elif kind == 4:
            label = "int32_min_length"
            data = struct.pack(">i", -2147483648)
        elif kind == 5:
            label = "server_limit_plus_one"
            data = struct.pack(">I", TARGET_MAX_KAFKA_FRAME + 1)
        elif kind == 6:
            label = "large_32m_length"
            data = struct.pack(">I", 32 * 1024 * 1024)
        elif kind == 7:
            label = "int32_max_length"
            data = struct.pack(">i", 2147483647)
        elif kind == 8:
            label = "uint32_sign_bit_length"
            data = struct.pack(">I", 0x80000000)
        elif kind == 9:
            label = "random_negative_length"
            data = struct.pack(">i", -rng.randrange(3, 65535)) + rng.randbytes(rng.randrange(0, 12))
        elif kind == 10:
            label = "huge_length_with_bytes"
            data = (
                struct.pack(">I", TARGET_MAX_KAFKA_FRAME + 1 + rng.randrange(0, 100000))
                + rng.randbytes(rng.randrange(1, 24))
            )
        else:
            label = "uint32_near_max_length"
            data = struct.pack(">I", 0xFFFFFFFE) + rng.randbytes(rng.randrange(0, 16))
        cases.append(
            FuzzCase(
                name=f"length_prefix_{index:03d}_{label}",
                category="length_prefixes",
                payload=data,
                fresh=True,
            )
        )
    return cases


def _gen_truncated_headers(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    cases: List[FuzzCase] = []
    for index in range(quota):
        corr = 16000 + index
        kind = index % 8
        if kind == 0:
            label = "missing_api_key"
            payload = b"\x00"
        elif kind == 1:
            label = "only_api_key"
            payload = struct.pack(">h", API_METADATA)
        elif kind == 2:
            label = "missing_correlation_high"
            payload = struct.pack(">hh", API_METADATA, 0) + b"\x00"
        elif kind == 3:
            label = "partial_correlation_id"
            payload = struct.pack(">hh", API_FETCH, 12) + rng.randbytes(rng.randrange(1, 4))
        elif kind == 4:
            label = "missing_client_id_length"
            payload = struct.pack(">hhi", API_METADATA, 0, corr)
        elif kind == 5:
            label = "client_id_length_truncated"
            payload = (
                struct.pack(">hhi", API_API_VERSIONS, 4, corr)
                + struct.pack(">h", 50)
                + b"short"
            )
        elif kind == 6:
            label = "missing_flexible_header_tags"
            payload = (
                struct.pack(">hhi", API_API_VERSIONS, 4, corr)
                + Writer().string(DEFAULT_CLIENT_ID).to_bytes()
            )
        else:
            label = "truncated_flexible_header_tags"
            payload = (
                struct.pack(">hhi", API_API_VERSIONS, 4, corr)
                + Writer().string(DEFAULT_CLIENT_ID).to_bytes()
                + b"\x03\x00\x05ab"
            )
        cases.append(
            FuzzCase(
                name=f"truncated_header_{index:03d}_{label}",
                category="truncated_headers",
                payload=_declared_frame(payload),
                fresh=True,
            )
        )
    return cases


def _gen_invalid_api_keys(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    keys = [
        -32768,
        -30000,
        -1,
        4,
        5,
        6,
        7,
        27,
        34,
        52,
        53,
        54,
        56,
        57,
        58,
        59,
        62,
        63,
        64,
        67,
        70,
        73,
        100,
        123,
        200,
        255,
        999,
        1000,
        32767,
    ]
    versions = [0, 1, 4, 99, -1]
    cases: List[FuzzCase] = []
    for index in range(quota):
        api_key = keys[index % len(keys)]
        version = versions[index % len(versions)]
        corr = 18000 + index
        body = rng.randbytes(rng.randrange(0, 10))
        payload = _raw_header_payload(
            api_key,
            version,
            corr,
            None if index % 3 == 0 else f"tailbird-fuzz-{index}",
            header_tags=b"\x00" if is_flexible_version(api_key, version) else None,
        ) + body
        fresh = index % 4 != 3
        cases.append(
            FuzzCase(
                name=f"invalid_api_key_{index:03d}_{api_key}_v{version}",
                category="invalid_api_keys",
                payload=_declared_frame(payload),
                fresh=fresh,
                trickle=False,
                validate="none",
            )
        )
    return cases


def _gen_unsupported_versions(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    api_ranges: Dict[int, Tuple[int, int]] = ctx["api_ranges"]
    cases: List[FuzzCase] = []
    api_versions_versions = [4, 5, 99]
    for index in range(quota):
        if index < len(api_versions_versions):
            version = api_versions_versions[index]
            corr = 20000 + index
            body = encode_api_versions_request(max(3, version))
            frame = (_request_with_raw_header(API_API_VERSIONS, version, corr, body, header_tags=b"\x00"))
            min_version, max_version = api_ranges.get(API_API_VERSIONS, (-1, -1))
            supported = min_version <= version <= max_version
            cases.append(
                FuzzCase(
                    name=(
                        f"api_versions_v{version}_kip35_"
                        f"{'supported' if supported else 'unsupported_fallback'}"
                    ),
                    category="unsupported_versions",
                    payload=frame,
                    fresh=True,
                    validate="api_versions_ok" if supported else "api_versions_fallback",
                    correlation_id=corr,
                    expected_version=version,
                    expected_error=ERR_UNSUPPORTED_VERSION,
                )
            )
            continue
        priority_templates: List[Tuple[int, int]] = []
        for _, api_key in OLD_EXTRA_API_ANCHORS:
            priority_templates.append((api_key, 99))
        for _, api_key in NEWER_API_ANCHORS:
            priority_templates.append((api_key, 99))
        for _, api_key in EXTRA_MISSING_API_ANCHORS:
            priority_templates.append((api_key, 99))
        templates = priority_templates + [
            (API_PRODUCE, 0),
            (API_PRODUCE, 1),
            (API_PRODUCE, 2),
            (API_PRODUCE, 12),
            (API_PRODUCE, 99),
            (API_FETCH, 0),
            (API_FETCH, 3),
            (API_FETCH, 17),
            (API_FETCH, 99),
            (API_LIST_OFFSETS, 0),
            (API_LIST_OFFSETS, 10),
            (API_METADATA, 13),
            (API_METADATA, 99),
            (API_CREATE_TOPICS, 8),
            (API_CREATE_TOPICS, 99),
            (API_DELETE_TOPICS, 7),
            (API_DELETE_TOPICS, 99),
            (API_INIT_PRODUCER_ID, 6),
            (API_DESCRIBE_CONFIGS, 5),
            (API_OFFSET_FETCH, 10),
            (API_OFFSET_COMMIT, 10),
            (API_API_VERSIONS, -1),
        ]
        api_key, version = templates[(index - len(api_versions_versions)) % len(templates)]
        corr = 20000 + index
        body = rng.randbytes(rng.randrange(0, 12))
        payload = _raw_header_payload(
            api_key,
            version,
            corr,
            DEFAULT_CLIENT_ID,
            header_tags=b"\x00" if is_flexible_version(api_key, version) else None,
        ) + body
        fresh = index % 3 != 2
        cases.append(
            FuzzCase(
                name=f"unsupported_version_{index:03d}_api{api_key}_v{version}",
                category="unsupported_versions",
                payload=_declared_frame(payload),
                fresh=fresh,
                validate="none",
            )
        )
    return cases


def _gen_malformed_varints(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    target = ctx["target_topic"]
    av_body_variants = [
        b"\x80",
        b"\xff\xff\xff\xff\x7f",
        b"\x80" * 9 + b"\x01",
        b"\x80" * 5,
        b"\xff\xff\xff\xff\x0f",
        b"\x80\x00\x01v\x00",
        b"\x01a\x80",
        b"\x01a\x01b\x80",
        b"\x01a\x01b\x05",
        b"\x01a\x01b\x01\x00\x01\x80",
        b"\x00\x01b\x00",
        b"\xff\xff\xff\xff\x0f",
        b"\x01a\xff\xff\xff\xff\x0f",
    ]
    metadata_body_variants = [
        b"\x00",
        b"\x80",
        b"\xff\xff\xff\xff\x0f",
        b"\x01\x00",
        b"\x01\x80",
        b"\x01\x05t\x00\x00\x00",
        b"\x01\x01t\x01\x00\x00\x01",
        b"\x01\x01t\x00\x80",
        b"\x01\x01t\x00\x00\x00\x00\x00",
        b"\xff\xff\xff\xff\x0f\x01t\x00\x00\x00\x00",
    ]
    produce_prefix = (
        Writer()
        .compact_nullable_string(None)
        .i16(1)
        .i32(5000)
        .compact_array_len(1)
        .compact_string(target)
        .compact_array_len(1)
        .i32(0)
        .to_bytes()
    )
    produce_body_variants = [
        produce_prefix + b"\x80",
        produce_prefix + b"\xff\xff\xff\xff\x0f",
        produce_prefix + b"\xff\xff\xff\xff\x0f" + b"junk",
        produce_prefix + b"\x80\x00",
        produce_prefix + b"\x00\x01\x80",
        produce_prefix + encode_uvarint(100000) + b"x",
        Writer()
        .compact_nullable_string(None)
        .i16(1)
        .i32(5000)
        .uvarint(0xFFFFFFFF)
        .to_bytes(),
    ]
    valid_fetch = encode_fetch_request(target, 0, 0, max_wait_ms=10)
    fetch_body_variants = [
        valid_fetch[:-1],
        valid_fetch[:1] + b"\x80" + valid_fetch[2:],
        valid_fetch[:10] + b"\xff\xff\xff\xff\x0f" + valid_fetch[15:],
    ]
    create_body_variants = [
        b"\x80",
        b"\xff\xff\xff\xff\x0f",
        b"\x01\x01t\x00\x01\x00\x01\x00\x00\x00",
    ]
    templates: List[Tuple[str, int, int, bytes]] = [
        (
            "create_delegation_token_zero_renewers_len",
            API_CREATE_DELEGATION_TOKEN,
            2,
            b"\x00",
        ),
        (
            "renew_delegation_token_zero_hmac_len",
            API_RENEW_DELEGATION_TOKEN,
            2,
            b"\x00",
        ),
        (
            "expire_delegation_token_zero_hmac_len",
            API_EXPIRE_DELEGATION_TOKEN,
            2,
            b"\x00",
        ),
        (
            "describe_delegation_token_truncated_owner",
            API_DESCRIBE_DELEGATION_TOKEN,
            2,
            b"\x02\x01",
        ),
        (
            "list_client_metrics_resources_truncated_tag_count",
            API_LIST_CLIENT_METRICS_RESOURCES,
            0,
            b"\x80",
        ),
        (
            "add_raft_voter_zero_listeners_len",
            API_ADD_RAFT_VOTER,
            0,
            Writer()
            .compact_nullable_string(None)
            .i32(5000)
            .i32(2)
            .raw(b"\x00" * 16)
            .raw(b"\x00")
            .to_bytes(),
        ),
        (
            "remove_raft_voter_truncated_directory_uuid",
            API_REMOVE_RAFT_VOTER,
            0,
            Writer()
            .compact_nullable_string(None)
            .i32(5000)
            .i32(2)
            .raw(b"\x00" * 8)
            .to_bytes(),
        ),
        (
            "describe_share_group_offsets_zero_groups_len",
            API_DESCRIBE_SHARE_GROUP_OFFSETS,
            0,
            b"\x00",
        ),
        (
            "alter_share_group_offsets_zero_topics_len",
            API_ALTER_SHARE_GROUP_OFFSETS,
            0,
            Writer().compact_string("tailbird-fuzz-group").raw(b"\x00").to_bytes(),
        ),
        (
            "delete_share_group_offsets_zero_topics_len",
            API_DELETE_SHARE_GROUP_OFFSETS,
            0,
            Writer().compact_string("tailbird-fuzz-group").raw(b"\x00").to_bytes(),
        ),
        (
            "offset_for_leader_epoch_invalid_nullable_marker",
            API_OFFSET_FOR_LEADER_EPOCH,
            0,
            struct.pack(">i", -1),
        ),
        (
            "describe_acls_invalid_nullable_marker",
            API_DESCRIBE_ACLS,
            0,
            Writer().i8(0).raw(struct.pack(">h", -2)).to_bytes(),
        ),
        (
            "create_acls_invalid_nullable_marker",
            API_CREATE_ACLS,
            0,
            struct.pack(">i", -1),
        ),
        (
            "delete_acls_invalid_nullable_marker",
            API_DELETE_ACLS,
            0,
            Writer().raw(struct.pack(">i", 1)).i8(0).raw(struct.pack(">h", -2)).to_bytes(),
        ),
        (
            "describe_log_dirs_invalid_nullable_marker",
            API_DESCRIBE_LOG_DIRS,
            0,
            struct.pack(">i", -2),
        ),
        (
            "elect_leaders_invalid_nullable_marker",
            API_ELECT_LEADERS,
            0,
            struct.pack(">i", -2),
        ),
        (
            "alter_partition_reassignments_invalid_nullable_marker",
            API_ALTER_PARTITION_REASSIGNMENTS,
            0,
            Writer().i32(60000).raw(b"\x00").to_bytes(),
        ),
        (
            "list_partition_reassignments_invalid_nullable_marker",
            API_LIST_PARTITION_REASSIGNMENTS,
            0,
            Writer().i32(60000).raw(b"\xff\xff\xff\xff\x0f").to_bytes(),
        ),
        (
            "describe_client_quotas_invalid_nullable_marker",
            API_DESCRIBE_CLIENT_QUOTAS,
            0,
            Writer()
            .raw(struct.pack(">i", 1))
            .string("user")
            .i8(0)
            .raw(struct.pack(">h", -2))
            .to_bytes(),
        ),
        (
            "alter_client_quotas_invalid_nullable_marker",
            API_ALTER_CLIENT_QUOTAS,
            1,
            b"\x00",
        ),
        (
            "describe_user_scram_credentials_invalid_nullable_marker",
            API_DESCRIBE_USER_SCRAM_CREDENTIALS,
            0,
            b"\xff\xff\xff\xff\x0f",
        ),
        (
            "alter_user_scram_credentials_invalid_nullable_marker",
            API_ALTER_USER_SCRAM_CREDENTIALS,
            0,
            b"\x00",
        ),
        (
            "describe_producers_invalid_nullable_marker",
            API_DESCRIBE_PRODUCERS,
            0,
            b"\x00",
        ),
        (
            "describe_transactions_invalid_nullable_marker",
            API_DESCRIBE_TRANSACTIONS,
            0,
            b"\x00",
        ),
        (
            "list_transactions_invalid_nullable_marker",
            API_LIST_TRANSACTIONS,
            0,
            b"\x00",
        ),
        (
            "describe_topic_partitions_invalid_nullable_marker",
            API_DESCRIBE_TOPIC_PARTITIONS,
            0,
            b"\x00",
        ),
        (
            "describe_quorum_truncated_partition_array",
            API_DESCRIBE_QUORUM,
            0,
            b"\x02\x01t\x80",
        ),
        (
            "consumer_group_describe_truncated_group_id",
            API_CONSUMER_GROUP_DESCRIBE,
            0,
            b"\x02\x80",
        ),
        (
            "get_telemetry_subscriptions_truncated_tags",
            API_GET_TELEMETRY_SUBSCRIPTIONS,
            0,
            b"\x00" * 16 + b"\x80",
        ),
        (
            "push_telemetry_truncated_metrics_len",
            API_PUSH_TELEMETRY,
            0,
            b"\x00" * 16 + Writer().i32(0).boolean(False).i8(0).raw(b"\x80").to_bytes(),
        ),
        (
            "share_group_describe_truncated_group_id",
            API_SHARE_GROUP_DESCRIBE,
            0,
            b"\x02\x80",
        ),
    ]
    for label, api_key in EXTRA_MISSING_API_ANCHORS:
        version, prefix = FLEX_LENGTH_TARGETS[api_key]
        templates.append((f"{label}_invalid_nullable_marker", api_key, version, prefix + b"\x00"))
    for index, body in enumerate(av_body_variants):
        templates.append((f"api_versions_body_{index}", API_API_VERSIONS, 4, body))
    for index, body in enumerate(metadata_body_variants):
        templates.append((f"metadata_body_{index}", API_METADATA, 9, body))
    for index, body in enumerate(produce_body_variants):
        templates.append((f"produce_body_{index}", API_PRODUCE, 9, body))
    for index, body in enumerate(fetch_body_variants):
        templates.append((f"fetch_body_{index}", API_FETCH, 12, body))
    for index, body in enumerate(create_body_variants):
        templates.append((f"create_topics_body_{index}", API_CREATE_TOPICS, 5, body))
    cases: List[FuzzCase] = []
    for index in range(quota):
        if index == 0:
            corr = 23000
            payload = (
                _raw_header_payload(API_API_VERSIONS, 4, corr, DEFAULT_CLIENT_ID, header_tags=b"\x80")
                + encode_api_versions_request(4)
            )
            label = "api_versions_header_tag_varint_truncated"
        elif index == 1:
            corr = 23001
            payload = (
                _raw_header_payload(API_API_VERSIONS, 4, corr, DEFAULT_CLIENT_ID, header_tags=b"\xff\xff\xff\xff\x7f")
                + encode_api_versions_request(4)
            )
            label = "api_versions_header_tag_count_overflow"
        else:
            label, api_key, version, body = templates[(index - 2) % len(templates)]
            corr = 23000 + index
            payload = _request_with_raw_header(api_key, version, corr, body)[4:]
        fresh = index % 3 != 2
        cases.append(
            FuzzCase(
                name=f"malformed_varint_{index:03d}_{label}",
                category="malformed_varints",
                payload=_declared_frame(payload),
                fresh=fresh,
                validate="none",
            )
        )
    return cases


def _gen_compact_lengths(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    target = ctx["target_topic"]
    huge_lengths = [
        encode_uvarint(0x7FFFFFFF),
        encode_uvarint(0x80000000),
        encode_uvarint(0xFFFFFFFF),
        b"\xff\xff\xff\xff\x0f",
        b"\xff\xff\xff\xff\x7f",
        encode_uvarint(0x100000000),
        b"\x80\x80\x80\x80\x80\x00",
    ]
    av_prefix = Writer().compact_string("tailbird-fuzz").to_bytes()
    produce_prefix = (
        Writer()
        .compact_nullable_string(None)
        .i16(1)
        .i32(5000)
        .compact_array_len(1)
        .compact_string(target)
        .compact_array_len(1)
        .i32(0)
        .to_bytes()
    )
    metadata_topic_prefix = Writer().compact_array_len(1).compact_string(target).to_bytes()
    fetch_prefix = encode_fetch_request(target, 0, 0, max_wait_ms=10)
    templates: List[Tuple[str, int, int, bytes]] = []
    for label, api_key in NEWER_API_ANCHORS + EXTRA_MISSING_API_ANCHORS:
        version, prefix = FLEX_LENGTH_TARGETS[api_key]
        for value in (0x7FFFFFFF, 0xFFFFFFFF):
            templates.append(
                (
                    f"{label}_compact_len_{value}",
                    api_key,
                    version,
                    prefix + encode_uvarint(value),
                )
            )
    for length_index, raw_length in enumerate(huge_lengths):
        templates.append(
            (f"av_name_len_{length_index}", API_API_VERSIONS, 4, raw_length + b"\x01v\x00")
        )
        templates.append(
            (f"av_version_len_{length_index}", API_API_VERSIONS, 4, av_prefix + raw_length)
        )
        templates.append(
            (f"produce_records_len_{length_index}", API_PRODUCE, 9, produce_prefix + raw_length)
        )
        templates.append(
            (
                f"metadata_topic_name_len_{length_index}",
                API_METADATA,
                9,
                metadata_topic_prefix + raw_length,
            )
        )
        templates.append(
            (
                f"fetch_topic_name_len_{length_index}",
                API_FETCH,
                12,
                fetch_prefix[:19] + raw_length + fetch_prefix[20:],
            )
        )
    templates.extend(
        [
            ("av_null_name", API_API_VERSIONS, 4, b"\x00\x01v\x00"),
            ("av_negative_like_ff", API_API_VERSIONS, 4, b"\xff\xff\xff\xff\x0f\x01v\x00"),
            ("metadata_topic_array_signed_wrap", API_METADATA, 9, b"\xff\xff\xff\xff\x0f\x01t\x00\x00\x00\x00"),
            ("metadata_topic_array_int_min", API_METADATA, 9, b"\x80\x80\x80\x80\x08\x01t\x00\x00\x00\x00"),
            ("metadata_nested_tags_huge", API_METADATA, 9, b"\x01\x01t\xff\xff\xff\xff\x0f\x00\x00\x00\x00"),
            ("produce_partition_array_huge", API_PRODUCE, 9, produce_prefix[:13] + b"\xff\xff\xff\xff\x0f"),
            ("produce_tags_huge", API_PRODUCE, 9, produce_prefix + b"\x00\xff\xff\xff\xff\x0f"),
            ("fetch_topic_array_huge", API_FETCH, 12, fetch_prefix[:18] + b"\xff\xff\xff\xff\x0f"),
            ("fetch_partition_array_huge", API_FETCH, 12, fetch_prefix[:22] + b"\xff\xff\xff\xff\x0f"),
            ("api_versions_tags_huge", API_API_VERSIONS, 4, av_prefix + b"\x01v\xff\xff\xff\xff\x0f"),
        ]
    )
    cases: List[FuzzCase] = []
    for index in range(quota):
        label, api_key, version, body = templates[index % len(templates)]
        corr = 26000 + index
        payload = _request_with_raw_header(api_key, version, corr, body)[4:]
        fresh = index % 3 != 2
        cases.append(
            FuzzCase(
                name=f"compact_length_{index:03d}_{label}",
                category="compact_lengths",
                payload=_declared_frame(payload),
                fresh=fresh,
                validate="none",
            )
        )
    return cases


def _allocation_nonflex_array_body(api_key: int, value: int) -> bytes:
    raw_length = struct.pack(">I", value)
    if api_key == API_PRODUCE:
        return Writer().i16(-1).i16(1).i32(5000).raw(raw_length).to_bytes()
    if api_key == API_FETCH:
        return (
            Writer()
            .i32(-1)
            .i32(0)
            .i32(0)
            .i32(0)
            .i8(0)
            .i32(0)
            .i32(-1)
            .raw(raw_length)
            .to_bytes()
        )
    return raw_length


def _allocation_flex_body(api_key: int, kind: str, value: int) -> bytes:
    if kind == "array":
        if api_key == API_PRODUCE:
            return (
                Writer()
                .compact_nullable_string(None)
                .i16(1)
                .i32(5000)
                .uvarint(value)
                .to_bytes()
            )
        if api_key == API_FETCH:
            return (
                Writer()
                .i32(-1)
                .i32(0)
                .i32(0)
                .i32(0)
                .i8(0)
                .i32(0)
                .i32(-1)
                .uvarint(value)
                .to_bytes()
            )
        return Writer().uvarint(value).to_bytes()
    if api_key == API_PRODUCE:
        return Writer().uvarint(value).to_bytes()
    if api_key == API_FETCH:
        return (
            Writer()
            .i32(-1)
            .i32(0)
            .i32(0)
            .i32(0)
            .i8(0)
            .i32(0)
            .i32(-1)
            .compact_array_len(1)
            .uvarint(value)
            .to_bytes()
        )
    return Writer().compact_array_len(1).uvarint(value).to_bytes()


def _gen_allocation_bombs(
    quota: int, rng: random.Random, ctx: Dict[str, Any]
) -> List[FuzzCase]:
    apis = (
        ("CreateTopics", API_CREATE_TOPICS, 4, 5),
        ("Metadata", API_METADATA, 0, 9),
        ("Produce", API_PRODUCE, 8, 9),
        ("Fetch", API_FETCH, 11, 12),
        ("DescribeGroups", API_DESCRIBE_GROUPS, 4, 5),
        ("DeleteGroups", API_DELETE_GROUPS, 1, 2),
        ("CreatePartitions", API_CREATE_PARTITIONS, 1, 2),
    )
    bomb_values = (2147483647, 4294967295)
    templates: List[Tuple[str, int, int, bytes]] = []
    for label, api_key in NEWER_API_ANCHORS:
        version, prefix = FLEX_LENGTH_TARGETS[api_key]
        templates.append(
            (
                f"{label}_compact_array_{bomb_values[0]}",
                api_key,
                version,
                prefix + encode_uvarint(bomb_values[0]),
            )
        )
    for label, api_key in EXTRA_MISSING_API_ANCHORS:
        version, prefix = FLEX_LENGTH_TARGETS[api_key]
        templates.append(
            (
                f"{label}_compact_array_{bomb_values[0]}",
                api_key,
                version,
                prefix + encode_uvarint(bomb_values[0]),
            )
        )
    for label, api_key, nonflex_version, flex_version in apis:
        templates.append(
            (
                f"{label}_array_compact_{bomb_values[0]}",
                api_key,
                flex_version,
                _allocation_flex_body(api_key, "array", bomb_values[0]),
            )
        )
    for label, api_key in NEWER_API_ANCHORS:
        version, prefix = FLEX_LENGTH_TARGETS[api_key]
        templates.append(
            (
                f"{label}_compact_array_{bomb_values[1]}",
                api_key,
                version,
                prefix + encode_uvarint(bomb_values[1]),
            )
        )
    for label, api_key in EXTRA_MISSING_API_ANCHORS:
        version, prefix = FLEX_LENGTH_TARGETS[api_key]
        templates.append(
            (
                f"{label}_compact_array_{bomb_values[1]}",
                api_key,
                version,
                prefix + encode_uvarint(bomb_values[1]),
            )
        )
    for variant in ("array_nonflex", "array_compact", "string_compact"):
        for value in bomb_values:
            for label, api_key, nonflex_version, flex_version in apis:
                if variant == "array_nonflex":
                    version = nonflex_version
                    body = _allocation_nonflex_array_body(api_key, value)
                else:
                    version = flex_version
                    kind = "array" if variant == "array_compact" else "string"
                    body = _allocation_flex_body(api_key, kind, value)
                templates.append((f"{label}_{variant}_{value}", api_key, version, body))
    cases: List[FuzzCase] = []
    for index in range(quota):
        label, api_key, version, body = templates[index % len(templates)]
        if index >= len(templates):
            label = f"{label}_repeat_{index // len(templates)}"
        corr = 52000 + index
        frame = encode_request_frame(api_key, version, body, corr, None)
        deficit = 20 - len(frame)
        if deficit > 0:
            frame = encode_request_frame(api_key, version, body + b"\x00" * deficit, corr, None)
        cases.append(
            FuzzCase(
                name=f"oom_alloc_bomb_{index:03d}_{label}",
                category="allocation_bombs",
                payload=frame,
                fresh=True,
                validate="allocation_rejected",
                correlation_id=corr,
            )
        )
    return cases


def _gen_tagged_fields(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    target = ctx["target_topic"]
    body_prefix = Writer().compact_string("tailbird-fuzz").compact_string("1.0").to_bytes()
    good_body_tags = b"\x00"
    duplicate_tags = _tags_payload([(1, b""), (1, b"")])
    out_of_order_tags = _tags_payload([(2, b""), (1, b"")])
    huge_count_tags = _tags_payload([], count_override=0x7FFFFFFF)
    overflow_tag_id = b"\x01" + b"\x80\x80\x80\x80\x80\x01" + b"\x00"
    overflow_tag_size = b"\x01\x00" + b"\xff\xff\xff\xff\x0f" + b"x"
    truncated_tag_size = b"\x01\x00\x05ab"
    negative_like_tag = b"\x01" + encode_uvarint(0xFFFFFFFF) + b"\x00"
    metadata_nested_duplicate = (
        Writer()
        .compact_array_len(1)
        .compact_string("t")
        .raw(duplicate_tags)
        .boolean(False)
        .boolean(False)
        .boolean(False)
        .tags()
        .to_bytes()
    )
    metadata_nested_order = (
        Writer()
        .compact_array_len(1)
        .compact_string("t")
        .raw(out_of_order_tags)
        .boolean(False)
        .boolean(False)
        .boolean(False)
        .tags()
        .to_bytes()
    )
    metadata_nested_oversize = (
        Writer()
        .compact_array_len(1)
        .compact_string("t")
        .raw(overflow_tag_size)
        .boolean(False)
        .boolean(False)
        .boolean(False)
        .tags()
        .to_bytes()
    )
    fetch_nested = (
        Writer()
        .compact_nullable_string(None)
        .i32(-1)
        .i32(10)
        .i32(1)
        .i32(1048576)
        .i8(0)
        .i32(0)
        .i32(-1)
        .compact_array_len(1)
        .compact_string(target)
        .compact_array_len(1)
        .i32(0)
        .i32(-1)
        .i64(0)
        .i32(-1)
        .i64(-1)
        .i32(1048576)
        .raw(duplicate_tags)
        .raw(out_of_order_tags)
        .compact_array_len(0)
        .compact_string("")
        .raw(duplicate_tags)
        .to_bytes()
    )
    produce_nested = (
        Writer()
        .compact_nullable_string(None)
        .i16(1)
        .i32(5000)
        .compact_array_len(1)
        .compact_string(target)
        .compact_array_len(1)
        .i32(0)
        .compact_nullable_bytes(None)
        .raw(duplicate_tags)
        .raw(out_of_order_tags)
        .raw(duplicate_tags)
        .to_bytes()
    )
    templates: List[Tuple[str, int, int, bytes, bytes, bool]] = [
        ("av_header_duplicate", API_API_VERSIONS, 4, duplicate_tags, body_prefix + good_body_tags, True),
        ("av_header_out_of_order", API_API_VERSIONS, 4, out_of_order_tags, body_prefix + good_body_tags, True),
        ("av_header_huge_count", API_API_VERSIONS, 4, huge_count_tags, body_prefix + good_body_tags, True),
        ("av_header_tag_id_overflow", API_API_VERSIONS, 4, overflow_tag_id, body_prefix + good_body_tags, True),
        ("av_header_tag_size_overflow", API_API_VERSIONS, 4, overflow_tag_size, body_prefix + good_body_tags, True),
        ("av_header_tag_size_truncated", API_API_VERSIONS, 4, truncated_tag_size, body_prefix + good_body_tags, True),
        ("av_header_tag_negative_like", API_API_VERSIONS, 4, negative_like_tag, body_prefix + good_body_tags, True),
        ("av_body_duplicate", API_API_VERSIONS, 4, b"\x00", body_prefix + duplicate_tags, False),
        ("av_body_out_of_order", API_API_VERSIONS, 4, b"\x00", body_prefix + out_of_order_tags, False),
        ("av_body_huge_count", API_API_VERSIONS, 4, b"\x00", body_prefix + huge_count_tags, False),
        ("av_body_tag_id_overflow", API_API_VERSIONS, 4, b"\x00", body_prefix + overflow_tag_id, False),
        ("av_body_tag_size_overflow", API_API_VERSIONS, 4, b"\x00", body_prefix + overflow_tag_size, False),
        ("av_body_tag_size_truncated", API_API_VERSIONS, 4, b"\x00", body_prefix + truncated_tag_size, False),
        ("av_body_tag_negative_like", API_API_VERSIONS, 4, b"\x00", body_prefix + negative_like_tag, False),
        ("av_both_duplicate", API_API_VERSIONS, 4, duplicate_tags, body_prefix + duplicate_tags, True),
        ("av_both_out_of_order", API_API_VERSIONS, 4, out_of_order_tags, body_prefix + out_of_order_tags, True),
        ("metadata_nested_duplicate", API_METADATA, 9, b"\x00", metadata_nested_duplicate, False),
        ("metadata_nested_out_of_order", API_METADATA, 9, b"\x00", metadata_nested_order, False),
        ("metadata_nested_oversized_tag", API_METADATA, 9, b"\x00", metadata_nested_oversize, False),
        ("fetch_nested_tags", API_FETCH, 12, b"\x00", fetch_nested, False),
        ("produce_nested_tags", API_PRODUCE, 9, b"\x00", produce_nested, False),
    ]
    cases: List[FuzzCase] = []
    for index in range(quota):
        label, api_key, version, header_tags, body, force_header_tags = templates[index % len(templates)]
        corr = 29000 + index
        payload = _request_with_raw_header(
            api_key,
            version,
            corr,
            body,
            header_tags=header_tags,
            force_header_tags=force_header_tags,
        )
        fresh = index % 2 == 0
        cases.append(
            FuzzCase(
                name=f"tagged_fields_{index:03d}_{label}",
                category="tagged_fields",
                payload=payload,
                fresh=fresh,
                validate="none",
            )
        )
    return cases


def _record_batch_fault_templates(rng: random.Random) -> List[Tuple[str, bytes]]:
    base_ts = 1700000000000
    base = build_record_batch(
        [(b"fuzz-tailbird", b"fuzz-v0"), (b"fuzz-k1", b"fuzz-v1")],
        base_offset=0,
        base_timestamp=base_ts,
    )
    payload = base[61:]
    groups: Dict[str, List[Tuple[str, bytes]]] = {}

    def add(group: str, name: str, batch: bytes) -> None:
        groups.setdefault(group, []).append((name, batch))

    for magic, magic_label in ((0, "0"), (1, "1"), (3, "3"), (-1, "255")):
        add("magic", f"magic_{magic_label}", _custom_batch(base, payload, magic=magic))
    add("crc", "crc_zero", _custom_batch(base, payload, crc_override=0))
    add("crc", "crc_deadbeef", _custom_batch(base, payload, crc_override=0xDEADBEEF))
    original_crc = struct.unpack_from(">I", base, 17)[0]
    add("crc", "crc_xor_one", _custom_batch(base, payload, crc_override=original_crc ^ 1))
    add("crc", "crc_stale_flipped_payload", _flip_byte(base, len(base) - 1, 0x01))
    for length, label in (
        (-1, "negative_one"),
        (0, "zero"),
        (48, "below_header_minimum"),
        (len(base) - 12 + 1, "one_too_large"),
        (len(base) - 12 - 1, "one_too_small"),
        (0x7FFFFFFF, "int32_max"),
    ):
        add("length", f"batch_length_{label}", _custom_batch(base, payload, batch_length=length))
    add("count", "records_count_zero_with_payload", _custom_batch(base, payload, records_count=0))
    add("count", "records_count_three", _custom_batch(base, payload, records_count=3))
    add("count", "records_count_one_with_trailing", _custom_batch(base, payload, records_count=1))
    add("count", "records_count_negative", _custom_batch(base, payload, records_count=-1))
    add("count", "records_count_int_max", _custom_batch(base, payload, records_count=0x7FFFFFFF))
    add("count", "records_count_two_empty_payload", _custom_batch(base, b"", records_count=2))
    add("payload", "truncated_last_byte", _custom_batch(base, payload[:-1], records_count=2))
    add("payload", "truncated_half", _custom_batch(base, payload[: max(1, len(payload) // 2)], records_count=2))
    add("payload", "trailing_garbage", _custom_batch(base, payload + b"\x00\x01\x02", records_count=2))
    add("payload", "empty_payload_nonzero_count", _custom_batch(base, b"", records_count=2))
    add("payload", "zero_byte_payload", _custom_batch(base, b"\x00", records_count=2))
    add("record", "negative_record_length", _custom_batch(base, b"\x01" + payload[1:], records_count=2))
    add("record", "record_length_huge", _custom_batch(base, encode_uvarint(100000) + payload[1:], records_count=2))
    add("record", "record_length_zero", _custom_batch(base, b"\x00" + payload, records_count=2))
    add("record", "record_length_varint_truncated", _custom_batch(base, b"\x80", records_count=1))
    bad_header_body = (
        Writer()
        .i8(0)
        .zigzag_i64(0)
        .zigzag_i32(0)
        .nullable_zigzag_bytes(b"k")
        .nullable_zigzag_bytes(b"v")
        .zigzag_i32(-1)
        .to_bytes()
    )
    bad_record = Writer().zigzag_i32(len(bad_header_body)).raw(bad_header_body).to_bytes()
    add("record", "negative_header_count", _custom_batch(base, bad_record, records_count=1))
    huge_header_body = (
        Writer()
        .i8(0)
        .zigzag_i64(0)
        .zigzag_i32(0)
        .nullable_zigzag_bytes(b"k")
        .nullable_zigzag_bytes(b"v")
        .zigzag_i32(1000)
        .to_bytes()
    )
    huge_header_record = Writer().zigzag_i32(len(huge_header_body)).raw(huge_header_body).to_bytes()
    add("record", "header_count_huge", _custom_batch(base, huge_header_record, records_count=1))
    negative_hkey_body = (
        Writer()
        .i8(0)
        .zigzag_i64(0)
        .zigzag_i32(0)
        .nullable_zigzag_bytes(b"k")
        .nullable_zigzag_bytes(b"v")
        .zigzag_i32(1)
        .zigzag_i32(-1)
        .to_bytes()
    )
    negative_hkey_record = Writer().zigzag_i32(len(negative_hkey_body)).raw(negative_hkey_body).to_bytes()
    add("record", "negative_header_key_length", _custom_batch(base, negative_hkey_record, records_count=1))
    for codec in (5, 6, 7):
        add("codec", f"unknown_codec_{codec}", _custom_batch(base, payload, attributes=codec))
    for codec_name, codec in (("gzip", 1), ("snappy", 2), ("lz4", 3), ("zstd", 4)):
        try:
            valid = build_record_batch(
                [
                    (b"compress-tailbird", b"compress-v0-" + b"TB" * 80),
                    (b"compress-k1", b"compress-v1-" + b"KAFKA" * 60),
                ],
                base_offset=0,
                codec=codec,
                base_timestamp=base_ts,
            )
        except CheckError:
            continue
        compressed = valid[61:]
        add(
            "compressed",
            f"{codec_name}_crc_corrupt",
            _custom_batch(valid, compressed, records_count=2, crc_override=0x12345678),
        )
        add(
            "compressed",
            f"{codec_name}_payload_truncated_half",
            _custom_batch(valid, compressed[: max(1, len(compressed) // 2)], records_count=2),
        )
        add(
            "compressed",
            f"{codec_name}_payload_random",
            _custom_batch(valid, rng.randbytes(len(compressed)), records_count=2),
        )
        if codec == 1:
            add("compressed", "gzip_bad_magic", _custom_batch(valid, b"\x00" + compressed[1:], records_count=2))
            add(
                "compressed",
                "gzip_payload_bitflip",
                _custom_batch(valid, _flip_byte(compressed, len(compressed) // 2, 0xA5), records_count=2),
            )
            bad_trailer = bytearray(compressed)
            bad_trailer[-8] ^= 0xFF
            add("compressed", "gzip_bad_crc_trailer", _custom_batch(valid, bytes(bad_trailer), records_count=2))
            for size_value, label in ((0xFFFFFFFF, "ffffffff"), (0x7FFFFFFF, "7fffffff"), (0x80000000, "80000000")):
                forged = bytearray(compressed)
                forged[-4:] = struct.pack("<I", size_value)
                add(
                    "compressed",
                    f"gzip_oversized_isize_{label}",
                    _custom_batch(valid, bytes(forged), records_count=2),
                )
            add("compressed", "gzip_short_random", _custom_batch(valid, b"not-gzip" + rng.randbytes(20), records_count=2))
        elif codec == 2:
            add("compressed", "snappy_bad_magic", _custom_batch(valid, b"\x00" + compressed[1:], records_count=2))
            add(
                "compressed",
                "snappy_bad_version",
                _custom_batch(valid, compressed[:8] + struct.pack(">II", 2, 1) + compressed[16:], records_count=2),
            )
            add("compressed", "snappy_truncated_header", _custom_batch(valid, compressed[:10], records_count=2))
            if len(compressed) >= 20:
                for size_value, label in ((0x7FFFFFFF, "int_max"), (0xFFFFFFFF, "uint_max"), (0, "zero")):
                    bad_chunk_len = bytearray(compressed)
                    bad_chunk_len[16:20] = struct.pack(">I", size_value)
                    add(
                        "compressed",
                        f"snappy_chunk_length_{label}",
                        _custom_batch(valid, bytes(bad_chunk_len), records_count=2),
                    )
            add(
                "compressed",
                "snappy_payload_truncated_chunk",
                _custom_batch(valid, compressed[:-max(1, len(compressed) // 4)], records_count=2),
            )
            for declared, label in ((0xFFFFFFFF, "ffffffff"), (0x7FFFFFFF, "7fffffff")):
                raw_block = encode_uvarint(declared) + b"\x00"
                forged = (
                    SNAPPY_XERIAL_MAGIC
                    + struct.pack(">II", 1, 1)
                    + struct.pack(">I", len(raw_block))
                    + raw_block
                )
                add(
                    "compressed",
                    f"snappy_oversized_uncompressed_{label}",
                    _custom_batch(valid, forged, records_count=2),
                )
            raw_block = encode_uvarint(64) + b"\xff"
            forged_tag = (
                SNAPPY_XERIAL_MAGIC
                + struct.pack(">II", 1, 1)
                + struct.pack(">I", len(raw_block))
                + raw_block
            )
            add("compressed", "snappy_truncated_copy_tag", _custom_batch(valid, forged_tag, records_count=2))
        elif codec == 3:
            add("compressed", "lz4_bad_magic", _custom_batch(valid, b"\x00" + compressed[1:], records_count=2))
            add(
                "compressed",
                "lz4_bad_header_checksum",
                _custom_batch(valid, _flip_byte(compressed, 14, 0xFF), records_count=2),
            )
            add(
                "compressed",
                "lz4_payload_bitflip",
                _custom_batch(valid, _flip_byte(compressed, len(compressed) - 2, 0x5A), records_count=2),
            )
            add(
                "compressed",
                "lz4_bad_content_checksum",
                _custom_batch(valid, _flip_byte(compressed, len(compressed) - 1, 0x01), records_count=2),
            )
            if len(compressed) >= 20:
                bad_block = bytearray(compressed)
                bad_block[15:19] = struct.pack("<I", 0x7FFFFFFF)
                add(
                    "compressed",
                    "lz4_huge_block_length",
                    _custom_batch(valid, bytes(bad_block), records_count=2),
                )
            for declared, label in ((0xFFFFFFFFFFFFFFFF, "u64_max"), (0x100000000, "over_4g"), (0x7FFFFFFF, "int_max")):
                descriptor = bytes([compressed[4], compressed[5]]) + struct.pack("<Q", declared)
                hc = (xxhash32(descriptor, 0) >> 8) & 0xFF
                forged = compressed[:4] + descriptor + bytes([hc]) + compressed[15:]
                add(
                    "compressed",
                    f"lz4_oversized_content_size_{label}",
                    _custom_batch(valid, forged, records_count=2),
                )
            add("compressed", "lz4_short_random", _custom_batch(valid, b"LZ4!" + rng.randbytes(24), records_count=2))
        else:
            add("compressed", "zstd_bad_magic", _custom_batch(valid, b"\x00" + compressed[1:], records_count=2))
            add(
                "compressed",
                "zstd_header_bitflip",
                _custom_batch(valid, _flip_byte(compressed, 4, 0xFF), records_count=2),
            )
            add("compressed", "zstd_truncated_header", _custom_batch(valid, compressed[:6], records_count=2))
            add(
                "compressed",
                "zstd_truncated_half",
                _custom_batch(valid, compressed[: max(1, len(compressed) // 2)], records_count=2),
            )
            add(
                "compressed",
                "zstd_oversized_fcs_8byte",
                _custom_batch(
                    valid,
                    b"\x28\xb5\x2f\xfd\xc0" + struct.pack("<Q", 0xFFFFFFFFFFFFFFFF) + b"\x01\x00\x00\x00",
                    records_count=2,
                ),
            )
            add(
                "compressed",
                "zstd_oversized_fcs_4byte",
                _custom_batch(
                    valid,
                    b"\x28\xb5\x2f\xfd\x80" + struct.pack("<I", 0xFFFFFFFF) + b"\x01\x00\x00\x00",
                    records_count=2,
                ),
            )
            add(
                "compressed",
                "zstd_truncated_fcs_header",
                _custom_batch(valid, b"\x28\xb5\x2f\xfd\xc0\xff\xff\xff\xff", records_count=2),
            )
            add(
                "compressed",
                "zstd_short_random",
                _custom_batch(valid, b"\x28\xb5\x2f\xfd" + rng.randbytes(20), records_count=2),
            )
    order = [
        "magic",
        "crc",
        "length",
        "count",
        "payload",
        "record",
        "codec",
        "compressed",
    ]
    interleaved: List[Tuple[str, bytes]] = []
    while any(groups.get(key) for key in order):
        for key in order:
            bucket = groups.get(key)
            if bucket:
                interleaved.append(bucket.pop(0))
    return interleaved


def _gen_record_batch_faults(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    target = ctx["target_topic"]
    templates = _record_batch_fault_templates(rng)
    cases: List[FuzzCase] = []
    for index in range(quota):
        base_name, bad_batch = templates[index % len(templates)]
        if index >= len(templates):
            mutated = bytearray(bad_batch)
            if len(mutated) > 25:
                position = rng.randrange(21, len(mutated))
                mutated[position] ^= 1 << rng.randrange(8)
            bad_batch = bytes(mutated)
            fault_name = f"{base_name}_variant_{index}"
        else:
            fault_name = base_name
        corr = 32000 + index
        body = encode_produce_request(target, 0, bad_batch, acks=1, timeout_ms=5000)
        frame = encode_request_frame(API_PRODUCE, 9, body, corr)
        fresh = index % 4 != 3
        cases.append(
            FuzzCase(
                name=f"record_fault_{index:03d}_{fault_name}",
                category="record_batch_faults",
                payload=frame,
                fresh=fresh,
                validate="produce_rejected" if fresh else "none",
                correlation_id=corr,
            )
        )
    return cases


def _gen_trickle_cases(quota: int, rng: random.Random, ctx: Dict[str, Any]) -> List[FuzzCase]:
    target = ctx["target_topic"]
    api_ranges: Dict[int, Tuple[int, int]] = ctx["api_ranges"]
    base_ts = 1700000000000
    valid_batch = build_record_batch([(b"trickle-k", b"trickle-v")], base_offset=0, base_timestamp=base_ts)
    bad_crc_batch = _custom_batch(valid_batch, valid_batch[61:], crc_override=0)
    gzip_base = build_record_batch(
        [(b"gzip-k", b"gzip-v-" + b"Z" * 100)], base_offset=0, codec=1, base_timestamp=base_ts
    )
    bad_gzip_payload = bytearray(gzip_base[61:])
    bad_gzip_payload[len(bad_gzip_payload) // 2] ^= 0xFF
    bad_gzip_batch = _custom_batch(gzip_base, bytes(bad_gzip_payload), records_count=1)
    metadata_body = encode_metadata_request([target])
    fetch_body = encode_fetch_request(target, 0, 0, max_wait_ms=10)
    corrupt_av_body = b"\x80\x80\x80\x80\x80\x00"
    duplicate_header_tags = _tags_payload([(1, b""), (1, b"")])
    delays = [0.0002, 0.0005, 0.001]
    cases: List[FuzzCase] = []
    for index in range(quota):
        kind = index % 12
        delay = rng.choice(delays)
        corr = 40000 + index
        validate = "none"
        expected_version = 0
        expected_error = ERR_UNSUPPORTED_VERSION
        fresh = index % 3 != 2
        if kind == 0:
            label = "api_versions_v4_valid"
            body = encode_api_versions_request(4)
            frame = _request_with_raw_header(API_API_VERSIONS, 4, corr, body)
            min_v, max_v = api_ranges.get(API_API_VERSIONS, (-1, -1))
            if min_v <= 4 <= max_v:
                validate = "api_versions_ok"
            else:
                validate = "api_versions_fallback"
            expected_version = 4
            fresh = True
        elif kind in (1, 2):
            version = 5 if kind == 1 else 99
            label = f"api_versions_v{version}_fallback"
            frame = _request_with_raw_header(
                API_API_VERSIONS, version, corr, encode_api_versions_request(version)
            )
            min_v, max_v = api_ranges.get(API_API_VERSIONS, (-1, -1))
            validate = "api_versions_ok" if min_v <= version <= max_v else "api_versions_fallback"
            expected_version = version
            fresh = True
        elif kind == 3:
            label = "metadata_valid"
            frame = _request_with_raw_header(API_METADATA, 9, corr, metadata_body)
        elif kind == 4:
            label = "fetch_valid"
            frame = _request_with_raw_header(API_FETCH, 12, corr, fetch_body)
        elif kind == 5:
            label = "produce_bad_crc"
            body = encode_produce_request(target, 0, bad_crc_batch, acks=1)
            frame = _request_with_raw_header(API_PRODUCE, 9, corr, body)
            validate = "produce_rejected"
            fresh = True
        elif kind == 6:
            label = "produce_corrupt_gzip"
            body = encode_produce_request(target, 0, bad_gzip_batch, acks=1)
            frame = _request_with_raw_header(API_PRODUCE, 9, corr, body)
            validate = "produce_rejected"
            fresh = True
        elif kind == 7:
            label = "truncated_declared_frame"
            frame = struct.pack(">I", 1000) + b"\x00\x12\x00\x04\x00\x00\x00\x01"
        elif kind == 8:
            label = "zero_length_prefix"
            frame = b"\x00\x00\x00\x00"
        elif kind == 9:
            label = "invalid_header_api_key"
            bad_header_payload = struct.pack(">hhi", 999, 0, corr) + b"\xff"
            frame = _declared_frame(bad_header_payload)
        elif kind == 10:
            label = "malformed_av_varint"
            frame = _request_with_raw_header(
                API_API_VERSIONS, 4, corr, corrupt_av_body
            )
        else:
            label = "duplicate_header_tags"
            frame = _request_with_raw_header(
                API_API_VERSIONS,
                4,
                corr,
                encode_api_versions_request(4),
                header_tags=duplicate_header_tags,
            )
        cases.append(
            FuzzCase(
                name=f"trickle_{index:03d}_{label}",
                category="trickle",
                payload=frame,
                fresh=fresh,
                trickle=True,
                trickle_delay=delay,
                validate=validate,
                correlation_id=corr,
                expected_version=expected_version,
                expected_error=expected_error,
            )
        )
    return cases


def _case_api_key(payload: bytes) -> Optional[int]:
    if len(payload) < 8:
        return None
    (declared,) = struct.unpack(">I", payload[:4])
    if declared != len(payload) - 4:
        return None
    (api_key,) = struct.unpack(">h", payload[4:6])
    return api_key


def build_fuzz_cases(
    count: int,
    seed: int,
    target_topic: str,
    api_ranges: Dict[int, Tuple[int, int]],
) -> List[FuzzCase]:
    rng = random.Random(seed)
    counter = [50000]

    def next_corr() -> int:
        counter[0] += 1
        return counter[0]

    ctx: Dict[str, Any] = {
        "target_topic": target_topic,
        "api_ranges": api_ranges,
        "next_corr": next_corr,
    }
    quotas = _allocate_quotas(count, [weight for _, weight in FUZZ_WEIGHTS])
    generators: Dict[str, Callable[[int, random.Random, Dict[str, Any]], List[FuzzCase]]] = {
        "truncated_frames": _gen_truncated_frames,
        "length_prefixes": _gen_length_prefixes,
        "truncated_headers": _gen_truncated_headers,
        "invalid_api_keys": _gen_invalid_api_keys,
        "unsupported_versions": _gen_unsupported_versions,
        "malformed_varints": _gen_malformed_varints,
        "compact_lengths": _gen_compact_lengths,
        "allocation_bombs": _gen_allocation_bombs,
        "tagged_fields": _gen_tagged_fields,
        "record_batch_faults": _gen_record_batch_faults,
        "trickle": _gen_trickle_cases,
    }
    cases: List[FuzzCase] = []
    for (category, _), quota in zip(FUZZ_WEIGHTS, quotas):
        if quota > 0:
            cases.extend(generators[category](quota, rng, ctx))
    return cases


def _connect_socket(host: str, port: int, timeout: float) -> socket.socket:
    sock = socket.create_connection((host, port), timeout=timeout)
    try:
        sock.settimeout(timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        sock.close()
        raise
    return sock


def _recv_exact_socket(sock: socket.socket, size: int) -> bytes:
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            raise EOFError(f"connection closed after {len(buf)}/{size} bytes")
        buf.extend(chunk)
    return bytes(buf)


def _read_response_payload(sock: socket.socket) -> bytes:
    prefix = _recv_exact_socket(sock, 4)
    (length,) = struct.unpack(">I", prefix)
    if length == 0:
        raise ProtocolError("zero-length broker response frame")
    if length > MAX_FRAME_BYTES:
        raise ProtocolError(f"broker response length {length} exceeds limit {MAX_FRAME_BYTES}")
    return _recv_exact_socket(sock, length)


def _send_case_payload(sock: socket.socket, payload: bytes, trickle: bool, delay: float) -> None:
    if trickle:
        for index in range(len(payload)):
            sock.sendall(payload[index:index + 1])
            if delay > 0:
                time.sleep(delay)
    else:
        sock.sendall(payload)


def _validate_fuzz_response(case: FuzzCase, payload: bytes) -> None:
    context = f"fuzz response {case.name} corr={case.correlation_id}"
    reader = Reader(payload, context=context)
    actual_corr = reader.read_i32()
    if actual_corr != case.correlation_id:
        raise CheckError(
            f"{case.name}: correlation_id={actual_corr} (expected {case.correlation_id})"
        )
    if case.validate == "api_versions_fallback":
        error_code, api_keys, _ = parse_api_versions_response(reader, 0)
        if error_code != case.expected_error:
            raise CheckError(
                f"{case.name}: v0 fallback error_code={error_code} "
                f"(expected {case.expected_error})"
            )
        if not api_keys:
            raise CheckError(f"{case.name}: v0 fallback advertised no APIs")
    elif case.validate == "api_versions_ok":
        version = case.expected_version if case.expected_version >= 0 else 0
        error_code, api_keys, _ = parse_api_versions_response(reader, version)
        if error_code != ERR_NONE:
            raise CheckError(f"{case.name}: ApiVersions error_code={error_code} (expected 0)")
        if not api_keys:
            raise CheckError(f"{case.name}: ApiVersions advertised no APIs")
    elif case.validate == "produce_rejected":
        reader.skip_tagged_fields()
        partitions, _ = parse_produce_response(reader)
        if not partitions:
            raise CheckError(f"{case.name}: Produce response contained no partitions")
        accepted = [part for part in partitions if part["error_code"] == ERR_NONE]
        if accepted:
            raise CheckError(
                f"{case.name}: broker accepted corrupt RecordBatch with error_code=0 "
                f"at base_offset={accepted[0]['base_offset']}"
            )
    else:
        raise CheckError(f"{case.name}: unknown fuzz validator {case.validate!r}")


def _verify_allocation_bomb_rejection(
    sock: socket.socket, case: FuzzCase, timeout: float
) -> Optional[str]:
    probe_corr = 0x5A5A0000 | (case.correlation_id & 0xFFFF)
    if probe_corr == case.correlation_id:
        probe_corr ^= 1
    probe_frame = encode_request_frame(
        API_API_VERSIONS,
        4,
        encode_api_versions_request(4),
        probe_corr,
        "tailbird-fuzz-alloc-probe",
    )
    try:
        sock.sendall(probe_frame)
    except OSError:
        return None
    sock.settimeout(min(timeout, 2.0))
    for _ in range(3):
        try:
            response = _read_response_payload(sock)
        except (EOFError, ConnectionResetError):
            # the broker closed the connection, before or after the probe reached it
            return None
        except socket.timeout:
            return (
                f"{case.name}: broker stalled after allocation bomb "
                f"(no follow-up ApiVersions response)"
            )
        except ProtocolError as exc:
            return f"{case.name}: invalid broker response after allocation bomb: {exc}"
        except OSError as exc:
            return f"{case.name}: socket error after allocation bomb: {exc}"
        try:
            reader = Reader(response, context=f"allocation bomb probe {case.name}")
            actual_corr = reader.read_i32()
            if actual_corr == probe_corr:
                error_code, api_keys, _ = parse_api_versions_response(reader, 4)
                if error_code != ERR_NONE:
                    return (
                        f"{case.name}: follow-up ApiVersions error_code={error_code} "
                        f"(expected 0)"
                    )
                if not api_keys:
                    return f"{case.name}: follow-up ApiVersions advertised no APIs"
                return None
            if actual_corr == case.correlation_id:
                continue
            return (
                f"{case.name}: unexpected correlation_id={actual_corr} after "
                f"allocation bomb"
            )
        except (ProtocolError, CheckError) as exc:
            return f"{case.name}: invalid follow-up response after allocation bomb: {exc}"
    return f"{case.name}: no follow-up ApiVersions response after allocation bomb"


def _run_fresh_case(case: FuzzCase, host: str, port: int, timeout: float) -> Optional[str]:
    try:
        sock = _connect_socket(host, port, timeout)
    except OSError as exc:
        return f"{case.name}: fresh connect failed: {exc}"
    try:
        try:
            _send_case_payload(sock, case.payload, case.trickle, case.trickle_delay)
        except (OSError, socket.timeout) as exc:
            if case.validate != "none":
                return f"{case.name}: send failed before response: {exc}"
            return None
        if case.validate == "none":
            return None
        if case.validate == "allocation_rejected":
            return _verify_allocation_bomb_rejection(sock, case, timeout)
        try:
            sock.settimeout(min(timeout, 2.0))
            response = _read_response_payload(sock)
        except (OSError, EOFError, socket.timeout, ProtocolError) as exc:
            return f"{case.name}: expected response missing: {type(exc).__name__}: {exc}"
        try:
            _validate_fuzz_response(case, response)
        except (CheckError, ProtocolError) as exc:
            return f"{case.name}: {exc}"
        return None
    finally:
        try:
            sock.close()
        except OSError:
            pass


def _run_persistent_case(
    case: FuzzCase,
    host: str,
    port: int,
    timeout: float,
    persistent_sock: Optional[socket.socket],
) -> Tuple[Optional[socket.socket], Optional[str], bool]:
    reconnected = False
    if persistent_sock is None:
        try:
            persistent_sock = _connect_socket(host, port, timeout)
            reconnected = True
        except OSError as exc:
            return None, f"{case.name}: persistent connect failed: {exc}", reconnected
    try:
        _send_case_payload(persistent_sock, case.payload, case.trickle, case.trickle_delay)
        return persistent_sock, None, reconnected
    except (OSError, socket.timeout):
        try:
            persistent_sock.close()
        except OSError:
            pass
        persistent_sock = None
    try:
        persistent_sock = _connect_socket(host, port, timeout)
        reconnected = True
    except OSError as exc:
        return None, f"{case.name}: persistent reconnect failed: {exc}", reconnected
    try:
        _send_case_payload(persistent_sock, case.payload, case.trickle, case.trickle_delay)
        return persistent_sock, None, reconnected
    except (OSError, socket.timeout) as exc:
        try:
            persistent_sock.close()
        except OSError:
            pass
        return None, f"{case.name}: persistent resend failed: {exc}", reconnected


class HealthProbe:
    def __init__(self, host: str, port: int, timeout: float, topic: str, seed: int) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.topic = topic
        self.seed = seed
        self.last_offset: Optional[int] = None

    def probe(self, probe_index: int) -> Tuple[bool, str]:
        client = KafkaClient(self.host, self.port, self.timeout, client_id="tailbird-fuzz-health")
        try:
            client.connect()
            error_code, api_keys, _ = parse_api_versions_response(
                client.request(API_API_VERSIONS, 4, encode_api_versions_request(4)),
                4,
            )
            _expect_ok(error_code, "health ApiVersions")
            ranges = {key: (min_v, max_v) for key, min_v, max_v in api_keys}
            for api_key in (API_PRODUCE, API_FETCH):
                min_v, max_v = ranges.get(api_key, (-1, -1))
                if not min_v <= (9 if api_key == API_PRODUCE else 12) <= max_v:
                    raise CheckError(f"health ApiVersions missing usable API key {api_key}")
            key = f"health-{self.seed}-{probe_index}".encode()
            value = f"alive-{probe_index}-{time.time_ns()}".encode()
            batch = build_record_batch([(key, value)], base_offset=0)
            produced = produce_batch(client, self.topic, 0, batch, acks=1, timeout_ms=5000)
            _expect_ok(produced["error_code"], "health Produce", produced.get("error_message"))
            offset = produced["base_offset"]
            if offset < 0:
                raise CheckError(f"health Produce base_offset={offset}")
            if self.last_offset is not None and offset != self.last_offset + 1:
                raise CheckError(
                    f"health offset discontinuity: previous={self.last_offset}, current={offset}"
                )
            partition = fetch_partition(
                client,
                self.topic,
                0,
                offset,
                max_wait_ms=1000,
                max_bytes=1024 * 1024,
                partition_max_bytes=1024 * 1024,
            )
            _expect_ok(partition["error_code"], "health Fetch")
            records_bytes = partition["records"]
            if not records_bytes:
                raise CheckError("health Fetch returned no records")
            decoded = decode_record_batches(records_bytes)
            if len(decoded) != 1:
                raise CheckError(f"health Fetch returned {len(decoded)} batches (expected 1)")
            batch_decoded = decoded[0]
            if batch_decoded.base_offset != offset:
                raise CheckError(
                    f"health batch base_offset={batch_decoded.base_offset} (expected {offset})"
                )
            if batch_decoded.records != [(offset, key, value)]:
                raise CheckError("health Fetch returned unexpected record data")
            if partition["high_watermark"] < offset + 1:
                raise CheckError(
                    f"health high_watermark={partition['high_watermark']} < {offset + 1}"
                )
            self.last_offset = offset
            return True, f"ApiVersions+Produce+Fetch ok at offset {offset}"
        except Exception as exc:
            self.last_offset = None
            return False, f"{type(exc).__name__}: {exc}"
        finally:
            client.close()


def print_fuzz_report(report: FuzzReport) -> None:
    header = (
        f"{'BATCH':>5}  {'CASES':>5}  {'FRESH':>5}  {'PERS':>4}  {'TRICKLE':>7}  "
        f"{'HEALTH':<6}  {'TIME (ms)':>10}  {'RESULT':<6}  DETAIL"
    )
    border = "=" * len(header)
    print(border)
    print(header)
    print(border)
    for batch in report.batches:
        batch_ok = batch.health_ok and not batch.failures
        status = "PASS" if batch_ok else "FAIL"
        health = "PASS" if batch.health_ok else "FAIL"
        detail = batch.health_detail if batch.health_ok else batch.health_detail
        if batch.failures:
            detail = f"{len(batch.failures)} case failure(s); {detail}"
        print(
            f"{batch.index:>5}  {batch.cases:>5}  {batch.fresh:>5}  {batch.persistent:>4}  "
            f"{batch.trickle:>7}  {health:<6}  {batch.duration_ms:>10.3f}  {status:<6}  "
            f"{_shorten(detail, DETAIL_WIDTH)}"
        )
    print(border)
    health_passed = sum(1 for batch in report.batches if batch.health_ok)
    failed_batches = sum(
        1 for batch in report.batches if not batch.health_ok or batch.failures
    )
    categories = ", ".join(
        f"{category}={count}" for category, count in report.categories.items()
    )
    print(
        f"TOTAL: cases={report.total_cases}, batches={report.total_batches}, "
        f"bytes_sent={report.total_bytes}, health={health_passed}/{report.total_batches}, "
        f"failed_batches={failed_batches}"
    )
    print(f"CATEGORIES: {categories}")
    print(f"API COVERAGE: {report.api_coverage}/{report.api_total}")
    batch_failures = [batch for batch in report.batches if not batch.health_ok or batch.failures]
    if report.setup_failures or report.cleanup_failures or batch_failures:
        print()
        print("FAILURE DETAILS")
        print("-" * len(header))
        for failure in report.setup_failures:
            print(f"SETUP  {failure}")
        for failure in report.cleanup_failures:
            print(f"CLEANUP  {failure}")
        for batch in batch_failures:
            print(f"[BATCH {batch.index}] health={batch.health_ok} {batch.health_detail}")
            for failure in batch.failures:
                print(f"    {failure}")


def run_fuzz(
    host: str,
    port: int,
    seed: int,
    cases_count: int,
    timeout: float,
) -> int:
    print("Kafka wire fuzzer with post-batch health probes")
    print(f"  broker: {host}:{port}")
    print(f"  seed:   {seed}")
    print(f"  cases:  {cases_count}")
    print()
    setup_failures: List[str] = []
    cleanup_failures: List[str] = []
    seed_tag = f"{seed & 0xFFFFFFFF:08x}"
    health_topic = f"tailbird-fz-health-{seed_tag}"
    target_topic = f"tailbird-fz-target-{seed_tag}"
    api_ranges: Dict[int, Tuple[int, int]] = {}
    bootstrap = KafkaClient(host, port, timeout, client_id="tailbird-fuzz-setup")
    setup_connected = False
    topics_attempted = False
    try:
        bootstrap.connect()
        setup_connected = True
        error_code, api_keys, _ = parse_api_versions_response(
            bootstrap.request(API_API_VERSIONS, 4, encode_api_versions_request(4)),
            4,
        )
        _expect_ok(error_code, "setup ApiVersions")
        api_ranges = {
            key: (min_version, max_version)
            for key, min_version, max_version in api_keys
        }
        topics_attempted = True
        for topic_name in (health_topic, target_topic):
            result = create_topic(bootstrap, topic_name, partitions=1, replication_factor=1)
            if result["error_code"] not in (ERR_NONE, ERR_TOPIC_ALREADY_EXISTS):
                setup_failures.append(
                    f"CreateTopics '{topic_name}' error_code={result['error_code']} "
                    f"({result.get('error_message')})"
                )
            else:
                wait_for_topic(bootstrap, topic_name, 1)
    except Exception as exc:
        setup_failures.append(f"{type(exc).__name__}: {exc}")
    finally:
        bootstrap.close()

    cases: List[FuzzCase] = []
    batch_results: List[FuzzBatchResult] = []
    try:
        if not setup_failures:
            try:
                cases = build_fuzz_cases(cases_count, seed, target_topic, api_ranges)
            except Exception as exc:
                setup_failures.append(
                    f"fuzz case generation failed: {type(exc).__name__}: {exc}"
                )
        if cases:
            probe = HealthProbe(host, port, timeout, health_topic, seed)
            total_batches = (len(cases) + FUZZ_BATCH_SIZE - 1) // FUZZ_BATCH_SIZE
            for batch_number in range(total_batches):
                start_index = batch_number * FUZZ_BATCH_SIZE
                chunk = cases[start_index:start_index + FUZZ_BATCH_SIZE]
                started = time.perf_counter()
                failures: List[str] = []
                fresh_count = 0
                persistent_count = 0
                trickle_count = 0
                persistent_sock: Optional[socket.socket] = None
                try:
                    for case in chunk:
                        if case.trickle:
                            trickle_count += 1
                        if case.fresh:
                            fresh_count += 1
                            failure = _run_fresh_case(case, host, port, timeout)
                            if failure is not None:
                                failures.append(failure)
                        else:
                            persistent_count += 1
                            persistent_sock, failure, _ = _run_persistent_case(
                                case, host, port, timeout, persistent_sock
                            )
                            if failure is not None:
                                failures.append(failure)
                finally:
                    if persistent_sock is not None:
                        try:
                            persistent_sock.close()
                        except OSError:
                            pass
                health_ok, health_detail = probe.probe(batch_number + 1)
                duration_ms = (time.perf_counter() - started) * 1000.0
                batch_results.append(
                    FuzzBatchResult(
                        index=batch_number + 1,
                        cases=len(chunk),
                        fresh=fresh_count,
                        persistent=persistent_count,
                        trickle=trickle_count,
                        health_ok=health_ok,
                        health_detail=health_detail,
                        failures=failures,
                        duration_ms=duration_ms,
                    )
                )
                if not health_ok:
                    print(
                        f"  health probe failed after batch {batch_number + 1}: "
                        f"{_shorten(health_detail, 140)}"
                    )
    finally:
        if setup_connected and topics_attempted:
            cleanup_client = KafkaClient(host, port, timeout, client_id="tailbird-fuzz-cleanup")
            try:
                cleanup_client.connect()
                results = delete_topics(cleanup_client, [health_topic, target_topic])
                for result in results:
                    if result["error_code"] not in (ERR_NONE, ERR_UNKNOWN_TOPIC_OR_PARTITION):
                        cleanup_failures.append(
                            f"DeleteTopics '{result['name']}' error_code={result['error_code']}"
                        )
            except Exception as exc:
                cleanup_failures.append(f"{type(exc).__name__}: {exc}")
            finally:
                cleanup_client.close()

    categories: Dict[str, int] = {}
    covered_api_keys = set()
    for case in cases:
        categories[case.category] = categories.get(case.category, 0) + 1
        api_key = _case_api_key(case.payload)
        if api_key is not None and api_key in api_ranges:
            covered_api_keys.add(api_key)
    report = FuzzReport(
        total_cases=len(cases),
        total_batches=len(batch_results),
        total_bytes=sum(len(case.payload) for case in cases),
        categories=categories,
        batches=batch_results,
        setup_failures=setup_failures,
        cleanup_failures=cleanup_failures,
        api_coverage=len(covered_api_keys),
        api_total=len(api_ranges),
    )
    print_fuzz_report(report)
    ok = (
        not setup_failures
        and not cleanup_failures
        and len(cases) == cases_count
        and len(batch_results) > 0
        and all(batch.health_ok and not batch.failures for batch in batch_results)
    )
    return 0 if ok else 1


class RawKafkaConnection:
    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.sock = _connect_socket(host, port, timeout)

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def sendall(self, data: bytes) -> None:
        self.sock.sendall(data)

    def read_frame(self) -> bytes:
        return _read_response_payload(self.sock)


def _response_reader(
    payload: bytes,
    correlation_id: int,
    api_key: int,
    api_version: int,
) -> Reader:
    context = f"response(api_key={api_key}, api_version={api_version}, corr={correlation_id})"
    reader = Reader(payload, context=context)
    actual_correlation_id = reader.read_i32()
    if actual_correlation_id != correlation_id:
        raise ProtocolError(
            f"{context}: correlation id mismatch: expected {correlation_id}, got {actual_correlation_id}"
        )
    if api_key != API_API_VERSIONS and is_flexible_version(api_key, api_version):
        reader.skip_tagged_fields()
    return reader


def _percentile(values: Sequence[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = math.ceil((percentile / 100.0) * len(ordered))
    index = min(len(ordered) - 1, max(0, rank - 1))
    return ordered[index]


def _make_bench_phase_result(
    phase: str,
    workers: int,
    requests: int,
    records: int,
    batches: int,
    wire_bytes: int,
    elapsed: float,
    latencies: Sequence[float],
) -> BenchPhaseResult:
    safe_elapsed = elapsed if elapsed > 0 else 1e-9
    return BenchPhaseResult(
        phase=phase,
        workers=workers,
        requests=requests,
        records=records,
        batches=batches,
        seconds=elapsed,
        request_throughput=requests / safe_elapsed,
        message_throughput=records / safe_elapsed,
        batch_throughput=batches / safe_elapsed,
        mb_throughput=wire_bytes / 1_000_000.0 / safe_elapsed,
        p50_ms=_percentile(latencies, 50.0),
        p95_ms=_percentile(latencies, 95.0),
        p99_ms=_percentile(latencies, 99.0),
    )


def print_bench_table(results: Sequence[BenchPhaseResult]) -> None:
    headers = [
        "PHASE",
        "WORKERS",
        "REQS",
        "RECS",
        "BATCHES",
        "SEC",
        "REQ/s",
        "MSGS/s",
        "BATCHES/s",
        "MB/sec",
        "p50 ms",
        "p95 ms",
        "p99 ms",
    ]
    rows: List[List[str]] = []
    for result in results:
        rows.append(
            [
                result.phase,
                str(result.workers),
                str(result.requests),
                str(result.records),
                str(result.batches),
                f"{result.seconds:.3f}",
                f"{result.request_throughput:.1f}",
                f"{result.message_throughput:.1f}",
                f"{result.batch_throughput:.1f}",
                f"{result.mb_throughput:.2f}",
                f"{result.p50_ms:.3f}",
                f"{result.p95_ms:.3f}",
                f"{result.p99_ms:.3f}",
            ]
        )
    widths = [
        max(len(headers[column]), *(len(row[column]) for row in rows))
        for column in range(len(headers))
    ]
    numeric_columns = set(range(1, len(headers)))
    border = "=" * (sum(widths) + 2 * (len(headers) - 1))
    print(border)
    print("  ".join(headers[i].ljust(widths[i]) if i not in numeric_columns else headers[i].rjust(widths[i]) for i in range(len(headers))))
    print(border)
    for row in rows:
        print("  ".join(row[i].ljust(widths[i]) if i not in numeric_columns else row[i].rjust(widths[i]) for i in range(len(headers))))
    print(border)
    print("MB/sec uses 1,000,000 bytes of RecordBatch wire data; acks=0 latency is pipe-send latency.")


def _run_parallel_bench(
    sockets: Sequence[RawKafkaConnection],
    worker_fn: Callable[[int], Any],
) -> Tuple[List[Any], float]:
    active = len(sockets)
    barrier = threading.Barrier(active + 1)
    outcomes: List[Optional[Tuple[bool, Any]]] = [None] * active

    def run_worker(index: int) -> None:
        try:
            barrier.wait()
            outcomes[index] = (True, worker_fn(index))
        except BaseException as exc:
            outcomes[index] = (False, exc)

    threads = [
        threading.Thread(target=run_worker, args=(index,), daemon=True)
        for index in range(active)
    ]
    for thread in threads:
        thread.start()
    start = time.perf_counter()
    barrier.wait()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - start
    for index, outcome in enumerate(outcomes):
        if outcome is None:
            raise CheckError(f"bench worker {index} did not report a result")
        ok, value = outcome
        if not ok:
            raise CheckError(f"bench worker {index} failed: {type(value).__name__}: {value}")
    return [outcome[1] for outcome in outcomes if outcome is not None], elapsed


def _build_bench_plans(
    topic: str,
    active_workers: int,
    batches: int,
    batch_records: int,
    seed: int,
) -> Tuple[List[List[Tuple[bytes, bytes, int]]], List[int], int]:
    base_count = batches // active_workers
    remainder = batches % active_workers
    counts = [base_count + (1 if index < remainder else 0) for index in range(active_workers)]
    value_template = (
        f"tailbird-bench-seed-{seed & 0xFFFFFFFF:08x}-".encode() + bytes(range(64))
    )
    plans: List[List[Tuple[bytes, bytes, int]]] = []
    max_batch_bytes = 0
    for worker in range(active_workers):
        worker_plans: List[Tuple[bytes, bytes, int]] = []
        for batch_index in range(counts[worker]):
            records: List[Tuple[bytes, bytes]] = []
            for record_index in range(batch_records):
                key = f"w{worker:02d}-b{batch_index:06d}-r{record_index:03d}".encode()
                value = value_template + struct.pack(">II", batch_index, record_index)
                records.append((key, value))
            batch = build_record_batch(
                records,
                base_offset=0,
                base_timestamp=1700000000000 + batch_index,
            )
            correlation_id = batch_index + 1
            frame_acks1 = encode_request_frame(
                API_PRODUCE,
                9,
                encode_produce_request(topic, worker, batch, acks=1, timeout_ms=10000),
                correlation_id,
            )
            frame_acks0 = encode_request_frame(
                API_PRODUCE,
                9,
                encode_produce_request(topic, worker, batch, acks=0, timeout_ms=10000),
                correlation_id,
            )
            wire_bytes = len(batch)
            if wire_bytes > max_batch_bytes:
                max_batch_bytes = wire_bytes
            worker_plans.append((frame_acks1, frame_acks0, wire_bytes))
        plans.append(worker_plans)
    return plans, counts, max_batch_bytes


def _build_bench_fetch_frames(
    topic: str,
    counts: Sequence[int],
    batch_records: int,
    max_batch_bytes: int,
) -> List[List[bytes]]:
    all_frames: List[List[bytes]] = []
    for worker, count in enumerate(counts):
        total_batches = 2 * count
        window = max(1, min(8, total_batches))
        fetch_limit = max(1, max_batch_bytes * window)
        frames: List[bytes] = []
        for request_index in range(count):
            start_batch = (request_index * window) % total_batches
            fetch_offset = start_batch * batch_records
            body = encode_fetch_request(
                topic,
                worker,
                fetch_offset,
                max_wait_ms=100,
                min_bytes=1,
                max_bytes=fetch_limit,
                partition_max_bytes=fetch_limit,
            )
            frames.append(
                encode_request_frame(
                    API_FETCH, 12, body, request_index + 1
                )
            )
        all_frames.append(frames)
    return all_frames


def run_bench(
    host: str,
    port: int,
    seed: int,
    batches: int,
    batch_records: int,
    workers: int,
    timeout: float,
) -> int:
    active_workers = min(workers, batches)
    print("Concurrent TCP Produce/Fetch throughput and latency benchmark")
    print(f"  broker:        {host}:{port}")
    print(
        f"  plan:          batches={batches}, records/batch={batch_records}, "
        f"workers={active_workers}, partitions={active_workers}"
    )
    print()
    run_rng = random.Random(seed)
    token = f"{os.getpid():x}-{int(time.time() * 1000):x}-{run_rng.getrandbits(16):04x}"
    topic = f"tailbird-bench-{token}"
    control = KafkaClient(host, port, timeout, client_id="tailbird-bench-control")
    results: List[BenchPhaseResult] = []
    failure_message: Optional[str] = None
    try:
        control.connect()
        create_result = create_topic(
            control, topic, partitions=active_workers, replication_factor=1
        )
        _expect_ok(
            create_result["error_code"],
            f"CreateTopics '{topic}'",
            create_result.get("error_message"),
        )
        wait_for_topic(control, topic, active_workers)
        plans, counts, max_batch_bytes = _build_bench_plans(
            topic, active_workers, batches, batch_records, seed
        )
        total_requests = sum(counts)
        total_records = total_requests * batch_records
        total_wire_bytes = sum(
            wire for worker_plans in plans for _, _, wire in worker_plans
        )

        phase1_sockets: List[RawKafkaConnection] = []
        try:
            for _ in range(active_workers):
                phase1_sockets.append(RawKafkaConnection(host, port, timeout))

            def produce_ack1_worker(worker: int) -> List[float]:
                connection = phase1_sockets[worker]
                latencies: List[float] = []
                for index, (frame, _, _) in enumerate(plans[worker]):
                    correlation_id = index + 1
                    started = time.perf_counter()
                    connection.sendall(frame)
                    payload = connection.read_frame()
                    latencies.append((time.perf_counter() - started) * 1000.0)
                    reader = _response_reader(
                        payload, correlation_id, API_PRODUCE, 9
                    )
                    partitions, _ = parse_produce_response(reader)
                    if len(partitions) != 1 or partitions[0]["partition"] != worker:
                        raise CheckError(
                            f"worker {worker} batch {index}: unexpected Produce response"
                        )
                    _expect_ok(
                        partitions[0]["error_code"],
                        f"bench Produce acks=1 worker {worker} batch {index}",
                        partitions[0].get("error_message"),
                    )
                return latencies

            worker_results, elapsed = _run_parallel_bench(
                phase1_sockets, produce_ack1_worker
            )
        finally:
            for connection in phase1_sockets:
                connection.close()
        phase1_latencies = [value for values in worker_results for value in values]
        for worker, count in enumerate(counts):
            latest = list_offset(control, topic, worker, -1)
            _expect_ok(latest["error_code"], f"bench ListOffsets {topic}[{worker}] after acks=1")
            expected_offset = count * batch_records
            if latest["offset"] != expected_offset:
                raise CheckError(
                    f"partition {worker} offset after acks=1 is {latest['offset']} "
                    f"(expected {expected_offset})"
                )
        results.append(
            _make_bench_phase_result(
                "Produce acks=1 sync",
                active_workers,
                total_requests,
                total_records,
                total_requests,
                total_wire_bytes,
                elapsed,
                phase1_latencies,
            )
        )

        phase2_sockets: List[RawKafkaConnection] = []
        try:
            for _ in range(active_workers):
                phase2_sockets.append(RawKafkaConnection(host, port, timeout))

            def produce_acks_zero_worker(worker: int) -> List[float]:
                connection = phase2_sockets[worker]
                latencies: List[float] = []
                for _, frame, _ in plans[worker]:
                    started = time.perf_counter()
                    connection.sendall(frame)
                    latencies.append((time.perf_counter() - started) * 1000.0)
                barrier_correlation_id = counts[worker] + 1
                barrier_frame = encode_request_frame(
                    API_LIST_OFFSETS,
                    5,
                    encode_list_offsets_request(topic, worker, -1),
                    barrier_correlation_id,
                )
                connection.sendall(barrier_frame)
                payload = connection.read_frame()
                reader = _response_reader(
                    payload, barrier_correlation_id, API_LIST_OFFSETS, 5
                )
                _, items = parse_list_offsets_response(reader)
                item = _find_one(
                    items,
                    f"bench acks=0 barrier {topic}[{worker}]",
                    topic=topic,
                    partition_index=worker,
                )
                _expect_ok(item["error_code"], f"bench acks=0 barrier {topic}[{worker}]")
                expected_offset = 2 * counts[worker] * batch_records
                if item["offset"] != expected_offset:
                    raise CheckError(
                        f"partition {worker} offset after acks=0 is {item['offset']} "
                        f"(expected {expected_offset})"
                    )
                return latencies

            worker_results, elapsed = _run_parallel_bench(
                phase2_sockets, produce_acks_zero_worker
            )
        finally:
            for connection in phase2_sockets:
                connection.close()
        phase2_latencies = [value for values in worker_results for value in values]
        results.append(
            _make_bench_phase_result(
                "Produce acks=0 pipeline",
                active_workers,
                total_requests,
                total_records,
                total_requests,
                total_wire_bytes,
                elapsed,
                phase2_latencies,
            )
        )

        fetch_frames = _build_bench_fetch_frames(
            topic, counts, batch_records, max_batch_bytes
        )
        phase3_sockets: List[RawKafkaConnection] = []
        try:
            for _ in range(active_workers):
                phase3_sockets.append(RawKafkaConnection(host, port, timeout))

            def fetch_worker(worker: int) -> Dict[str, Any]:
                connection = phase3_sockets[worker]
                latencies: List[float] = []
                fetched_batches = 0
                fetched_records = 0
                fetched_bytes = 0
                for index, frame in enumerate(fetch_frames[worker]):
                    correlation_id = index + 1
                    started = time.perf_counter()
                    connection.sendall(frame)
                    payload = connection.read_frame()
                    latencies.append((time.perf_counter() - started) * 1000.0)
                    reader = _response_reader(
                        payload, correlation_id, API_FETCH, 12
                    )
                    response = parse_fetch_response(reader, 12)
                    _expect_ok(
                        response["error_code"],
                        f"bench Fetch worker {worker} request {index} top-level",
                    )
                    if len(response["responses"]) != 1:
                        raise CheckError(
                            f"worker {worker} Fetch request {index} returned "
                            f"{len(response['responses'])} topics"
                        )
                    topic_entry = response["responses"][0]
                    if topic_entry.get("topic") != topic:
                        raise CheckError(
                            f"worker {worker} Fetch request {index} returned topic "
                            f"{topic_entry.get('topic')!r}"
                        )
                    if len(topic_entry["partitions"]) != 1:
                        raise CheckError(
                            f"worker {worker} Fetch request {index} returned "
                            f"{len(topic_entry['partitions'])} partitions"
                        )
                    part = topic_entry["partitions"][0]
                    if part["partition_index"] != worker:
                        raise CheckError(
                            f"worker {worker} Fetch request {index} returned partition "
                            f"{part['partition_index']}"
                        )
                    _expect_ok(
                        part["error_code"],
                        f"bench Fetch worker {worker} request {index} partition",
                    )
                    records_bytes = part["records"]
                    if not records_bytes:
                        raise CheckError(
                            f"worker {worker} Fetch request {index} returned no records"
                        )
                    batch_count, record_count, byte_count = summarize_record_batches(
                        records_bytes
                    )
                    fetched_batches += batch_count
                    fetched_records += record_count
                    fetched_bytes += byte_count
                return {
                    "latencies": latencies,
                    "batches": fetched_batches,
                    "records": fetched_records,
                    "bytes": fetched_bytes,
                }

            fetch_worker_results, elapsed = _run_parallel_bench(
                phase3_sockets, fetch_worker
            )
        finally:
            for connection in phase3_sockets:
                connection.close()
        phase3_latencies = [
            value
            for result in fetch_worker_results
            for value in result["latencies"]
        ]
        fetched_batches = sum(result["batches"] for result in fetch_worker_results)
        fetched_records = sum(result["records"] for result in fetch_worker_results)
        fetched_bytes = sum(result["bytes"] for result in fetch_worker_results)
        if fetched_batches <= 0 or fetched_records <= 0 or fetched_bytes <= 0:
            raise CheckError("Fetch benchmark returned no data")
        results.append(
            _make_bench_phase_result(
                "Fetch v12 multi-conn",
                active_workers,
                total_requests,
                fetched_records,
                fetched_batches,
                fetched_bytes,
                elapsed,
                phase3_latencies,
            )
        )
    except (CheckError, ProtocolError, KafkaTransportError, OSError) as exc:
        failure_message = f"{type(exc).__name__}: {exc}"
    except Exception as exc:
        failure_message = f"{type(exc).__name__}: {exc}"
    finally:
        if control.connected:
            try:
                delete_topics(control, [topic])
            except Exception:
                pass
        control.close()

    if failure_message is not None:
        print(f"BENCHMARK FAILED: {failure_message}")
        if results:
            print_bench_table(results)
        return 1
    print_bench_table(results)
    return 0


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Kafka wire fuzzer, compression/Admin API interop verifier, and "
            "concurrent TCP throughput/latency benchmark for tailbird."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--mode",
        choices=("all", "fuzz", "interop", "bench"),
        default="all",
        help="Verification mode to run",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Broker host name or IP address")
    parser.add_argument("--port", type=int, default=9092, help="Broker Kafka listener port")
    parser.add_argument("--seed", type=int, default=1337, help="Deterministic RNG seed")
    parser.add_argument(
        "--fuzz-cases",
        type=int,
        default=300,
        help="Number of adversarial fuzz frames to generate and send",
    )
    parser.add_argument(
        "--bench-batches",
        type=int,
        default=2000,
        help="Total Produce/Fetch batches for each benchmark phase",
    )
    parser.add_argument(
        "--bench-batch-records",
        type=int,
        default=20,
        help="Records per benchmark RecordBatch",
    )
    parser.add_argument(
        "--bench-workers",
        type=int,
        default=4,
        help="Concurrent TCP connections per benchmark phase",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Socket timeout in seconds",
    )
    args = parser.parse_args(argv)
    if not args.host:
        parser.error("--host must not be empty")
    if not 1 <= args.port <= 65535:
        parser.error(f"--port must be between 1 and 65535 (got {args.port})")
    if args.fuzz_cases < 1:
        parser.error(f"--fuzz-cases must be >= 1 (got {args.fuzz_cases})")
    if args.bench_batches < 1:
        parser.error(f"--bench-batches must be >= 1 (got {args.bench_batches})")
    if args.bench_batch_records < 1:
        parser.error(f"--bench-batch-records must be >= 1 (got {args.bench_batch_records})")
    if args.bench_workers < 1:
        parser.error(f"--bench-workers must be >= 1 (got {args.bench_workers})")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error(f"--timeout must be a positive finite number (got {args.timeout})")
    return args


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    status = 0
    sections_run = 0
    if args.mode in ("all", "fuzz"):
        if sections_run:
            print()
        status |= run_fuzz(
            args.host,
            args.port,
            args.seed,
            args.fuzz_cases,
            args.timeout,
        )
        sections_run += 1
    if args.mode in ("all", "interop"):
        if sections_run:
            print()
        status |= run_interop(args.host, args.port, args.timeout, args.seed)
        sections_run += 1
    if args.mode in ("all", "bench"):
        if sections_run:
            print()
        status |= run_bench(
            args.host,
            args.port,
            args.seed,
            args.bench_batches,
            args.bench_batch_records,
            args.bench_workers,
            args.timeout,
        )
    return 1 if status else 0


if __name__ == "__main__":
    sys.exit(main())
