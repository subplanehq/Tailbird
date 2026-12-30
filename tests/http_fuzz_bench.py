#!/usr/bin/env python3
"""HTTP/1.1 fuzz suite, functional verifier, and concurrent benchmark for tailbird."""

from __future__ import annotations

import argparse
import json
import math
import random
import re
import socket
import sys
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import quote

HEALTH_BODY = b'{"status":"ok","service":"tailbird"}'
AVRO_SCHEMA = '{"type":"record","name":"FuzzRec","fields":[]}'
HASH = chr(35)
CONSOLE_MARKERS = ("<!DOCTYPE html>", "<title>tailbird Console</title>", "/api/v1/topics")
REQUIRED_METRICS = (
    "tailbird_produce_requests_total",
    "tailbird_fetch_requests_total",
    "tailbird_bytes_in_total",
    "tailbird_bytes_out_total",
    "tailbird_active_connections",
    "tailbird_topics",
    "tailbird_partitions",
    "tailbird_raft_term",
    "tailbird_wal_flushes_total",
    "tailbird_schema_count",
    "tailbird_consumer_lag",
)
METRIC_NAME_RE = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
METRIC_SAMPLE_RE = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]* [0-9]+(?:\.[0-9]+)?$")


class CheckFailure(Exception):
    pass


def require(condition: bool, message: str) -> None:
    if not condition:
        raise CheckFailure(message)


def preview(data: bytes, limit: int = 160) -> str:
    text = repr(data[:limit])
    if len(data) > limit:
        text += f"... ({len(data)} bytes)"
    return text


@dataclass
class HttpResponse:
    status: Optional[int]
    reason: str
    headers: List[Tuple[str, str]]
    body: bytes
    raw_head: bytes = b""
    error: Optional[str] = None

    def header(self, name: str) -> Optional[str]:
        wanted = name.lower()
        for key, value in self.headers:
            if key.lower() == wanted:
                return value
        return None


def _parse_head(raw_head: bytes) -> Tuple[Optional[int], str, List[Tuple[str, str]]]:
    text = raw_head.decode("latin-1")
    lines = text.split("\r\n")
    if not lines:
        return None, "", []
    parts = lines[0].split(" ", 2)
    status: Optional[int] = None
    reason = ""
    if len(parts) >= 2 and parts[1].isdigit():
        status = int(parts[1])
    if len(parts) >= 3:
        reason = parts[2]
    headers: List[Tuple[str, str]] = []
    for line in lines[1:]:
        if ":" in line:
            key, value = line.split(":", 1)
            headers.append((key.strip(), value.strip()))
    return status, reason, headers


def recv_http_response(sock: socket.socket, is_head: bool = False) -> HttpResponse:
    buf = bytearray()
    recv_error: Optional[str] = None
    head_end = -1
    while True:
        index = buf.find(b"\r\n\r\n")
        if index >= 0:
            head_end = index
            break
        if len(buf) > 1_048_576:
            recv_error = "response headers too large"
            break
        try:
            chunk = sock.recv(65536)
        except socket.timeout:
            recv_error = "timeout while reading response headers"
            break
        except OSError as exc:
            recv_error = f"receive error while reading response headers: {exc}"
            break
        if not chunk:
            if recv_error is None:
                recv_error = "connection closed before response headers completed"
            break
        buf.extend(chunk)
    if head_end < 0:
        return HttpResponse(None, "", [], b"", bytes(buf), recv_error)
    raw_head = bytes(buf[:head_end])
    body = bytearray(buf[head_end + 4 :])
    status, reason, headers = _parse_head(raw_head)
    resp = HttpResponse(status, reason, headers, b"", raw_head, None)
    if status is None:
        resp.body = bytes(body)
        resp.error = "malformed HTTP status line"
        return resp
    if is_head:
        resp.body = b""
        return resp
    length_text = resp.header("content-length")
    if length_text is not None and length_text.strip().isdigit():
        length = int(length_text.strip())
        if length > 64 * 1024 * 1024:
            resp.body = bytes(body)
            resp.error = f"response content-length {length} too large"
            return resp
        while len(body) < length:
            try:
                chunk = sock.recv(min(65536, length - len(body)))
            except socket.timeout:
                recv_error = "timeout while reading response body"
                break
            except OSError as exc:
                recv_error = f"receive error while reading response body: {exc}"
                break
            if not chunk:
                recv_error = "connection closed before response body completed"
                break
            body.extend(chunk)
        resp.body = bytes(body[:length])
    else:
        while True:
            try:
                chunk = sock.recv(65536)
            except socket.timeout:
                recv_error = "timeout while reading response body"
                break
            except OSError as exc:
                recv_error = f"receive error while reading response body: {exc}"
                break
            if not chunk:
                break
            body.extend(chunk)
        resp.body = bytes(body)
    resp.error = recv_error
    return resp


def request_method(payload: bytes) -> str:
    first_line = payload.split(b"\r\n", 1)[0]
    parts = first_line.split(b" ", 1)
    if not parts:
        return ""
    try:
        return parts[0].decode("ascii", "strict").upper()
    except UnicodeDecodeError:
        return ""


def build_request(
    method: str,
    path: str,
    body: bytes = b"",
    headers: Optional[Sequence[Tuple[str, str]]] = None,
    host: str = "127.0.0.1",
    version: str = "HTTP/1.1",
    connection: str = "close",
) -> bytes:
    lines = [f"{method} {path} {version}"]
    if host:
        lines.append(f"Host: {host}")
    if body or method.upper() in ("POST", "PUT", "PATCH"):
        lines.append(f"Content-Length: {len(body)}")
    if connection:
        lines.append(f"Connection: {connection}")
    if headers:
        for key, value in headers:
            lines.append(f"{key}: {value}")
    return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + body


def raw_with_headers(first_line: bytes, header_lines: Sequence[bytes], body: bytes = b"") -> bytes:
    return b"\r\n".join([first_line] + list(header_lines)) + b"\r\n\r\n" + body


class RawTarget:
    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.host_header = f"{host}:{port}"

    def send(
        self,
        payload: bytes,
        fragment: bool = False,
        delay: float = 0.0,
        read_timeout: Optional[float] = None,
    ) -> HttpResponse:
        timeout = self.timeout if read_timeout is None else read_timeout
        try:
            sock = socket.create_connection((self.host, self.port), timeout=timeout)
        except OSError as exc:
            return HttpResponse(None, "", [], b"", b"", f"connect failed: {exc}")
        sock.settimeout(timeout)
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        send_error: Optional[str] = None
        try:
            if fragment:
                for byte in payload:
                    sock.sendall(bytes((byte,)))
                    if delay > 0:
                        time.sleep(delay)
            else:
                sock.sendall(payload)
        except OSError as exc:
            send_error = f"send failed: {exc}"
        try:
            sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        try:
            resp = recv_http_response(sock, is_head=(request_method(payload) == "HEAD"))
        except OSError as exc:
            resp = HttpResponse(None, "", [], b"", b"", f"receive failed: {exc}")
        finally:
            try:
                sock.close()
            except OSError:
                pass
        if send_error is not None and resp.status is None:
            resp.error = f"{send_error}; {resp.error}" if resp.error else send_error
        return resp


def fetch_get(target: RawTarget, path: str) -> HttpResponse:
    return target.send(build_request("GET", path, host=target.host_header))


def require_status(resp: HttpResponse, allowed) -> None:
    if isinstance(allowed, int):
        allowed_set = {allowed}
    else:
        allowed_set = set(allowed)
    require(resp.status is not None, f"no valid HTTP response ({resp.error or 'empty response'})")
    require(
        resp.status in allowed_set,
        f"status {resp.status} not in expected {sorted(allowed_set)} (body={preview(resp.body)})",
    )


def require_json(resp: HttpResponse):
    content_type = (resp.header("content-type") or "").lower()
    require(content_type.startswith("application/json"), f"content-type {content_type!r} is not application/json")
    try:
        return json.loads(resp.body.decode("utf-8"))
    except Exception as exc:
        raise CheckFailure(f"invalid JSON body ({exc}): {preview(resp.body)}")


def require_health(resp: HttpResponse) -> None:
    require_status(resp, 200)
    content_type = (resp.header("content-type") or "").lower()
    require(content_type.startswith("application/json"), f"health content-type {content_type!r}")
    require(resp.body == HEALTH_BODY, f"unexpected health body {preview(resp.body)}")
    try:
        data = json.loads(resp.body.decode("utf-8"))
    except Exception as exc:
        raise CheckFailure(f"health body is not valid JSON: {exc}")
    require(data == {"status": "ok", "service": "tailbird"}, f"unexpected health JSON {data!r}")


def validate_health(resp: HttpResponse) -> None:
    require_health(resp)


def validate_ready(resp: HttpResponse) -> None:
    require_status(resp, 200)
    data = require_json(resp)
    require(isinstance(data, dict) and data.get("status") == "ready", f"unexpected readiness payload {data!r}")


def validate_topics_list(resp: HttpResponse) -> None:
    require_status(resp, 200)
    data = require_json(resp)
    require(isinstance(data, list), f"topics response is not a JSON array: {data!r}")


def validate_cluster(resp: HttpResponse) -> None:
    require_status(resp, 200)
    data = require_json(resp)
    require(isinstance(data, dict), f"cluster response is not a JSON object: {data!r}")


def validate_error_json(resp: HttpResponse, status: int, code: Optional[int] = None) -> None:
    require_status(resp, status)
    data = require_json(resp)
    require(isinstance(data, dict), f"error response is not a JSON object: {data!r}")
    if code is not None:
        require(data.get("error_code") == code, f"error_code {data.get('error_code')!r} != {code}")


def validate_topic_bad_request(resp: HttpResponse) -> None:
    validate_error_json(resp, 400, 400)


def validate_schema_error(resp: HttpResponse) -> None:
    require_status(resp, 422)
    data = require_json(resp)
    code = data.get("error_code") if isinstance(data, dict) else None
    require(isinstance(code, int) and 42200 <= code < 42300, f"unexpected schema error payload {data!r}")


def validate_xss_read(resp: HttpResponse) -> None:
    require_status(resp, 404)
    content_type = (resp.header("content-type") or "").lower()
    require(content_type.startswith("application/json"), f"content-type {content_type!r} is not application/json")
    require(not resp.body.lstrip().startswith(b"<"), f"HTML-like body returned: {preview(resp.body)}")
    data = require_json(resp)
    code = data.get("error_code") if isinstance(data, dict) else None
    require(
        isinstance(code, int) and (code == 404 or 40400 <= code < 40500),
        f"unexpected error payload {data!r}",
    )


def validate_console(resp: HttpResponse) -> None:
    require_status(resp, 200)
    content_type = (resp.header("content-type") or "").lower()
    require(content_type.startswith("text/html"), f"console content-type {content_type!r} is not text/html")
    for marker in CONSOLE_MARKERS:
        require(marker.encode("utf-8") in resp.body, f"console HTML missing {marker!r}")


def validate_prometheus(resp: HttpResponse) -> None:
    require_status(resp, 200)
    content_type = (resp.header("content-type") or "").lower()
    require("text/plain" in content_type, f"metrics content-type {content_type!r} is not text/plain")
    try:
        text = resp.body.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CheckFailure(f"metrics body is not UTF-8: {exc}")
    require(text.endswith("\n"), "metrics body does not end with a newline")
    help_names: Set[str] = set()
    type_names: Set[str] = set()
    sample_names: Set[str] = set()
    for line in text.splitlines():
        if not line:
            continue
        if line.startswith(HASH):
            rest = line[len(HASH) :].strip()
            parts = rest.split(" ", 2)
            require(
                len(parts) >= 2 and parts[0] in ("HELP", "TYPE"),
                f"invalid Prometheus directive line {line!r}",
            )
            require(METRIC_NAME_RE.match(parts[1]) is not None, f"invalid metric name in {line!r}")
            if parts[0] == "HELP":
                require(len(parts) == 3 and parts[2] != "", f"malformed HELP line {line!r}")
                help_names.add(parts[1])
            else:
                require(
                    len(parts) == 3 and parts[2] in ("counter", "gauge", "histogram", "summary"),
                    f"malformed TYPE line {line!r}",
                )
                type_names.add(parts[1])
        else:
            require(METRIC_SAMPLE_RE.match(line) is not None, f"invalid metric sample line {line!r}")
            sample_names.add(line.split(" ", 1)[0])
    require(
        help_names == type_names == sample_names,
        f"Prometheus HELP/TYPE/sample metric sets differ: {len(help_names)}/{len(type_names)}/{len(sample_names)}",
    )
    for metric in REQUIRED_METRICS:
        require(metric in sample_names, f"missing required Prometheus metric {metric}")


def make_status_validator(
    allowed,
    forbidden: Sequence[bytes] = (),
) -> Callable[[HttpResponse], None]:
    def validate(resp: HttpResponse) -> None:
        require_status(resp, allowed)
        for token in forbidden:
            require(token not in resp.body, f"response leaked forbidden bytes {token!r}: {preview(resp.body)}")

    return validate


def validate_oversize_full(resp: HttpResponse) -> None:
    require(
        resp.status in (400, 413, 431),
        f"oversized header status {resp.status!r} was not rejected (error={resp.error!r}, body={preview(resp.body)})",
    )


def make_path_validator(path: str) -> Callable[[HttpResponse], None]:
    if path == "/health":
        return validate_health
    if path == "/metrics":
        return validate_prometheus
    if path == "/api/v1/topics":
        return validate_topics_list
    return validate_console


@dataclass
class FuzzCase:
    name: str
    category: str
    run: Callable[[], None]


def make_raw_runner(
    target: RawTarget,
    payload: bytes,
    validator: Callable[[HttpResponse], None],
    fragment: bool = False,
    delay: float = 0.0,
    read_timeout: Optional[float] = None,
) -> Callable[[], None]:
    def run() -> None:
        resp = target.send(payload, fragment=fragment, delay=delay, read_timeout=read_timeout)
        validator(resp)

    return run


def make_head_runner(
    target: RawTarget,
    path: str,
    content_type_part: str,
    expected_status: int = 200,
) -> Callable[[], None]:
    def run() -> None:
        get_resp = fetch_get(target, path)
        require_status(get_resp, expected_status)
        get_length = len(get_resp.body)
        head_resp = target.send(build_request("HEAD", path, host=target.host_header))
        require_status(head_resp, expected_status)
        require(head_resp.body == b"", f"HEAD returned {len(head_resp.body)} body bytes")
        length_text = head_resp.header("content-length")
        require(
            length_text is not None and length_text.isdigit(),
            f"missing or invalid Content-Length {length_text!r}",
        )
        require(
            int(length_text) == get_length,
            f"HEAD Content-Length {length_text} != GET body length {get_length}",
        )
        if expected_status == 200:
            content_type = (head_resp.header("content-type") or "").lower()
            require(
                content_type_part in content_type,
                f"HEAD content-type {content_type!r} missing {content_type_part!r}",
            )

    return run


class CleanupTracker:
    def __init__(self) -> None:
        self.topics: Set[str] = set()
        self.subjects: Set[str] = set()

    def add_topic(self, name: str) -> None:
        self.topics.add(name)

    def discard_topic(self, name: str) -> None:
        self.topics.discard(name)

    def add_subject(self, name: str) -> None:
        self.subjects.add(name)

    def discard_subject(self, name: str) -> None:
        self.subjects.discard(name)

    def cleanup(self, target: RawTarget) -> List[str]:
        failures: List[str] = []
        for name in sorted(self.topics):
            encoded = quote(name, safe="")
            resp = target.send(build_request("DELETE", f"/api/v1/topics/{encoded}", host=target.host_header))
            if resp.status in (200, 404):
                self.topics.discard(name)
            else:
                failures.append(f"topic {name!r}: status {resp.status} body={preview(resp.body)}")
        for name in sorted(self.subjects):
            encoded = quote(name, safe="")
            resp = target.send(
                build_request("DELETE", f"/subjects/{encoded}?permanent=true", host=target.host_header)
            )
            if resp.status in (200, 404):
                self.subjects.discard(name)
            else:
                failures.append(f"subject {name!r}: status {resp.status} body={preview(resp.body)}")
        return failures


def cleanup_topic_name(target: RawTarget, name: str) -> Optional[str]:
    try:
        resp = target.send(
            build_request("DELETE", f"/api/v1/topics/{quote(name, safe='')}", host=target.host_header)
        )
    except Exception as exc:
        return f"topic cleanup exception: {exc}"
    if resp.status in (200, 404):
        return None
    return f"topic cleanup status {resp.status} body={preview(resp.body)}"


def cleanup_subject_name(target: RawTarget, name: str) -> Optional[str]:
    try:
        resp = target.send(
            build_request(
                "DELETE",
                f"/subjects/{quote(name, safe='')}?permanent=true",
                host=target.host_header,
            )
        )
    except Exception as exc:
        return f"subject cleanup exception: {exc}"
    if resp.status in (200, 404):
        return None
    return f"subject cleanup status {resp.status} body={preview(resp.body)}"


def run_xss_topic_creation(target: RawTarget, tracker: CleanupTracker, topic_name: str) -> None:
    error: Optional[BaseException] = None
    tracker.add_topic(topic_name)
    try:
        body = json.dumps({"name": topic_name, "partitions": 1}).encode("utf-8")
        resp = target.send(build_request("POST", "/api/v1/topics", body, host=target.host_header))
        require_status(resp, 201)
        content_type = (resp.header("content-type") or "").lower()
        require(content_type.startswith("application/json"), f"topic create content-type {content_type!r}")
        require(b"<html" not in resp.body.lower(), f"HTML markup in JSON response: {preview(resp.body)}")
        data = require_json(resp)
        require(
            isinstance(data, dict) and data.get("name") == topic_name,
            f"unexpected topic create payload {data!r}",
        )
        encoded = quote(topic_name, safe="")
        list_resp = fetch_get(target, "/api/v1/topics")
        require_status(list_resp, 200)
        items = require_json(list_resp)
        require(isinstance(items, list), "topics list is not a JSON array")
        get_resp = fetch_get(target, f"/api/v1/topics/{encoded}")
        require(get_resp.status in (200, 404), f"unexpected topic lookup status {get_resp.status}")
        if get_resp.status == 200:
            item = require_json(get_resp)
            require(
                isinstance(item, dict) and item.get("name") == topic_name,
                f"unexpected topic lookup payload {item!r}",
            )
        delete_resp = target.send(
            build_request("DELETE", f"/api/v1/topics/{encoded}", host=target.host_header)
        )
        require(delete_resp.status in (200, 404), f"unexpected topic delete status {delete_resp.status}")
        if delete_resp.status == 200:
            deleted = require_json(delete_resp)
            require(
                isinstance(deleted, dict) and deleted.get("deleted") == topic_name,
                f"unexpected topic delete payload {deleted!r}",
            )
    except BaseException as exc:
        error = exc
    cleanup_error = cleanup_topic_name(target, topic_name)
    if cleanup_error is None:
        tracker.discard_topic(topic_name)
    elif error is None:
        error = CheckFailure(cleanup_error)
    if error is not None:
        raise error


def run_xss_subject_creation(target: RawTarget, tracker: CleanupTracker, subject: str) -> None:
    encoded = quote(subject, safe="")
    error: Optional[BaseException] = None
    tracker.add_subject(subject)
    try:
        pre_resp = target.send(
            build_request("DELETE", f"/subjects/{encoded}?permanent=true", host=target.host_header)
        )
        require(pre_resp.status in (200, 404), f"unexpected pre-clean status {pre_resp.status}")
        body = json.dumps({"schema": AVRO_SCHEMA}).encode("utf-8")
        resp = target.send(
            build_request("POST", f"/subjects/{encoded}/versions", body, host=target.host_header)
        )
        require_status(resp, 200)
        data = require_json(resp)
        require(
            isinstance(data, dict) and isinstance(data.get("id"), int) and data["id"] >= 1,
            f"unexpected schema id payload {data!r}",
        )
        list_resp = fetch_get(target, "/subjects")
        require_status(list_resp, 200)
        subjects = require_json(list_resp)
        require(
            isinstance(subjects, list) and subject in subjects,
            f"XSS subject missing from subject list: {subjects!r}",
        )
        console_resp = fetch_get(target, "/")
        require_status(console_resp, 200)
        require(subject.encode("utf-8") not in console_resp.body, "subject name embedded in console HTML")
        versions_resp = fetch_get(target, f"/subjects/{encoded}/versions")
        require_status(versions_resp, 200)
        versions = require_json(versions_resp)
        require(
            isinstance(versions, list) and len(versions) >= 1 and all(isinstance(v, int) for v in versions),
            f"unexpected versions payload {versions!r}",
        )
        latest_resp = fetch_get(target, f"/subjects/{encoded}/versions/latest")
        require_status(latest_resp, 200)
        latest = require_json(latest_resp)
        require(
            isinstance(latest, dict)
            and latest.get("subject") == subject
            and latest.get("schema") == AVRO_SCHEMA,
            f"unexpected latest schema payload {latest!r}",
        )
        delete_resp = target.send(
            build_request(
                "DELETE",
                f"/subjects/{encoded}?permanent=true",
                host=target.host_header,
            )
        )
        require_status(delete_resp, 200)
        deleted_versions = require_json(delete_resp)
        require(
            isinstance(deleted_versions, list) and len(deleted_versions) >= 1,
            f"unexpected subject delete payload {deleted_versions!r}",
        )
        after_resp = fetch_get(target, "/subjects")
        require_status(after_resp, 200)
        after = require_json(after_resp)
        require(isinstance(after, list) and subject not in after, "subject still listed after permanent delete")
    except BaseException as exc:
        error = exc
    cleanup_error = cleanup_subject_name(target, subject)
    if cleanup_error is None:
        tracker.discard_subject(subject)
    elif error is None:
        error = CheckFailure(cleanup_error)
    if error is not None:
        raise error


def build_core_cases(target: RawTarget, tracker: CleanupTracker, seed: int) -> List[FuzzCase]:
    cases: List[FuzzCase] = []

    def add_http(
        name: str,
        category: str,
        method: str,
        path: str,
        validator: Callable[[HttpResponse], None],
        body: bytes = b"",
        headers: Optional[Sequence[Tuple[str, str]]] = None,
    ) -> None:
        payload = build_request(method, path, body, headers=headers, host=target.host_header)
        cases.append(FuzzCase(name, category, make_raw_runner(target, payload, validator)))

    def add_raw(
        name: str,
        category: str,
        payload: bytes,
        validator: Callable[[HttpResponse], None],
        fragment: bool = False,
        delay: float = 0.0,
    ) -> None:
        cases.append(
            FuzzCase(name, category, make_raw_runner(target, payload, validator, fragment=fragment, delay=delay))
        )

    add_http("get-health", "functional", "GET", "/health", validate_health)
    add_http("get-ready", "functional", "GET", "/ready", validate_ready)
    add_http("get-metrics-prometheus", "metrics", "GET", "/metrics", validate_prometheus)
    add_http("get-console-html", "console", "GET", "/", validate_console)
    add_http("get-topics-list", "functional", "GET", "/api/v1/topics", validate_topics_list)
    add_http("get-cluster", "functional", "GET", "/api/v1/cluster", validate_cluster)
    add_http("get-unknown-route", "functional", "GET", "/does-not-exist-fuzz", make_status_validator(404))
    add_http(
        "get-missing-topic",
        "functional",
        "GET",
        "/api/v1/topics/missing-fuzz-topic",
        make_status_validator(404),
    )
    add_http("get-topics-with-query", "functional", "GET", "/api/v1/topics?pretty=1", validate_topics_list)
    add_http("get-health-with-query", "functional", "GET", "/health?probe=1", validate_health)

    for name, path, content_type, expected in [
        ("head-health", "/health", "application/json", 200),
        ("head-metrics", "/metrics", "text/plain", 200),
        ("head-topics", "/api/v1/topics", "application/json", 200),
        ("head-console", "/", "text/html", 200),
        ("head-missing-route", "/missing-head-fuzz", "application/json", 404),
        ("head-health-with-query", "/health?probe=1", "application/json", 200),
    ]:
        cases.append(
            FuzzCase(
                name,
                "head",
                make_head_runner(target, path, content_type, expected_status=expected),
            )
        )

    post_line = b"POST /api/v1/topics HTTP/1.1"
    host_line = b"Host: x"

    add_raw(
        "duplicate-content-length-zero",
        "content-length",
        raw_with_headers(post_line, [host_line, b"Content-Length: 0", b"Content-Length: 0"]),
        make_status_validator(400),
    )
    add_raw(
        "duplicate-content-length-identical",
        "content-length",
        raw_with_headers(post_line, [host_line, b"Content-Length: 2", b"Content-Length: 2"], b"{}"),
        make_status_validator(400),
    )
    add_raw(
        "duplicate-content-length-differing",
        "content-length",
        raw_with_headers(post_line, [host_line, b"Content-Length: 0", b"Content-Length: 5"], b"{}"),
        make_status_validator(400),
    )
    add_raw(
        "duplicate-content-length-case-variant",
        "content-length",
        raw_with_headers(post_line, [host_line, b"content-length: 2", b"Content-Length: 2"], b"{}"),
        make_status_validator(400),
    )
    add_raw(
        "duplicate-content-length-three",
        "content-length",
        raw_with_headers(
            post_line,
            [host_line, b"Content-Length: 0", b"Content-Length: 0", b"Content-Length: 0"],
        ),
        make_status_validator(400),
    )
    for name, value in [
        ("negative-content-length-one", b"-1"),
        ("negative-content-length-large", b"-999999"),
        ("non-numeric-content-length", b"abc"),
        ("float-content-length", b"1.5"),
        ("plus-content-length", b"+5"),
        ("hex-content-length", b"0x10"),
        ("blank-content-length", b"   "),
        ("overflow-content-length", b"18446744073709551616"),
    ]:
        add_raw(
            name,
            "content-length",
            raw_with_headers(post_line, [host_line, b"Content-Length: " + value]),
            make_status_validator(400),
        )
    for name, value in [
        ("huge-content-length-plus-one", b"16777217"),
        ("huge-content-length-32mb", b"33554432"),
        ("huge-content-length-999gb", b"999999999999"),
    ]:
        add_raw(
            name,
            "content-length",
            raw_with_headers(post_line, [host_line, b"Content-Length: " + value]),
            make_status_validator(413),
        )
    add_raw(
        "truncated-body",
        "content-length",
        raw_with_headers(post_line, [host_line, b"Content-Length: 5"], b"{}"),
        make_status_validator(400),
    )
    add_raw(
        "invalid-utf8-body",
        "content-length",
        raw_with_headers(post_line, [host_line, b"Content-Length: 2"], b"\xff\xfe"),
        make_status_validator(400),
    )

    for name, header_lines, body in [
        ("transfer-encoding-chunked", [b"Transfer-Encoding: chunked"], b""),
        ("transfer-encoding-chunked-case", [b"Transfer-Encoding: Chunked"], b""),
        ("transfer-encoding-gzip", [b"Transfer-Encoding: gzip"], b""),
        ("transfer-encoding-identity", [b"Transfer-Encoding: identity"], b""),
        ("transfer-encoding-empty", [b"Transfer-Encoding:"], b""),
        ("transfer-encoding-chunked-body", [b"Transfer-Encoding: chunked"], b"0\r\n\r\n"),
        (
            "transfer-encoding-with-content-length",
            [b"Transfer-Encoding: chunked", b"Content-Length: 0"],
            b"",
        ),
        (
            "content-length-before-transfer-encoding",
            [b"Content-Length: 0", b"Transfer-Encoding: chunked"],
            b"",
        ),
    ]:
        add_raw(
            name,
            "transfer-encoding",
            raw_with_headers(post_line, [host_line] + header_lines, body),
            make_status_validator(501),
        )

    add_raw(
        "oversized-header-streamed-70kb",
        "oversized-headers",
        b"GET /health HTTP/1.1\r\nHost: x\r\nX-Oversize: " + b"A" * 70000,
        make_status_validator(400),
    )
    many_headers = b"".join(b"X-Fill-%03d: " % i + b"B" * 1000 + b"\r\n" for i in range(70))
    add_raw(
        "oversized-headers-many-70kb",
        "oversized-headers",
        b"GET /health HTTP/1.1\r\nHost: x\r\n" + many_headers,
        make_status_validator(400),
    )
    add_raw(
        "oversized-header-complete-100kb",
        "oversized-headers",
        b"GET /health HTTP/1.1\r\nHost: x\r\nX-Oversize: " + b"C" * 100000 + b"\r\n\r\n",
        validate_oversize_full,
    )

    for name, path, validator, delay in [
        ("fragmented-health-byte-by-byte", "/health", validate_health, 0.001),
        ("fragmented-metrics-byte-by-byte", "/metrics", validate_prometheus, 0.0005),
        ("fragmented-topics-byte-by-byte", "/api/v1/topics", validate_topics_list, 0.0005),
        ("fragmented-console-byte-by-byte", "/", validate_console, 0.0003),
    ]:
        payload = build_request("GET", path, host=target.host_header)
        add_raw(name, "fragmentation", payload, validator, fragment=True, delay=delay)

    def path_bytes(raw_path: bytes) -> bytes:
        return b"GET " + raw_path + b" HTTP/1.1\r\nHost: x\r\n\r\n"

    add_raw("null-byte-in-health-path", "invalid-bytes", path_bytes(b"/health\x00"), make_status_validator(400))
    add_raw("null-byte-in-api-path", "invalid-bytes", path_bytes(b"/api/v1/topics\x00x"), make_status_validator(400))
    add_raw("null-byte-in-query", "invalid-bytes", path_bytes(b"/health?probe=\x00"), make_status_validator(400))
    add_raw("del-byte-in-path", "invalid-bytes", path_bytes(b"/health\x7f"), make_status_validator(400))
    add_raw("invalid-utf8-ff-in-path", "invalid-bytes", path_bytes(b"/\xff\xfe"), make_status_validator(400))
    add_raw(
        "invalid-utf8-sequence-in-path",
        "invalid-bytes",
        path_bytes(b"/health\xc3\x28"),
        make_status_validator(400),
    )
    add_raw("truncated-utf8-in-path", "invalid-bytes", path_bytes(b"/\xe2\x82"), make_status_validator(400))
    add_raw(
        "null-byte-in-header-value",
        "invalid-bytes",
        b"GET /health HTTP/1.1\r\nHost: x\r\nX-Fuzz: a\x00b\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "invalid-utf8-in-header-value",
        "invalid-bytes",
        b"GET /health HTTP/1.1\r\nHost: x\r\nX-Fuzz: \xff\xfe\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "control-char-in-header-value",
        "invalid-bytes",
        b"GET /health HTTP/1.1\r\nHost: x\r\nX-Fuzz: a\x01b\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "del-byte-in-header-value",
        "invalid-bytes",
        b"GET /health HTTP/1.1\r\nHost: x\r\nX-Fuzz: a\x7fb\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "null-byte-in-header-name",
        "invalid-bytes",
        b"GET /health HTTP/1.1\r\nHost: x\r\nX\x00Y: v\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "invalid-utf8-in-header-name",
        "invalid-bytes",
        b"GET /health HTTP/1.1\r\nHost: x\r\nX-\xff: v\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "space-in-header-name",
        "invalid-bytes",
        b"GET /health HTTP/1.1\r\nHost: x\r\nBad Header: v\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "empty-header-name",
        "invalid-bytes",
        b"GET /health HTTP/1.1\r\nHost: x\r\n: v\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "header-line-without-colon",
        "invalid-bytes",
        b"GET /health HTTP/1.1\r\nHost: x\r\nBadHeaderLine\r\n\r\n",
        make_status_validator(400),
    )
    add_raw("bare-lf-request", "invalid-bytes", b"GET /health HTTP/1.1\nHost: x\n\n", make_status_validator(400))

    no_leak = (b"root:", b"/bin/sh", b"/bin/bash")
    for name, path in [
        ("traversal-root-dotdot", "/../../etc/passwd"),
        ("traversal-root-long", "/../../../../../../etc/passwd"),
        ("traversal-root-encoded-slash", "/..%2f..%2fetc%2fpasswd"),
        ("traversal-root-encoded-dot", "/%2e%2e/%2e%2e/etc/passwd"),
        ("traversal-api-topics-dotdot", "/api/v1/topics/..%2f.."),
        ("traversal-api-topics-passwd", "/api/v1/topics/..%2f..%2f..%2fetc%2fpasswd"),
        ("traversal-api-topics-encoded-dot", "/api/v1/topics/%2e%2e%2f%2e%2e%2fetc%2fpasswd"),
        ("traversal-api-topics-double-dot-slash", "/api/v1/topics/....//....//etc/passwd"),
        ("traversal-api-topics-backslash", "/api/v1/topics/..%5c..%5cetc%5cpasswd"),
        ("traversal-subjects-versions", "/subjects/..%2f..%2fetc%2fpasswd/versions"),
        ("traversal-subjects-root", "/subjects/..%2f..%2fetc%2fpasswd"),
        ("traversal-schemas-id", "/schemas/ids/..%2f..%2fetc%2fpasswd"),
    ]:
        add_http(name, "path-traversal", "GET", path, make_status_validator(404, no_leak))

    for name, method, path in [
        ("trace-health", "TRACE", "/health"),
        ("patch-health", "PATCH", "/health"),
        ("brew-health", "BREW", "/health"),
        ("trace-metrics", "TRACE", "/metrics"),
        ("brew-topics", "BREW", "/api/v1/topics"),
        ("patch-topics", "PATCH", "/api/v1/topics"),
        ("put-health", "PUT", "/health"),
        ("delete-health", "DELETE", "/health"),
        ("options-health", "OPTIONS", "/health"),
        ("post-health", "POST", "/health"),
        ("propfind-console", "PROPFIND", "/"),
        ("mkcol-topics", "MKCOL", "/api/v1/topics"),
        ("connect-health", "CONNECT", "/health"),
    ]:
        add_http(name, "methods", method, path, make_status_validator(405))
    add_raw(
        "invalid-method-token",
        "methods",
        b"GE(T /health HTTP/1.1\r\nHost: x\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "null-byte-in-method",
        "methods",
        b"GET\x00 /health HTTP/1.1\r\nHost: x\r\n\r\n",
        make_status_validator(400),
    )

    add_raw("http-version-2", "request-line", b"GET /health HTTP/2.0\r\nHost: x\r\n\r\n", make_status_validator(400))
    add_raw(
        "missing-http-version",
        "request-line",
        b"GET /health\r\nHost: x\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "extra-request-line-token",
        "request-line",
        b"GET /health HTTP/1.1 extra\r\nHost: x\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "double-space-request-line",
        "request-line",
        b"GET  /health HTTP/1.1\r\nHost: x\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "leading-space-request-line",
        "request-line",
        b" GET /health HTTP/1.1\r\nHost: x\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "absolute-uri-target",
        "request-line",
        b"GET http://127.0.0.1/health HTTP/1.1\r\nHost: x\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "relative-target",
        "request-line",
        b"GET health HTTP/1.1\r\nHost: x\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "tab-separated-request-line",
        "request-line",
        b"GET\t/health\tHTTP/1.1\r\nHost: x\r\n\r\n",
        make_status_validator(400),
    )
    add_raw(
        "http-1-0-supported",
        "request-line",
        b"GET /health HTTP/1.0\r\nHost: x\r\n\r\n",
        validate_health,
    )

    for payload_name, topic_name in [
        ("script-tag", f"<script>alert(1)</script>-fuzz-{seed}"),
        ("img-onerror", f"<img src=x onerror=alert(1)>-fuzz-{seed}"),
        ("svg-onload", f"\"><svg/onload=alert(1)>-fuzz-{seed}"),
    ]:
        cases.append(
            FuzzCase(
                f"xss-topic-{payload_name}",
                "xss",
                lambda topic_name=topic_name: run_xss_topic_creation(target, tracker, topic_name),
            )
        )
    for payload_name, subject in [
        ("img-onerror", f"<img src=x onerror=alert(1)>-value-{seed}"),
        ("script-slash", f"<script>alert(1)</script>-value-{seed}"),
    ]:
        cases.append(
            FuzzCase(
                f"xss-subject-{payload_name}",
                "xss",
                lambda subject=subject: run_xss_subject_creation(target, tracker, subject),
            )
        )
    add_http(
        "xss-query-ignored",
        "xss",
        "GET",
        "/api/v1/topics?pretty=%3Cscript%3Ealert%281%29%3C%2Fscript%3E",
        validate_topics_list,
    )

    malformed_subjects = [
        ("truncated-after-colon", b'{"schema":'),
        ("empty-schema", b'{"schema":""}'),
        ("numeric-schema", b'{"schema":123}'),
        ("truncated-trailing-comma", b'{"schema":"x",'),
        ("plain-non-json", b"not-json"),
        ("single-open-brace", b"{"),
        ("empty-array", b"[]"),
        ("empty-body", b""),
        ("json-null", b"null"),
        ("unknown-schema-type", b'{"schema":"x","schemaType":"THRIFT"}'),
        ("numeric-schema-type", b'{"schema":"x","schemaType":123}'),
        ("null-schema-type", b'{"schema":"x","schemaType":null}'),
        ("missing-schema-field", b'{"schemaType":"AVRO"}'),
        ("invalid-avro-json", b'{"schema":"not-json"}'),
        ("avro-missing-fields", b'{"schema":"{\\"type\\":\\"record\\",\\"name\\":\\"R\\"}"}'),
        ("empty-avro-object", b'{"schema":"{}"}'),
        ("empty-avro-union", b'{"schema":"[]"}'),
    ]
    for name, body in malformed_subjects:
        add_http(
            f"malformed-subject-{name}",
            "malformed-json",
            "POST",
            "/subjects/fuzz-value/versions",
            validate_schema_error,
            body=body,
        )
    add_http(
        "subject-not-registered-after-malformed",
        "malformed-json",
        "GET",
        "/subjects/fuzz-value/versions",
        make_status_validator(404),
    )

    malformed_topics = [
        ("truncated-after-colon", b'{"name":'),
        ("truncated-string", b'{"name":"truncated'),
        ("trailing-comma", b'{"name":"bad",}'),
        ("numeric-name", b'{"name":123}'),
        ("empty-name", b'{"name":""}'),
        ("missing-name", b'{"partitions":1}'),
        ("zero-partitions", b'{"name":"x","partitions":0}'),
        ("negative-partitions", b'{"name":"x","partitions":-1}'),
        ("string-partitions", b'{"name":"x","partitions":"2"}'),
        ("float-partitions", b'{"name":"x","partitions":1.5}'),
        ("zero-replication", b'{"name":"x","replication_factor":0}'),
        ("numeric-cleanup-policy", b'{"name":"x","cleanup_policy":1}'),
        ("null-kind", b'{"name":"x","kind":null}'),
        ("empty-array", b"[]"),
        ("single-open-brace", b"{"),
        ("numeric-array", b"[1,2,3]"),
        ("empty-body", b""),
    ]
    for name, body in malformed_topics:
        add_http(
            f"malformed-topic-{name}",
            "malformed-json",
            "POST",
            "/api/v1/topics",
            validate_topic_bad_request,
            body=body,
        )

    return cases


def gen_bad_content_length(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    mode = rng.choice(("negative", "nonnumeric", "overflow", "float", "plus"))
    if mode == "negative":
        value = f"-{rng.randint(1, 10**9)}".encode()
    elif mode == "overflow":
        value = str(rng.randint(2**64, 2**80)).encode()
    elif mode == "float":
        value = f"{rng.randint(0, 9)}.{rng.randint(1, 999)}".encode()
    elif mode == "plus":
        value = f"+{rng.randint(1, 1000)}".encode()
    else:
        alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ._-"
        value = "".join(rng.choice(alphabet) for _ in range(rng.randint(1, 10))).encode()
    payload = raw_with_headers(
        b"POST /api/v1/topics HTTP/1.1",
        [b"Host: x", b"Content-Length: " + value],
    )
    return FuzzCase(
        f"gen-{index:03d}-bad-content-length-{mode}",
        "content-length",
        make_raw_runner(target, payload, make_status_validator(400)),
    )


def gen_duplicate_content_length(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    first = rng.randint(0, 64)
    second = first if rng.random() < 0.4 else rng.randint(0, 64)
    names = [b"Content-Length", b"content-length", b"CONTENT-LENGTH"]
    first_name = rng.choice(names)
    second_name = rng.choice(names)
    body = b"Z" * min(first, 8)
    payload = raw_with_headers(
        b"POST /api/v1/topics HTTP/1.1",
        [
            b"Host: x",
            first_name + b": " + str(first).encode(),
            second_name + b": " + str(second).encode(),
        ],
        body,
    )
    return FuzzCase(
        f"gen-{index:03d}-duplicate-content-length",
        "content-length",
        make_raw_runner(target, payload, make_status_validator(400)),
    )


def gen_transfer_encoding(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    value = rng.choice(["chunked", "Chunked", "gzip", "deflate", "br", "identity", "compress", "x-chunked"])
    body = rng.choice([b"", b"0\r\n\r\n", b"4\r\ntest\r\n0\r\n\r\n"])
    headers = [b"Host: x", b"Transfer-Encoding: " + value.encode()]
    if rng.random() < 0.3:
        headers.append(b"Content-Length: 0")
    payload = raw_with_headers(b"POST /api/v1/topics HTTP/1.1", headers, body)
    return FuzzCase(
        f"gen-{index:03d}-transfer-encoding-{value.lower()}",
        "transfer-encoding",
        make_raw_runner(target, payload, make_status_validator(501)),
    )


def gen_bad_json_topic(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    valid_texts = [
        json.dumps({"name": "fuzz-gen", "partitions": 1}),
        json.dumps({"name": "fuzz-gen", "partitions": 2, "cleanup_policy": "Delete"}),
        json.dumps(["x", "y"]),
    ]
    mode = rng.choice(("truncate", "unclosed-string", "bad-value", "bad-key"))
    if mode == "truncate":
        text = rng.choice(valid_texts)
        cut = rng.randint(0, len(text) - 1)
        body = text[:cut].encode()
    elif mode == "unclosed-string":
        token = "".join(rng.choice("abcxyz0123_- ") for _ in range(rng.randint(1, 12)))
        body = ('{"name":"' + token).encode()
    elif mode == "bad-value":
        token = rng.choice(["tru", "nul", "12x", "-", "[1,", '{"name":'])
        body = ('{"name":' + token).encode()
    else:
        token = "".join(rng.choice("abcxyz0123_-") for _ in range(rng.randint(1, 8)))
        body = ('{"' + token + '":').encode()
    payload = build_request("POST", "/api/v1/topics", body, host=target.host_header)
    return FuzzCase(
        f"gen-{index:03d}-malformed-topic-json-{mode}",
        "malformed-json",
        make_raw_runner(target, payload, validate_topic_bad_request),
    )


def gen_bad_json_subject(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    wrappers = [
        json.dumps({"schema": AVRO_SCHEMA}),
        json.dumps({"schema": '"string"'}),
        json.dumps({"schema": '{"type":"enum","name":"E","symbols":["A"]}'}),
        json.dumps({"schema": "message M { string a = 1; }", "schemaType": "PROTOBUF"}),
        json.dumps({"schema": AVRO_SCHEMA, "schemaType": "THRIFT"}),
    ]
    mode = rng.choice(("truncate", "unclosed-string", "bad-value", "bad-key", "invalid-schema-type"))
    if mode == "truncate":
        text = rng.choice(wrappers)
        cut = rng.randint(0, len(text) - 1)
        body = text[:cut].encode()
    elif mode == "unclosed-string":
        token = "".join(rng.choice("abcxyz0123_- ") for _ in range(rng.randint(1, 12)))
        body = ('{"schema":"' + token).encode()
    elif mode == "bad-value":
        token = rng.choice(["tru", "nul", "12x", "-", "[1,", '{"type":'])
        body = ('{"schema":' + token).encode()
    elif mode == "bad-key":
        token = "".join(rng.choice("abcxyz0123_-") for _ in range(rng.randint(1, 8)))
        body = ('{"' + token + '":').encode()
    else:
        body = json.dumps({"schema": "not-json", "schemaType": rng.choice(["THRIFT", "XML", "RANDOM"])}).encode()
    payload = build_request("POST", "/subjects/fuzz-value/versions", body, host=target.host_header)
    return FuzzCase(
        f"gen-{index:03d}-malformed-subject-json-{mode}",
        "malformed-json",
        make_raw_runner(target, payload, validate_schema_error),
    )


def gen_bad_method(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    methods = [
        "TRACE",
        "PATCH",
        "BREW",
        "OPTIONS",
        "PROPFIND",
        "MKCOL",
        "COPY",
        "MOVE",
        "LOCK",
        "UNLOCK",
        "CONNECT",
        "SEARCH",
        "REPORT",
        "FOO",
        "BAR",
        "QUERY",
    ]
    paths = [
        "/health",
        "/metrics",
        "/",
        "/api/v1/topics",
        "/api/v1/groups",
        "/api/v1/cluster",
        "/api/v1/transforms",
        "/api/v1/tables",
        "/api/v1/links",
    ]
    method = rng.choice(methods)
    path = rng.choice(paths)
    payload = build_request(method, path, host=target.host_header)
    return FuzzCase(
        f"gen-{index:03d}-unknown-method-{method}",
        "methods",
        make_raw_runner(target, payload, make_status_validator(405)),
    )


def gen_traversal(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    depth = rng.randint(1, 8)
    raw_traversal = "../" * depth
    encoded = rng.choice(
        [
            "..%2f" * depth,
            "%2e%2e%2f" * depth,
            "..%5c" * depth,
            "....//" * depth,
            "..%252f" * depth,
        ]
    )
    kind = rng.choice(("root-raw", "topics", "subjects", "schemas"))
    suffix = rng.choice(["etc/passwd", "etc/shadow", "proc/self/environ", "windows/win.ini"])
    if kind == "root-raw":
        path = "/" + raw_traversal + suffix
    elif kind == "topics":
        path = "/api/v1/topics/" + encoded + suffix
    elif kind == "subjects":
        path = "/subjects/" + encoded + suffix + "/versions"
    else:
        path = "/schemas/ids/" + encoded + suffix
    payload = build_request("GET", path, host=target.host_header)
    return FuzzCase(
        f"gen-{index:03d}-path-traversal-{kind}",
        "path-traversal",
        make_raw_runner(target, payload, make_status_validator(404, (b"root:", b"/bin/sh", b"/bin/bash"))),
    )


def gen_invalid_bytes(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    bad_sequences = [b"\x00", b"\x01", b"\x1f", b"\x7f", b"\x80", b"\xff", b"\xc3", b"\xc3\x28", b"\xe2\x82"]
    bad = rng.choice(bad_sequences)
    kind = rng.choice(("path", "header-value", "header-name", "body"))
    if kind == "path":
        base = rng.choice([b"/health", b"/api/v1/topics", b"/metrics"])
        payload = b"GET " + base + bad + b" HTTP/1.1\r\nHost: x\r\n\r\n"
    elif kind == "header-value":
        payload = b"GET /health HTTP/1.1\r\nHost: x\r\nX-Fuzz: a" + bad + b"b\r\n\r\n"
    elif kind == "header-name":
        payload = b"GET /health HTTP/1.1\r\nHost: x\r\nX" + bad + b"Y: v\r\n\r\n"
    else:
        bad = rng.choice([b"\x80", b"\xff", b"\xc3", b"\xc3\x28", b"\xe2\x82"])
        body = b'{"schema":"' + bad + b'"}' if rng.random() < 0.5 else bad + b"{}"
        payload = raw_with_headers(
            b"POST /subjects/fuzz-value/versions HTTP/1.1",
            [b"Host: x", b"Content-Length: " + str(len(body)).encode()],
            body,
        )
    return FuzzCase(
        f"gen-{index:03d}-invalid-bytes-{kind}",
        "invalid-bytes",
        make_raw_runner(target, payload, make_status_validator(400)),
    )


def gen_xss_read(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    payloads = [
        "<script>alert(1)</script>",
        "<img src=x onerror=alert(1)>",
        '"><svg onload=alert(1)>',
        "<iframe src=javascript:alert(1)>",
        "<body onload=alert(1)>",
        "javascript:alert(1)",
        "';alert(String.fromCharCode(88,83,83))//",
    ]
    payload_text = rng.choice(payloads) + f"-missing-{index}"
    encoded = quote(payload_text, safe="")
    if rng.random() < 0.5:
        path = "/api/v1/topics/" + encoded
    else:
        path = "/subjects/" + encoded + "/versions"
    payload = build_request("GET", path, host=target.host_header)
    return FuzzCase(
        f"gen-{index:03d}-xss-read",
        "xss",
        make_raw_runner(target, payload, validate_xss_read),
    )


def gen_head(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    path, content_type = rng.choice(
        [
            ("/health", "application/json"),
            ("/metrics", "text/plain"),
            ("/api/v1/topics", "application/json"),
            ("/", "text/html"),
        ]
    )
    label = path.strip("/") or "console"
    return FuzzCase(
        f"gen-{index:03d}-head-{label}",
        "head",
        make_head_runner(target, path, content_type),
    )


def gen_oversized_header(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    size = 66000 + rng.randint(0, 8000)
    name = f"X-Oversize-{index}".encode()
    payload = b"GET /health HTTP/1.1\r\nHost: x\r\n" + name + b": " + b"A" * size
    return FuzzCase(
        f"gen-{index:03d}-oversized-header",
        "oversized-headers",
        make_raw_runner(target, payload, make_status_validator(400)),
    )


def gen_fragmented(
    rng: random.Random, index: int, target: RawTarget, tracker: CleanupTracker, seed: int
) -> FuzzCase:
    path = rng.choice(["/health", "/metrics", "/api/v1/topics", "/"])
    delay = rng.choice([0.0, 0.0003, 0.0005])
    payload = build_request("GET", path, host=target.host_header)
    return FuzzCase(
        f"gen-{index:03d}-fragmented-{path.strip('/') or 'console'}",
        "fragmentation",
        make_raw_runner(target, payload, make_path_validator(path), fragment=True, delay=delay),
    )


Generator = Callable[[random.Random, int, RawTarget, CleanupTracker, int], FuzzCase]

GENERATORS: List[Generator] = [
    gen_bad_content_length,
    gen_duplicate_content_length,
    gen_transfer_encoding,
    gen_bad_json_topic,
    gen_bad_json_subject,
    gen_bad_method,
    gen_traversal,
    gen_invalid_bytes,
    gen_xss_read,
    gen_head,
    gen_oversized_header,
    gen_fragmented,
]


def run_fuzz(host: str, port: int, seed: int, fuzz_cases: int, timeout: float) -> int:
    target = RawTarget(host, port, timeout)
    tracker = CleanupTracker()
    print("=== HTTP Fuzz Suite ===", flush=True)
    print(f"Target: http://{host}:{port}  Seed: {seed}  Requested cases: {fuzz_cases}", flush=True)

    try:
        require_health(fetch_get(target, "/health"))
    except CheckFailure as exc:
        print(f"FUZZ SETUP FAILED: initial GET /health failed: {exc}", flush=True)
        return 1

    core_cases = build_core_cases(target, tracker, seed)
    cases: List[FuzzCase] = list(core_cases)
    rng = random.Random(seed)
    order = list(range(len(GENERATORS)))
    rng.shuffle(order)
    target_total = max(fuzz_cases, len(cases))
    generated_count = 0
    while len(cases) < target_total:
        generator = GENERATORS[order[generated_count % len(order)]]
        cases.append(generator(rng, len(core_cases) + generated_count, target, tracker, seed))
        generated_count += 1

    print(f"Generated {len(cases)} deterministic cases ({len(core_cases)} core, {generated_count} seeded)", flush=True)

    failures: List[Tuple[FuzzCase, str, float]] = []
    category_stats: Dict[str, List[int]] = {}
    start = time.perf_counter()
    for case in cases:
        case_start = time.perf_counter()
        error_text: Optional[str] = None
        try:
            case.run()
        except CheckFailure as exc:
            error_text = str(exc)
        except Exception as exc:
            error_text = f"{type(exc).__name__}: {exc}"
        elapsed_ms = (time.perf_counter() - case_start) * 1000.0
        stats = category_stats.setdefault(case.category, [0, 0, 0])
        stats[0] += 1
        if error_text is None:
            stats[1] += 1
        else:
            stats[2] += 1
            failures.append((case, error_text, elapsed_ms))
            print(f"FAIL [{case.category}] {case.name}: {error_text}", flush=True)
    total_elapsed = time.perf_counter() - start

    cleanup_failures = tracker.cleanup(target)
    for failure in cleanup_failures:
        print(f"CLEANUP FAIL: {failure}", flush=True)

    total_count = len(cases)
    passed_count = sum(stats[1] for stats in category_stats.values())
    failed_count = total_count - passed_count
    headers = ["CATEGORY", "CASES", "PASS", "FAIL"]
    rows: List[List[str]] = []
    for category in sorted(category_stats):
        cat_total, cat_passed, cat_failed = category_stats[category]
        rows.append([category, str(cat_total), str(cat_passed), str(cat_failed)])
    rows.append(["TOTAL", str(total_count), str(passed_count), str(failed_count)])
    widths = [max(len(headers[i]), *(len(row[i]) for row in rows)) for i in range(len(headers))]
    print()
    print("  ".join(headers[i].ljust(widths[i]) if i == 0 else headers[i].rjust(widths[i]) for i in range(len(headers))))
    print("  ".join("-" * widths[i] for i in range(len(headers))))
    for row in rows:
        print("  ".join(row[i].ljust(widths[i]) if i == 0 else row[i].rjust(widths[i]) for i in range(len(headers))))

    health_ok = False
    health_detail = ""
    try:
        health_resp = fetch_get(target, "/health")
        require_health(health_resp)
        health_ok = True
        health_detail = f"200 {health_resp.body.decode('utf-8', 'replace')}"
    except CheckFailure as exc:
        health_detail = str(exc)
    print(f"Post-fuzz health check: {'PASS' if health_ok else 'FAIL'} {health_detail}", flush=True)

    ok = not failures and not cleanup_failures and health_ok
    print(
        f"FUZZ RESULT: {'PASS' if ok else 'FAIL'} "
        f"({passed_count}/{total_count} cases passed, {len(failures)} failed, "
        f"{len(cleanup_failures)} cleanup failures, {total_elapsed:.2f}s)",
        flush=True,
    )
    return 0 if ok else 1


@dataclass
class BenchPhaseResult:
    phase: str
    workers: int
    requests: int
    failures: int
    seconds: float
    requests_per_sec: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    new_connections: int
    reuses: int


def percentile(values: Sequence[float], percent: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = math.ceil((percent / 100.0) * len(ordered))
    index = min(len(ordered) - 1, max(0, rank - 1))
    return ordered[index]


def response_wants_close(resp: HttpResponse) -> bool:
    connection = (resp.header("connection") or "").lower()
    if "close" in connection:
        return True
    if "keep-alive" in connection:
        return False
    return False


class KeepAliveClient:
    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.sock: Optional[socket.socket] = None
        self.new_connections = 0
        self.reuses = 0

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def _connect(self) -> None:
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        sock.settimeout(self.timeout)
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self.sock = sock
        self.new_connections += 1

    def request(self, method: str, path: str) -> HttpResponse:
        payload = (
            f"{method} {path} HTTP/1.1\r\n"
            f"Host: {self.host}:{self.port}\r\n"
            "Accept: */*\r\n"
            "Connection: keep-alive\r\n"
            "\r\n"
        ).encode("ascii")
        last_error: Optional[Exception] = None
        for _attempt in range(2):
            reused = self.sock is not None
            try:
                if self.sock is None:
                    self._connect()
                self.sock.sendall(payload)
                resp = recv_http_response(self.sock, is_head=False)
                if resp.status is None:
                    raise ConnectionError(resp.error or "connection closed before response")
                if reused:
                    self.reuses += 1
                if response_wants_close(resp):
                    self.close()
                return resp
            except (OSError, ConnectionError) as exc:
                last_error = exc
                self.close()
        raise ConnectionError(f"{method} {path} failed after reconnect: {last_error}")


def bench_body_ok(phase: str, body: bytes) -> bool:
    if phase == "GET /health":
        return body == HEALTH_BODY
    if phase == "GET /metrics":
        return body.startswith((HASH + " HELP ").encode("ascii")) and body.endswith(b"\n") and len(body) > 200
    if phase == "GET /api/v1/topics":
        try:
            data = json.loads(body.decode("utf-8"))
            return isinstance(data, list)
        except Exception:
            return False
    return False


def run_bench_phase(
    host: str,
    port: int,
    phase: str,
    path: str,
    total_requests: int,
    workers: int,
    timeout: float,
) -> Tuple[BenchPhaseResult, List[str]]:
    counts = [total_requests // workers + (1 if worker < total_requests % workers else 0) for worker in range(workers)]
    ready = threading.Barrier(workers + 1)
    start_gate = threading.Event()
    latencies: List[List[float]] = [[] for _ in range(workers)]
    stats: List[Dict[str, int]] = [{"new": 0, "reuses": 0} for _ in range(workers)]
    errors: List[str] = []
    failure_count = [0]
    lock = threading.Lock()

    def record_error(message: str) -> None:
        with lock:
            failure_count[0] += 1
            if len(errors) < 20:
                errors.append(message)

    def worker(worker_index: int) -> None:
        client = KeepAliveClient(host, port, timeout)
        local_latencies = latencies[worker_index]
        try:
            try:
                ready.wait()
            except threading.BrokenBarrierError:
                record_error(f"worker {worker_index}: barrier broken")
                return
            start_gate.wait()
            for _ in range(counts[worker_index]):
                request_start = time.perf_counter()
                try:
                    resp = client.request("GET", path)
                except Exception as exc:
                    record_error(f"worker {worker_index}: {type(exc).__name__}: {exc}")
                    continue
                elapsed_ms = (time.perf_counter() - request_start) * 1000.0
                local_latencies.append(elapsed_ms)
                if resp.status != 200:
                    record_error(f"worker {worker_index}: status {resp.status} body={preview(resp.body)}")
                elif not bench_body_ok(phase, resp.body):
                    record_error(f"worker {worker_index}: invalid body for {phase}: {preview(resp.body)}")
        except Exception as exc:
            record_error(f"worker {worker_index}: unexpected {type(exc).__name__}: {exc}")
        finally:
            stats[worker_index]["new"] = client.new_connections
            stats[worker_index]["reuses"] = client.reuses
            client.close()

    threads = [threading.Thread(target=worker, args=(index,), daemon=True) for index in range(workers)]
    for thread in threads:
        thread.start()
    ready.wait()
    start = time.perf_counter()
    start_gate.set()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - start
    all_latencies = [latency for local in latencies for latency in local]
    failures = failure_count[0]
    succeeded = max(0, total_requests - failures)
    safe_elapsed = elapsed if elapsed > 0 else 1e-9
    result = BenchPhaseResult(
        phase=phase,
        workers=workers,
        requests=total_requests,
        failures=failures,
        seconds=elapsed,
        requests_per_sec=succeeded / safe_elapsed,
        p50_ms=percentile(all_latencies, 50.0),
        p95_ms=percentile(all_latencies, 95.0),
        p99_ms=percentile(all_latencies, 99.0),
        new_connections=sum(item["new"] for item in stats),
        reuses=sum(item["reuses"] for item in stats),
    )
    return result, errors


def print_bench_table(results: Sequence[BenchPhaseResult]) -> None:
    headers = ["PHASE", "WORKERS", "REQS", "SEC", "REQ/s", "p50 ms", "p95 ms", "p99 ms"]
    rows: List[List[str]] = []
    for result in results:
        rows.append(
            [
                result.phase,
                str(result.workers),
                str(result.requests),
                f"{result.seconds:.3f}",
                f"{result.requests_per_sec:.1f}",
                f"{result.p50_ms:.3f}",
                f"{result.p95_ms:.3f}",
                f"{result.p99_ms:.3f}",
            ]
        )
    widths = [max(len(headers[column]), *(len(row[column]) for row in rows)) for column in range(len(headers))]
    border = "=" * (sum(widths) + 2 * (len(headers) - 1))
    print(border)
    print(
        "  ".join(
            headers[column].ljust(widths[column]) if column == 0 else headers[column].rjust(widths[column])
            for column in range(len(headers))
        )
    )
    print(border)
    for row in rows:
        print(
            "  ".join(
                row[column].ljust(widths[column]) if column == 0 else row[column].rjust(widths[column])
                for column in range(len(headers))
            )
        )
    print(border)


def run_bench(
    host: str,
    port: int,
    seed: int,
    bench_reqs: int,
    bench_workers: int,
    timeout: float,
) -> int:
    print("=== HTTP Benchmark ===", flush=True)
    print(
        f"Target: http://{host}:{port}  Requests per phase: {bench_reqs}  "
        f"Workers: {bench_workers}  Seed: {seed}",
        flush=True,
    )
    phases = [
        ("GET /health", "/health"),
        ("GET /metrics", "/metrics"),
        ("GET /api/v1/topics", "/api/v1/topics"),
    ]
    results: List[BenchPhaseResult] = []
    all_errors: List[str] = []
    for phase, path in phases:
        result, errors = run_bench_phase(host, port, phase, path, bench_reqs, bench_workers, timeout)
        results.append(result)
        all_errors.extend(errors)
    print()
    print_bench_table(results)
    total_new = sum(result.new_connections for result in results)
    total_reuses = sum(result.reuses for result in results)
    total_requests = sum(result.requests for result in results)
    total_failures = sum(result.failures for result in results)
    print(f"Connections: {total_new} opened, {total_reuses} keep-alive reuses")
    if all_errors:
        print("Benchmark errors:")
        for error in all_errors[:10]:
            print(f"  {error}")
    ok = total_failures == 0
    print(
        f"BENCH RESULT: {'PASS' if ok else 'FAIL'} "
        f"({len(results)} phases, {total_requests} requests, {total_failures} failures)",
        flush=True,
    )
    return 0 if ok else 1


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "HTTP/1.1 security and protocol fuzzer, functional verifier, and concurrent "
            "benchmark for the tailbird HTTP admin, metrics, console, and schema-registry server."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--host", default="127.0.0.1", help="HTTP server host name or IP address")
    parser.add_argument("--port", type=int, default=18080, help="HTTP server port")
    parser.add_argument("--mode", choices=("all", "fuzz", "bench"), default="all", help="Verification mode to run")
    parser.add_argument(
        "--fuzz-cases",
        type=int,
        default=200,
        help="Minimum total number of deterministic fuzz cases",
    )
    parser.add_argument("--bench-reqs", type=int, default=2000, help="Total requests per benchmark phase")
    parser.add_argument("--bench-workers", type=int, default=4, help="Concurrent workers per benchmark phase")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    parser.add_argument("--timeout", type=float, default=10.0, help="Socket timeout in seconds")
    args = parser.parse_args(argv)
    if not args.host:
        parser.error("--host must not be empty")
    if not 1 <= args.port <= 65535:
        parser.error(f"--port must be between 1 and 65535 (got {args.port})")
    if args.fuzz_cases < 1:
        parser.error(f"--fuzz-cases must be >= 1 (got {args.fuzz_cases})")
    if args.bench_reqs < 1:
        parser.error(f"--bench-reqs must be >= 1 (got {args.bench_reqs})")
    if args.bench_workers < 1:
        parser.error(f"--bench-workers must be >= 1 (got {args.bench_workers})")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error(f"--timeout must be a positive finite number (got {args.timeout})")
    return args


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    status = 0
    ran_section = False
    if args.mode in ("all", "fuzz"):
        status |= run_fuzz(args.host, args.port, args.seed, args.fuzz_cases, args.timeout)
        ran_section = True
    if args.mode in ("all", "bench"):
        if ran_section:
            print()
        status |= run_bench(args.host, args.port, args.seed, args.bench_reqs, args.bench_workers, args.timeout)
    return 1 if status else 0


if __name__ == "__main__":
    sys.exit(main())
