#!/usr/bin/env python3
"""restart_test.py KAFKA_PORT HTTP_PORT FOLDER [SERVER]: kills and restarts servers and checks that nothing confirmed is lost."""
import http.client, os, pathlib, re, resource, socket, subprocess, sys, threading, time, traceback
from e2e_kafka_test import *

kafka, web_port, folder = int(sys.argv[1]), int(sys.argv[2]), pathlib.Path(sys.argv[3])
binary = sys.argv[4] if len(sys.argv) > 4 else pathlib.Path(__file__).resolve().parent.parent / "tailbird"

started = []


def committed_records(data, cancelled):
    """What Kafka's clients make of an answer: a cancelled transaction lasts until its end, which is in there, too. Also where to read on."""
    out, skip, waiting, after = [], set(), sorted(cancelled, key=lambda c: c[1]), None
    while data:
        size = 12 + int.from_bytes(data[8:12], "big")
        base, delta, producer = int.from_bytes(data[:8], "big"), int.from_bytes(data[23:27], "big"), int.from_bytes(data[43:51], "big")
        after = base + delta + 1
        while waiting and waiting[0][1] < after:
            skip.add(waiting.pop(0)[0])
        if data[22] & 0x20:
            if data[69] == 0:
                skip.discard(producer)
        elif not data[22] & 0x10 or producer not in skip:
            out += decode_record_batches(data[:size])
        data = data[size:]
    return out, after


class Server:
    def __init__(self, name, *flags, file_limit=None):
        limit = (lambda: resource.setrlimit(resource.RLIMIT_FSIZE, (file_limit, file_limit))) if file_limit else None
        self.log = folder / f"{name}.log"
        # restore_signals=False: a write past the limit then fails, as on a full disk, instead of killing the server
        self.process = subprocess.Popen([binary, "start", "--port", str(kafka), "--http-port", str(web_port), "--data-dir", folder / name, *flags],
                                        stdout=self.log.open("w"), stderr=subprocess.STDOUT, preexec_fn=limit, restore_signals=False)
        started.append(self.process)
        self.port, self.client = kafka, KafkaClient("127.0.0.1", kafka, 20)
        for _ in range(200):
            if self.process.poll() is not None:
                return
            try:
                return self.client.connect()
            except KafkaTransportError:
                time.sleep(0.05)
        raise SystemExit("the server did not start")

    def stop(self):
        self.client.close()
        self.process.kill()
        self.process.wait()

    def ask(self, key, version, body, parse):
        return parse(self.client.request(key, version, body))

    def create(self, topic, **settings):
        (result,) = self.ask(API_CREATE_TOPICS, 5, encode_create_topics_request([(topic, 1, 1)], settings=settings), parse_create_topics_response)[1]
        assert result["error_code"] == 0, result
        return result

    def delete(self, topic):
        (result,) = self.ask(API_DELETE_TOPICS, 5, encode_delete_topics_request([topic]), parse_delete_topics_response)["responses"]
        assert result["error_code"] == 0, result

    def first_offset(self, topic):
        (part,) = self.ask(API_LIST_OFFSETS, 5, encode_list_offsets_request(topic, 0, -2), parse_list_offsets_response)[1]
        assert part["error_code"] == 0, part
        return part["offset"]

    def send(self, topic, value, **batch):
        body = encode_produce_request(topic, 0, build_record_batch([(None, value)], **batch))
        (part,) = self.ask(API_PRODUCE, 9, body, parse_produce_response)[0]
        assert part["error_code"] == 0, part
        return part["base_offset"]

    def read(self, topic, limit=1 << 30, start=0):
        """Every committed (offset, value) from `start` on until `limit`, and the producers of cancelled transactions."""
        out, everybody, at = [], set(), start
        while True:
            body = encode_fetch_request(topic, 0, at, max_wait_ms=0, max_bytes=8 << 20, partition_max_bytes=8 << 20)
            body = body[:17] + b"\1" + body[18:]  # read only what was committed
            (part,) = self.ask(API_FETCH, 12, body, parse_fetch_response)["responses"][0]["partitions"]
            assert part["error_code"] == 0, part
            cancelled = [(a["producer_id"], a["first_offset"]) for a in part["aborted_transactions"] or []]
            everybody |= set(cancelled)
            records, after = committed_records(part["records"] or b"", cancelled)
            if after is None or after <= at:
                return out, everybody
            out += [(o, v) for o, _, v in records if o >= at]
            at = after
            if len(out) >= limit:
                return out, everybody

    def producer(self, name=None):
        r = self.ask(API_INIT_PRODUCER_ID, 4, encode_init_producer_id_request(name), parse_init_producer_id_response)
        assert r["error_code"] == 0, r
        return {"producer_id": r["producer_id"], "producer_epoch": r["producer_epoch"]}

    def transaction(self, topic, value, name, commit):
        p = self.producer(name)
        body = encode_add_partitions_to_txn_v3_request(name, *p.values(), [(topic, [0])])
        assert self.ask(API_ADD_PARTITIONS_TO_TXN, 3, body, parse_add_partitions_to_txn_v3_response)["results_by_topic"][0]["results"][0]["error_code"] == 0
        self.send(topic, value, base_sequence=0, attributes=0x10, **p)
        assert self.ask(API_END_TXN, 3, encode_end_txn_v3_request(name, *p.values(), commit), parse_end_txn_v3_response)["error_code"] == 0

    def committed(self, group, topic):
        r = self.ask(API_OFFSET_FETCH, 7, encode_offset_fetch_request(group, [(topic, [0])]), parse_offset_fetch_response)
        return r["topics"][0]["partitions"][0]["committed_offset"]


FIRST_FLEXIBLE_VERSION.update({78: 0, 79: 0})  # to fetch and to acknowledge for a share group


def share_offsets(s, group="workers", topic="jobs"):
    """The first message that isn't done, and the ID of the topic."""
    r = s.ask(API_DESCRIBE_SHARE_GROUP_OFFSETS, 0, encode_describe_share_group_offsets_v0_request([(group, [(topic, [0])])]), parse_describe_share_group_offsets_v0_response)
    (t,) = r["groups"][0]["responses"]
    return t["partitions"][0]["start_offset"], t["topic_id"]


def share_fetch(s, topic_id, count, member="m", group="workers"):
    """Gets messages for a member: their offsets, and how often each was delivered."""
    w = Writer().compact_nullable_string(group).compact_nullable_string(member).i32(0).i32(0).i32(1).i32(1 << 20)
    w.compact_array_len(1).raw(topic_id).compact_array_len(1).i32(0).i32(count).compact_array_len(0).tags().tags().compact_array_len(0).tags()
    r = s.client.request(78, 0, w.to_bytes())
    assert (r.read_i32(), r.read_i16(), r.read_compact_nullable_string()) == (0, 0, None)
    out = r.read_tagged_array(lambda: (r.read_raw(16), r.read_tagged_array(lambda: (
        r.read_i32(), r.read_i16(), r.read_compact_nullable_string(), r.read_i16(), r.read_compact_nullable_string(), (r.read_i32(), r.read_i32(), r.skip_tagged_fields()),
        r.read_compact_nullable_bytes(), r.read_tagged_array(lambda: (r.read_i64(), r.read_i64(), r.read_i16()))))))
    (part,) = out[0][1]
    assert part[1] == 0, part
    return {o: n for first, last, n in part[7] for o in range(first, last + 1)}


def share_answer(s, topic_id, offset, what, member="m", group="workers"):
    """Accepts (1), gives back (2) or refuses (3) a message."""
    w = Writer().compact_nullable_string(group).compact_nullable_string(member).i32(0).compact_array_len(1).raw(topic_id).compact_array_len(1).i32(0)
    w.compact_array_len(1).i64(offset).i64(offset).compact_array_len(1).i8(what).tags().tags().tags().tags()
    r = s.client.request(79, 0, w.to_bytes())
    assert (r.read_i32(), r.read_i16(), r.read_compact_nullable_string()) == (0, 0, None)
    out = r.read_tagged_array(lambda: (r.read_raw(16), r.read_tagged_array(lambda: (
        r.read_i32(), r.read_i16(), r.read_compact_nullable_string(), (r.read_i32(), r.read_i32(), r.skip_tagged_fields())))))
    assert out[0][1][0][1] == 0, out


def web(port, method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", int(port), timeout=10)
    c.request(method, path, body and json.dumps(body), {"Content-Type": "application/json"})
    r = c.getresponse()
    out = r.status, r.read()
    c.close()
    return out


def leave_schemas_and_shares(s, port):
    s.create("jobs")
    for i in range(10):
        s.send("jobs", b"job %d" % i)
    s.ask(API_SHARE_GROUP_HEARTBEAT, 0, encode_share_group_heartbeat_v0_request("workers", subscribed_topic_names=["jobs"]), parse_share_group_heartbeat_v0_response)
    _, id = share_offsets(s)
    assert share_fetch(s, id, 6) == dict.fromkeys(range(6), 1)
    for offset, what in (0, 1), (1, 1), (2, 2), (3, 3), (4, 1):  # nobody says what became of 5
        share_answer(s, id, offset, what)
    fields = [{"name": "a", "type": "string"}, {"name": "b", "type": "string", "default": "é"}]
    for n in 1, 2:
        assert web(port, "POST", "/subjects/s/versions", {"schema": json.dumps({"type": "record", "name": "r", "fields": fields[:n]})})[0] == 200
    assert web(port, "PUT", "/config/s", {"compatibility": "FULL"})[0] == 200
    assert web(port, "POST", "/subjects/gone/versions", {"schema": '"string"'})[0] == web(port, "DELETE", "/subjects/gone")[0] == 200


def find_schemas_and_shares(s, port):
    start, id = share_offsets(s)
    assert start == 2, f"the share group starts at {start}"
    assert share_fetch(s, id, 100) == {2: 2, 5: 1, 6: 1, 7: 1, 8: 1, 9: 1}, "the share group is somewhere else"
    assert len(s.read("jobs.dlq")[0]) == 1, "the refused message is lost"
    got = [web(port, "GET", p)[1] for p in ("/subjects", "/subjects/s/versions", "/config/s", "/config")]
    assert got[:2] == [b'["s"]', b"[1,2]"] and b"FULL" in got[2] and b"BACKWARD" in got[3], got
    assert "é" in json.loads(json.loads(web(port, "GET", "/subjects/s/versions/2")[1])["schema"])["fields"][1]["default"]


def schemas_and_shares_survive():
    s = Server("registry", "--durable")
    leave_schemas_and_shares(s, web_port)
    for _ in range(2):
        s.stop()
        s = Server("registry", "--durable")
        find_schemas_and_shares(s, web_port)
    s.stop()


def everything_survives():
    s = Server("all", "--durable")
    s.create("big")
    sent = [b"%d " % i * 2500 for i in range(300)] + [b"x" * 140_000, b"y" * 1_000_000]
    for i, value in enumerate(sent):
        assert s.send("big", value) == i
    s.create("small")
    before = s.producer()
    s.send("small", b"first", base_sequence=0, **before)
    s.transaction("small", b"cancelled", "t1", False)
    s.transaction("small", b"committed", "t2", True)
    s.send("small", b"last")
    s.ask(API_OFFSET_COMMIT, 8, encode_offset_commit_request("g", -1, "", "big", 0, 290), parse_offset_commit_response)
    token = s.ask(API_CREATE_DELEGATION_TOKEN, 3, encode_create_delegation_token_v3_request(None, None, [], 3_600_000), parse_create_delegation_token_v3_response)
    assert token["error_code"] == 0
    unused, small = s.producer(), s.read("small")
    for _ in range(2):
        s.stop()
        s = Server("all", "--durable")
        assert [v for _, v in s.read("big")[0]] == sent, "messages were lost"
        assert s.read("small") == small and small[1], f"transactions changed: {small} became {s.read('small')}"
        assert s.committed("g", "big") == 290
        r = s.ask(API_RENEW_DELEGATION_TOKEN, 2, encode_renew_delegation_token_v2_request(token["hmac"], 60_000), parse_renew_delegation_token_v2_response)
        assert r["error_code"] == 0, "the token stopped working"
        new = s.producer()
        assert new["producer_id"] > unused["producer_id"], "a producer ID was given out twice"
        sent.append(b"after")
        assert s.send("big", b"after", base_sequence=0, **new) == len(sent) - 1
        unused = new
    s.stop()


def created_topics_list_their_settings():  # Kafka's Java client fails without the list and its sources
    s = Server("settings")
    settings = s.create("t")["configs"] or []
    assert "retention.ms" in [c["name"] for c in settings] and all(c["config_source"] > 0 for c in settings), settings
    s.stop()


def unreadable_requests_end_the_connection():  # otherwise the client waits for its whole timeout
    s = Server("unreadable")
    s.create("t")
    c = KafkaClient("127.0.0.1", kafka, 5)
    c.connect()
    start = time.monotonic()
    try:
        c.request(API_CREATE_TOPICS, 5, b"\xff" * 9)
        raise AssertionError("it was answered")
    except KafkaTransportError as e:
        assert time.monotonic() - start < 2, e
    assert s.send("t", b"x") == 0
    s.stop()


def hears_at_once(sender, reader):
    """Fetches that wait on `reader` get what `sender` is sent as soon as it is there, and otherwise wait as long as they may."""
    c = KafkaClient("127.0.0.1", int(reader.port), 20)
    c.connect()
    at = sender.send("t", b"before") + 1

    def fetch(wait, committed=False):
        body = encode_fetch_request("t", 0, at, max_wait_ms=wait)
        c.send(API_FETCH, 12, body[:17] + b"\1" + body[18:] if committed else body)

    def answer():
        r = Reader(c._recv_exact(int.from_bytes(c._recv_exact(4), "big")))
        r.read_i32(), r.skip_tagged_fields()
        return decode_record_batches(parse_fetch_response(r)["responses"][0]["partitions"][0]["records"] or b"")

    times = []
    for i in range(20):
        fetch(10_000)
        time.sleep(0.03)
        sent = time.monotonic()
        sender.send("t", b"news %d" % i)
        got = answer()
        assert [v for _, _, v in got] == [b"news %d" % i], (i, at, got)
        times.append(time.monotonic() - sent)
        at += 1
    began = time.monotonic()
    fetch(600)
    assert answer() == [] and 0.55 < time.monotonic() - began < 1.2, f"a fetch waited {time.monotonic() - began:.2f} s and not 0.6"
    # who reads only what is committed hears of the commit
    p = sender.producer("hears")
    body = encode_add_partitions_to_txn_v3_request("hears", *p.values(), [("t", [0])])
    sender.ask(API_ADD_PARTITIONS_TO_TXN, 3, body, parse_add_partitions_to_txn_v3_response)
    fetch(10_000, committed=True)
    sender.send("t", b"later", base_sequence=0, attributes=0x10, **p)
    time.sleep(0.1)
    sent = time.monotonic()
    sender.ask(API_END_TXN, 3, encode_end_txn_v3_request("hears", *p.values(), True), parse_end_txn_v3_response)
    assert answer()[0][2] == b"later"
    times.append(time.monotonic() - sent)
    # one who leaves while waiting is forgotten
    at += 5
    fetch(20_000)
    c.close()
    times.sort()
    assert times[len(times) // 2] < 0.03 and times[-1] < 0.2, f"a waiting fetch heard of a message after {times[len(times) // 2] * 1000:.0f} ms, once after {times[-1] * 1000:.0f} ms"


def waiting_fetches_hear_at_once():
    for flags in [], ["--durable"]:
        s = Server(f"hears{len(flags)}", *flags)
        s.create("t")
        s.send("t", b"first")
        hears_at_once(s, s)
        s.stop()


def large_batches_in_memory():
    s = Server("memory")
    s.create("big")
    sent = [b"x" * n for n in (140_000, 1_000_000, 10)]
    for value in sent:
        s.send("big", value)
    assert [v for _, v in s.read("big")[0]] == sent
    s.stop()


def senders_that_share_a_sync_all_get_answers():
    s = Server("shared", "--durable")
    s.create("t")
    slowest = []

    def sender():
        c = object.__new__(Server)
        c.client = KafkaClient("127.0.0.1", kafka, 20)
        c.client.connect()
        for _ in range(20):
            start = time.monotonic()
            c.send("t", b"x" * 6000)
            slowest.append(time.monotonic() - start)
        c.client.close()

    threads = [threading.Thread(target=sender) for _ in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(slowest) == 240 and sorted(slowest)[-12] < 0.5, f"answers waited {sorted(slowest)[-12]:.2f} s for a sync that was over"
    s.stop()


def full_disk_confirms_nothing():
    s = Server("full", "--durable", file_limit=600_000)
    s.create("t")
    confirmed = 0
    try:
        while confirmed < 100:
            s.send("t", b"%d " % confirmed * 5000)
            confirmed += 1
    except KafkaTransportError:
        pass
    assert 10 < confirmed < 100, f"{confirmed} writes were confirmed on a full disk"
    assert s.process.wait(10) == 1 and "could not save to disk" in s.log.read_text()
    s = Server("full", "--durable")
    assert [v for _, v in s.read("t")[0]] == [b"%d " % i * 5000 for i in range(confirmed)]
    s.send("t", b"goes on")
    s.stop()


def many_senders_lose_nothing():
    """The server is killed while many connections send, so some batches share the last sync."""
    s = Server("many", "--durable")
    s.create("t")
    confirmed, stop = [set() for _ in range(40)], threading.Event()

    def send(n):
        c, i = KafkaClient("127.0.0.1", kafka, 20), 0
        c.connect()
        try:
            while not stop.is_set():
                value = b"%d %d " % (n, i) + b"m" * (20_000 if n % 4 == 0 else 100)
                parts = parse_produce_response(c.request(API_PRODUCE, 9, encode_produce_request("t", 0, build_record_batch([(None, value)]))))[0]
                assert parts[0]["error_code"] == 0
                confirmed[n].add((parts[0]["base_offset"], value))
                i += 1
        except (KafkaTransportError, OSError):
            pass  # killed: this one was not confirmed

    threads = [threading.Thread(target=send, args=(n,)) for n in range(len(confirmed))]
    for t in threads:
        t.start()
    time.sleep(1.5)
    early = set().union(*confirmed)
    assert early <= set(s.read("t", max(o for o, _ in early) + 1)[0]), "a confirmed message can't be read"
    s.process.kill()
    stop.set()
    for t in threads:
        t.join()
    s.stop()
    s = Server("many", "--durable")
    all_confirmed = set().union(*confirmed)
    assert len(all_confirmed) > 100 and all_confirmed <= set(s.read("t")[0]), "a confirmed message is lost"
    s.stop()


def deleted_messages_free_the_disk():
    s = Server("space")

    def used():
        out = subprocess.run(["lsof", "-a", "-p", str(s.process.pid), "-d", "3-999", "-F", "tsn"], capture_output=True, text=True).stdout
        return sum(int(size) for size in re.findall(r"^tREG\ns(\d+)\nn.*messages-", out, re.M))

    s.create("keep")
    s.send("keep", b"kept" * 1000)
    batch, peak = build_record_batch([(None, b"x" * 1_000_000)]), 0
    for topic in "abc":
        s.create(topic)
        for _ in range(80):
            assert s.ask(API_PRODUCE, 9, encode_produce_request(topic, 0, batch), parse_produce_response)[0][0]["error_code"] == 0
        peak = max(peak, used())
        assert s.read(topic, 1)[0][0] == (0, b"x" * 1_000_000)
        s.ask(API_DELETE_TOPICS, 5, encode_delete_topics_request([topic]), parse_delete_topics_response)
    assert s.read("keep")[0] == [(0, b"kept" * 1000)]
    assert 80e6 < peak < 220e6, f"{peak / 1e6:.0f} MB were in use for 80 MB of messages"
    s.stop()


def damage_is_refused():
    s = Server("damaged", "--durable")
    s.create("t")
    for _ in range(5):
        s.send("t", b"z" * 1000)
    s.stop()
    journal = folder / "damaged" / "journal.log"
    assert journal.stat().st_mode & 0o077 == 0, "others can read the logins in the journal"
    data = bytearray(journal.read_bytes())
    data[len(data.rstrip(b"\0")) // 2] ^= 1  # zeros follow the entries, and aren't data
    journal.write_bytes(data)
    s = Server("damaged", "--durable")
    assert s.process.wait(10) == 1 and "damaged" in s.log.read_text() and journal.read_bytes() == data


class Crowd:
    """Strangers that hold connections to these ports, say nothing, and come back whenever they lose one."""

    def __init__(self, ports, each=100):
        self.over, self.lost = threading.Event(), 0
        self.threads = [threading.Thread(target=self.run, args=(port, each), daemon=True) for port in ports]
        for t in self.threads:
            t.start()

    def run(self, port, count):
        people = [None] * count
        while not self.over.wait(0.05):
            for i, p in enumerate(people):
                try:
                    if p is None:
                        people[i] = p = socket.create_connection(("127.0.0.1", port), 1)
                        p.setblocking(False)
                    while p.recv(1000):
                        pass
                    raise ConnectionError
                except BlockingIOError:
                    continue
                except OSError:
                    self.lost += 1
                    if p:
                        p.close()
                    people[i] = None
        for p in filter(None, people):
            p.close()

    def leave(self):
        self.over.set()
        for t in self.threads:
            t.join()


def run_tests(*tests):
    """Runs these, or of them only those that the variable ONLY names."""
    failed, only = 0, os.environ.get("ONLY", "").split()
    assert set(only) <= {t.__name__ for t in tests}, f"there are no such tests: {only}"
    for test in tests:
        if only and test.__name__ not in only:
            continue
        try:
            began = time.monotonic()
            test()
            print(f"ok: {test.__name__} ({time.monotonic() - began:.1f} s)")
        except Exception as e:
            failed += 1
            lines = [f.lineno for f in traceback.extract_tb(e.__traceback__)]
            print("FAILED:", test.__name__, "in lines", *lines[1:], type(e).__name__, str(e)[:300])
            for process in started:
                process.kill()
                process.wait()
    return failed > 0


if __name__ == "__main__":
    sys.exit(run_tests(everything_survives, schemas_and_shares_survive, waiting_fetches_hear_at_once, created_topics_list_their_settings, unreadable_requests_end_the_connection, large_batches_in_memory, senders_that_share_a_sync_all_get_answers, full_disk_confirms_nothing,
                       many_senders_lose_nothing, deleted_messages_free_the_disk, damage_is_refused))
