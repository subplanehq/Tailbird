#!/usr/bin/env python3
"""diskless_test.py KAFKA_PORT HTTP_PORT FOLDER [SERVER]: servers that keep everything in a bucket, with a store that fails on purpose."""
import os, signal
from bucket import Bucket
from ports import free_ports
from restart_test import *
from kafka_fuzz_bench import API_INCREMENTAL_ALTER_CONFIGS, encode_incremental_alter_configs_request, parse_incremental_alter_configs_response

FIRST_FLEXIBLE_VERSION[API_INCREMENTAL_ALTER_CONFIGS] = 1

os.environ.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="a test key")


def start(store, name, *flags, flush=5):
    s = Server(name, "--bucket", "s3://box/" + "here", "--s3-endpoint", store.url, "--flush-ms", str(flush), *flags)
    time.sleep(0.02)
    assert s.process.poll() is None, "the server ended: " + s.log.read_text()
    return s


def no_files(name):
    assert not [p for p in (folder / name).rglob("*") if p.is_file()], "a server without a disk wrote files"


def a_new_server_finds_everything_in_the_bucket():
    store = Bucket()
    s = start(store, "first")
    s.create("big")
    sent = [b"%d " % i * 2500 for i in range(100)] + [b"x" * 140_000, b"y" * 1_000_000]
    for i, value in enumerate(sent):
        assert s.send("big", value) == i
    s.create("small")
    s.send("small", b"first", base_sequence=0, **s.producer())
    s.transaction("small", b"cancelled", "t1", False)
    s.transaction("small", b"committed", "t2", True)
    s.send("small", b"last")
    s.ask(API_OFFSET_COMMIT, 8, encode_offset_commit_request("g", -1, "", "big", 0, 90), parse_offset_commit_response)
    unused, small = s.producer(), s.read("small")
    assert [v for _, v in s.read("big")[0]] == sent and small[1]
    for n in range(2):
        s.stop()
        no_files("first" if n == 0 else "next0")
        s = start(store, f"next{n}")
        assert [v for _, v in s.read("big")[0]] == sent, "messages were lost"
        assert s.read("small") == small, "transactions changed"
        assert s.committed("g", "big") == 90
        new = s.producer()
        assert new["producer_id"] > unused["producer_id"], "a producer ID was given out twice"
        sent.append(b"after")
        assert s.send("big", b"after", base_sequence=0, **new) == len(sent) - 1
        unused = new
    s.stop()
    assert store.keys("here/data/"), "a large message should have its own object"
    assert not [k for k in store.keys("") if not k.startswith("here/")], "the server wrote outside its folder"


def a_lost_answer_neither_loses_nor_repeats():
    store = Bucket()
    s = start(store, "lost")
    s.create("t")
    for i in range(30):
        if i % 3 == 0:
            store.lose = 1
        assert s.send("t", b"%d" % i) == i
    store.lose = 2
    big = os.urandom(900_000)  # both of its objects lose their answer
    assert s.send("t", big) == 30
    want = [(i, b"%d" % i) for i in range(30)] + [(30, big)]
    assert s.read("t")[0] == want
    s.stop()
    store.lose = 1  # the claim of the next server
    s = start(store, "lost2")
    assert s.read("t")[0] == want
    assert s.send("t", b"more") == 31
    s.stop()


def nothing_is_confirmed_while_the_bucket_is_down():
    store = Bucket()
    s = start(store, "down")
    s.create("t")
    s.send("t", b"before")
    store.down = True
    done = []
    other = threading.Thread(target=lambda: done.append(s.send("t", b"during")))
    other.start()
    time.sleep(1.5)
    assert not done, "a message was confirmed that isn't saved"
    assert s.process.poll() is None, "the server gave up"
    store.down = False
    other.join(10)
    assert done == [1]
    assert s.read("t")[0] == [(0, b"before"), (1, b"during")]
    s.stop()


def readers_never_wait_and_see_only_what_is_confirmed():
    store = Bucket()
    s = start(store, "readers")
    s.create("t")
    s.send("t", b"before")
    reader = KafkaClient("127.0.0.1", kafka, 20)
    reader.connect()

    def read(at):
        part = parse_fetch_response(reader.request(API_FETCH, 12, encode_fetch_request("t", 0, at, max_wait_ms=0)))["responses"][0]["partitions"][0]
        assert part["error_code"] == 0, part
        return part["high_watermark"], [v for _, _, v in decode_record_batches(part["records"] or b"")]

    store.down = True
    other = threading.Thread(target=s.send, args=("t", b"during"))
    other.start()
    time.sleep(0.3)
    began = time.monotonic()
    for _ in range(20):
        assert read(0) == (1, [b"before"]) and read(1) == (1, [])
    assert time.monotonic() - began < 1, "reads wait for the bucket"
    store.down = False
    other.join(10)
    assert read(1) == (2, [b"during"])
    reader.close()
    s.stop()


def an_old_server_cannot_go_on():
    store = Bucket()
    s = start(store, "old")
    s.create("t")
    s.send("t", b"one")
    s.process.send_signal(signal.SIGSTOP)
    claimed = len(store.keys("here/log/"))
    new, c = second(store, "new")
    assert len(store.keys("here/log/")) == claimed + 1
    s.process.send_signal(signal.SIGCONT)
    confirmed = send_or_fail(s, b"two")
    # it goes on, but as one of several: what it takes from now on is in the same log
    wait_for(lambda: "another server leads now" in s.log.read_text(), "the old server didn't notice")
    wait_for(lambda: again(s), "the old server doesn't answer any more")
    assert s.send("t", b"three") == (2 if confirmed else 1)
    want = [b"one"] + [b"two"] * confirmed + [b"three"]
    assert [v for _, v in s.read("t")[0]] == want
    new.kill()
    new.wait()
    s.stop()
    s = start(store, "old2")
    assert [v for _, v in s.read("t")[0]] == want
    s.stop()


def a_server_without_its_port_leaves_the_bucket_alone():
    store = Bucket()
    s = start(store, "holder")
    s.create("t")
    before = store.keys("")
    r = subprocess.run([binary, "start", "--port", str(kafka), "--http-port", str(web_port), "--bucket", "s3://box/here", "--s3-endpoint", store.url],
                       capture_output=True, text=True, timeout=20)
    assert r.returncode == 1 and "in use" in r.stdout, r.stdout
    assert store.keys("") == before, "a server that couldn't start claimed the log"
    assert s.send("t", b"still here") == 0
    s.stop()


def damage_in_the_bucket_is_refused():
    store = Bucket()
    s = start(store, "whole")
    s.create("t")
    s.send("t", b"z" * 1000)
    s.stop()
    key = store.keys("here/log/")[1]
    data = bytearray(store.objects[key])
    data[len(data) // 2] ^= 1
    store.objects[key], before = bytes(data), dict(store.objects)
    before[key] = bytes(data)
    s = Server("hurt", "--bucket", "s3://box/here", "--s3-endpoint", store.url)
    assert s.process.wait(10) == 1 and "damaged" in s.log.read_text(), s.log.read_text()
    assert store.objects == before


def a_long_log_is_not_read_twice():
    store = Bucket()
    s = start(store, "long", flush=0)
    s.create("t")
    sent = []

    def fill(count):
        for _ in range(count):
            sent.append(b"%d" % len(sent))
            assert s.send("t", sent[-1]) == len(sent) - 1

    fill(200)
    s.transaction("t", b"open to the end", "x", True)
    sent.append(b"open to the end")
    sent.append(None)  # the end of the transaction takes an offset too
    s.stop()
    store.log.clear()
    s = start(store, "long2", flush=0)
    assert [v for _, v in s.read("t")[0]] == [v for v in sent if v is not None]
    assert not store.keys("here/snapshots/")
    fill(1500)
    wait_for(lambda: len(store.keys("here/snapshots/")) == 2 and int(store.keys("here/snapshots/")[-1][-20:]) > 1500, "no snapshots came")
    s.stop()
    store.log.clear()
    s = start(store, "long3")
    asked = len([1 for method, key, _ in store.log if method == "GET" and key.startswith("here/log/")])
    assert asked < 520, f"the start read {asked} log objects"
    assert [v for _, v in s.read("t")[0]] == [v for v in sent if v is not None]
    assert s.send("t", b"after") == len(sent)
    s.stop()
    # with a log object missing, or a damaged snapshot, a server must not start
    whole = dict(store.objects)
    del store.objects[store.keys("here/log/")[-40]]
    refused(store, "is damaged")
    store.objects = dict(whole)
    key = store.keys("here/snapshots/")[-1]
    store.objects[key] = store.objects[key][:-9] + b"?" + store.objects[key][-8:]
    refused(store, "snapshots/")


def the_bucket_stays_small():
    store = Bucket()
    s = start(store, "clean", "--cleanup-ms", "50", flush=0)
    s.create("a")
    s.create("b")
    sent = {"a": [], "b": []}
    for i in range(1300):
        name = "ab"[i % 2]
        sent[name].append(b"%d " % i * 50)
        s.send(name, sent[name][-1])
    # what is left of the log is what came after the older snapshot, and a few segments
    wait_for(lambda: len(store.keys("here/log/")) < 900 and not store.keys("here/log/")[0].endswith("0001"), "the log wasn't cleaned up")
    wait_for(lambda: len(store.keys("here/data/")) >= 1, "nothing was put together")
    read = lambda s: {name: [v for _, v in s.read(name)[0]] for name in sent}
    assert read(s) == sent
    s.stop()
    s = start(store, "clean2", "--cleanup-ms", "50", flush=0)
    assert read(s) == sent, "putting objects together lost messages"
    # nothing of a deleted topic stays, but the other one does
    s.create("large")
    for _ in range(5):
        s.send("large", os.urandom(900_000))
    size = lambda: sum(len(store.objects[k]) for k in store.keys("here/data/"))
    assert size() > 4_500_000
    s.delete("large")

    def shrinks():
        # what is left may share an object with other messages, which is only copied when there is more to do
        sent["a"].append(b"more")
        s.send("a", b"more")
        return size() < 1_000_000
    wait_for(shrinks, "a deleted topic still takes space", 30)
    assert read(s) == sent
    s.stop()


def old_messages_expire():
    store = Bucket()
    s = start(store, "expire", "--cleanup-ms", "50")
    s.create("t", **{"retention.ms": "1500"})
    s.create("forever")
    for name in ("t", "forever"):
        s.send(name, b"old")
        s.send(name, b"old too")
    time.sleep(1.6)
    s.send("t", b"new")
    wait_for(lambda: s.first_offset("t") == 2, "old messages stay for ever")
    assert s.read("t", start=2)[0] == [(2, b"new")] and s.first_offset("forever") == 0
    s.stop()
    s = start(store, "expire2")
    assert s.first_offset("t") == 2 and [v for _, v in s.read("forever")[0]] == [b"old", b"old too"]
    s.stop()


def keyed(s, topic, start=0):
    """Every (offset, key, value) that is left, with gaps, as Kafka's clients read them."""
    out, at = [], start
    while True:
        body = encode_fetch_request(topic, 0, at, max_wait_ms=0, max_bytes=8 << 20, partition_max_bytes=8 << 20)
        body = body[:17] + b"\1" + body[18:]
        (part,) = s.ask(API_FETCH, 12, body, parse_fetch_response)["responses"][0]["partitions"]
        assert part["error_code"] == 0, part
        data, after = part["records"] or b"", at
        cancelled = {(a["producer_id"], a["first_offset"]) for a in part["aborted_transactions"] or []}
        while data:
            size = 12 + int.from_bytes(data[8:12], "big")
            base, delta, producer = int.from_bytes(data[:8], "big"), int.from_bytes(data[23:27], "big"), int.from_bytes(data[43:51], "big")
            if not data[22] & 0x20 and not any(p == producer and base >= first for p, first in cancelled):
                out += [r for r in decode_record_batches(data[:size]) if r[0] >= at]
            data, after = data[size:], base + delta + 1
        if after == at:
            return out, at
        at = after


def compacted_topics_keep_the_last_of_every_key():
    store = Bucket()
    s = start(store, "keys", "--cleanup-ms", "50", flush=0)
    s.create("t", **{"cleanup.policy": "compact", "delete.retention.ms": "2500"})
    s.create("all")
    config = {c["name"]: c["value"] for c in s.create("both", **{"cleanup.policy": "compact,delete"})["configs"]}
    assert config["cleanup.policy"] == "compact,delete" and config["delete.retention.ms"] == "86400000"

    def send(topic, *records, **batch):
        (part,) = s.ask(API_PRODUCE, 9, encode_produce_request(topic, 0, build_record_batch(records, **batch)), parse_produce_response)[0]
        return part["error_code"], part["base_offset"]

    assert send("t", (None, b"no key"))[0] == 87 and send("all", (None, b"no key"))[0] == 0
    newest, end = {}, 0
    for n in range(300):
        records = [(b"key %d" % (n * i % 40), b"%d-%d " % (n, i) + b"v" * 3000) for i in range(1, 6)]
        assert send("t", *records) == (0, end)
        for i, (k, v) in enumerate(records):
            newest[k] = (end + i, v)
        end += len(records)
        if n == 150:
            s.transaction("all", b"x", "other", True)
            p = s.producer("txn")
            for commit in False, True:  # a cancelled one, and one that counts
                assert s.ask(API_ADD_PARTITIONS_TO_TXN, 3, encode_add_partitions_to_txn_v3_request("txn", *p.values(), [("t", [0])]), parse_add_partitions_to_txn_v3_response)["results_by_topic"][0]["results"][0]["error_code"] == 0
                assert send("t", (b"key 1" if commit else b"key 0", b"txn %d" % commit), base_sequence=commit + 0, attributes=0x10, **p) == (0, end)
                assert s.ask(API_END_TXN, 3, encode_end_txn_v3_request("txn", *p.values(), commit), parse_end_txn_v3_response)["error_code"] == 0
                if commit:
                    newest[b"key 1"] = (end, b"txn 1")
                end += 2
    assert send("t", (b"key 7", None), (b"key 8", None)) == (0, end)
    deleted = time.monotonic()
    newest[b"key 7"], newest[b"key 8"] = (end, None), (end + 1, None)
    end += 2
    assert send("t", (b"last", b"")) == (0, end)  # the last batch is never touched
    newest[b"last"], end = (end, b""), end + 1

    def last_of_each():
        rows, at = keyed(s, "t")
        assert at == end, f"reading ends at {at} and not at {end}"
        assert {k: (o, v) for o, k, v in rows} == newest, "a key has another value"
        return len(rows) <= 2 * len(newest) + 10  # less than half of a partition may be new

    wait_for(last_of_each, "old values stay for ever")
    assert time.monotonic() - deleted < 2.5, "too slow to tell what happens to deleted keys"
    assert keyed(s, "t", end - 1)[0] == [(end - 1, b"last", b"")] and len(keyed(s, "all")[0]) == 2
    s.stop()
    no_files("keys")
    s = start(store, "keys2", "--cleanup-ms", "50", flush=0)
    assert last_of_each(), "another server knows less"
    # after a while, deleted keys are gone too, once there is enough new to compact again
    def more():
        nonlocal end
        for n in range(20):
            assert send("t", (b"last", b"%d" % n + b"w" * 9000)) == (0, end)
            newest[b"last"], end = (end, b"%d" % n + b"w" * 9000), end + 1
        time.sleep(0.1)
        return not {b"key 7", b"key 8"} & {k for _, k, _ in keyed(s, "t")[0]}

    wait_for(more, "deleted keys stay for ever")
    assert time.monotonic() - deleted > 2.5, "deleted keys are gone too early"
    del newest[b"key 7"], newest[b"key 8"]
    wait_for(last_of_each, "old values stay for ever")
    wait_for(lambda: sum(len(store.objects[k]) for k in store.keys("here/data/")) < 2_000_000, "the bucket stays large")
    rows, at = keyed(s, "t")
    assert at == end and {k: (o, v) for o, k, v in rows} == newest
    s.stop()


def joined_batches_read_like_single_ones():
    store = Bucket()
    s = start(store, "joined", "--cleanup-ms", "50", flush=0)
    s.create("t", **{"retention.ms": "-1"})
    s.create("txn", **{"retention.ms": "-1"})
    sent = []
    for n in range(200):
        records = [(b"key %d" % (n * i % 40), b"%d-%d" % (n, i) * 20) for i in range(3)]
        (part,) = s.ask(API_PRODUCE, 9, encode_produce_request("t", 0, build_record_batch(records, base_timestamp=1000 + n * 10)), parse_produce_response)[0]
        assert part["error_code"] == 0
        sent += [(3 * n + i, k, v) for i, (k, v) in enumerate(records)]
        if n % 20 == 0:
            s.transaction("txn", b"%d" % n, f"p{n}", n % 40 == 0)

    def batches(start):
        """How many batches the smallest answer has: just one, unless they are joined."""
        (part,) = s.ask(API_FETCH, 12, encode_fetch_request("t", 0, start, max_wait_ms=0, max_bytes=1, partition_max_bytes=1), parse_fetch_response)["responses"][0]["partitions"]
        data, count = part["records"], 0
        while data:
            data, count = data[12 + int.from_bytes(data[8:12], "big"):], count + 1
        return count

    def by_time(time):
        (part,) = s.ask(API_LIST_OFFSETS, 5, encode_list_offsets_request("t", 0, time), parse_list_offsets_response)[1]
        assert part["error_code"] == 0, part
        return part["offset"], part["timestamp"]

    def same():
        assert keyed(s, "t") == (sent, 600), "joined batches read differently"
        for start in 1, 100, 301, 599:
            assert keyed(s, "t", start)[0] == sent[start:]
        for n in 0, 1, 77, 150, 199:
            assert by_time(1000 + n * 10) == (3 * n, 1000 + n * 10) and by_time(991 + n * 10)[0] == 3 * n
        assert by_time(-3) == (597, 2990) and by_time(5000)[0] == -1
        assert [v for _, _, v in keyed(s, "txn")[0]] == [b"%d" % n for n in range(0, 200, 40)]

    wait_for(lambda: batches(100) >= 40, "nothing was joined")
    same()
    s.stop()
    s = start(store, "joined2", "--cleanup-ms", "50", flush=0)
    assert batches(100) >= 40
    same()
    # from now on only the last message of each key counts, also in joined batches
    body = encode_incremental_alter_configs_request([(2, "t", [("cleanup.policy", 0, "compact")])])
    assert s.ask(API_INCREMENTAL_ALTER_CONFIGS, 1, body, parse_incremental_alter_configs_response)[1][0]["error_code"] == 0
    newest = {k: (o, v) for o, k, v in sent}
    wait_for(lambda: len(keyed(s, "t")[0]) <= 2 * len(newest) + 10, "old values stay for ever")
    rows, at = keyed(s, "t")
    assert at == 600 and {k: (o, v) for o, k, v in rows} == newest
    s.stop()


def a_server_that_slept_through_everything_confirms_nothing():
    """Its next log object was written by another server, and deleted again."""
    store = Bucket()
    s = start(store, "sleeper", "--cleanup-ms", "50", flush=0)
    s.create("t")
    s.send("t", b"one")
    last = store.keys("here/log/")[-1]
    s.process.send_signal(signal.SIGSTOP)
    new, c = second(store, "awake", "--flush-ms", "0", "--cleanup-ms", "50")
    for i in range(1200):
        c.request(API_PRODUCE, 9, encode_produce_request("t", 0, build_record_batch([(None, b"%d" % i)])))
    wait_for(lambda: store.keys("here/log/")[0] > last[:-1] + chr(ord(last[-1]) + 1), "the log wasn't cleaned up")
    s.process.send_signal(signal.SIGCONT)
    confirmed = send_or_fail(s, b"two")
    wait_for(lambda: again(s), "the old server doesn't answer any more")
    got = [v for _, v in s.read("t")[0]]
    assert got == [b"one"] + [b"%d" % i for i in range(1200)] + [b"two"] * confirmed, got[-3:]
    c.request(API_PRODUCE, 9, encode_produce_request("t", 0, build_record_batch([(None, b"still here")])))
    c.close()
    new.kill()
    new.wait()


def second(store, name, *flags):
    """Another server of the same bucket, once it answers."""
    ports = free_ports(2)
    new = subprocess.Popen([binary, "start", "--port", str(ports[0]), "--http-port", str(ports[1]), "--bucket", "s3://box/here", "--s3-endpoint", store.url, *flags],
                           stdout=(folder / f"{name}.log").open("w"), stderr=subprocess.STDOUT)
    started.append(new)
    c = KafkaClient("127.0.0.1", ports[0], 20)
    wait_for(lambda: "this server leads now" in (folder / f"{name}.log").read_text(), "the new server didn't take over")
    assert connects(c)
    return new, c


def send_or_fail(s, value):
    """Whether the message was confirmed. A server that lost the lead closes the connection instead."""
    try:
        s.send("t", value)
        return True
    except (KafkaTransportError, OSError):
        return False


def again(s):
    s.client.close()
    s.client = KafkaClient("127.0.0.1", kafka, 20)
    try:
        s.client.connect()
        s.first_offset("t")
        return True
    except (KafkaTransportError, OSError):
        return False


def connects(client):
    """Whether the server answers. Its port is open before it knows who leads."""
    try:
        client.close()
        client.connect()
        client.request(API_METADATA, 9, encode_metadata_request([]))
        return True
    except (KafkaTransportError, OSError):
        return False


def refused(store, why):
    before = dict(store.objects)
    s = Server("refused", "--bucket", "s3://box/here", "--s3-endpoint", store.url)
    assert s.process.wait(10) == 1 and why in s.log.read_text(), s.log.read_text()
    assert store.objects == before, "a server that refused to start changed the bucket"


def wait_for(done, what, seconds=10):
    until = time.monotonic() + seconds
    while not done():
        assert time.monotonic() < until, what
        time.sleep(0.05)


def the_store_encrypts_or_is_refused():
    store = Bucket()
    s = start(store, "sealed", "--encrypt")
    s.create("t")
    for i in range(20):
        s.send("t", b"%d " % i * 20_000)
    s.stop()
    assert store.objects and store.plain == 0, f"{store.plain} objects came without asking for encryption"
    store = Bucket()
    store.encrypts = False
    r = subprocess.run([binary, "storage", "check", "--bucket", "s3://box/here", "--s3-endpoint", store.url, "--encrypt"], capture_output=True, text=True)
    assert r.returncode == 1 and "encrypt" in r.stdout, r.stdout


if __name__ == "__main__":
    failed = run_tests(a_new_server_finds_everything_in_the_bucket, a_lost_answer_neither_loses_nor_repeats, nothing_is_confirmed_while_the_bucket_is_down,
                       readers_never_wait_and_see_only_what_is_confirmed,
                       an_old_server_cannot_go_on, a_server_without_its_port_leaves_the_bucket_alone, damage_in_the_bucket_is_refused,
                       a_long_log_is_not_read_twice, the_bucket_stays_small, old_messages_expire, joined_batches_read_like_single_ones, compacted_topics_keep_the_last_of_every_key,
                       the_store_encrypts_or_is_refused, a_server_that_slept_through_everything_confirms_nothing)
    for process in started:
        if process.poll() is None:
            process.kill()
    sys.exit(failed)
