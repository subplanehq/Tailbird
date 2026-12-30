#!/usr/bin/env python3
"""diskless_test.py KAFKA_PORT HTTP_PORT FOLDER [SERVER]: servers that keep everything in a bucket, with a store that fails on purpose."""
import os
from bucket import Bucket
from restart_test import *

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
    # the same bucket, but other ports: what happens if somebody starts a second server
    log = (folder / "new.log").open("w")
    ports = [str(p) for p in free_ports(2)]
    new = subprocess.Popen([binary, "start", "--port", ports[0], "--http-port", ports[1], "--bucket", "s3://box/here", "--s3-endpoint", store.url], stdout=log, stderr=log)
    started.append(new)
    for _ in range(200):
        if len(store.keys("here/log/")) >= 4:
            break
        time.sleep(0.05)
    try:
        s.send("t", b"two")
        raise AssertionError("the old server confirmed a message that the new one doesn't know")
    except (KafkaTransportError, OSError):
        pass
    assert s.process.wait(10) == 1 and "another server took over" in s.log.read_text()
    new.kill()
    new.wait()
    s = start(store, "old2")
    assert s.read("t")[0] == [(0, b"one")]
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


def free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


if __name__ == "__main__":
    failed = run_tests(a_new_server_finds_everything_in_the_bucket, a_lost_answer_neither_loses_nor_repeats, nothing_is_confirmed_while_the_bucket_is_down,
                       readers_never_wait_and_see_only_what_is_confirmed,
                       an_old_server_cannot_go_on, a_server_without_its_port_leaves_the_bucket_alone, damage_in_the_bucket_is_refused,
                       a_long_log_is_not_read_twice)
    for process in started:
        if process.poll() is None:
            process.kill()
    sys.exit(failed)
