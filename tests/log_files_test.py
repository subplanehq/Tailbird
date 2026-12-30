#!/usr/bin/env python3
"""log_files_test.py KAFKA_PORT HTTP_PORT FOLDER [SERVER]: the log of a durable server shrinks, and loses nothing when it is killed meanwhile."""
import random
from diskless_test import *

MB = 1_000_000
FILE = 1 << 26  # a file that has this much is followed by another
FLAGS = ["--durable", "--cleanup-ms", "200"]
load = build_record_batch([(None, b"x" * MB)])


def files(name):
    return {f.name: f for f in (folder / name).iterdir() if f.name.endswith(".log")}


def used(name):
    return sum(f.stat().st_blocks * 512 for f in (folder / name).iterdir())


def fill(s, topic, count):
    for _ in range(count):
        assert s.ask(API_PRODUCE, 9, encode_produce_request(topic, 0, load), parse_produce_response)[0][0]["error_code"] == 0


def send_keyed(s, topic, *records):
    (part,) = s.ask(API_PRODUCE, 9, encode_produce_request(topic, 0, build_record_batch(records)), parse_produce_response)[0]
    assert part["error_code"] == 0, part
    return part["base_offset"]


def the_log_shrinks():
    """What is still needed is spread over files that are mostly of no use."""
    s = Server("shrinks", *FLAGS)
    s.create("kept", **{"retention.ms": "-1"})
    s.create("newest", **{"cleanup.policy": "compact"})
    s.create("short", **{"retention.bytes": str(20 * MB)})
    kept, newest, most = [], {}, 0
    for turn in range(4):
        s.create(f"gone{turn}")
        for i in range(10):
            kept.append(b"%d %d " % (turn, i) + b"k" * 3000)
            assert s.send("kept", kept[-1]) == len(kept) - 1
            for key in range(5):
                value = b"%d %d" % (turn, i) + b"v" * 20_000
                newest[b"%d" % key] = (send_keyed(s, "newest", (b"%d" % key, value)), value)
        fill(s, f"gone{turn}", 60)
        fill(s, "short", 30)
        s.transaction("kept", b"cancelled", f"t{turn}", False)
        kept.append(None)  # that one and the end of its transaction
        kept.append(None)
        s.ask(API_OFFSET_COMMIT, 8, encode_offset_commit_request("g", -1, "", "kept", 0, len(kept)), parse_offset_commit_response)
        s.delete(f"gone{turn}")
    end = send_keyed(s, "newest", (b"last", b""))
    newest[b"last"] = (end, b"")

    def same():
        rows = s.read("kept")[0]
        assert rows == [(i, v) for i, v in enumerate(kept) if v], f"{len(rows)} messages of {len(kept)} are left"
        assert {k: (o, v) for o, k, v in keyed(s, "newest")[0]} == newest, "a key has another value"
        assert s.committed("g", "kept") == len(kept)
        assert s.first_offset("short") > 0 and len(s.read("short", start=s.first_offset("short"))[0]) >= 19

    same()
    wait_for(lambda: used("shrinks") < 2 * FILE + 40 * MB, f"the log stays at {used('shrinks') / MB:.0f} MB for 360 MB of messages, of which 21 count", 20)
    assert "journal.log" not in files("shrinks"), sorted(files("shrinks"))
    same()
    for _ in range(2):
        s.stop()
        began = time.monotonic()
        s = Server("shrinks", *FLAGS)
        assert time.monotonic() - began < 3
        same()
        assert s.producer()["producer_id"] >= 4
        kept.append(b"after")
        assert s.send("kept", b"after") == len(kept) - 1
        s.ask(API_OFFSET_COMMIT, 8, encode_offset_commit_request("g", -1, "", "kept", 0, len(kept)), parse_offset_commit_response)
    s.stop()


def crashes_while_it_shrinks_lose_nothing():
    rng = random.Random(int(os.environ.get("SEED", "7")))
    s = Server("crashes", *FLAGS)
    s.create("kept", **{"retention.ms": "-1"})
    s.create("short", **{"retention.bytes": str(10 * MB)})
    s.create("keys", **{"cleanup.policy": "compact"})
    confirmed, keys, sizes, first_files = {}, {}, [], set()
    for turn in range(int(os.environ.get("TURNS", "8"))):
        stop = threading.Event()

        def worker(kind):
            c, i = KafkaClient("127.0.0.1", kafka, 20), 0
            try:
                c.connect()
                while not stop.is_set():
                    i += 1
                    if kind < 2:
                        topic, body = "short", load
                    elif kind == 2:
                        value = b"%d %d " % (turn, i) + b"k" * rng.choice([10, 5000, 60_000])
                        topic, body = "kept", build_record_batch([(None, value)])
                    else:
                        key, value = b"%d" % (i % 20), b"%d %d " % (turn, i) + b"v" * 2000
                        topic, body = "keys", build_record_batch([(key, value)])
                        keys.setdefault(key, []).append(value)  # may be there, even if nobody said so
                    (part,) = parse_produce_response(c.request(API_PRODUCE, 9, encode_produce_request(topic, 0, body)))[0]
                    assert part["error_code"] == 0, part
                    if kind == 2:
                        confirmed[part["base_offset"]] = value
                    if kind == 3:
                        keys[key] = [value]
            except (KafkaTransportError, OSError):
                pass

        threads = [threading.Thread(target=worker, args=(k,)) for k in range(4)]
        for t in threads:
            t.start()
        time.sleep(rng.uniform(0.5, 2.5))
        s.process.kill()
        stop.set()
        for t in threads:
            t.join()
        s.stop()
        sizes.append(used("crashes"))
        s = Server("crashes", *FLAGS)
        assert s.process.poll() is None, s.log.read_text()
        first_files.add(min(files("crashes"), key=lambda n: int(n[8:-4] or 0) if "-" in n else 0))
        rows = dict(s.read("kept")[0])
        lost = [o for o, v in confirmed.items() if rows.get(o) != v]
        assert not lost, f"in turn {turn}, {len(lost)} of {len(confirmed)} confirmed messages are lost, the first is {min(lost)}"
        last = {k: v for _, k, v in keyed(s, "keys")[0]}
        assert set(last) >= {k for k, v in keys.items() if len(v) == 1} and all(last[k] in keys[k] for k in last), "a key has another value"
        keys.update({k: [v] for k, v in last.items()})
    s.stop()
    print(f"  {len(confirmed)} messages; MB on disk: {[z // MB for z in sizes]}; first files: {len(first_files)}")
    assert len(first_files) > 2, "no file was ever deleted, so this tested nothing"


def damaged_files_are_refused():
    s = Server("parts", "--durable", "--cleanup-ms", "3600000")
    s.create("t", **{"retention.ms": "-1"})
    fill(s, "t", 150)
    s.send("t", b"end")
    s.stop()
    place = folder / "parts"
    names = sorted(files("parts"))
    assert len(names) == 3, names

    def refused(path, change):
        before = path.read_bytes()
        change(path, before)
        s = Server("parts", "--durable")
        assert s.process.wait(20) == 1 and "damaged" in s.log.read_text(), f"{path.name} was taken"
        path.write_bytes(before)

    (place / "state.saved").unlink(missing_ok=True)  # so that all of the log is read
    middle = place / "journal-1.log"
    refused(middle, lambda p, b: p.unlink())
    refused(middle, lambda p, b: p.write_bytes(b[:-1000]))
    refused(middle, lambda p, b: p.write_bytes(b[:len(b) // 2] + bytes([b[len(b) // 2] ^ 1]) + b[len(b) // 2 + 1:]))
    refused(place / "journal.log", lambda p, b: p.unlink())
    # a file that the server had just begun
    (place / "journal-3.log").write_bytes(b"")
    s = Server("parts", "--durable", "--cleanup-ms", "100")
    assert [len(v) for _, v in s.read("t")[0]] == [MB] * 150 + [3] and len(files("parts")) == 3
    wait_for(lambda: (place / "state.saved").exists(), "the state isn't saved", 20)
    s.stop()
    refused(place / "state.saved", lambda p, b: p.write_bytes(b[:-1] + bytes([b[-1] ^ 1])))
    refused(place / "journal.log", lambda p, b: p.unlink())
    refused(middle, lambda p, b: p.write_bytes(b[:-1000]))
    s = Server("parts", "--durable")
    assert len(s.read("t")[0]) == 151
    s.stop()


if __name__ == "__main__":
    sys.exit(run_tests(the_log_shrinks, crashes_while_it_shrinks_lose_nothing, damaged_files_are_refused))
