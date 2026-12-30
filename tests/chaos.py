#!/usr/bin/env python3
"""chaos.py SECONDS SERVERS FOLDER SERVER [S0]: servers on one bucket are killed, stopped and started while clients write and read.

With the program S0 the bucket is a real s0, or with MACHINES=3 a cluster of them, which are killed and started too. Afterwards nothing that was
confirmed may be missing, changed or there twice."""
import collections, os, random, signal, sys, types

seconds, count, place, program, *s0 = sys.argv[1:]
sys.argv = [sys.argv[0], "1", "2", place, program]
from many_servers_test import *

random.seed(int(os.environ.get("SEED", "1")))


machines = int(os.environ.get("MACHINES", "1"))


class RealBucket:
    """A bucket in a real s0. With MACHINES=3 it is a cluster of them, and each server uses the s0 of its own machine."""

    def __init__(self):
        os.environ.update(AWS_ACCESS_KEY_ID="admin", AWS_SECRET_ACCESS_KEY="change-this")
        self.ports, self.inside = free_ports(machines), free_ports(machines)
        self.processes = [self.run(i) for i in range(machines)]
        for port in self.ports:
            wait_for(lambda: listens(port), "s0 doesn't start", 30)
        wait_for(lambda: subprocess.run(["curl", "-sf", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "admin:change-this", "-X", "PUT", self.at(0).url + "/box"]).returncode == 0,
                 "s0 doesn't make a bucket", 30)

    def at(self, i):
        return types.SimpleNamespace(url=f"http://127.0.0.1:{self.ports[i % machines]}")

    def run(self, i):
        data = folder / f"s0-{i}"
        data.mkdir(exist_ok=True)
        names = ",".join(f"m{k}=127.0.0.1:{p}" for k, p in enumerate(self.inside))
        inside = ["--internal", f"127.0.0.1:{self.inside[i]}", "--name", f"m{i}", "--bootstrap", names] if machines > 1 else []
        process = subprocess.Popen([s0[0], "server", "--data", str(data), "--listen", f"127.0.0.1:{self.ports[i]}", *inside], stdout=(folder / f"s0-{i}.log").open("a"), stderr=subprocess.STDOUT,
                                   env={**os.environ, "MINIO_ROOT_USER": "admin", "MINIO_ROOT_PASSWORD": "change-this", "S0_BOOTSTRAP_SECRET": "a secret only for these tests"})
        started.append(process)
        return process

    def kill(self, i):
        self.processes[i].kill()
        self.processes[i].wait()

    def start(self, i):
        self.processes[i] = self.run(i)


store = RealBucket() if s0 else Bucket()
near = store.at if s0 else lambda i: store
flags = ["--cleanup-ms", "300"]
nodes = [Node(near(i), f"n{i}-0", *flags) for i in range(int(count))]
nodes[0].ask(API_CREATE_TOPICS, 5, encode_create_topics_request([("t", 4, 1), ("once", 1, 1), ("heavy", 1, 1)]), parse_create_topics_response)
end, lock = threading.Event(), threading.Lock()
confirmed, seen, waits, problems = [{} for _ in range(4)], [{} for _ in range(4)], [], []


def client():
    c = KafkaClient("127.0.0.1", random.choice(nodes).port, 10)
    c.connect()
    return c


def forever(work):
    """Runs work(connection) again and again, with a new connection after each failure."""
    c = None
    while not end.is_set():
        try:
            c = c or client()
            work(c)
        except (KafkaTransportError, OSError):
            c = c and c.close()
            time.sleep(0.02)
        except Exception as e:
            problems.append(repr(e)[:300])
            end.set()


def sender(n):
    state = {"i": 0, "last": time.monotonic()}

    def work(c):
        state["i"] += 1
        p, value = random.randrange(4), b"%d-%d " % (n, state["i"]) + b"v" * random.choice([10, 1000, 50_000, 200_000 if n == 0 else 10])
        (part,) = parse_produce_response(c.request(API_PRODUCE, 9, encode_produce_request("t", p, build_record_batch([(None, value)]))))[0]
        if part["error_code"]:
            return time.sleep(0.02)
        with lock:
            assert part["base_offset"] not in confirmed[p], f"offset {part['base_offset']} was confirmed twice"
            confirmed[p][part["base_offset"]] = value
            waits.append(time.monotonic() - state["last"])
        state["last"] = time.monotonic()
    forever(work)


heavy, batches = {}, [(v, build_record_batch([(None, v)])) for v in (b"%d" % i * 900_000 for i in range(5))]


def heavy_sender(n):
    """Sends large messages in bursts. While it does, the servers upload what they get themselves."""
    state = {"i": n}

    def work(c):
        if time.monotonic() % 4 > 1.5:
            return time.sleep(0.05)
        state["i"] += 1
        value, batch = batches[state["i"] % len(batches)]
        (part,) = parse_produce_response(c.request(API_PRODUCE, 9, encode_produce_request("heavy", 0, batch)))[0]
        if part["error_code"]:
            return time.sleep(0.02)
        with lock:
            assert part["base_offset"] not in heavy, f"offset {part['base_offset']} was confirmed twice"
            heavy[part["base_offset"]] = value
        time.sleep(0.01)
    forever(work)


def once_sender():
    """Sends numbered messages as an idempotent producer, and repeats each until it is confirmed."""
    state = {"i": 0, "id": None}

    def work(c):
        if state["id"] is None:
            r = parse_init_producer_id_response(c.request(API_INIT_PRODUCER_ID, 4, encode_init_producer_id_request(None)))
            state["id"] = {"producer_id": r["producer_id"], "producer_epoch": r["producer_epoch"]}
        batch = build_record_batch([(None, b"%d" % state["i"])], base_sequence=state["i"], **state["id"])
        (part,) = parse_produce_response(c.request(API_PRODUCE, 9, encode_produce_request("once", 0, batch)))[0]
        if part["error_code"] in (0, 46):
            state["i"] += 1
        else:
            assert part["error_code"] in (3, 5, 6, 7, 56), part
    forever(work)
    once.append(state["i"])


def reader(p):
    state = {"at": 0}

    def work(c):
        (part,) = parse_fetch_response(c.request(API_FETCH, 12, encode_fetch_request("t", p, state["at"], max_wait_ms=50, max_bytes=4 << 20)))["responses"][0]["partitions"]
        if part["error_code"]:
            assert part["error_code"] in (3, 5, 6, 56), part
            return time.sleep(0.05)
        for offset, _, value in decode_record_batches(part["records"] or b""):
            if offset >= state["at"]:
                assert offset == state["at"], f"a reader got offset {offset} after {state['at'] - 1}"
                assert seen[p].setdefault(offset, value) == value, "a message changed after somebody read it"
                state["at"] = offset + 1
    forever(work)


once = []
threads = [threading.Thread(target=sender, args=(n,)) for n in range(12)] + [threading.Thread(target=reader, args=(n % 4,)) for n in range(8)] + [threading.Thread(target=once_sender)] + [threading.Thread(target=heavy_sender, args=(n,)) for n in range(8)]
for t in threads:
    t.start()
events, until, births = collections.Counter(), time.monotonic() + float(seconds), 0
while time.monotonic() < until and not end.is_set():
    time.sleep(random.uniform(0.2, 1.5))
    i = random.randrange(len(nodes))
    what = random.choice(["kill", "kill the leader", "stop", "stop the leader", "store"] + (["machine", "freeze a store"] if machines > 1 else []))
    if "leader" in what:
        i = next((k for k, n in enumerate(nodes) if n.leads()), i)
    n = nodes[i]
    events[what] += 1
    if what.startswith("kill"):
        n.process.kill()
        n.process.wait()
        births += 1
        time.sleep(random.uniform(0, 0.5))
        nodes[i] = Node(near(i), f"n{i}-{births}", *flags, wait=False)
    elif what.startswith("stop"):
        n.process.send_signal(signal.SIGSTOP)
        time.sleep(random.uniform(0.1, 6))
        n.process.send_signal(signal.SIGCONT)
    elif what == "machine":  # the server and its store
        store.kill(i % machines)
        n.process.kill()
        n.process.wait()
        time.sleep(random.uniform(0, 4))
        store.start(i % machines)
        births += 1
        nodes[i] = Node(near(i), f"n{i}-{births}", *flags, wait=False)
    elif what == "freeze a store":
        process = store.processes[i % machines]
        process.send_signal(signal.SIGSTOP)
        time.sleep(random.uniform(0.1, 6))
        process.send_signal(signal.SIGCONT)
    elif s0:
        store.kill(i % machines)
        time.sleep(random.uniform(0, 3))
        store.start(i % machines)
    else:
        store.lose = 3
        store.down = random.random() < 0.5
        time.sleep(random.uniform(0, 2))
        store.down = False
    for n in nodes:
        if n.process.poll() is not None:
            problems.append(f"{n.name} ended: " + n.log.read_text()[-300:])
            end.set()
end.set()
for t in threads:
    t.join(30)
for n in nodes:
    n.wait()
wait_for(lambda: sum(n.leads() for n in nodes) == 1, "there isn't one leader", 20)


def everything(n, topic, p):
    out = {}
    while True:
        (part,) = n.ask(API_FETCH, 12, encode_fetch_request(topic, p, len(out), max_wait_ms=0, max_bytes=8 << 20, partition_max_bytes=8 << 20), parse_fetch_response)["responses"][0]["partitions"]
        assert part["error_code"] == 0, part
        new = [(o, v) for o, _, v in decode_record_batches(part["records"] or b"") if o >= len(out)]
        if not new:
            return out
        out.update(new)


time.sleep(0.5)
for p in range(4):
    all_nodes = [everything(n, "t", p) for n in nodes]
    assert all(a == all_nodes[0] for a in all_nodes), "the servers don't agree"
    assert list(all_nodes[0]) == list(range(len(all_nodes[0]))), "offsets have gaps"
    lost = [o for o, v in confirmed[p].items() if all_nodes[0].get(o) != v]
    assert not lost, f"{len(lost)} confirmed messages are lost or changed: {lost[:5]}"
    assert seen[p].items() <= all_nodes[0].items(), "somebody read a message that is gone"
got = everything(random.choice(nodes), "heavy", 0)
assert all(got.get(o) == v for o, v in heavy.items()), "a large message is lost or changed"
got = list(everything(nodes[0], "once", 0).values())
assert got[:once[0]] == [b"%d" % i for i in range(once[0])] and len(got) <= once[0] + 1, "a repeated message is there twice, or one is missing"
assert not problems, problems
waits.sort()
print(f"ok: {sum(map(len, confirmed))} messages confirmed, {sum(map(len, seen))} read, {once[0]} sent exactly once, {len(heavy)} large ones; "
      + ("" if s0 else f"objects uploaded by servers that don't lead: {len({k for _, k, _ in store.log if re.match('here/data/[0-9a-f]+-s', k)})}; ") + f"events: {dict(events)}; "
      f"wait for a confirmation: median {waits[len(waits) // 2] * 1000:.0f} ms, longest {waits[-1]:.1f} s")
for process in started:
    if process.poll() is None:
        process.kill()
