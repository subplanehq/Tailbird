#!/usr/bin/env python3
"""cluster_test.py KAFKA_PORT HTTP_PORT FOLDER [SERVER]: runs clusters of three servers, stops some, and checks that nothing confirmed is lost."""
import concurrent.futures, itertools, os, signal, urllib.error, urllib.request
from ports import free_ports
from restart_test import *

servers = []


class Cluster:
    def __init__(self, name, start=(1, 2, 3)):
        self.folder, ports = folder / name, free_ports(9)
        self.folder.mkdir()
        self.kafka, self.http = dict(zip((1, 2, 3), ports)), dict(zip((1, 2, 3), ports[3:]))
        self.spec = ",".join(f"{i}=127.0.0.1:{self.kafka[i]}:{ports[5 + i]}" for i in (1, 2, 3))
        (self.folder / "secret").write_text("a secret for the tests\n")
        self.process = {}
        for i in start:
            self.start(i)

    def start(self, i, secret="secret"):
        out = (self.folder / f"{i}.log").open("a")
        self.process[i] = subprocess.Popen([binary, "start", "--node-id", str(i), "--cluster", self.spec, "--cluster-secret-file", self.folder / secret,
                                            "--http-port", str(self.http[i]), "--data-dir", self.folder / str(i)], stdout=out, stderr=out)
        started.append(self.process[i])

    def kill(self, i):
        process = self.process.pop(i)
        process.kill()
        process.wait()

    def stop(self):
        for i in list(self.process):
            self.kill(i)

    def connect(self, i, timeout=5):
        s = object.__new__(Server)
        s.client = KafkaClient("127.0.0.1", self.kafka[i], timeout)
        s.client.connect()
        return s

    def metadata(self, i, topics=(), create=False):
        s = self.connect(i, 2)
        try:
            return s.ask(API_METADATA, 9, encode_metadata_request(topics, create), parse_metadata_response)
        finally:
            s.client.close()

    def leader(self, among=None, wait=15):
        """The server that serves now, and a connection to it."""
        until = time.monotonic() + wait
        while time.monotonic() < until:
            for i in among or list(self.process):
                try:
                    if self.metadata(i)["controller_id"] == i:
                        s = self.connect(i)
                        s.ask(API_LIST_GROUPS, 4, encode_list_groups_v4_request([]), parse_list_groups_v4_response)
                        return i, s
                except (KafkaTransportError, OSError):
                    pass
            time.sleep(0.05)
        raise AssertionError("no server leads: " + " | ".join((self.folder / f"{i}.log").read_text()[-300:] for i in self.process))

    def ready(self, i):
        try:
            return urllib.request.urlopen(f"http://127.0.0.1:{self.http[i]}/readyz", timeout=2).status == 200
        except OSError:
            return False

    def entries(self, i):
        """The (term, index, content) of every entry in a server's journal."""
        data, at, out = (self.folder / str(i) / "journal.log").read_bytes(), 0, []
        while at + 48 <= len(data) and any(data[at:at + 48]):
            size = int.from_bytes(data[at:at + 4], "little")
            out.append((int.from_bytes(data[at + 16:at + 24], "little"), int.from_bytes(data[at + 24:at + 32], "little"), data[at + 48:at + 48 + size]))
            at += 48 + size
        return out

    def same_everywhere(self):
        wait_for(lambda: all(self.ready(i) for i in self.process), "a server isn't ready")
        wait_for(lambda: all(self.entries(i) == self.entries(1) for i in self.process), "the servers don't have the same log")


def answers(port):
    try:
        socket.create_connection(("127.0.0.1", port), 1).close()
        return True
    except OSError:
        return False


def wait_for(check, message, wait=15):
    until = time.monotonic() + wait
    while not check():
        assert time.monotonic() < until, message
        time.sleep(0.05)


class Senders:
    """Many clients that send, and look for the leader again whenever they lose it."""

    def __init__(self, cluster, topic, count):
        self.cluster, self.topic, self.confirmed, self.over = cluster, topic, [dict() for _ in range(count)], threading.Event()
        self.threads = [threading.Thread(target=self.run, args=(n,)) for n in range(count)]
        for t in self.threads:
            t.start()

    def run(self, n):
        s, i = None, 0
        while not self.over.is_set():
            try:
                if s is None:
                    s = self.cluster.connect(self.look_up(n), 3)
                value = b"%d %d " % (n, i) + b"m" * (20_000 if n % 4 == 0 else 100)
                part = s.ask(API_PRODUCE, 9, encode_produce_request(self.topic, 0, build_record_batch([(None, value)])), parse_produce_response)[0][0]
                assert part["error_code"] == 0, part
                self.confirmed[n][part["base_offset"]] = value
                i += 1
            except (KafkaTransportError, OSError):
                i += 1  # nobody knows whether this one was saved
                if s:
                    s.client.close()
                s = None
                time.sleep(0.05)

    def look_up(self, n):
        for i in itertools.islice(itertools.cycle((1, 2, 3)), n % 3, n % 3 + 3):
            try:
                leader = self.cluster.metadata(i)["controller_id"]
                if leader > 0:
                    return leader
            except (KafkaTransportError, OSError):
                pass
        raise OSError("no leader")

    def total(self):
        return sum(map(len, self.confirmed))

    def more(self, n=200):
        goal = self.total() + n
        wait_for(lambda: self.total() >= goal, "the clients can't go on")

    def stop(self):
        self.over.set()
        for t in self.threads:
            t.join()
        return set().union(*(c.items() for c in self.confirmed))


class Watcher(threading.Thread):
    """Reads all the while, and keeps what it saw: that has to last too."""

    def __init__(self, cluster, topic):
        super().__init__()
        self.cluster, self.topic, self.seen, self.over = cluster, topic, [], threading.Event()
        self.start()

    def run(self):
        while not self.over.is_set():
            try:
                leader = self.cluster.metadata(1 + int(time.monotonic() * 20) % 3)["controller_id"]
                s = self.cluster.connect(leader, 3)
                while not self.over.is_set():
                    body = encode_fetch_request(self.topic, 0, len(self.seen), max_wait_ms=20, max_bytes=1 << 20)
                    (part,) = s.ask(API_FETCH, 12, body, parse_fetch_response)["responses"][0]["partitions"]
                    assert part["error_code"] == 0, part
                    self.seen += [(o, v) for o, _, v in decode_record_batches(part["records"] or b"") if o >= len(self.seen)]
            except (KafkaTransportError, OSError, KeyError):
                time.sleep(0.02)

    def stop(self):
        self.over.set()
        self.join()
        return self.seen


def everyone_knows_the_leader():
    c = Cluster("leader")
    leader, s = c.leader()
    s.create("t")
    s.send("t", b"hello")
    for i in (1, 2, 3):
        wait_for(lambda: c.ready(i), f"server {i} isn't ready")
        m = c.metadata(i, ["t"])
        assert m["controller_id"] == leader and {b["node_id"]: b["port"] for b in m["brokers"]} == c.kafka, m
        (part,) = m["topics"][0]["partitions"]
        assert part["leader_id"] == leader and part["isr_nodes"] == [1, 2, 3], m
        other = c.connect(i)
        found = other.ask(API_FIND_COORDINATOR, 3, encode_find_coordinator_request("g"), parse_find_coordinator_response)
        assert found["port"] == c.kafka[leader], found
        if i != leader:
            wish = f"made-by-{i}"
            c.metadata(i, [wish], True)
            wait_for(lambda: c.metadata(i, [wish])["topics"][0]["error_code"] == 0, "a topic wasn't made")
            try:
                other.send("t", b"to the wrong server")
                raise SystemExit("a server that doesn't lead took a message")
            except KafkaTransportError:
                pass
            request = urllib.request.Request(f"http://127.0.0.1:{c.http[i]}/api/topics", b'{"name":"x"}', {"Content-Type": "application/json"})
            try:
                urllib.request.urlopen(request, timeout=3)
                raise SystemExit("a server that doesn't lead took a change over HTTP")
            except urllib.error.HTTPError as e:
                assert e.code == 503, e
    assert s.read("t")[0] == [(0, b"hello")]
    c.same_everywhere()
    c.stop()


def losing_the_leader_loses_nothing():
    c = Cluster("kill")
    _, s = c.leader()
    s.create("t")
    senders, watcher, gaps = Senders(c, "t", 24), Watcher(c, "t"), []
    for _ in range(3):
        senders.more()
        old, _ = c.leader()
        c.kill(old)
        start = time.monotonic()
        c.leader()
        gaps.append(time.monotonic() - start)
        senders.more()
        c.start(old)
    confirmed, seen = senders.stop(), watcher.stop()
    _, s = c.leader()
    kept = s.read("t")[0]
    lost = confirmed - set(kept)
    assert not lost, f"{len(lost)} of {len(confirmed)} confirmed messages are lost"
    assert len(seen) > 100 and seen == kept[:len(seen)], "a client read messages that did not last"
    c.same_everywhere()
    c.stop()
    print(f"    {len(confirmed)} messages, a new leader after {', '.join(f'{g:.1f}' for g in gaps)} s")


def a_leader_that_comes_back_gives_in():
    """The leader stands still while the others go on without it, so it wakes up with requests that nobody confirmed."""
    c = Cluster("freeze")
    old, s = c.leader()
    s.create("t")
    s.send("t", b"before")
    senders = Senders(c, "t", 12)
    senders.more()
    c.process[old].send_signal(signal.SIGSTOP)
    others = [i for i in (1, 2, 3) if i != old]
    new, _ = c.leader(others)
    senders.more()
    c.process[old].send_signal(signal.SIGCONT)
    try:
        s.send("t", b"to the old leader")
        raise SystemExit("the old leader confirmed a message")
    except KafkaTransportError:
        pass
    senders.more()
    confirmed = senders.stop()
    _, s = c.leader()
    assert confirmed <= set(s.read("t")[0]), "a confirmed message is lost"
    c.same_everywhere()
    c.stop()


def one_of_three_confirms_nothing():
    c = Cluster("minority")
    leader, s = c.leader()
    s.create("t")
    s.send("t", b"kept")
    others = [i for i in (1, 2, 3) if i != leader]
    for i in others:
        c.kill(i)
    s.client.timeout = 4
    try:
        s.send("t", b"alone")
        raise SystemExit("one server of three confirmed a message")
    except (KafkaTransportError, OSError):
        pass
    c.start(others[0])
    _, s = c.leader()
    s.send("t", b"two are enough")
    values = [v for _, v in s.read("t")[0]]
    assert values[0] == b"kept" and values[-1] == b"two are enough", values
    c.stop()


def a_late_server_catches_up():
    c = Cluster("late", start=(1, 2))
    _, s = c.leader()
    s.create("t")
    sent = [b"%d " % (i % 5) * 150_000 for i in range(150)]  # few different ones, as Python takes long for their checksums
    for value in sent:
        s.send("t", value, base_timestamp=1)
    s.transaction("t", b"committed", "x", True)
    s.ask(API_OFFSET_COMMIT, 8, encode_offset_commit_request("g", -1, "", "t", 0, 77), parse_offset_commit_response)
    before = c.entries(1)
    c.start(3)
    wait_for(lambda: c.ready(3), "the late server isn't ready")
    assert c.entries(3)[:len(before)] == before, "a server says it is ready but lacks messages"
    c.same_everywhere()
    old, _ = c.leader()
    c.kill(old)
    _, s = c.leader()
    assert [v for _, v in s.read("t")[0]] == sent + [b"committed"] and s.committed("g", "t") == 77
    c.stop()


def strangers_stay_out():
    c = Cluster("secret", start=(1, 2))
    _, s = c.leader()
    s.create("t")
    (c.folder / "other").write_text("another secret entirely")
    c.start(3, "other")
    wait_for(lambda: answers(c.http[3]), "the third server didn't start")
    for port in map(int, re.findall(r":(\d+)(?:,|$)", c.spec)):
        with socket.create_connection(("127.0.0.1", port), 2) as noise:
            noise.sendall(os.urandom(500))
    time.sleep(1.5)
    assert not c.ready(3) and c.entries(3) == [], "a server with another secret joined"
    s.send("t", b"undisturbed")
    c.stop()
    # and its folder can't be used alone, nor the other way round
    alone = subprocess.run([binary, "start", "--port", str(kafka), "--http-port", str(web_port), "--durable", "--data-dir", c.folder / "1"], capture_output=True, text=True, timeout=10)
    assert alone.returncode == 1 and "belongs to a cluster" in alone.stdout, alone


def a_crowd_does_not_keep_servers_apart():
    c = Cluster("crowd")
    _, s = c.leader()
    s.create("t")
    crowd = Crowd([int(p) for p in re.findall(r":(\d+)(?:,|$)", c.spec)])
    time.sleep(1)
    sent = []
    for i in (1, 2, 3):
        c.kill(i)
        _, s = c.leader()
        sent.append(b"without %d" % i)
        s.send("t", sent[-1])
        c.start(i)
        wait_for(lambda: c.ready(i), "a server can't get back to the others")
    _, s = c.leader()
    assert [v for _, v in s.read("t")[0]] == sent
    crowd.leave()
    assert crowd.lost > 0, "nobody was sent away"
    c.stop()


if __name__ == "__main__":
    # each has its own servers, and mostly waits
    with concurrent.futures.ThreadPoolExecutor() as pool:
        failed = list(pool.map(run_tests, (everyone_knows_the_leader, losing_the_leader_loses_nothing, a_leader_that_comes_back_gives_in,
                                           one_of_three_confirms_nothing, a_late_server_catches_up, strangers_stay_out, a_crowd_does_not_keep_servers_apart)))
    sys.exit(any(failed))
