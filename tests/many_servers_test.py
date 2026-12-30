#!/usr/bin/env python3
"""many_servers_test.py KAFKA_PORT HTTP_PORT FOLDER [SERVER]: several servers on one bucket, each of which takes everything."""
import base64, http.client, json, os, signal, sys
from bucket import Bucket
from restart_test import *
from diskless_test import free_ports, no_files, wait_for

os.environ.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="a test key")


class Node(Server):
    """One of several servers. `wait=False` leaves it to the caller to wait until it answers."""

    def __init__(self, store, name, *flags, flush=5, uploads=512, wait=True):
        self.name, self.port, self.web = name, *free_ports(2)
        self.log = folder / f"{name}.log"
        self.process = subprocess.Popen([binary, "start", "--port", str(self.port), "--http-port", str(self.web), "--data-dir", folder / name,
                                         "--bucket", "s3://box/here", "--s3-endpoint", store.url, "--flush-ms", str(flush), "--own-uploads-kb", str(uploads), *flags],
                                        stdout=self.log.open("w"), stderr=subprocess.STDOUT)
        started.append(self.process)
        self.client = KafkaClient("127.0.0.1", self.port, 20)
        if wait:
            self.wait()

    def wait(self):
        wait_for(self.answers, f"{self.name} doesn't answer: " + self.log.read_text())

    def answers(self):
        assert self.process.poll() is None, f"{self.name} ended: " + self.log.read_text()
        try:
            self.client.close()
            self.client.connect()
            self.metadata()
            return True
        except (KafkaTransportError, OSError):
            return False

    def metadata(self, *topics):
        return self.ask(API_METADATA, 9, encode_metadata_request(topics), parse_metadata_response)

    def servers(self):
        return {b["port"] for b in self.metadata()["brokers"]}

    def leads(self):
        return self.log.read_text().count("this server leads now") > self.log.read_text().count("another server leads now")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()


def group(store, *names, **settings):
    """The first of them leads."""
    nodes = [Node(store, name, **settings) for name in names]
    wait_for(lambda: all(n.servers() == {m.port for m in nodes} for n in nodes), "the servers don't find each other")
    assert [n.leads() for n in nodes] == [True] + [False] * (len(nodes) - 1)
    return nodes


def values(n, topic="t"):
    """What the topic holds, or nothing if the server is still catching up."""
    try:
        return [v for _, v in n.read(topic)[0]]
    except (AssertionError, KafkaTransportError, OSError):
        return None


def stop(nodes):
    for n in nodes:
        n.stop()
        no_files(n.name)


def every_server_takes_everything():
    store = Bucket()
    nodes = group(store, "a", "b", "c")
    nodes[1].create("t")
    sent = []
    for i in range(60):
        n = nodes[i % 3]
        sent.append(b"%d " % i + (b"x" * 200_000 if i % 10 == 0 else b""))
        assert n.send("t", sent[-1]) == i
        assert n.read("t", start=i)[0] == [(i, sent[-1])], "a client can't read what was just confirmed to it"
    for n in nodes:
        wait_for(lambda: values(n) == sent, "the servers don't agree")
    for i, n in enumerate(nodes):
        n.transaction("t", b"cancelled", f"no{i}", False)
        n.transaction("t", b"committed %d" % i, f"yes{i}", True)
        n.ask(API_OFFSET_COMMIT, 8, encode_offset_commit_request(f"g{i}", -1, "", "t", 0, 40 + i), parse_offset_commit_response)
    ids = {n.producer()["producer_id"] for n in nodes for _ in range(5)}
    assert len(ids) == 15, "a producer ID was given out twice"
    results = [n.read("t") for n in nodes]
    wait_for(lambda: [n.read("t") for n in nodes] == [nodes[0].read("t")] * 3, "the servers don't agree")
    assert len(results[0][1]) == 3 and [v for _, v in nodes[2].read("t")[0]] [-1] == b"committed 2"
    for n in nodes:
        assert [n.committed(f"g{i}", "t") for i in range(3)] == [40, 41, 42]
    stop(nodes)


def partitions_are_spread_over_the_servers():
    store = Bucket()
    nodes = [Node(store, "z1", "--zone", "one"), Node(store, "z2", "--zone", "two"), Node(store, "z3", "--zone", "two")]
    wait_for(lambda: all(len(n.servers()) == 3 for n in nodes), "the servers don't find each other")
    nodes[2].ask(API_CREATE_TOPICS, 5, encode_create_topics_request([("wide", 12, 1)]), parse_create_topics_response)

    def homes(n):
        m = n.metadata("wide")
        ports = {b["node_id"]: b["port"] for b in m["brokers"]}
        return [ports[p["leader_id"]] for p in sorted(m["topics"][0]["partitions"], key=lambda p: p["partition_index"])]

    wait_for(lambda: homes(nodes[0]) == homes(nodes[1]) == homes(nodes[2]), "the servers name different ones")
    assert sorted(homes(nodes[0]).count(n.port) for n in nodes) == [4, 4, 4]
    for zone, there in (("one", {nodes[0].port}), ("two", {nodes[1].port, nodes[2].port}), ("elsewhere", {n.port for n in nodes})):
        for n in nodes:
            n.client.client_id = f"app,zone={zone}"
            assert set(homes(n)) == there
    # one that is gone is not named any more
    nodes[1].stop()
    for n in (nodes[0], nodes[2]):
        n.client.client_id = "app"
        wait_for(lambda: set(homes(n)) == {nodes[0].port, nodes[2].port}, "a server that is gone is still named")
    nodes[0].stop()
    nodes[2].stop()


def waiting_fetches_hear_at_once_everywhere():
    nodes = group(Bucket(), "h1", "h2", flush=0)
    nodes[0].create("t")
    nodes[0].send("t", b"first")
    wait_for(lambda: values(nodes[1]) == [b"first"], "the other server doesn't have the message")
    for sender in nodes:
        for reader in nodes:
            hears_at_once(sender, reader)
            wait_for(lambda: values(nodes[0]) == values(nodes[1]), "the servers don't agree")
    stop(nodes)


def answers_keep_their_order():
    """A connection sends many requests at once: some are for the leader, others the server answers itself."""
    store = Bucket()
    nodes = group(store, "o1", "o2")
    nodes[1].create("t")
    nodes[1].send("t", b"first")
    c = nodes[1].client
    want = []
    for i in range(120):
        kind = i % 4
        if kind == 0:
            c.send(API_PRODUCE, 9, encode_produce_request("t", 0, build_record_batch([(None, b"%d" % i * 1000)])))
        elif kind == 1:
            c.send(API_FETCH, 12, encode_fetch_request("t", 0, 0, max_wait_ms=0))
        elif kind == 2:
            c.send(API_PRODUCE, 9, encode_produce_request("t", 0, build_record_batch([(None, b"no answer")]), acks=0))
            continue
        else:
            c.send(API_METADATA, 9, encode_metadata_request(["t"]))
        want.append(c._correlation_id)
    got = []
    for _ in want:
        size = int.from_bytes(c._recv_exact(4), "big")
        got.append(int.from_bytes(c._recv_exact(size)[:4], "big"))
    assert got == want, "answers came in another order"
    # what expects no answer arrives too, in its place
    wait_for(lambda: len(nodes[1].read("t")[0]) == 61, "messages without an answer were lost")
    values = [v for _, v in nodes[0].read("t")[0]]
    assert [v for v in values if v != b"no answer"] == [b"first"] + [b"%d" % i * 1000 for i in range(0, 120, 4)] and values[2] == b"no answer"
    stop(nodes)


def the_leader_dies_under_load():
    store = Bucket()
    store.delay = 0.005
    nodes = group(store, "l1", "l2", "l3")
    nodes[0].create("t")
    confirmed, end, gaps = [set() for _ in range(30)], threading.Event(), []

    def send(n):
        i, c, last = 0, None, time.monotonic()
        while not end.is_set():
            port = nodes[(n + i) % 3].port
            try:
                c = KafkaClient("127.0.0.1", port, 10)
                c.connect()
                while not end.is_set():
                    i += 1
                    value = b"%d %d " % (n, i) + b"m" * (20_000 if n % 5 == 0 else 100)
                    (part,) = parse_produce_response(c.request(API_PRODUCE, 9, encode_produce_request("t", 0, build_record_batch([(None, value)]))))[0]
                    assert part["error_code"] == 0, part
                    confirmed[n].add((part["base_offset"], value))
                    gaps.append(time.monotonic() - last)
                    last = time.monotonic()
            except (KafkaTransportError, OSError):
                i += 1
                time.sleep(0.02)
            finally:
                c.close()

    threads = [threading.Thread(target=send, args=(n,)) for n in range(len(confirmed))]
    for t in threads:
        t.start()
    for _ in range(2):  # the second time, only one is left
        time.sleep(1)
        lead = next(n for n in nodes if n.process.poll() is None and n.leads())
        lead.process.kill()
        lead.process.wait()
        alive = [n for n in nodes if n.process.poll() is None]
        wait_for(lambda: any(n.leads() for n in alive), "nobody took over")
    time.sleep(1)
    end.set()
    for t in threads:
        t.join()
    everything = set().union(*confirmed)
    assert len(everything) > 300, len(everything)
    got = alive[0].read("t")[0]
    assert [o for o, _ in got] == list(range(len(got))), "offsets have gaps"
    assert everything <= set(got), "a confirmed message is lost"
    assert max(gaps) < 4, f"a client had to wait {max(gaps):.1f} s"
    print(f"   the longest wait of a sender while the leader died twice: {max(gaps) * 1000:.0f} ms")
    stop(nodes)


def a_silent_leader_is_replaced_and_follows():
    store = Bucket()
    nodes = group(store, "s1", "s2", "s3")
    nodes[0].create("t")
    nodes[1].send("t", b"one")
    nodes[0].process.send_signal(signal.SIGSTOP)
    wait_for(lambda: nodes[1].leads() or nodes[2].leads(), "nobody took over")
    wait_for(lambda: nodes[1].answers() and nodes[1].servers() == nodes[2].servers() == {nodes[1].port, nodes[2].port}, "the others don't find each other")
    assert nodes[1].send("t", b"two") == 1 and nodes[2].answers() and nodes[2].send("t", b"three") == 2
    nodes[0].process.send_signal(signal.SIGCONT)
    wait_for(lambda: len(nodes[0].servers()) == 3 if nodes[0].answers() else False, "the old leader doesn't come back")
    assert not nodes[0].leads()
    assert nodes[0].send("t", b"four") == 3
    for n in nodes:
        assert [v for _, v in n.read("t")[0]] == [b"one", b"two", b"three", b"four"]
    stop(nodes)


def many_start_at_once_and_one_leads():
    store = Bucket()
    nodes = [Node(store, f"m{i}", wait=False) for i in range(6)]
    for n in nodes:
        n.wait()
    wait_for(lambda: all(len(n.servers()) == 6 for n in nodes), "the servers don't find each other")
    assert sum(n.leads() for n in nodes) == 1
    nodes[3].create("t")
    for i, n in enumerate(nodes):
        assert n.send("t", b"%d" % i) == i
    wait_for(lambda: all(len(n.read("t")[0]) == 6 for n in nodes), "the servers don't agree")
    stop(nodes)


def logins_and_rights_hold_on_every_server():
    store = Bucket()
    login = ["--sasl-user", "ada:right", "--require-auth"]
    nodes = [Node(store, "p1", *login, wait=False), Node(store, "p2", *login, wait=False)]
    time.sleep(1)

    def enter(n, password):
        n.client.close()
        n.client.connect()
        n.client.request(17, 1, b"\0\5PLAIN")  # SaslHandshake, then SaslAuthenticate
        login = b"\0ada\0" + password
        return n.client.request(36, 0, len(login).to_bytes(4, "big") + login).read_i16()

    for n in nodes:
        n.client.connect()
        try:
            n.metadata()
            raise AssertionError("a client without a login was served")
        except (KafkaTransportError, OSError):
            pass
        assert enter(n, b"wrong") != 0 and enter(n, b"right") == 0
    follower = nodes[1] if nodes[0].leads() else nodes[0]
    follower.create("t")
    assert follower.send("t", b"with a login") == 0
    stop(nodes)


class Asker:
    """A client that logs in, sends requests in their old and simple form, and looks at the error in the answer."""

    def __init__(self, node, user, password="right"):
        self.client = KafkaClient("127.0.0.1", node.port, 20)
        self.client.connect()
        login = f"\0{user}\0{password}".encode()
        self.client.request(17, 1, b"\0\5PLAIN")
        assert self.client.request(36, 0, len(login).to_bytes(4, "big") + login).read_i16() == 0

    def error(self, key, version, body, at):
        r = self.client.request(key, version, body)
        r._take(at)
        return r.read_i16()


def short(*values):
    """Strings and lists as they are in old versions; (size, number) is a number."""
    out = b""
    for v in values:
        if isinstance(v, tuple):
            out += v[1].to_bytes(v[0], "big", signed=True)
        elif isinstance(v, list):
            out += len(v).to_bytes(4, "big") + b"".join(short(*x) for x in v)
        else:
            out += b"\xff\xff" if v is None else len(v).to_bytes(2, "big") + v.encode()
    return out


def requests(topic, group, txn):
    """One of every request that needs a right: its name, key, version, body, where the error is, and the error without the right."""
    n, rule = len(topic), ((1, 2), topic + "3", (1, 3), "User:bob", "*", (1, 2), (1, 3))
    part = [((4, 0),)]
    commit = [((4, 0), (8, 1), "")]
    who = (txn, (8, 1), (2, 0))
    return [
        ("read offsets", 2, 1, short((4, -1), [(topic, [((4, 0), (8, -1))])]), 14 + n, 29),
        ("find a group", 10, 0, short(group), 0, 30),
        ("join", 11, 2, short(group, (4, 9000), (4, 9000), "", "consumer", [("range", (4, 0))]), 4, 30),
        ("heartbeat", 12, 1, short(group, (4, 1), "m"), 4, 30),
        ("leave", 13, 1, short(group, "m"), 4, 30),
        ("sync", 14, 1, short(group, (4, 1), "m", []), 4, 30),
        ("commit", 8, 2, short(group, (4, -1), "", (8, -1), [(topic, commit)]), 14 + n, None),
        ("read commits", 9, 1, short(group, [(topic, part)]), 24 + n, None),
        ("describe a group", 15, 0, short([(group,)]), 4, 30),
        ("delete a group", 42, 0, short([(group,)]), 10 + len(group), 30),
        ("forget commits", 47, 0, short(group, [(topic, part)]), 0, 30),
        ("create a topic", 19, 0, short([(topic + "2", (4, 1), (2, 1), [], [])], (4, 9000)), 7 + n, 29),
        ("delete a topic", 20, 0, short([(topic + "2",)], (4, 9000)), 7 + n, 29),
        ("delete messages", 21, 0, short([(topic, [((4, 0), (8, 0))])], (4, 9000)), 26 + n, 29),
        ("add partitions", 37, 0, short([(topic, (4, 1), (4, -1))], (4, 9000), (1, 1)), 10 + n, 29),
        ("read settings", 32, 0, short([((1, 2), topic, (4, -1))]), 8, 29),
        ("change settings", 44, 0, short([((1, 2), topic, [("retention.ms", (1, 0), "100000000")])], (1, 1)), 8, 29),
        ("replace settings", 33, 0, short([((1, 2), topic, [("retention.ms", "100000000")])], (1, 1)), 8, 29),
        ("epochs", 23, 0, short([(topic, [((4, 0), (4, 0))])]), 10 + n, 29),
        ("transaction", 22, 0, short(txn, (4, 9000)), 4, 53),
        ("add to a transaction", 24, 0, short(*who, [(topic, part)]), 18 + n, None),
        ("add commits to it", 25, 0, short(*who, group), 4, None),
        ("commit in it", 28, 0, short(txn, group, (8, 1), (2, 0), [(topic, commit)]), 18 + n, None),
        ("end it", 26, 0, short(*who, (1, 1)), 4, 53),
        ("list rules", 29, 1, short((1, 1), None, (1, 1), None, None, (1, 1), (1, 1)), 4, 31),
        ("make a rule", 30, 1, short([rule]), 8, 31),
        ("delete rules", 31, 1, short([((1, 2), topic + "3", (1, 3), "User:bob", None, (1, 1), (1, 1))]), 8, 31),
        ("elect", 43, 1, short((1, 0), [(topic, part)], (4, 9000)), 4, 31),
        ("quotas", 48, 0, short([], (1, 0)), 4, 31),
        ("change quotas", 49, 0, short([([("client-id", "c")], [("producer_byte_rate", (8, 0), (1, 1))])], (1, 1)), 8, 31),
        ("disks", 35, 1, short([(topic, part)]), 8, None),
    ]


def rule(kind, name, operation, who="User:bob", host="*", allow=True, pattern=3):
    return short([((1, kind), name, (1, pattern), who, host, (1, operation), (1, 3 if allow else 2))])


def passwords(user):
    return encode_alter_user_scram_credentials_v0_request([], [(user, 1, 4096, b"salt", b"p" * 32)])


READ, WRITE, TOPIC, GROUP = 3, 4, 2, 3


def users_may_only_do_what_rules_allow():
    store = Bucket()
    login = ["--sasl-user", "root:right", "--sasl-user", "bob:right", "--sasl-user", "eve:right", "--require-auth", "--admin", "root"]
    nodes = [Node(store, "u1", *login, wait=False), Node(store, "u2", *login, wait=False)]
    def together(n):
        try:
            return len(parse_metadata_response(Asker(n, "root").client.request(API_METADATA, 9, encode_metadata_request([])))["brokers"]) == 2
        except (KafkaTransportError, OSError):
            return False
    wait_for(lambda: all(map(together, nodes)), "the servers don't find each other")
    log_in = lambda n, *user: Asker(n, *user)
    for turn, n in enumerate(sorted(nodes, key=lambda n: not n.leads())):  # the leader, then one that passes requests on
        root, bob, eve = (log_in(n, u) for u in ("root", "bob", "eve"))
        topic, group, txn = f"secret{turn}", f"theirs{turn}", f"sale{turn}"
        got = root.error(19, 0, short([(topic, (4, 1), (2, 1), [], [])], (4, 9000)), 6 + len(topic))
        assert got == 0, got
        wrong = []
        for who in (bob, eve):
            for name, key, version, body, at, error in requests(topic, group, txn):
                if name != "disks":
                    got = who.error(key, version, body, at)
                    wrong += [(name, got)] if (got != error if error else got not in (29, 30, 53)) else []
        assert not wrong, f"allowed without a right, or refused in another way: {wrong}"
        ask = lambda who, key, version, body, parse: parse(who.client.request(key, version, body))
        for who, error in ((bob, 31), (root, 0)):
            got = ask(who, 51, 0, passwords("eve2"), parse_alter_user_scram_credentials_v0_response)
            assert got["results"][0]["error_code"] == error, "anybody can change passwords" if error else got
            got = ask(who, API_PRODUCE, 9, encode_produce_request(topic, 0, build_record_batch([(None, b"x")])), parse_produce_response)[0][0]
            assert got["error_code"] == (29 if error else 0), got
        for name, key, version, body, at, _ in requests(topic, group, txn):
            got = root.error(key, version, body, at)
            assert got not in (29, 30, 31, 53), f"an administrator may not {name}"
        topics = lambda who, *names: {t["name"]: t["error_code"] for t in ask(who, API_METADATA, 9, encode_metadata_request(names) if names else b"\0" * 5, parse_metadata_response)["topics"]}
        assert topics(bob, topic) == {topic: 29} and topic in topics(root), (topics(bob, topic), topics(root))

        # rules take effect, everywhere, and only for what they are about
        for body in (rule(TOPIC, f"open{turn}", READ), rule(TOPIC, f"open{turn}", WRITE), rule(GROUP, "bobs", READ, pattern=4), rule(TOPIC, "far", READ, host="10.1.2.3"), rule(TOPIC, "near", READ, host="127.0.0.1")):
            assert root.error(30, 1, body, 8) == 0
        for name in (f"open{turn}", "far", "near"):
            root.error(19, 0, short([(name, (4, 1), (2, 1), [], [])], (4, 9000)), 6 + len(name))
        for m in nodes:
            b = log_in(m, "bob")
            wait_for(lambda: topics(b, f"open{turn}") == {f"open{turn}": 0}, "the rule isn't everywhere")
            assert topics(b, "near", "far", topic) == {"near": 0, "far": 29, topic: 29}
            assert set(topics(b)) == {f"open{k}" for k in range(turn + 1)} | {"near"}, "the list shows what bob may not see"
            assert set(topics(log_in(m, "eve"))) == set()
            assert ask(b, API_PRODUCE, 9, encode_produce_request(f"open{turn}", 0, build_record_batch([(None, b"x")])), parse_produce_response)[0][0]["error_code"] == 0
            assert ask(b, API_PRODUCE, 9, encode_produce_request("near", 0, build_record_batch([(None, b"x")])), parse_produce_response)[0][0]["error_code"] == 29
            assert b.error(8, 2, short("bobs-app", (4, -1), "", (8, -1), [(f"open{turn}", [((4, 0), (8, 1), "")])]), 14 + len(f"open{turn}")) == 0
            assert b.error(8, 2, short("bobs-app", (4, -1), "", (8, -1), [("far", [((4, 0), (8, 1), "")])]), 17) == 29
            assert b.error(8, 2, short("theirs", (4, -1), "", (8, -1), [(f"open{turn}", [((4, 0), (8, 1), "")])]), 14 + len(f"open{turn}")) == 30
            groups = lambda who: {g["group_id"] for g in ask(who, API_LIST_GROUPS, 4, encode_list_groups_v4_request([]), parse_list_groups_v4_response)["groups"]}
            assert groups(b) == {"bobs-app"} and groups(log_in(m, "eve")) == set() and "bobs-app" in groups(log_in(m, "root"))
            assert b.error(22, 0, short(None, (4, 9000)), 4) == 0 and log_in(m, "eve").error(22, 0, short(None, (4, 9000)), 4) == 31

            # the web side is for those who run the server
            def web_status(user, path, method="GET"):
                c = http.client.HTTPConnection("127.0.0.1", m.web, timeout=10)
                c.request(method, path, headers={"Authorization": "Basic " + base64.b64encode(f"{user}:right".encode()).decode()})
                status = c.getresponse().status
                c.close()
                return status
            for path, method in (("/", "GET"), ("/subjects", "GET"), ("/metrics", "GET"), ("/subjects/s", "DELETE")):
                assert web_status("bob", path, method) == 403 and web_status("root", path, method) not in (401, 403), (path, method)
    stop(nodes)


def strangers_get_little_memory():
    """Without a login, a client can't make a server wait for a large request, and it has to connect again to guess again."""
    store = Bucket()
    node = Node(store, "m1", "--sasl-user", "bob:right", "--require-auth", wait=False)
    wait_for(lambda: node.leads(), "it doesn't lead")

    def ends(size, login=b""):
        with socket.create_connection(("127.0.0.1", node.port), 10) as s:
            s.sendall(size.to_bytes(4, "big") + b"\0\x12\0\0")
            s.settimeout(1)
            try:
                return s.recv(1) == b""
            except TimeoutError:
                return False
            except ConnectionResetError:
                return True

    assert ends(1_000_000) and not ends(500_000)
    bob = Asker(node, "bob")
    body = encode_create_topics_request([("t", 1, 1)])
    assert parse_create_topics_response(bob.client.request(API_CREATE_TOPICS, 5, body))[1][0]["error_code"] == 0
    big = parse_produce_response(bob.client.request(API_PRODUCE, 9, encode_produce_request("t", 0, build_record_batch([(None, b"x" * 900_000)]))))[0][0]
    assert big["error_code"] == 0, big
    guess = KafkaClient("127.0.0.1", node.port, 10)
    guess.connect()
    login = b"\0bob\0wrong"
    assert guess.request(36, 0, len(login).to_bytes(4, "big") + login).read_i16() == 58
    try:
        guess.request(36, 0, len(login).to_bytes(4, "big") + login)
        raise AssertionError("one connection may guess many passwords")
    except (KafkaTransportError, OSError):
        pass
    node.stop()


def strangers_get_nothing():
    store = Bucket()
    (node,) = group(store, "x1")
    node.create("t")
    door = door_of(store, node)
    for junk in (b"", b"GET / HTTP/1.1\r\n\r\n" * 10, os.urandom(32) + b"\xff\xff\xff\xff" + b"x" * 100, os.urandom(32) + (64).to_bytes(4, "big") + os.urandom(64)):
        with socket.create_connection(("127.0.0.1", door), 5) as s:
            s.sendall(junk)
            got = b""
            try:
                while chunk := s.recv(1000):
                    got += chunk
            except ConnectionResetError:
                pass
            assert len(got) <= 32, "a stranger got an answer"
    assert node.send("t", b"still here") == 0
    node.stop()


def a_crowd_does_not_keep_servers_apart():
    store = Bucket()
    nodes = group(store, "y1")
    nodes[0].create("t")
    crowd = Crowd([door_of(store, nodes[0])])
    time.sleep(1)
    for i in range(3):
        nodes.append(Node(store, f"y{i + 2}"))
        for _ in range(5):
            nodes[-1].client.close()
            nodes[-1].client.connect()
            nodes[-1].send("t", b"through a follower")
        assert web(nodes[-1].web, "GET", "/subjects") == (200, b"[]")
    crowd.leave()
    assert crowd.lost > 0, "nobody was sent away"
    stop(nodes)


def door_of(store, node):
    """The port for other servers, which is in the log."""
    log = store.objects[store.keys("here/log/")[0]]
    return next(p for p in (int.from_bytes(log[i:i + 4], "big") for i in range(len(log) - 4)) if 1024 < p < 65536 and p != node.port and listens(p))


def listens(port):
    try:
        socket.create_connection(("127.0.0.1", port), 1).close()
        return True
    except OSError:
        return False


def the_web_side_is_the_same_everywhere():
    store = Bucket()
    nodes = group(store, "w1", "w2")

    web = lambda n, *args: globals()["web"](n.web, *args)
    status, data = web(nodes[1], "POST", "/subjects/s/versions", {"schema": '{"type": "string"}'})
    assert status == 200, data
    for n in nodes:
        assert web(n, "GET", "/subjects")[1] == b'["s"]' and web(n, "GET", "/metrics")[0] == 200
        assert web(n, "GET", "/readyz")[0] == 200
    large = "x" * 3_000_000
    assert web(nodes[1], "POST", "/subjects/large/versions", {"schema": json.dumps({"type": "string", "doc": large})}) == web(nodes[0], "POST", "/subjects/large/versions", {"schema": json.dumps({"type": "string", "doc": large})})
    # without the leader, for as long as nobody else leads, there is an answer that says so
    nodes[0].stop()
    wait_for(nodes[1].leads, "nobody took over")
    assert web(nodes[1], "GET", "/subjects")[0] == 200
    nodes[1].stop()


def a_certificate_counts_on_every_server():
    from tls_test import Authority, ec, over_tls, turned_away_at, with_certificate
    store, ours = Bucket(), Authority("ours")
    pairs = {name: ours.client(name, f"/CN={name}") for name in ("ada", "bob")}
    context = {name: with_certificate(ec[0], pair) for name, pair in pairs.items()}
    nodes = [Node(store, name, *ec[0], "--tls-client-ca", ours.cert, "--admin", "CN=ada", wait=False) for name in ("c1", "c2")]

    def status(n, name, path="/subjects"):
        c = http.client.HTTPSConnection("localhost", n.web, context=context[name], timeout=10)
        try:
            c.request("GET", path)
            return c.getresponse().status
        except OSError:
            return 0
        finally:
            c.close()

    wait_for(lambda: all(status(n, "ada") == 200 for n in nodes) and sum(n.leads() for n in nodes) == 1, "they don't start")
    for n in nodes:
        assert status(n, "bob") == 403, "a server doesn't tell the leader who asks"
        assert turned_away_at(n.web, with_certificate(ec[0])) and turned_away_at(n.port, with_certificate(ec[0]))
        for name, error in (("ada", 0), ("bob", 29)):
            n.client.close()
            over_tls(n.client, context[name])
            if name == "ada" and n is nodes[0]:
                n.create("t")
            batch = encode_produce_request("t", 0, build_record_batch([(None, b"x")]))
            assert n.ask(API_PRODUCE, 9, batch, parse_produce_response)[0][0]["error_code"] == error, (n.name, name)
    stop(nodes)


def schemas_and_shares_are_everywhere():
    store = Bucket()
    nodes = group(store, "k1", "k2")
    leave_schemas_and_shares(nodes[1], nodes[1].web)
    nodes[0].process.kill()
    wait_for(nodes[1].leads, "nobody took over")
    nodes[1].wait()
    find_schemas_and_shares(nodes[1], nodes[1].web)
    stop(nodes[1:])
    late = Node(store, "k3")
    find_schemas_and_shares(late, late.web)
    late.stop()


def a_server_takes_nobody_before_it_knows_who_leads():
    store = Bucket()
    a = Node(store, "w1")
    a.create("t")
    a.send("t", b"before")
    a.process.kill()
    a.process.wait()
    store.delay = 0.15  # so that taking over takes a while
    b = Node(store, "w2")
    b.producer()  # only the leader can do this, and it has to work the first time
    c = Node(store, "w3")
    c.producer()
    assert b.leads() and not c.leads()
    assert values(b) == values(c) == [b"before"]
    stop([b, c])


def two_servers_with_one_number_are_refused():
    store = Bucket()
    a = Node(store, "n1", "--node-id", "7")
    b = Node(store, "n2", "--node-id", "7", wait=False)
    assert b.process.wait(10) == 1 and "another --node-id" in b.log.read_text(), b.log.read_text()
    a.create("t")
    assert a.send("t", b"undisturbed") == 0
    a.stop()


def an_outage_of_the_store_passes():
    store = Bucket()
    nodes = group(store, "d1", "d2", "d3")
    nodes[0].create("t")
    nodes[1].send("t", b"before")
    store.down = True
    done = []

    def send():  # like a client, it tries again
        while not done:
            n = Node.__new__(Node)
            n.client = KafkaClient("127.0.0.1", nodes[2].port, 20)
            try:
                n.client.connect()
                done.append(n.send("t", b"during"))
            except (KafkaTransportError, OSError):
                time.sleep(0.1)

    other = threading.Thread(target=send)
    other.start()
    time.sleep(7)  # longer than the others wait for the leader
    assert not done, "a message was confirmed that isn't saved"
    assert all(n.process.poll() is None for n in nodes), "a server gave up"
    store.down = False
    other.join(20)
    assert done, "the servers don't recover"
    for n in nodes:
        n.wait()
        wait_for(lambda: [v for _, v in n.read("t")[0]][-1] == b"during", "the servers don't agree")
    assert sum(n.leads() for n in nodes) == 1
    stop(nodes)


def a_server_waits_for_a_store_that_is_not_ready():
    store = Bucket()
    store.down = True
    node = Node(store, "w1", wait=False)
    wait_for(lambda: "waiting for the bucket" in node.log.read_text(), "it doesn't say that it waits")
    assert node.process.poll() is None
    store.down = False
    node.wait()
    stop([node])


def large_sends_go_out_in_parts():
    """Many large messages at once make several objects for one entry of the log, and some of these writes fail."""
    store = Bucket()
    store.delay = 0.02
    nodes = group(store, "p1", "p2", flush=50)
    nodes[0].ask(API_CREATE_TOPICS, 5, encode_create_topics_request([("t", 4, 1)]), parse_create_topics_response)
    confirmed = [{} for _ in range(4)]
    large = [b"%d " % n + bytes([n]) * 900_000 for n in range(16)]
    batches = [build_record_batch([(None, v)]) for v in large]  # Python takes long for these

    def send(n):
        c = KafkaClient("127.0.0.1", nodes[n % 2].port, 20)
        c.connect()
        for _ in range(12):
            (part,) = parse_produce_response(c.request(API_PRODUCE, 9, encode_produce_request("t", n % 4, batches[n])))[0]
            assert part["error_code"] == 0, part
            assert part["base_offset"] not in confirmed[n % 4], "one offset for two messages"
            confirmed[n % 4][part["base_offset"]] = large[n]
        c.close()

    threads = [threading.Thread(target=send, args=(n,)) for n in range(16)]
    for t in threads:
        t.start()
    for _ in range(5):
        time.sleep(0.1)
        store.lose = 3
        store.down = True
        time.sleep(0.05)
        store.down = False
    for t in threads:
        t.join()
    assert sum(map(len, confirmed)) == 16 * 12, "not everything was confirmed"
    parts = [size for method, key, size in store.log if method == "PUT" and key.startswith("here/data/")]
    assert len(parts) > 12 and max(parts) < 16 << 20, f"{len(parts)} parts of up to {max(parts)} bytes"
    nodes[0].process.kill()  # the other one has only seen where the messages are
    wait_for(nodes[1].leads, "nobody took over")
    for p in range(4):
        got = {}
        while len(got) < len(confirmed[p]):
            (part,) = nodes[1].ask(API_FETCH, 12, encode_fetch_request("t", p, len(got), max_wait_ms=0, max_bytes=16 << 20, partition_max_bytes=16 << 20), parse_fetch_response)["responses"][0]["partitions"]
            new = {o: v for o, _, v in decode_record_batches(part["records"] or b"") if o >= len(got)}
            assert part["error_code"] == 0 and new, (part["error_code"], len(got))
            got.update(new)
        assert got == confirmed[p], "messages are lost or changed"
    stop(nodes[1:])


def clients_of_a_follower_stay_connected():
    """Strangers have 10 seconds to log in. What a follower passes on comes from no stranger, however long that takes."""
    nodes = group(Bucket(), "l1", "l2", flush=50)
    nodes[0].create("t")
    batch, until, sent = build_record_batch([(None, b"m")]), time.time() + 13, []

    def send():
        c = KafkaClient("127.0.0.1", nodes[1].port, 20)
        c.connect()
        while time.time() < until:
            (part,) = parse_produce_response(c.request(API_PRODUCE, 9, encode_produce_request("t", 0, batch)))[0]
            assert part["error_code"] == 0, part
        c.close()
        sent.append(True)

    threads = [threading.Thread(target=send) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(sent) == 4, "a client lost its connection"
    stop(nodes)


def nobody_waits_for_ever():
    """A server that follows starts to upload messages itself just when the leader, which can't write, falls silent. Its clients get an answer or lose their connection."""
    store = Bucket()
    nodes = group(store, "e1", "e2")
    nodes[0].create("t")
    batch, stuck, answered = build_record_batch([(None, b"m" * 300_000)]), [], []
    clients = [KafkaClient("127.0.0.1", nodes[1].port, 9) for _ in range(16)]
    ready = threading.Barrier(len(clients) + 1)

    def send(c):
        c.connect()
        try:
            for i in range(5):
                if i < 2:
                    ready.wait()
                answered.append(parse_produce_response(c.request(API_PRODUCE, 9, encode_produce_request("t", 0, batch)))[0][0]["error_code"])
        except (KafkaTransportError, OSError) as e:
            if "timed out" in str(e):
                stuck.append(str(e))
        finally:
            c.close()

    threads = [threading.Thread(target=send, args=(c,)) for c in clients]
    for t in threads:
        t.start()
    ready.wait()
    wait_for(lambda: len(answered) == len(clients), "the first messages aren't stored")
    time.sleep(0.04)
    store.down = True
    ready.wait()
    time.sleep(5.5)  # after 5 the leader sends everyone away
    store.down = False
    for t in threads:
        t.join()
    assert not stuck, f"{len(stuck)} of {len(threads)} clients never heard anything: {stuck[0]}"
    assert not any(answered)
    s = nodes[1]
    s.wait()
    s.send("t", b"goes on")
    stop(nodes)


class pressed:
    """Keeps a server so busy that it uploads what its clients send itself."""

    def __init__(self, store, node):
        self.store, self.node, self.end = store, node, threading.Event()
        self.before = set(self.crates())
        self.threads = [threading.Thread(target=self.send) for _ in range(3)]

    def crates(self):
        return [k for _, k, _ in list(self.store.log) if re.match("here/data/[0-9a-f]+-s", k)]

    def send(self):
        batch = build_record_batch([(None, b"p" * 900_000)])
        while not self.end.is_set():
            c = KafkaClient("127.0.0.1", self.node.port, 10)
            try:
                c.connect()
                while not self.end.is_set():
                    c.request(API_PRODUCE, 9, encode_produce_request("pressure", 0, batch))
                    time.sleep(0.005)
            except (KafkaTransportError, OSError):
                time.sleep(0.02)
            finally:
                c.close()

    def __enter__(self):
        for t in self.threads:
            t.start()
        wait_for(lambda: len(set(self.crates()) - self.before) > 3, "the server doesn't upload anything itself")
        return self

    def __exit__(self, *_):
        self.end.set()
        for t in self.threads:
            t.join()


def followers_outlive_clean_ups():
    """Objects are put together and deleted while others read, and one of them misses all of it."""
    store = Bucket()
    nodes = [Node(store, name, "--cleanup-ms", "50", flush=0) for name in ("c1", "c2", "c3")]
    nodes[0].create("t")
    sent = []

    def fill(count):
        for _ in range(count):
            sent.append(b"%d " % len(sent) * 50)
            assert nodes[len(sent) % 2].send("t", sent[-1]) == len(sent) - 1

    fill(300)
    nodes[2].process.send_signal(signal.SIGSTOP)
    fill(1000)
    wait_for(lambda: not store.keys("here/log/")[0].endswith("0001") and store.keys("here/data/"), "nothing was cleaned up")
    time.sleep(0.6)
    nodes[2].process.send_signal(signal.SIGCONT)
    for n in reversed(nodes):
        wait_for(lambda: n.answers() and values(n) == sent, "a server didn't catch up")
    assert sum(n.leads() for n in nodes) == 1
    stop(nodes)


def one_request_may_be_as_large_as_in_kafka():
    store = Bucket()
    nodes = group(store, "f1", "f2")
    nodes[0].ask(API_CREATE_TOPICS, 5, encode_create_topics_request([("t", 30, 1)]), parse_create_topics_response)
    batch = build_record_batch([(None, b"x" * 1_000_000)])
    w = Writer().compact_nullable_string(None).i16(-1).i32(5000).compact_array_len(1).compact_string("t").compact_array_len(30)
    for p in range(30):
        w.i32(p).compact_nullable_bytes(batch).tags()
    body = w.tags().tags().to_bytes()
    for turn, n in enumerate((nodes[0], nodes[1], nodes[1])):  # the last one finds the server busy, which then uploads it itself
        parts = parse_produce_response(n.client.request(API_PRODUCE, 9, body))[0]
        assert [(p["partition"], p["error_code"], p["base_offset"]) for p in parts] == [(p, 0, turn) for p in range(30)], parts
        time.sleep(0.1)
    stop(nodes)


def a_busy_server_uploads_for_its_clients():
    """What its clients send arrives once and in order, also while leaders die and objects are deleted."""
    store = Bucket()
    store.delay = 0.003
    nodes = [Node(store, name, "--cleanup-ms", "50") for name in ("u1", "u2", "u3")]
    nodes[0].create("t")
    nodes[0].create("pressure")
    want, kept, busy = [], {}, nodes[2]
    ids = lambda: busy.ask(API_INIT_PRODUCER_ID, 4, encode_init_producer_id_request(None), parse_init_producer_id_response)

    def fill(count):
        """Small and large ones, one after the other without waiting, so they only stay in order if the server keeps it."""
        c = KafkaClient("127.0.0.1", busy.port, 20)
        c.connect()
        asked, unsure = [], []
        for i in range(count):
            value = b"%d " % len(want + unsure) * (20_000 if i % 7 == 0 else 5)
            c.send(API_PRODUCE, 9, encode_produce_request("t", 0, build_record_batch([(None, value)]), acks=0 if i % 5 == 1 else -1))
            unsure.append(value)
            if i % 5 != 1:
                asked.append(c._correlation_id)
        for id in asked:
            answer = c._recv_exact(int.from_bytes(c._recv_exact(4), "big"))
            assert int.from_bytes(answer[:4], "big") == id, "answers came in another order"
        want.extend(unsure)
        c.close()

    with pressed(store, busy) as p:
        for _ in range(8):
            fill(40)
        for n in nodes:
            wait_for(lambda: values(n) == want, f"{n.name} has something else")
        # sent twice with one number, it is there once
        numbers = ids()
        for error in (0, 46):  # clients take the second one for a success
            batch = build_record_batch([(None, b"once")], producer_id=numbers["producer_id"], producer_epoch=numbers["producer_epoch"], base_sequence=0)
            (part,) = parse_produce_response(busy.client.request(API_PRODUCE, 9, encode_produce_request("t", 0, batch)))[0]
            assert (part["error_code"], part["base_offset"]) == (error, len(want)), part
        want.append(b"once")
        # what is damaged is refused, and what follows is not
        damaged = bytearray(build_record_batch([(None, b"damaged")]))
        damaged[-3] ^= 1
        (part,) = parse_produce_response(busy.client.request(API_PRODUCE, 9, encode_produce_request("t", 0, bytes(damaged))))[0]
        assert part["error_code"] == 2, part
        fill(20)
        for victim in (nodes[0], None):
            victim = victim or next(n for n in nodes[1:] if n.leads())
            if victim is busy:
                break
            confirmed = list(want)
            victim.process.kill()
            victim.process.wait()
            alive = [n for n in nodes if n.process.poll() is None]
            wait_for(lambda: any(n.leads() for n in alive), "nobody took over")
            wait_for(lambda: values(busy) == confirmed, "a confirmed message is lost or changed")
            wait_for(busy.answers, "the server doesn't answer any more")
            fill(20)
            if len(alive) == 1:
                break
    alive = [n for n in nodes if n.process.poll() is None]
    for n in alive:
        wait_for(lambda: values(n) == want, f"{n.name} has something else")
    # crates that never got into the log are deleted in the end
    wait_for(lambda: len(set(p.crates()) & set(store.keys("here/data/"))) < len(set(p.crates())), "no crate was ever deleted")
    stop(alive)


def the_client_suite_passes_through_a_busy_follower():
    store = Bucket()
    nodes = [Node(store, "b1", "--node-id", "1"), Node(store, "b2")]
    nodes[0].create("pressure")
    with pressed(store, nodes[1]) as p:
        client_suite(nodes)
        assert len(set(p.crates()) - p.before) > 10, "the server wasn't busy"
    stop(nodes)


def the_client_suite_passes_through_a_follower():
    store = Bucket()
    nodes = [Node(store, "e1", "--node-id", "1"), Node(store, "e2")]  # the suite asks about server 1
    client_suite(nodes)
    stop(nodes)


def client_suite(nodes):
    assert nodes[0].leads() and not nodes[1].leads()
    here = os.path.dirname(os.path.abspath(__file__))
    r = subprocess.run([sys.executable, "-B", f"{here}/e2e_kafka_test.py", "--kafka-port", str(nodes[1].port), "--http-port", str(nodes[1].web), "--fixed-voters"],
                       capture_output=True, text=True, timeout=120)
    # the suite takes the server it talks to for server 1, which is the leader here, so one address differs
    failed = [l for l in r.stdout.splitlines() if re.match(r" *\d+  FAIL ", l) and "DescribeQuorum node 1 listeners" not in l]
    assert " checks, " in r.stdout and not failed, "\n".join(failed) or r.stdout[-1000:] + r.stderr[-1000:]


if __name__ == "__main__":
    failed = run_tests(every_server_takes_everything, waiting_fetches_hear_at_once_everywhere, partitions_are_spread_over_the_servers, answers_keep_their_order, the_leader_dies_under_load,
                       a_silent_leader_is_replaced_and_follows, many_start_at_once_and_one_leads, logins_and_rights_hold_on_every_server,
                       users_may_only_do_what_rules_allow, strangers_get_little_memory, strangers_get_nothing, a_crowd_does_not_keep_servers_apart, the_web_side_is_the_same_everywhere, a_certificate_counts_on_every_server, schemas_and_shares_are_everywhere, a_server_takes_nobody_before_it_knows_who_leads, two_servers_with_one_number_are_refused, an_outage_of_the_store_passes, a_server_waits_for_a_store_that_is_not_ready, large_sends_go_out_in_parts, clients_of_a_follower_stay_connected, nobody_waits_for_ever, followers_outlive_clean_ups,
                       one_request_may_be_as_large_as_in_kafka, a_busy_server_uploads_for_its_clients, the_client_suite_passes_through_a_busy_follower,
                       the_client_suite_passes_through_a_follower)
    for process in started:
        if process.poll() is None:
            process.kill()
    sys.exit(failed)
