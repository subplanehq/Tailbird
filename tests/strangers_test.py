#!/usr/bin/env python3
"""strangers_test.py KAFKA_PORT HTTP_PORT FOLDER: what clients can't get, or use up, before they have logged in."""
import base64, contextlib, hashlib, hmac, http.client, sys
from restart_test import *
from tls_test import certificate

USERS = ["--sasl-user", "root:right", "--sasl-user", "bob:his", "--require-auth", "--admin", "root"]


class Login:
    """A connection that logs in with SCRAM-SHA-256, one message at a time."""

    def __init__(self):
        self.client = KafkaClient("127.0.0.1", kafka, 10)
        self.client.connect()

    def say(self, text):
        """What the server answers, or None if it refuses."""
        try:
            data = text.encode()
            r = self.client.request(36, 0, len(data).to_bytes(4, "big") + data)
            error = r.read_i16()
            r._take(max(0, r.read_i16()))
            return None if error else r._take(r.read_i32()).decode()
        except (KafkaTransportError, OSError):
            return None

    def first(self, user, nonce="abc"):
        self.bare = f"n={user},r={nonce}"
        self.challenge = self.say("n,," + self.bare)
        return self.challenge

    def last(self, password, bare=None, challenge=None):
        bare, challenge = bare or self.bare, challenge or self.challenge
        nonce, salt, rounds = (f[2:] for f in challenge.split(","))
        key = hmac.digest(hashlib.pbkdf2_hmac("sha256", password.encode(), base64.b64decode(salt), int(rounds)), b"Client Key", "sha256")
        end = "c=biws,r=" + nonce
        proof = hmac.digest(hashlib.sha256(key).digest(), f"{bare},{challenge},{end}".encode(), "sha256")
        self.proved = f"{end},p={base64.b64encode(bytes(a ^ b for a, b in zip(key, proof))).decode()}"
        return self.say(self.proved)

    def may_change(self, topic):
        """Whether this is a user who may create topics."""
        try:
            return parse_create_topics_response(self.client.request(API_CREATE_TOPICS, 5, encode_create_topics_request([(topic, 1, 1)])))[1][0]["error_code"] == 0
        except (KafkaTransportError, OSError):
            return False


def a_login_is_for_the_user_who_proved_it():
    s = Server("scram", *USERS)
    root, bob = Login(), Login()
    assert root.first("root") and root.last("right").startswith("v=") and root.may_change("a")
    assert bob.first("bob") and bob.last("his").startswith("v=") and not bob.may_change("b")
    # a second login that begins before the first one has ended, in both orders
    for names in (("bob", "root"), ("root", "bob")):
        c = Login()
        seen = {}
        for name in names:
            if c.first(name, nonce="n" + name):
                seen[name] = c.bare, c.challenge
        if "bob" in seen:
            c.last("his", *seen["bob"])
        assert not c.may_change("c"), "a user became another one"
    # one that has logged in stays who it is
    bob.first("root")
    assert not bob.may_change("d")
    plain = Login()
    plain.first("root")
    plain.say("\0bob\0his")
    assert not plain.may_change("e")
    # what somebody recorded is worth nothing, also after a restart
    recorded = root.bare, root.proved
    for again in range(2):
        for _ in range(3):
            c = Login()
            assert c.say("n,," + recorded[0]) != root.challenge and c.say(recorded[1]) is None and not c.may_change("f")
        s.stop()
        s = Server("scram", *USERS)
    c, other = Login(), Login()
    c.first("root")
    other.say("n,," + c.bare)
    other.challenge, other.bare = c.challenge, c.bare
    assert other.last("right") is None and not other.may_change("g"), "a login went on in another connection"
    s.stop()


def web(method, path, body=None, **headers):
    c = http.client.HTTPConnection("127.0.0.1", web_port, timeout=5)
    c.request(method, path, body, headers)
    r = c.getresponse()
    r.read()
    c.close()
    return r.status


@contextlib.contextmanager
def crowd(port, count, say=b""):
    """Clients that connect, say this, and wait."""
    people = [socket.create_connection(("127.0.0.1", port), 5) for _ in range(count)]
    try:
        for p in people:
            p.sendall(say)
        yield people
    finally:
        for p in people:
            p.close()


def is_over(s, wait):
    s.settimeout(wait)
    try:
        while s.recv(65536):
            pass
    except TimeoutError:
        return False
    except OSError:
        pass
    return True


def silent_clients_have_to_go():
    s = Server("silent", *USERS, *certificate(["rsa", "rsa:2048"])[0])
    began = time.monotonic()
    with crowd(kafka, 20) as here, crowd(web_port, 5) as there:
        time.sleep(5)
        assert not any(is_over(p, 0.01) for p in (*here, *there)), "nobody gets the time to log in"
        assert all(is_over(p, 10) for p in (*here, *there)) and time.monotonic() - began < 14
    s.stop()
    # without TLS, it is the login that is due; whoever has one stays
    s = Server("silent2", *USERS)
    root = Login()
    assert root.first("root") and root.last("right")
    with crowd(kafka, 20, b"\0\0\0\x0a\0\x12\0\0\0\0\0\1\xff\xff") as here:
        assert all(is_over(p, 12) for p in here)
    assert root.may_change("t")
    s.stop()
    # and without a login, clients may be silent
    s = Server("silent3")
    with crowd(kafka, 1) as here:
        assert not is_over(here[0], 12) and s.send("t", b"x") == 0
    s.stop()


def a_crowd_leaves_the_web_side_open():
    s = Server("crowd", *USERS)
    for say in (b"", b"GET /health HTTP/1.1\r\n", b"POST /subjects HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\n"):
        with crowd(web_port, 400, say):
            for _ in range(5):
                began = time.monotonic()
                assert web("GET", "/health") == 200 and time.monotonic() - began < 2
    # a login is due before the body
    with socket.create_connection(("127.0.0.1", web_port), 5) as c:
        c.sendall(b"POST /subjects HTTP/1.1\r\nHost: x\r\nContent-Length: 16000000\r\n\r\n")
        assert c.recv(100).startswith(b"HTTP/1.1 401 ")
    assert web("POST", "/subjects", b"x" * 5_000_000) == 401
    s.stop()


def a_flood_is_not_kept():
    """A client that sends small requests and reads no answers can't have a server hold them all."""
    for flags in (USERS, []):
        s = Server("flood" + str(len(flags)), *flags)
        with socket.create_connection(("127.0.0.1", kafka), 5) as c:
            c.settimeout(1)
            many, sent = b"\0\0\0\x0a\0\x12\0\0\0\0\0\1\xff\xff" * 5000, 0
            try:
                while sent < 100_000_000:
                    sent += c.send(many)
            except OSError:
                pass
            assert sent < 30_000_000, f"it took {sent} bytes"
            memory = int(subprocess.run(["ps", "-o", "rss=", "-p", str(s.process.pid)], capture_output=True, text=True).stdout)
            assert memory < 150_000, f"it uses {memory} KB"
            other = KafkaClient("127.0.0.1", kafka, 5)
            other.connect()
            other.request(18, 0, b"")
        s.stop()


def pages_of_other_sites_change_nothing():
    s = Server("sites")
    here = f"127.0.0.1:{web_port}"
    for headers, allowed in (({}, True), ({"Origin": "http://" + here}, True), ({"Origin": "http://evil.example"}, False), ({"Origin": "null"}, False),
                             ({"Origin": f"http://localhost:{web_port}"}, False), ({"Sec-Fetch-Site": "cross-site"}, False), ({"Sec-Fetch-Site": "same-site"}, False),
                             ({"Origin": "https://behind.a.proxy", "Sec-Fetch-Site": "same-origin"}, True)):
        assert (web("POST", "/subjects/s/versions", b'{"schema": "{\\"type\\": \\"string\\"}"}', **headers) == 200) == allowed, headers
        assert web("GET", "/subjects", **headers) == 200
    s.stop()


if __name__ == "__main__":
    sys.exit(run_tests(a_login_is_for_the_user_who_proved_it, silent_clients_have_to_go, a_crowd_leaves_the_web_side_open, a_flood_is_not_kept, pages_of_other_sites_change_nothing))
