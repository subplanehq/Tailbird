#!/usr/bin/env python3
"""tls_attack_test.py KAFKA_PORT HTTP_PORT FOLDER [SERVER]: a TLS client that breaks the rules to get in without a certificate."""
import hashlib, hmac, random, sys
from tls_test import *

# What TLS 1.3 needs, just enough for one suite (TLS_CHACHA20_POLY1305_SHA256) with x25519. Python has none of it by itself.
P = 2**255 - 19


def x25519(scalar, point):
    k = (int.from_bytes(scalar, "little") & ~7 & ~(128 << 248)) | (64 << 248)
    x1, x2, z2, x3, z3 = int.from_bytes(point, "little") & (2**255 - 1), 1, 0, int.from_bytes(point, "little") & (2**255 - 1), 1
    for t in reversed(range(255)):
        bit = k >> t & 1
        if bit:
            x2, z2, x3, z3 = x3, z3, x2, z2
        a, b, c, d = x2 + z2, x2 - z2, x3 + z3, x3 - z3
        aa, bb, da, cb = a * a, b * b, d * a, c * b
        x3, z3, x2, z2 = (da + cb) ** 2 % P, x1 * (da - cb) ** 2 % P, aa * bb % P, (aa - bb) * (aa + 121665 * (aa - bb)) % P
        if bit:
            x2, z2, x3, z3 = x3, z3, x2, z2
    return (x2 * pow(z2, P - 2, P) % P).to_bytes(32, "little")


def chacha(key, count, nonce, data):
    out, mask = bytearray(), 0xffffffff
    for block in range(0, len(data), 64):
        first = [0x61707865, 0x3320646e, 0x79622d32, 0x6b206574] + [int.from_bytes(key[i:i + 4], "little") for i in range(0, 32, 4)] \
            + [count + block // 64] + [int.from_bytes(nonce[i:i + 4], "little") for i in range(0, 12, 4)]
        s = first[:]
        for _ in range(10):
            for a, b, c, d in ((0, 4, 8, 12), (1, 5, 9, 13), (2, 6, 10, 14), (3, 7, 11, 15), (0, 5, 10, 15), (1, 6, 11, 12), (2, 7, 8, 13), (3, 4, 9, 14)):
                for x, y, z, turn in ((a, b, d, 16), (c, d, b, 12), (a, b, d, 8), (c, d, b, 7)):
                    s[x] = s[x] + s[y] & mask
                    v = s[z] ^ s[x]
                    s[z] = (v << turn | v >> 32 - turn) & mask
        stream = b"".join((a + b & mask).to_bytes(4, "little") for a, b in zip(s, first))
        out += bytes(a ^ b for a, b in zip(data[block:block + 64], stream))
    return bytes(out)


def tag(key, nonce, extra, sealed):
    one = chacha(key, 0, nonce, bytes(32))
    r, s, total = int.from_bytes(one[:16], "little") & 0x0ffffffc0ffffffc0ffffffc0fffffff, int.from_bytes(one[16:], "little"), 0
    pad = lambda b: b + bytes(-len(b) % 16)
    data = pad(extra) + pad(sealed) + len(extra).to_bytes(8, "little") + len(sealed).to_bytes(8, "little")
    for i in range(0, len(data), 16):
        total = (total + int.from_bytes(data[i:i + 16] + b"\1", "little")) * r % (2**130 - 5)
    return (total + s & 2**128 - 1).to_bytes(16, "little")


def expand(secret, label, context, length):
    info = length.to_bytes(2, "big") + bytes([6 + len(label)]) + b"tls13 " + label + bytes([len(context)]) + context
    return hmac.digest(secret, info + b"\1", "sha256")[:length]


class Keys:
    def __init__(self, secret):
        self.secret, self.key, self.iv, self.count = secret, expand(secret, b"key", b"", 32), expand(secret, b"iv", b"", 12), 0

    def nonce(self):
        self.count += 1
        return (int.from_bytes(self.iv, "big") ^ self.count - 1).to_bytes(12, "big")

    def seal(self, kind, data):
        head, nonce = b"\x17\3\3" + (len(data) + 17).to_bytes(2, "big"), self.nonce()
        sealed = chacha(self.key, 1, nonce, data + bytes([kind]))
        return head + sealed + tag(self.key, nonce, head, sealed)

    def open(self, head, body):
        nonce = self.nonce()
        assert tag(self.key, nonce, head, body[:-16]) == body[-16:], "the server sent a broken record"
        plain = chacha(self.key, 1, nonce, body[:-16]).rstrip(b"\0")
        return plain[-1], plain[:-1]


def sized(width, data):
    return len(data).to_bytes(width, "big") + data


def message(kind, body):
    return bytes([kind]) + sized(3, body)


digest = lambda data: hashlib.sha256(data).digest()


class Client:
    """Says hello and reads what the server answers. Then the caller sends what it wants."""
    def __init__(self, port):
        self.socket, self.rest = socket.create_connection(("127.0.0.1", port), 10), b""
        self.request = ASK if port == kafka else b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n"
        self.socket.settimeout(10)
        secret = os.urandom(32)
        ext = lambda code, data: code.to_bytes(2, "big") + sized(2, data)
        extensions = ext(43, b"\2\3\4") + ext(10, sized(2, b"\0\x1d")) + ext(13, sized(2, b"\4\3\x08\4\x08\7")) \
            + ext(51, sized(2, b"\0\x1d" + sized(2, x25519(secret, (9).to_bytes(32, "little"))))) + ext(0, sized(2, b"\0" + sized(2, b"localhost")))
        hello = message(1, b"\3\3" + os.urandom(32) + b"\0" + sized(2, b"\x13\3") + b"\1\0" + sized(2, extensions))
        self.socket.sendall(b"\x16\3\1" + sized(2, hello))
        head, answer = self.record()
        assert head[0] == 22, answer
        self.log = hello + answer
        share = answer[answer.index(b"\0\x33\0\x24\0\x1d\0\x20") + 8:][:32]
        early = hmac.digest(bytes(32), bytes(32), "sha256")
        self.shared = hmac.digest(expand(early, b"derived", digest(b""), 32), x25519(secret, share), "sha256")
        self.theirs = Keys(expand(self.shared, b"s hs traffic", digest(self.log), 32))
        self.ours = Keys(expand(self.shared, b"c hs traffic", digest(self.log), 32))
        flight = b""
        self.asked = False
        while True:
            kind, data = self.read()
            assert kind == 22, (kind, data)
            flight += data
            while len(flight) >= 4 and len(flight) >= 4 + int.from_bytes(flight[1:4], "big"):
                size = 4 + int.from_bytes(flight[1:4], "big")
                one, flight = flight[:size], flight[size:]
                self.asked |= one[0] == 13
                self.log += one
                if one[0] == 20:
                    return self.go_on()

    def go_on(self):
        master = hmac.digest(expand(self.shared, b"derived", digest(b""), 32), bytes(32), "sha256")
        self.theirs, self.later = Keys(expand(master, b"s ap traffic", digest(self.log), 32)), Keys(expand(master, b"c ap traffic", digest(self.log), 32))

    def exactly(self, n):
        while len(self.rest) < n:
            more = self.socket.recv(65536)
            if not more:
                raise ConnectionError("closed")
            self.rest += more
        out, self.rest = self.rest[:n], self.rest[n:]
        return out

    def record(self):
        head = self.exactly(5)
        return head, self.exactly(int.from_bytes(head[3:], "big"))

    def read(self):
        return self.theirs.open(*self.record())

    def certificate(self, *certs, context=b"", extension=b""):
        return message(11, sized(1, context) + sized(3, b"".join(sized(3, c) + sized(2, extension) for c in certs)))

    def proof(self, key, scheme=b"\4\3", side=b"client", log=None, how=()):
        """CertificateVerify for what was said so far."""
        signed = b" " * 64 + b"TLS 1.3, " + side + b" CertificateVerify\0" + digest(self.log if log is None else log)
        made = subprocess.run(["openssl", "dgst", "-sha256", "-sign", key, *how], input=signed, capture_output=True, check=True).stdout
        return message(15, scheme + sized(2, made))

    def finished(self):
        return message(20, hmac.digest(expand(self.ours.secret, b"finished", b"", 32), digest(self.log), "sha256"))

    def say(self, *messages, piece=None):
        """Sends messages, each once those before it are in the log. A message may be made by a function."""
        for m in messages:
            m = m() if callable(m) else m
            self.log += m
            for i in range(0, len(m), piece or len(m)):
                self.socket.sendall(self.ours.seal(22, m[i:i + (piece or len(m))]))

    def gets_in(self):
        """Whether a request is answered now."""
        try:
            self.socket.sendall(self.later.seal(23, self.request))
            kind, data = self.read()
            return kind == 23 and len(data) > 0
        except (ConnectionError, TimeoutError):
            return False
        finally:
            self.socket.close()


ASK = sized(4, b"\0\x12\0\0\0\0\0\1\xff\xff")
CURVE = ("ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-pkeyopt", "ec_param_enc:named_curve")


def der(pair):
    return ssl.PEM_cert_to_DER_cert(pair[0].read_text())


def nobody_gets_in_without_the_key():
    ours, others = Authority("ours"), Authority("others")
    good, stolen, foreign = ours.client("good", "/CN=good", new=CURVE), ours.client("stolen", "/CN=stolen", new=CURVE), others.client("foreign", "/CN=good", new=CURVE)
    rsa_pair = ours.client("rsa", "/CN=rsa")
    s = tls_server("attacked", *ec[0], "--tls-client-ca", ours.cert, context=with_certificate(ec[0], good))
    cert, key, root = der(good), good[1], ssl.PEM_cert_to_DER_cert(ours.cert.read_text())

    def attempt(play, port=kafka):
        c = Client(port)
        assert c.asked, "the server didn't ask for a certificate"
        try:
            play(c)
        except (ConnectionError, TimeoutError):  # it hung up while more was sent
            c.socket.close()
            return False
        return c.gets_in()

    usual = lambda c: c.say(c.certificate(cert), lambda: c.proof(key), c.finished)
    assert attempt(usual) and attempt(usual, web_port), "the client of this test does something wrong"
    assert attempt(lambda c: c.say(c.certificate(cert), lambda: c.proof(key), c.finished, piece=7)), "small pieces aren't put together"
    assert attempt(lambda c: c.say(c.certificate(cert, root), lambda: c.proof(key), c.finished)), "the chain may hold the authority"
    pss = ("-sigopt", "rsa_padding_mode:pss", "-sigopt", "rsa_pss_saltlen:-1")
    assert attempt(lambda c: c.say(c.certificate(der(rsa_pair)), lambda: c.proof(rsa_pair[1], b"\x08\4", how=pss), c.finished)), "a certificate with RSA is refused"

    def together(c):
        first = c.certificate(cert)
        c.log += first
        second = c.proof(key)
        c.log += second
        c.socket.sendall(c.ours.seal(22, first + second + c.finished()))
    assert attempt(together), "messages in one record are refused"

    def after(c, *messages):
        """What follows is not in the log, so the server must not take it for part of the handshake."""
        usual(c)
        c.socket.sendall(b"".join(c.ours.seal(22, m) for m in messages))

    def broken_finish(c):
        c.say(c.certificate(cert), lambda: c.proof(key))
        f = bytearray(c.finished())
        f[-1] ^= 1
        c.say(bytes(f))

    def replayed(c):
        other = Client(kafka)
        first = other.certificate(cert)
        other.log += first
        c.say(first, other.proof(key), c.finished)
        other.socket.close()

    tricks = {
        "nothing but an end": lambda c: c.say(c.finished),
        "no message at all": lambda c: None,
        "an empty list": lambda c: c.say(c.certificate(), c.finished),
        "an empty list and a proof": lambda c: c.say(c.certificate(), lambda: c.proof(key), c.finished),
        "no proof": lambda c: c.say(c.certificate(cert), c.finished),
        "a proof with another key": lambda c: c.say(c.certificate(der(stolen)), lambda: c.proof(key), c.finished),
        "a proof before the certificate": lambda c: c.say(lambda: c.proof(key), c.certificate(cert), c.finished),
        "a proof made for servers": lambda c: c.say(c.certificate(cert), lambda: c.proof(key, side=b"server"), c.finished),
        "a proof from another connection": replayed,
        "an empty signature": lambda c: c.say(c.certificate(cert), message(15, b"\4\3\0\0"), c.finished),
        "a signature of zeros": lambda c: c.say(c.certificate(cert), message(15, b"\4\3" + sized(2, b"\x30\6\2\1\0\2\1\0")), c.finished),
        "a scheme for another key": lambda c: c.say(c.certificate(cert), lambda: c.proof(key, b"\x08\4"), c.finished),
        "an old kind of signature": lambda c: c.say(c.certificate(der(rsa_pair)), lambda: c.proof(rsa_pair[1], b"\4\1"), c.finished),
        "two certificates messages": lambda c: c.say(c.certificate(cert), c.certificate(cert), lambda: c.proof(key), c.finished),
        "two proofs": lambda c: c.say(c.certificate(cert), lambda: c.proof(key), lambda: c.proof(key), c.finished),
        "somebody else's certificate behind the own": lambda c: c.say(c.certificate(der(foreign), cert), lambda: c.proof(foreign[1]), c.finished),
        "the own behind somebody else's": lambda c: c.say(c.certificate(cert, der(foreign)), lambda: c.proof(foreign[1]), c.finished),
        "another authority": lambda c: c.say(c.certificate(der(foreign)), lambda: c.proof(foreign[1]), c.finished),
        "the authority itself": lambda c: c.say(c.certificate(root), lambda: c.proof(key), c.finished),
        "a client that signs for others": lambda c: c.say(c.certificate(der(foreign), cert, root), lambda: c.proof(foreign[1]), c.finished),
        "a context nobody gave": lambda c: c.say(c.certificate(cert, context=b"x"), lambda: c.proof(key), c.finished),
        "an extension nobody asked for": lambda c: c.say(c.certificate(cert, extension=b"\0\5\0\0"), lambda: c.proof(key), c.finished),
        "a certificate with more behind it": lambda c: c.say(c.certificate(cert + b"\0"), lambda: c.proof(key), c.finished),
        "far too many certificates": lambda c: c.say(c.certificate(cert, *[root] * 40), lambda: c.proof(key), c.finished),
        "a very long message": lambda c: c.say(message(11, bytes(70_000)), piece=16_000),
        "a wrong end": broken_finish,
        "data before the end": lambda c: (c.say(c.certificate(cert), lambda: c.proof(key)), c.socket.sendall(c.ours.seal(23, c.request))),
        "data before the certificate": lambda c: c.socket.sendall(c.ours.seal(23, c.request)),
        "a new key before the end": lambda c: c.say(c.certificate(cert), lambda: c.proof(key), message(24, b"\0"), c.finished),
        "messages after the end": lambda c: after(c, c.certificate(cert)),
    }
    for name, play in tricks.items():
        for port in (kafka, web_port):
            assert not attempt(play, port), f"let in with {name}"
    assert attempt(usual), "the server is hurt"
    s.stop()


def broken_messages_do_no_harm():
    seed = int(os.environ.get("SEED", random.randrange(10**6)))
    dice, ours = random.Random(seed), Authority("ours")
    good = ours.client("good", "/O=Example/CN=good", new=CURVE)
    s = tls_server("broken", *ec[0], "--tls-client-ca", ours.cert, context=with_certificate(ec[0], good))
    s.create("t")
    until, tries = time.time() + float(os.environ.get("SECONDS", 8)), 0

    def spoil(m):
        m = bytearray(m)
        for _ in range(dice.choice((1, 1, 2, 8))):
            at = dice.randrange(len(m))
            what = dice.randrange(4)
            if what == 0:
                m[at] ^= 1 << dice.randrange(8)
            elif what == 1:
                m[at] = dice.choice((0, 1, 127, 128, 255))
            elif what == 2:
                del m[at:at + dice.randrange(1, 9)]
            else:
                m[at:at] = dice.randbytes(dice.randrange(1, 9))
            if not m:
                return b"\x0b"
        return bytes(m)

    def one():
        c = Client(kafka)
        first = c.certificate(der(good))
        which, keep_size = dice.randrange(3), dice.random() < 0.7
        def changed(i, m):
            if i != which:
                return m
            body = spoil(m[4:]) if keep_size else None
            bad = message(m[0], body) if keep_size else spoil(m)
            # as a change of nothing would be let in
            return bad if bad != m else m[:-1]
        try:
            c.say(changed(0, first), lambda: changed(1, c.proof(good[1])), lambda: changed(2, c.finished()))
        except (ConnectionError, TimeoutError):
            c.socket.close()
            return
        assert not c.gets_in(), f"let in with a broken message, seed {seed}"

    while time.time() < until:
        one()
        tries += 1
    assert s.process.poll() is None and s.send("t", b"still here") == 0, f"the server is hurt, seed {seed}"
    print(f"{tries} broken handshakes, seed {seed}")
    s.stop()


if __name__ == "__main__":
    sys.exit(run_tests(nobody_gets_in_without_the_key, broken_messages_do_no_harm))
