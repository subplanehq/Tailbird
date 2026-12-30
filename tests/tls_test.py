#!/usr/bin/env python3
"""tls_test.py KAFKA_PORT HTTP_PORT FOLDER: checks TLS on both ports and the login of the HTTP side."""
import base64, concurrent.futures, http.client, ssl, sys
from restart_test import *

USER = ["--sasl-user", "admin:right:one", "--require-auth"]


# with -addext, OpenSSL 1.1.1 would add basicConstraints to its own instead of replacing them, and nobody may accept both
settings = folder / "certificate.cnf"
settings.write_text("""[req]
distinguished_name = name
x509_extensions = extensions
[name]
[extensions]
subjectAltName = DNS:localhost,IP:127.0.0.1
basicConstraints = critical,CA:FALSE
""")


def certificate(kind):
    """A certificate for localhost that signs itself, and a client that trusts nothing else."""
    cert, key = folder / f"{kind[0]}.crt", folder / f"{kind[0]}.key"
    subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", *kind[1:], "-keyout", key, "-out", cert, "-days", "2", "-subj", "/CN=localhost",
                    "-config", settings], check=True, capture_output=True)
    return ["--tls-cert", cert, "--tls-key", key], ssl.create_default_context(cafile=cert)


rsa = certificate(["rsa", "rsa:2048"])
ec = certificate(["ec", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-pkeyopt", "ec_param_enc:named_curve"])


def over_tls(client, context):
    client.connect()
    client._sock = context.wrap_socket(client._sock, server_hostname="localhost", suppress_ragged_eofs=False)


def web(method, path, context=None, login=None, **headers):
    c = http.client.HTTPSConnection("localhost", web_port, context=context, timeout=10) if context else http.client.HTTPConnection("127.0.0.1", web_port, timeout=10)
    if login:
        headers["Authorization"] = "Basic " + base64.b64encode(login.encode()).decode()
    c.request(method, path, headers=headers)
    r = c.getresponse()
    r.read()
    c.close()
    return r.status


def tls_server(name, *flags, context):
    s = Server(name, *flags)
    openssl = subprocess.run(["openssl", "version"], capture_output=True, text=True).stdout
    assert s.process.poll() is None, f"the server ended with {s.process.poll()}, with a certificate by {openssl.strip()}: {s.log.read_text()}"
    s.client.close()
    over_tls(s.client, context)
    return s


def clients_work_over_tls():
    for flags, context in (rsa, ec):
        s = tls_server("tls", *flags, "--durable", context=context)
        assert s.client._sock.version() == "TLSv1.3"
        s.create("t")
        sent = [b"%d " % i * n for i, n in enumerate((1, 10, 5000, 60_000, 300_000))]
        for value in sent:
            s.send("t", value)
        assert [v for _, v in s.read("t")[0]] == sent

        def another(n):
            c = object.__new__(Server)
            c.client = KafkaClient("127.0.0.1", kafka, 20)
            over_tls(c.client, context)
            values = [b"%d-%d " % (n, i) * 1000 for i in range(20)]
            c.create(f"t{n}")
            for v in values:
                c.send(f"t{n}", v)
            assert [v for _, v in c.read(f"t{n}")[0]] == values, "messages were mixed up"
            c.client.close()

        with concurrent.futures.ThreadPoolExecutor(12) as pool:
            list(pool.map(another, range(12)))
        assert web("GET", "/", context) == 200 and web("GET", "/metrics", context) == 200
        s.stop()
        subprocess.run(["rm", "-r", folder / "tls"], check=True)


def others_are_turned_away():
    flags, context = rsa
    s = tls_server("strict", *flags, context=context)
    for port in (kafka, web_port):
        for bytes_ in (b"GET / HTTP/1.1\r\nHost: x\r\n\r\n", b"\0\0\0\x0a" * 200, b"\x16\3\1\2\0" + b"\1" * 512):
            with socket.create_connection(("127.0.0.1", port), 10) as c:
                c.sendall(bytes_)
                c.settimeout(10)
                try:
                    answer = c.recv(4096)
                except ConnectionResetError:
                    answer = b""
                assert not answer or answer[0] == 21, f"answered without TLS: {answer[:40]}"
        old = ssl.create_default_context(cafile=flags[1])
        old.maximum_version = ssl.TLSVersion.TLSv1_2
        try:
            old.wrap_socket(socket.create_connection(("127.0.0.1", port), 10), server_hostname="localhost")
            raise AssertionError("TLS 1.2 was accepted")
        except (ssl.SSLError, ConnectionError):
            pass
    # hellos that never end don't hold up others
    slow = [socket.create_connection(("127.0.0.1", port), 10) for port in (kafka, web_port) for _ in range(20)]
    for c in slow:
        c.sendall(b"\x16\3\1")
    s.create("t")
    assert s.send("t", b"still here") == 0 and web("GET", "/", context) == 200
    for c in slow:
        c.close()
    s.stop()


def a_server_ends_connections_properly():
    flags, context = ec
    s = tls_server("ends", *flags, *USER, context=context)
    s.client._sock.sendall(s.client._build_frame(API_METADATA, 1, b"\0\0\0\0")[1])  # not allowed without a login
    assert s.client._sock.recv(1) == b"", "the server cut the connection"
    s.stop()


def http_needs_the_login():
    for flags, context in (([], None), ec):
        s = Server("login", *USER, *flags)
        right = "admin:right:one"
        assert web("GET", "/health", context) == 200, "health checks have no login"
        for path in ("/", "/metrics", "/subjects", "/health/../metrics"):
            for login in (None, "admin:wrong", "other:right:one", "admin", ":", "admin:"):
                assert web("GET", path, context, login) == 401, (path, login)
        for method in ("POST", "PUT", "DELETE", "HEAD"):
            assert web(method, "/subjects", context) == 401, method
        assert web("GET", "/", context, right) == 200 and web("GET", "/metrics", context, right) == 200
        assert web("GET", "/metrics", context, Authorization="Bearer x") == 401
        assert web("POST", "/subjects", context, right, **{"Sec-Fetch-Site": "cross-site"}) == 403
        assert web("POST", "/subjects", context, right, **{"Sec-Fetch-Site": "same-origin"}) != 403
        s.stop()


def new_certificates_are_taken():
    flags, context = rsa
    cert, key = folder / "changing.crt", folder / "changing.key"
    cert.write_bytes(flags[1].read_bytes()), key.write_bytes(flags[3].read_bytes())
    s = tls_server("changing", "--tls-cert", cert, "--tls-key", key, context=context)
    s.create("t")

    def usable(context):
        try:
            return web("GET", "/health", context) == 200
        except ssl.SSLCertVerificationError:
            return False

    def wait_for(done, what):
        end = time.time() + 20
        while not done():
            assert time.time() < end, what
            time.sleep(0.2)

    old, new = ec[0], ec[1]
    # the certificate alone doesn't fit the old key
    cert.write_bytes(old[1].read_bytes())
    wait_for(lambda: "stays in use" in s.log.read_text(), "a certificate without its key was accepted")
    assert usable(context) and not usable(new)
    key.write_bytes(old[3].read_bytes())
    wait_for(lambda: usable(new), "the new certificate isn't used")
    assert not usable(context)
    assert s.send("t", b"on the old connection") == 0
    cert.unlink()
    time.sleep(3)
    assert usable(new), "a missing file stopped the server"
    s.stop()


class Authority:
    """Makes certificates like a company would for its clients."""
    def __init__(self, name, called=None):
        self.name, self.cert, self.key = name, folder / f"{name}.crt", folder / f"{name}.key"
        self.run("req", "-x509", "-nodes", "-newkey", "rsa:2048", "-keyout", self.key, "-out", self.cert, "-days", "2", "-subj", f"/CN={called or name}", "-config", self.settings("ca", "basicConstraints = critical,CA:TRUE\nkeyUsage = critical,keyCertSign"))

    def run(self, *arguments):
        subprocess.run(["openssl", *arguments], check=True, capture_output=True)

    def settings(self, name, extensions):
        file = folder / f"{self.name}-{name}.cnf"
        file.write_text(f"[req]\ndistinguished_name = name\nx509_extensions = extensions\n[name]\n[extensions]\n{extensions}\n")
        return file

    def client(self, name, subject, usage="clientAuth", days=2, new=("rsa:2048",), ca="FALSE"):
        """The certificate and key of a client."""
        cert, key, request = (folder / f"{self.name}-{name}.{end}" for end in ("crt", "key", "csr"))
        extensions = self.settings(name, f"basicConstraints = critical,CA:{ca}\nextendedKeyUsage = {usage}")
        self.run("req", "-nodes", "-newkey", *new, "-keyout", key, "-out", request, "-subj", subject, "-utf8", "-config", extensions)
        self.run("x509", "-req", "-in", request, "-CA", self.cert, "-CAkey", self.key, "-CAcreateserial", "-out", cert, "-days", str(days), "-extfile", extensions, "-extensions", "extensions")
        return cert, key


def with_certificate(context_flags, pair=None):
    context = ssl.create_default_context(cafile=context_flags[1])
    if pair:
        context.load_cert_chain(*pair)
    return context


def turned_away_at(port, context):
    """Whether a port refuses a client. In TLS 1.3 it only hears of that when it reads."""
    try:
        with context.wrap_socket(socket.create_connection(("127.0.0.1", port), 10), server_hostname="localhost") as c:
            c.sendall(b"\0\0\0\x0a\0\x12\0\0\0\0\0\1\xff\xff" if port != web_port else b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
            return not c.recv(100)
    except (ssl.SSLError, ConnectionError):
        return True


def turned_away(context):
    answers = {turned_away_at(port, context) for port in (kafka, web_port)}
    assert len(answers) == 1, "the ports differ"
    return answers.pop()


def clients_need_their_certificates():
    flags = ec[0]
    ours, others = Authority("ours"), Authority("others")
    curve = ("ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-pkeyopt", "ec_param_enc:named_curve")
    ada, bob = ours.client("ada", "/O=Example, Inc./CN=ada"), ours.client("bob", "/CN=bob", new=curve)
    s = tls_server("mutual", *flags, "--tls-client-ca", ours.cert, "--admin", "CN=ada,O=Example\\, Inc.", context=with_certificate(flags, ada))
    s.create("t")
    assert s.send("t", b"hello") == 0
    assert web("GET", "/", with_certificate(flags, ada)) == 200 and web("GET", "/health", with_certificate(flags, bob)) == 200
    assert web("GET", "/", with_certificate(flags, bob)) == 403, "a rule was not applied to a client with a certificate"
    c = object.__new__(Server)
    c.client = KafkaClient("127.0.0.1", kafka, 20)
    over_tls(c.client, with_certificate(flags, bob))
    try:
        c.send("t", b"no")
        raise SystemExit("a client without the right wrote")
    except AssertionError as refused:
        assert "'error_code': 29" in str(refused), refused
    c.client.close()
    wrong = {
        "no certificate": None,
        "another authority": others.client("ada", "/O=Example, Inc./CN=ada"),
        "an authority of the same name": Authority("twin", called="ours").client("ada", "/O=Example, Inc./CN=ada"),
        "a certificate for servers": ours.client("server", "/CN=ada", usage="serverAuth"),
        "an authority as a client": ours.client("sub", "/CN=ada", ca="TRUE"),
        "one that is over": ours.client("over", "/CN=ada", days=0),
        "one that signs itself": (rsa[0][1], rsa[0][3]),
    }
    time.sleep(1.1)  # the one for no days is valid until the end of this second
    for why, pair in wrong.items():
        assert turned_away(with_certificate(flags, pair)), f"let in with {why}"
    assert not turned_away(with_certificate(flags, bob)) and s.send("t", b"still here") >= 0
    s.stop()
    # with --require-auth, the login says who it is, and it takes both
    s = tls_server("both", *flags, *USER, "--tls-client-ca", ours.cert, context=with_certificate(flags, bob))
    assert turned_away(with_certificate(flags)) and web("GET", "/", with_certificate(flags, bob)) == 401
    assert web("GET", "/", with_certificate(flags, bob), "admin:right:one") == 200
    s.stop()


def bad_certificates_are_refused():
    (_, cert, _, _), other = rsa[0], ec[0][3]
    for flags, code in ((["--tls-cert", cert], 2), (["--tls-cert", cert, "--tls-key", other], 1), (["--tls-cert", folder / "none", "--tls-key", other], 1),
                        (["--tls-client-ca", cert], 2), ([*rsa[0], "--tls-client-ca", other], 1)):
        r = subprocess.run([binary, "start", "--port", str(kafka), "--http-port", str(web_port), "--data-dir", folder / "bad", *flags], capture_output=True, text=True, timeout=10)
        assert r.returncode == code and "failed" in r.stdout, (r.returncode, r.stdout)


if __name__ == "__main__":
    sys.exit(run_tests(clients_work_over_tls, others_are_turned_away, a_server_ends_connections_properly, http_needs_the_login, new_certificates_are_taken, clients_need_their_certificates, bad_certificates_are_refused))
