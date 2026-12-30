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


def bad_certificates_are_refused():
    (_, cert, _, _), other = rsa[0], ec[0][3]
    for flags, code in ((["--tls-cert", cert], 2), (["--tls-cert", cert, "--tls-key", other], 1), (["--tls-cert", folder / "none", "--tls-key", other], 1)):
        r = subprocess.run([binary, "start", "--port", str(kafka), "--http-port", str(web_port), "--data-dir", folder / "bad", *flags], capture_output=True, text=True, timeout=10)
        assert r.returncode == code and "failed" in r.stdout, (r.returncode, r.stdout)


if __name__ == "__main__":
    sys.exit(run_tests(clients_work_over_tls, others_are_turned_away, a_server_ends_connections_properly, http_needs_the_login, bad_certificates_are_refused))
