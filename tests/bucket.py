"""A small S3 store in memory, which can be told to fail."""
import http.server, re, socket, threading, time, urllib.parse
from xml.sax.saxutils import escape


class Bucket:
    def __init__(self, port=0):
        self.objects, self.lock, self.log = {}, threading.Lock(), []
        self.delay = 0  # seconds that every request takes
        self.rate = 0  # bytes per second that one connection gets, 0 for no limit
        self.encrypts, self.plain = True, 0  # whether it can encrypt, and how many objects came without asking for it
        self.down = False  # answer 503 to everything
        self.lose = 0  # how many of the next writes go through without their answer
        store = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                super().setup()
                self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

            def log_message(self, *_):
                pass

            def answer(self, status, body=b"", **headers):
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                for k, v in headers.items():
                    self.send_header(k.replace("_", "-"), v)
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(body)

            def refuse(self, status, code):
                self.answer(status, f"<Error><Code>{code}</Code><Message>on purpose</Message></Error>".encode())

            def handle_one(self):
                path, _, query = self.path.partition("?")
                key = urllib.parse.unquote(path).split("/", 2)[2:]
                key, query = key[0] if key else "", dict(urllib.parse.parse_qsl(query, keep_blank_values=True))
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                store.log.append((self.command, key, len(body)))
                if store.delay:
                    time.sleep(store.delay)
                if store.rate:
                    time.sleep(len(body) / store.rate)
                if store.down:
                    return self.refuse(503, "SlowDown")
                if "AWS4-HMAC-SHA256 Credential=test/" not in self.headers.get("Authorization", ""):
                    return self.refuse(403, "InvalidAccessKeyId")
                with store.lock:
                    if self.command == "PUT":
                        if self.headers.get("If-None-Match") == "*" and key in store.objects:
                            return self.refuse(412, "PreconditionFailed")
                        store.objects[key] = body
                        sealed = self.headers.get("x-amz-server-side-encryption")
                        store.plain += not sealed
                        if store.lose:
                            store.lose -= 1
                            self.close_connection = True
                            return self.connection.shutdown(socket.SHUT_RDWR)
                        return self.answer(200, **({"x_amz_server_side_encryption": sealed} if sealed and store.encrypts else {}))
                    if self.command == "DELETE":
                        store.objects.pop(key, None)
                        return self.answer(204)
                    if not key:
                        found = sorted(k for k in store.objects if k.startswith(query.get("prefix", "")) and k > query.get("start-after", ""))[:1000]
                        items = "".join(f"<Contents><Key>{escape(k)}</Key><Size>{len(store.objects[k])}</Size></Contents>" for k in found)
                        return self.answer(200, f"<ListBucketResult>{items}</ListBucketResult>".encode())
                    data = store.objects.get(key)
                if data is None:
                    return self.refuse(404, "NoSuchKey")
                span = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
                part = data[int(span[1]):int(span[2]) + 1] if span else data
                if store.rate:
                    time.sleep(len(part) / store.rate)
                self.answer(206 if span else 200, part)

            do_GET = do_PUT = do_DELETE = do_HEAD = handle_one

        class Server(http.server.ThreadingHTTPServer):
            daemon_threads, request_queue_size = True, 128

            def handle_error(self, *_):
                pass  # clients that were killed

        self.server = Server(("127.0.0.1", port), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def keys(self, start):
        with self.lock:
            return sorted(k for k in self.objects if k.startswith(start))
