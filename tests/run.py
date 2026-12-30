#!/usr/bin/env python3
"""Runs the tests that need a server against ./tailbird, side by side, each on its own server and empty folder."""
import concurrent.futures, os, pathlib, socket, subprocess, sys, tempfile, time
from bucket import Bucket

here = pathlib.Path(__file__).resolve().parent
TESTS = {  # name: server flags (None: the script starts its own), script, its flags
    "clients, in memory": ([], "e2e_kafka_test.py", ["--kafka-port", "{kafka}", "--http-port", "{http}"]),
    "clients, durable": (["--durable"], "e2e_kafka_test.py", ["--kafka-port", "{kafka}", "--http-port", "{http}"]),
    "HTTP fuzzing": ([], "http_fuzz_bench.py", ["--port", "{http}", "--mode", "fuzz"]),
    "Kafka fuzzing": ([], "kafka_fuzz_bench.py", ["--port", "{kafka}", "--mode", "fuzz"]),
    "compression and admin": ([], "kafka_fuzz_bench.py", ["--port", "{kafka}", "--mode", "interop"]),
    "restarts and full disks": (None, "restart_test.py", ["{kafka}", "{http}", "{folder}"], [
        "everything_survives", "created_topics_list_their_settings", "large_batches_in_memory", "senders_that_share_a_sync_all_get_answers",
        "full_disk_confirms_nothing", "deleted_messages_free_the_disk", "damage_is_refused"]),
    "restarts under load": (None, "restart_test.py", ["{kafka}", "{http}", "{folder}"], ["many_senders_lose_nothing"]),
    "TLS and logins": (None, "tls_test.py", ["{kafka}", "{http}", "{folder}"]),
    "clients, in a bucket": (["--bucket", "s3://box/here", "--s3-endpoint", "{store}", "--flush-ms", "5"], "e2e_kafka_test.py", ["--kafka-port", "{kafka}", "--http-port", "{http}", "--fixed-voters"]),
    "without a disk": (None, "diskless_test.py", ["{kafka}", "{http}", "{folder}"]),
    "several servers": (None, "cluster_test.py", ["{kafka}", "{http}", "{folder}"]),
}


def free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def answers(port):
    try:
        socket.create_connection(("127.0.0.1", port), 1).close()
        return True
    except OSError:
        return False


def timed(*args):
    began = time.monotonic()
    return *run(*args), time.monotonic() - began


def run(test, kafka, http, folder):
    flags, script, args, *only = test
    args = [a.format(kafka=kafka, http=http, folder=folder) for a in args]
    command = [sys.executable, "-B", here / script, *args]
    if flags is None:
        r = subprocess.run(command, capture_output=True, text=True, timeout=300, env={**os.environ, "ONLY": " ".join(only[0] if only else [])})
        return r.returncode == 0, r.stdout + r.stderr
    if "{store}" in flags:
        flags = [f.format(store=Bucket().url) for f in flags]
    log = folder / "server.log"
    with log.open("w") as out:
        server = subprocess.Popen([here.parent / "tailbird", "start", "--port", str(kafka), "--http-port", str(http),
                                   "--data-dir", folder / "data", *flags], stdout=out, stderr=out,
                                  env={**os.environ, "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "a test key"})
    try:
        for _ in range(200):
            if server.poll() is not None or (answers(kafka) and answers(http)):
                break
            time.sleep(0.05)
        r = subprocess.run(command, capture_output=True, text=True, timeout=300)
        alive = server.poll() is None
        return r.returncode == 0 and alive, r.stdout + r.stderr + ("" if alive else "\nthe server stopped:\n" + log.read_text())
    finally:
        server.kill()
        server.wait()


with tempfile.TemporaryDirectory() as tmp, concurrent.futures.ThreadPoolExecutor() as pool:
    ports, jobs = free_ports(2 * len(TESTS)), {}
    for i, (name, test) in enumerate(TESTS.items()):
        folder = pathlib.Path(tmp, str(i))
        folder.mkdir()
        jobs[name] = pool.submit(timed, test, *ports[2 * i:2 * i + 2], folder)
    failed = False
    for name, job in jobs.items():
        ok, output, seconds = job.result()
        print(f"{'ok' if ok else 'FAILED'}: {name} ({seconds:.0f} s)" + ("" if ok else "\n" + output))
        failed |= not ok
import ast  # a test that nobody runs would go unnoticed
tests = ast.parse((here / "restart_test.py").read_text()).body[-1].body[0].value.args[0].args
missed = {t.id for t in tests} - {n for t in TESTS.values() for names in t[3:] for n in names}
if missed:
    failed = True
    print("FAILED: run.py leaves out", *missed)
sys.exit(failed)
