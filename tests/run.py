#!/usr/bin/env python3
"""Runs the tests that need a server against ./tailbird, side by side, each on its own server and empty folder."""
import concurrent.futures, os, pathlib, socket, subprocess, sys, tempfile, time
import ports
from bucket import Bucket

here = pathlib.Path(__file__).resolve().parent
TESTS = {  # name: server flags (None: the script starts its own), script, its flags
    "clients, in memory": ([], "e2e_kafka_test.py", ["--kafka-port", "{kafka}", "--http-port", "{http}"]),
    "clients, durable": (["--durable"], "e2e_kafka_test.py", ["--kafka-port", "{kafka}", "--http-port", "{http}"]),
    "HTTP fuzzing": ([], "http_fuzz_bench.py", ["--port", "{http}", "--mode", "fuzz"]),
    "Kafka fuzzing": ([], "kafka_fuzz_bench.py", ["--port", "{kafka}", "--mode", "fuzz"]),
    "compression and admin": ([], "kafka_fuzz_bench.py", ["--port", "{kafka}", "--mode", "interop"]),
    "restarts and full disks": (None, "restart_test.py", ["{kafka}", "{http}", "{folder}"], [
        "everything_survives", "schemas_and_shares_survive", "waiting_fetches_hear_at_once", "created_topics_list_their_settings", "unreadable_requests_end_the_connection", "large_batches_in_memory", "senders_that_share_a_sync_all_get_answers",
        "full_disk_confirms_nothing", "deleted_messages_free_the_disk", "damage_is_refused"]),
    "restarts under load": (None, "restart_test.py", ["{kafka}", "{http}", "{folder}"], ["many_senders_lose_nothing"]),
    "a log that shrinks": (None, "log_files_test.py", ["{kafka}", "{http}", "{folder}"], ["the_log_shrinks", "damaged_files_are_refused"]),
    "a log that shrinks, crashes": (None, "log_files_test.py", ["{kafka}", "{http}", "{folder}"], ["crashes_while_it_shrinks_lose_nothing"]),
    "TLS and logins": (None, "tls_test.py", ["{kafka}", "{http}", "{folder}"]),
    "strangers": (None, "strangers_test.py", ["{kafka}", "{http}", "{folder}"], ["a_login_is_for_the_user_who_proved_it", "a_crowd_leaves_the_web_side_open", "a_flood_is_not_kept", "pages_of_other_sites_change_nothing"]),
    "strangers, silent": (None, "strangers_test.py", ["{kafka}", "{http}", "{folder}"], ["silent_clients_have_to_go"]),
    "TLS, attacked": (None, "tls_attack_test.py", ["{kafka}", "{http}", "{folder}"]),
    "clients, in a bucket": (["--bucket", "s3://box/here", "--s3-endpoint", "{store}", "--flush-ms", "5", "--node-id", "1"], "e2e_kafka_test.py", ["--kafka-port", "{kafka}", "--http-port", "{http}", "--fixed-voters"]),
    "without a disk": (None, "diskless_test.py", ["{kafka}", "{http}", "{folder}"], [
        "a_new_server_finds_everything_in_the_bucket", "a_lost_answer_neither_loses_nor_repeats", "nothing_is_confirmed_while_the_bucket_is_down",
        "readers_never_wait_and_see_only_what_is_confirmed", "a_server_without_its_port_leaves_the_bucket_alone", "damage_in_the_bucket_is_refused",
        "a_long_log_is_not_read_twice", "the_store_encrypts_or_is_refused", "old_messages_expire"]),
    "without a disk, clean-ups": (None, "diskless_test.py", ["{kafka}", "{http}", "{folder}"], [
        "the_bucket_stays_small", "joined_batches_read_like_single_ones", "compacted_topics_keep_the_last_of_every_key", "an_old_server_cannot_go_on", "a_server_that_slept_through_everything_confirms_nothing"]),
    "one bucket, many servers": (None, "many_servers_test.py", ["{kafka}", "{http}", "{folder}"], [
        "every_server_takes_everything", "waiting_fetches_hear_at_once_everywhere", "partitions_are_spread_over_the_servers", "answers_keep_their_order", "the_web_side_is_the_same_everywhere", "a_certificate_counts_on_every_server", "schemas_and_shares_are_everywhere", "a_server_takes_nobody_before_it_knows_who_leads",
        "many_start_at_once_and_one_leads", "logins_and_rights_hold_on_every_server", "users_may_only_do_what_rules_allow", "strangers_get_little_memory", "strangers_get_nothing", "a_crowd_does_not_keep_servers_apart", "two_servers_with_one_number_are_refused",
        "the_client_suite_passes_through_a_follower", "followers_outlive_clean_ups", "large_sends_go_out_in_parts"]),
    "one bucket, takeovers": (None, "many_servers_test.py", ["{kafka}", "{http}", "{folder}"], ["the_leader_dies_under_load", "a_silent_leader_is_replaced_and_follows"]),
    "one bucket, outages": (None, "many_servers_test.py", ["{kafka}", "{http}", "{folder}"], ["an_outage_of_the_store_passes", "a_server_waits_for_a_store_that_is_not_ready", "nobody_waits_for_ever", "clients_of_a_follower_stay_connected"]),
    "one bucket, busy servers": (None, "many_servers_test.py", ["{kafka}", "{http}", "{folder}"], [
        "one_request_may_be_as_large_as_in_kafka", "a_busy_server_uploads_for_its_clients", "the_client_suite_passes_through_a_busy_follower"]),
    "one bucket, crashes at random": (None, "chaos.py", ["8", "3", "{folder}", str(here.parent / "tailbird")]),
    "several servers": (None, "cluster_test.py", ["{kafka}", "{http}", "{folder}"]),
}


def answers(port):
    try:
        socket.create_connection(("127.0.0.1", port), 1).close()
        return True
    except OSError:
        return False


def timed(*args):
    began = time.monotonic()
    return *run(*args), time.monotonic() - began


def run(test, kafka, http, first_port, folder):
    env = {**os.environ, "TEST_PORTS": str(first_port)}
    flags, script, args, *only = test
    args = [a.format(kafka=kafka, http=http, folder=folder) for a in args]
    command = [sys.executable, "-B", here / script, *args]
    if flags is None:
        r = subprocess.run(command, capture_output=True, text=True, timeout=300, env={**env, "ONLY": " ".join(only[0] if only else [])})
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
    jobs = {}
    for i, (name, test) in enumerate(TESTS.items()):
        folder = pathlib.Path(tmp, str(i))
        folder.mkdir()
        ports.mine = ports.FIRST + i * ports.EACH
        kafka, http = ports.free_ports(2)
        jobs[name] = pool.submit(timed, test, kafka, http, ports.mine + ports.used, folder)
        ports.used = 0
    failed = False
    for name, job in jobs.items():
        ok, output, seconds = job.result()
        print(f"{'ok' if ok else 'FAILED'}: {name} ({seconds:.0f} s)" + ("" if ok else "\n" + output))
        failed |= not ok
import ast  # a test that nobody runs would go unnoticed
missed = set()
for script in {t[1] for t in TESTS.values() if t[3:]}:
    calls = [c for c in ast.walk(ast.parse((here / script).read_text())) if isinstance(c, ast.Call) and getattr(c.func, "id", "") == "run_tests"]
    missed |= {t.id for c in calls for t in c.args} - {n for t in TESTS.values() for names in t[3:] for n in names}
if missed:
    failed = True
    print("FAILED: run.py leaves out", *missed)
sys.exit(failed)
