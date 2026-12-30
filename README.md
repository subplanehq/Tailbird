<h1><img src="logo/logo.svg" alt="tailbird" height="96"></h1>

Fast and very lightweight Kafka-compatible broker in one 2 MB binary, written in [Blood](https://github.com/anomalyco/blood). It runs on one machine and keeps messages in memory.

![tailbird, Kafka and Redpanda compared on speed, waiting time and memory](bench/chart.svg)

**tailbird is an early preview. Don't keep data in it that you need:**

- **By default nothing is saved.** A restart starts empty.
- **`--durable` works only for the first 2 MB or so.** Each write is synced to a 2 MB log on disk, but once the log has wrapped around, a restart loses the topics and their messages.
- **A batch over 128 KB stops the server.** Set `batch.size` in your clients below that.
- **No cluster yet.** The server runs alone, with one copy of the data.
- **Not safe on an open network.** There is no TLS, the HTTP side has no login, and delegation tokens are signed with a key that is in this repository.

## How it works

```text
Kafka clients ─► wire protocol ─► broker: topics, groups, transactions, all in memory
                                    │ with --durable
                                    ▼
                                  log on disk, synced before the answer

Browsers, tools ─► HTTP: console, metrics, schema registry, admin API
```

- **It speaks Kafka's own protocol,** so existing clients work. The benchmark uses [franz-go](https://github.com/twmb/franz-go), and the fuzz tests cover 66 kinds of request.
- **HTTP is built in:** a console at `/`, Prometheus metrics at `/metrics`, and a schema registry.
- **Raft and object storage are written but not connected.** The server uses Raft with itself as the only member, and keeps its objects in memory.
- **A simulator looks for lost data.** `tailbird sim` runs random faults against a model of the design. With `--bug` it plants a known bug that the checks have to catch.

The code is the source of truth. Each folder in `crates/` is one part, with its tests beside it.

## Try it

Needs Blood 0.0.26. Tested on macOS with Apple silicon. The benchmarks ran on Linux, but not the other tests.

```sh
blood build tailbird_server.main --release -o tailbird
./tailbird start --port 9092 --http-port 8080
```

Then point a Kafka client at `127.0.0.1:9092`, or open <http://127.0.0.1:8080>. `tailbird help` lists the commands. `./check.sh` runs the unit tests, then [tests/run.py](tests/run.py) tests running servers over Kafka and HTTP. It needs Python 3.

## Benchmarks

Measured on 2026-12-30 in Linux containers on an Apple M1 Pro: 2 cores and 4 GB for the server, 4 other cores for the load, 1 KB messages, 4 partitions, one copy of the data, no TLS. **Only gaps of 2 times or more count.**

- **Memory is where tailbird wins:** 4 MB after start, against 258 MB for Redpanda and 354 MB for Kafka. But tailbird keeps every message in memory, about 3 bytes for each byte stored, so its memory grows with the data. The others keep theirs on disk.
- **Speed is about the same** when writes aren't synced before the answer. This flatters tailbird: it never writes these messages to disk, and the others do so soon after.
- **With each write synced, Redpanda is far ahead** with 64 senders, and Kafka is ahead of tailbird. tailbird syncs one request after the other, and its log is only 2 MB.

<details>
<summary>All results, not synced before the answer</summary>

| | tailbird | Kafka 4.4.0 | Redpanda 26.2.2 |
|---|---|---|---|
| Messages/s, 1 sender | 14,230 | 8,500 | 17,670 |
| Messages/s, 64 senders | 96,440 | 74,690 | 73,860 |
| Messages/s, in batches | 421,100 | 480,900 | 429,300 |
| Messages/s, read back | 1,352,000 | 1,207,000 | 1,319,000 |
| Median wait, 1 sender | 0.07 ms | 0.11 ms | 0.04 ms |
| p99 wait, 1 sender | 0.12 ms | 0.24 ms | 0.17 ms |
| Median wait, 64 senders | 0.38 ms | 0.60 ms | 0.70 ms |
| p99 wait, 64 senders | 5.1 ms | 4.0 ms | 3.1 ms |
| Memory after start | **4.2 MB** | 354 MB | 258 MB |
| Memory holding 41 MB of messages | **132 MB** | 412 MB | 302 MB |

</details>

<details>
<summary>All results, each write synced to disk before the answer</summary>

| | tailbird | Kafka 4.4.0 | Redpanda 26.2.2 |
|---|---|---|---|
| Messages/s, 1 sender | 400 | 523 | 342 |
| Messages/s, 64 senders | 474 | 1,270 | **5,846** |
| Messages/s, in batches | 29,350 | 25,000 | 44,170 |
| Messages/s, read back | 866,300 | 982,300 | 794,100 |
| Median wait, 1 sender | 2.2 ms | 1.3 ms | 2.7 ms |
| p99 wait, 1 sender | 6.2 ms | 6.8 ms | 6.8 ms |
| Median wait, 64 senders | 134 ms | 45.7 ms | **10.6 ms** |
| p99 wait, 64 senders | 150 ms | 89.1 ms | **25.1 ms** |
| Memory after start | **6.5 MB** | 353 MB | 258 MB |
| Memory holding 41 MB of messages | **136 MB** | 414 MB | 295 MB |

The disk of the virtual machine was noisy: the same load differed by up to 5 times between rounds. tailbird ran with `--durable`, Kafka with `log.flush.interval.messages=1`, and Redpanda with `acks=all` and write caching off.

</details>

Medians of three rounds in turns, after a warm-up. Bold marks a lead of 2 times or more over both others. Senders wait for each answer before they send the next message. Batches are at most 100 KB, because tailbird stops at larger ones. Every message of the batched load is checked when it is read back. Redpanda's image comes in developer mode, which never syncs, so that is turned off. Not measured: several machines, TLS, long runs, more data than memory.

To run it again you need Docker, Go and a Linux build of tailbird. It takes about 6 minutes:

```sh
bench/run.py path/to/linux/tailbird
```

## License

[Apache 2.0](LICENSE)
