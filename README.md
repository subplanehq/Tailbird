<h1><img src="logo/logo.svg" alt="tailbird" height="96"></h1>

Fast and very lightweight Kafka-compatible broker in one 2 MB binary, written in [Blood](https://github.com/anomalyco/blood). It runs on one machine and keeps messages in memory.

![tailbird in memory and with --durable, compared on speed, waiting time and memory](bench/chart.svg)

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

Needs Blood 0.0.26. Tested on macOS with Apple silicon only.

```sh
blood build tailbird_server.main --release -o tailbird
./tailbird start --port 9092 --http-port 8080
```

Then point a Kafka client at `127.0.0.1:9092`, or open <http://127.0.0.1:8080>. `tailbird help` lists the commands. `./check.sh` runs the unit tests, then [tests/run.py](tests/run.py) tests running servers over Kafka and HTTP. It needs Python 3.

## Benchmarks

Measured on 2026-12-30 on an Apple M1 Pro with 10 cores, with the load on the same machine: 1 KB messages, 4 partitions, one copy of the data, no TLS.

**These numbers don't compare tailbird with Kafka.** Kafka keeps its log on disk and tailbird doesn't yet, so a comparison would flatter tailbird.

<details>
<summary>All results</summary>

| | in memory | `--durable` |
|---|---|---|
| Messages/s, 1 sender | 20,050 | 140 |
| Median wait, 1 sender | 0.045 ms | 7.0 ms |
| p99 wait, 1 sender | 0.10 ms | 12.1 ms |
| Messages/s, 64 senders | 84,090 | 166 |
| Median wait, 64 senders | 0.67 ms | 18.9 ms |
| p99 wait, 64 senders | 2.9 ms | 2,824 ms |
| Messages/s, in batches | 775,700 | 15,850 |
| Messages/s, read back | 1,684,000 | 823,200 |
| Start, until it answers | 4.4 ms | 75 ms |
| Memory after start | 2.9 MB | 5.2 MB |
| Memory holding 41 MB of messages | 155 MB | 161 MB |

Medians of three rounds in turns. Senders wait for each answer before they send the next message. The batched load sends 400,000 messages in memory and 40,000 with `--durable`, and every message is checked when it is read back. Not measured: other machines, Linux, several consumers, long runs.

</details>

To run it again you need Go. It takes about a minute:

```sh
bench/run.py
```

## License

[Apache 2.0](LICENSE)
