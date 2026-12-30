<h1 align="center"><img src="logo/logo.svg" alt="tailbird" height="96"></h1>

<p align="center"><img src="bench/chart.svg" alt="tailbird, Kafka and Redpanda compared on speed, waiting time and memory" width="100%"></p>

<p align="center"><sub>One server of each with a local disk. The <a href="#how-fast-it-is">numbers without disks</a> are further down.</sub></p>

<p align="center">
  <strong>Diskless, Kafka-compatible streaming.</strong><br>
  <sub>All data in object storage · Works with your Kafka clients · One small binary · Written in Blood</sub>
</p>

<p align="center">
  <a href="#how-to-use-it">Quickstart</a> &nbsp;·&nbsp;
  <a href="#how-it-works">How it works</a> &nbsp;·&nbsp;
  <a href="#capabilities">Capabilities</a> &nbsp;·&nbsp;
  <a href="#status">Status</a> &nbsp;·&nbsp;
  <a href="crates">Source</a> &nbsp;·&nbsp;
  <a href="tests">Tests</a>
</p>

<hr>

tailbird is a streaming platform that speaks Kafka's own protocol and keeps
everything in object storage. Its servers have no data of their own, so there
are no disks to size, fill or move. Start more servers when you need them, stop
them when you don't, and point the Kafka clients and tools you already have at
any of them.

It is one 4 MB program, without a JVM. A web console, metrics and a schema
registry are in it. The bucket can be in [s0](https://github.com/subplanehq/s0)
or another store that speaks S3.

It is an early preview. Use it for development and tests, not for data you
can't afford to lose. [Status](#status) lists the limits.

## How it works

1. **A client sends messages to any server.** The server gathers what its
   clients send for a moment and uploads it as one object.
2. **One server, the leader, puts the writes in order.** When there is much to
   write, the others upload their clients' messages themselves, and the leader
   only notes where they are.
3. **A message is confirmed once it is in the bucket.** A server that dies takes
   nothing confirmed with it, and if it was the leader, another takes its place.
4. **Any server can answer a read**, from its memory or from the bucket.

The servers find each other through the bucket. No other service has to run
beside them.

## Capabilities

| Capability | What it gives you |
|---|---|
| **No disks** | Everything is in one bucket. Any number of servers share it, and all of them take reads and writes. |
| **Kafka protocol** | Produce, fetch, topics, configs and admin requests: 68 kinds of request in all. Existing clients connect without a plugin. |
| **Consumer groups** | Members share partitions and commit their offsets. Share groups are there too, and the groups of Kafka Streams. |
| **Transactions** | Idempotent producers, commit and abort, and reads that skip what was aborted. |
| **Compacted topics** | A topic can keep only the last message of every key. |
| **Compression** | gzip, snappy, lz4 and zstd batches are stored and returned as they were sent. |
| **Zones** | Clients are sent to servers in their own zone. |
| **Access control** | SASL logins with PLAIN and SCRAM-SHA-256, access rules (ACLs) as in Kafka, administrators, and client quotas. |
| **Encryption** | TLS 1.3 for Kafka clients, the console and the APIs, with certificates for clients if you want. With `--encrypt`, the store encrypts what is in the bucket. |
| **Schema registry** | Register schemas and check their compatibility over HTTP, on the same port as the console. |
| **Console and metrics** | A web console at `/` and Prometheus metrics at `/metrics`. |
| **Local disks, too** | Without a bucket, one server keeps messages in files, or three keep the same log with Raft. |

## Use cases

| Use case | What tailbird gives you |
|---|---|
| **Trying out diskless streaming** | Servers you can start and stop at any time, with your own store and your own Kafka clients. |
| **Local development** | A broker on your laptop that starts at once and needs very little memory. |
| **Integration tests** | A fresh, empty broker for each test run. |

## How to use it

A server has two ports: 9092 for Kafka clients and 8080 for HTTP.

**1. Get it.** The [releases](https://github.com/subplanehq/tailbird/releases) have
it for `linux-x86_64`, `linux-arm64` and `macos-arm64`, with `SHA256SUMS` to
compare. It is one file that needs nothing but the system: macOS 15, or a Linux
with glibc 2.34, such as Ubuntu 22.04, or newer. On x86-64 the processor has to
know AVX2 (x86-64-v3), and on arm64 Linux the dot product instructions of Armv8.2:

```sh
curl -fsSL https://github.com/subplanehq/tailbird/releases/download/v0.1.0/tailbird-0.1.0-linux-x86_64.tar.gz | tar xz --strip-components 1
```

Or build it, with Blood 0.0.26:

```sh
blood build tailbird_server.main --release -o tailbird
```

**2. Start a store.** tailbird needs one that speaks S3 and refuses to overwrite
an object when asked to (`If-None-Match`). Here it is
[s0](https://github.com/subplanehq/s0), on the same machine, with a bucket named
`messages`:

```sh
export AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=change-this
mkdir -p s0-data
MINIO_ROOT_USER=admin MINIO_ROOT_PASSWORD=change-this ./s0 server --data "$PWD/s0-data" --listen 127.0.0.1:9000 &
sleep 5
curl --aws-sigv4 aws:amz:us-east-1:s3 --user admin:change-this -X PUT http://127.0.0.1:9000/messages
```

**3. Start tailbird**, here three servers on one machine:

```sh
for n in 0 1 2; do
  ./tailbird start --port 909$((n + 2)) --http-port 808$n --flush-ms 0 \
    --bucket s3://messages/main --s3-endpoint http://127.0.0.1:9000 &
done
```

**4. Send and read messages** with any Kafka client, through different servers if
you like. Here with the tools that come with Kafka:

```sh
echo "first order" | bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic orders
bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9094 --topic orders --from-beginning --max-messages 1
```

It prints `first order`. The topic is created by the first message. Open
<http://127.0.0.1:8080> to see it in the console.

To only try the Kafka side, skip the store: `./tailbird start` runs one server
that keeps messages in files until it stops. `tailbird help` lists all commands.

### Settings for a bucket

| Flag | What it does |
|---|---|
| `--flush-ms 100` | How long to gather messages before saving them. Less is faster to confirm, and costs more requests. |
| `--own-uploads-kb 4096` | From how much on, in the time of a flush, a server uploads its clients' messages itself. |
| `--encrypt` | Has the store encrypt every object. s0 needs `--keys` for it; a store that can't is refused. |
| `--advertise HOST` | The name or address at which clients and the other servers reach this one. Needed if they are on other machines. |
| `--cluster-port PORT` | The port for the other servers. Without it, the system picks one. |
| `--zone ZONE` | Where this server is. Clients with `zone=ZONE` in their `client.id` are sent to servers of that zone. |
| `--cleanup-ms 60000` | How often to delete what is no longer needed. |

s0 answers within milliseconds, so there is no reason to gather messages first:
`--flush-ms 0`. Stores that take longer, or charge for each request, do better
with the default.

### How fast it is

`bench/diskless.py` measures three servers on one laptop, with 1 KB messages,
four clients that send and four that read. The first two stores are simulated,
in which each request takes a fixed time: 60 ms and at most 90 MB/s for each
connection, or 8 ms and 150 MB/s. Medians of three rounds:

| Store | `--flush-ms` | Load | Confirmed, median / 99% | Read by a consumer, median / 99% |
|---|--:|--:|--:|--:|
| Simulated, 60 ms | 100 | 40 MB/s | 344 / 522 ms | 404 / 585 ms |
| Simulated, 60 ms | 100 | 333 MB/s, the most it took | 584 / 973 ms | 606 / 985 ms |
| Simulated, 8 ms | 10 | 40 MB/s | 42 / 61 ms | 53 / 76 ms |
| Simulated, 8 ms | 10 | 631 MB/s, the most it took | 304 / 544 ms | 320 / 585 ms |
| s0 | 0 | 40 MB/s | 10 / 17 ms | 10 / 18 ms |
| s0 | 0 | 813 MB/s, the most it took | 239 / 469 ms | 249 / 486 ms |
| s0, three machines | 0 | 40 MB/s | 13 / 23 ms | 14 / 23 ms |
| s0, three machines | 0 | 559 MB/s, the most it took | 341 / 677 ms | 352 / 696 ms |

s0 ran on the same laptop, so nothing went over a network. Its three machines
are three processes there that each keep a copy.

WarpStream, which works in a similar way, [publishes](https://www.warpstream.com/pricing)
250 ms at the median and 500 ms at 99% for a confirmation in its default setting. That was measured
on AWS and this wasn't, so it shows the range and not who is faster.

Putting the writes in order takes the leader little: on one processor of a laptop,
it kept up with 805 MB/s that two others took, busy for about a quarter of the
time, and with the 39,000 messages a second of 400 clients at three others, busy
for about half of it.

### Logins and TLS

This asks Kafka clients for a login, and also the console and everything else
on the HTTP port except the health checks:

```sh
./tailbird start --sasl-user USER:PASS --require-auth
```

Everyone who logs in may then do everything. To change that, name an
administrator with `--admin USER`. Others may then only do what a rule allows,
and rules are made with Kafka's own tools, here with the administrator's login
in `admin.properties`:

```sh
bin/kafka-acls.sh --bootstrap-server 127.0.0.1:9092 --command-config admin.properties \
  --add --allow-principal User:ada --operation Read --topic orders --group billing
```

The console and the HTTP APIs need the right to alter the cluster, and
`/metrics` the right to describe it.

Without TLS, others on the network can read what is sent, logins included. Add
`--tls-cert FILE --tls-key FILE`, both in PEM, and both ports accept only
TLS 1.3. To try it, make a certificate that signs itself, with OpenSSL 3 or
newer, or the `openssl` of macOS:

```sh
openssl req -x509 -nodes -newkey rsa:2048 -keyout key.pem -out cert.pem -days 30 \
  -subj /CN=localhost -addext subjectAltName=DNS:localhost -addext basicConstraints=critical,CA:FALSE
```

Once a new certificate and its key are in these files, new connections use
them within a few seconds, without a restart.

With `--tls-client-ca FILE`, clients of both ports need a certificate, too,
from one of the authorities in that file. It is then their login, as in Kafka:
the user in a rule or in `--admin` is its subject, such as
`User:CN=ada,O=Example`. With `--require-auth` as well, a client needs both,
and is the user it logs in as. A certificate counts until it runs out: lists of
withdrawn ones aren't read.

### With local disks

Without `--bucket`, messages are in files of the server. One server deletes them
when it stops, unless it runs with `--durable`: then it syncs every message to
disk before it confirms it, and has them all after a restart.

Several servers can keep the same log on their disks with Raft. Start three
servers with the same list and the same secret, each with its own number. An
entry is `ID=HOST:PORT:CLUSTER_PORT`: clients use the first port, and the servers
use the second among themselves. Here all three run on one machine:

```sh
head -c 32 /dev/urandom | base64 > secret
nodes=1=127.0.0.1:9092:9192,2=127.0.0.1:9093:9193,3=127.0.0.1:9094:9194
for id in 1 2 3; do
  ./tailbird start --node-id $id --cluster $nodes --cluster-secret-file secret \
    --http-port 808$id --data-dir data-$id &
done
```

One server leads and serves the clients, which find it by themselves. It
confirms a message once most servers have it on disk, so three servers can lose
one, and five can lose two. When the leader stops, another one takes over
after about one to two seconds. What the servers send each other is encrypted.

If a server loses its data folder, don't start it again with an empty one
unless all the others are running, and keep them running until `/readyz` of the
new one answers with 200: until then it lacks messages that it once confirmed.

## What tailbird is not

Not without a leader: one server puts all writes in order. With a bucket, the
others share the uploads, the reads and the connections; with local disks, the
leader does all of it. Not ready for the open internet: see its
[limits](#status). Not a replacement for Kafka Connect either: its workers, and
Kafka Streams programs, run on their own as always, and use tailbird as their
broker.

## Status

v0.1 is a preview. Known limits without disks:

- **Diskless is new.** It was tested with s0 and a simulated store, not with S3 on AWS. s0 ran as three processes on one computer while they, and the servers of tailbird, were killed at random.
- **Whoever may read objects in the bucket can read everything in it**, including the secret with which the servers know each other, also with `--encrypt`: that protects the disks of the store.
- **Every server keeps an index of all batches in memory.** Small ones that follow each other are joined during clean-ups, in topics that aren't compacted, so the index shrinks for messages that are older.
- **Deleted messages can stay in the bucket for a while.** Up to 16 MB of them are only removed once more messages arrive.

With local disks:

- **Without `--durable`, a restart starts empty.** Messages are kept in files in the data folder, which the system deletes when the server stops.
- **`--durable` is new.** Servers of a cluster always work this way. It syncs each message to disk before confirming it. If a write to disk fails, the server stops.
- **`--durable` uses more CPU.** While a sync runs, the server's threads check for its end instead of sleeping, for up to 3 ms at a time.
- **In a cluster with disks, `journal.log` only grows.** Deleting messages doesn't make it smaller, and a start reads all of it. The log of a single server with `--durable` shrinks, and so does a bucket.
- **Clusters are new.** The list of servers is fixed when they start. Their secret has to be random, like in the example: one that a person made up can be guessed.
- **Topics aren't compacted.** They keep all messages.

For both:

- **The TLS code and the encryption between servers have had no security audit.** The TLS code is [Blood's own](https://github.com/anomalyco/blood/tree/dev/pkg/tls), whose authors call it early, with [certificates for clients added](crates/tls). [Our tests attack it](tests/tls_attack_test.py), which doesn't replace an audit by others. For the open internet, put a proxy you trust in front.
- **Without `--admin` and without rules, a login gives full control.** Rules for one address don't open the HTTP side, only rules for all addresses do.

`./check.sh` runs the full tests on your own computer. Nothing runs them on GitHub
for a push or a pull request, so run it before you merge. `tailbird sim` runs
random faults against a model of the design and looks for lost data.

## Documentation

| Where | For |
|---|---|
| [crates/tailbird_server](crates/tailbird_server) | The server: connections, requests and the command line |
| [crates/tailbird_proto](crates/tailbird_proto) | Kafka's wire protocol |
| [crates/tailbird_broker](crates/tailbird_broker) | Topics, groups, transactions, logins and access rules |
| [crates/tailbird_wal](crates/tailbird_wal) | The log on disk |
| [crates/tailbird_features](crates/tailbird_features) | Console, metrics, schema registry and admin API |
| [crates/tailbird_storage](crates/tailbird_storage) | The client for S3 |
| [check.sh](check.sh) | Runs every check. `./check.sh wal` tests one part |
| [tests/run.py](tests/run.py) | Tests running servers over Kafka and HTTP |
| [tests/chaos.py](tests/chaos.py) | Kills servers and the store at random and looks for lost messages |

## License

[Apache-2.0](LICENSE).
