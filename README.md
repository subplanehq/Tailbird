<h1 align="center"><img src="logo/logo.svg" alt="tailbird" height="96"></h1>

<p align="center">
  <strong>A Kafka-compatible broker in one small binary.</strong><br>
  <sub>Kafka wire protocol · Console built in · Schema registry built in · Written in Blood</sub>
</p>

<p align="center">
  <a href="#how-to-use-it">Quickstart</a> &nbsp;·&nbsp;
  <a href="#capabilities">Capabilities</a> &nbsp;·&nbsp;
  <a href="#status">Status</a> &nbsp;·&nbsp;
  <a href="crates">Source</a> &nbsp;·&nbsp;
  <a href="tests">Tests</a>
</p>

<hr>

tailbird is a message broker that speaks Kafka's own protocol. You start one
2 MB program, point the Kafka clients and tools you already have at it, and
send and read messages. There is no JVM, no second service to run and nothing
to configure first. A web console, metrics and a schema registry are in the
same program.

It can also run without disks: any number of servers share one bucket in S3 or
in [s0](https://github.com/subplanehq/s0), and keep nothing themselves.

It is an early preview. Use it for development and tests, not for data you
can't afford to lose. [Status](#status) lists the limits.

## Capabilities

| Capability | What it gives you |
|---|---|
| **Kafka protocol** | Produce, fetch, topics, configs and admin requests: 66 kinds of request in all. Existing clients connect without a plugin. |
| **Consumer groups** | Members share partitions and commit their offsets. Share groups are there too. |
| **Transactions** | Idempotent producers, commit and abort, and reads that skip what was aborted. |
| **Compression** | gzip, snappy, lz4 and zstd batches are stored and returned as they were sent. |
| **Access control** | SASL logins with PLAIN and SCRAM-SHA-256, access rules for each topic, and client quotas. |
| **Several servers** | Three servers keep the same log with Raft. If one stops, the others go on, and nothing confirmed is lost. |
| **No disks** | With `--bucket`, everything is in object storage. Clients can use any server, and one that dies takes nothing with it. |
| **Encryption** | TLS 1.3 for Kafka clients, the console and the APIs. |
| **Schema registry** | Register schemas and check their compatibility over HTTP, on the same port as the console. |
| **Console and metrics** | A web console at `/` and Prometheus metrics at `/metrics`. |
| **Fault simulator** | `tailbird sim` runs random faults against a model of the design and looks for lost data. |

## Use cases

| Use case | What tailbird gives you |
|---|---|
| **Local development** | A broker on your laptop that starts at once and needs very little memory. |
| **Integration tests** | A fresh, empty broker for each test run. |
| **Learning Kafka** | Real clients and tools against one program whose source you can read. |

## How to use it

tailbird usually runs as one server with two ports: 9092 for Kafka clients and 8080
for HTTP. It needs Blood 0.0.26 to build.

**1. Build it:**

```sh
blood build tailbird_server.main --release -o tailbird
```

**2. Start it:**

```sh
./tailbird start --port 9092 --http-port 8080
```

**3. Send and read messages** with any Kafka client. Here with the tools that
come with Kafka:

```sh
echo "first order" | bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic orders
bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic orders --from-beginning --max-messages 1
```

It prints `first order`. The topic is created by the first message. Open
<http://127.0.0.1:8080> to see it in the console.

`tailbird help` lists all commands.

### Logins and TLS

This asks Kafka clients for a login, and also the console and everything else
on the HTTP port except the health checks:

```sh
./tailbird start --sasl-user USER:PASS --require-auth
```

Without TLS, others on the network can read what is sent, logins included. Add
`--tls-cert FILE --tls-key FILE`, both in PEM, and both ports accept only
TLS 1.3. To try it, make a certificate that signs itself:

```sh
openssl req -x509 -nodes -newkey rsa:2048 -keyout key.pem -out cert.pem -days 30 \
  -subj /CN=localhost -addext subjectAltName=DNS:localhost -addext basicConstraints=critical,CA:FALSE
```

### Everything in a bucket

This needs a store that speaks S3 and refuses to overwrite an object when asked
to (`If-None-Match`). Here it is [s0](https://github.com/subplanehq/s0), on the
same machine:

```sh
export AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=change-this
mkdir -p s0-data
MINIO_ROOT_USER=admin MINIO_ROOT_PASSWORD=change-this ./s0 server --data "$PWD/s0-data" --listen 127.0.0.1:9000 &
sleep 5
curl --aws-sigv4 aws:amz:us-east-1:s3 --user admin:change-this -X PUT http://127.0.0.1:9000/messages
for n in 1 2 3; do
  ./tailbird start --port 909$n --http-port 808$n --bucket s3://messages/main --s3-endpoint http://127.0.0.1:9000 &
done
```

The servers find each other through the bucket. Start more or stop some at any
time. All of them take reads and writes; one, the leader, puts the writes in
order and saves them, and another takes its place when it dies. A message is
confirmed once it is in the bucket.

| Flag | What it does |
|---|---|
| `--flush-ms 100` | How long to gather messages before saving them. Less is faster to confirm, and costs more requests. |
| `--advertise HOST` | The name or address at which clients and the other servers reach this one. Needed if they are on other machines. |
| `--cluster-port PORT` | The port for the other servers. Without it, the system picks one. |
| `--zone ZONE` | Where this server is. Clients with `zone=ZONE` in their `client.id` are sent to servers of that zone. |
| `--cleanup-ms 60000` | How often to delete what is no longer needed. |

`bench/diskless.py` measures three servers on one laptop, with 1 KB messages,
four clients that send and four that read. The first two stores are simulated,
in which each request takes a fixed time: 60 ms and at most 90 MB/s for each
connection, or 8 ms and 150 MB/s. Medians of three rounds:

| Store | `--flush-ms` | Load | Confirmed, median / 99% | Read by a consumer, median / 99% |
|---|--:|--:|--:|--:|
| Simulated, 60 ms | 100 | 40 MB/s | 341 / 507 ms | 410 / 565 ms |
| Simulated, 60 ms | 100 | 343 MB/s, the most it took | 523 / 913 ms | 717 / 1244 ms |
| Simulated, 8 ms | 10 | 40 MB/s | 41 / 61 ms | 62 / 92 ms |
| Simulated, 8 ms | 10 | 535 MB/s, the most it took | 341 / 583 ms | 393 / 643 ms |
| s0 on the same laptop | 10 | 40 MB/s | 20 / 29 ms | 33 / 51 ms |
| s0 on the same laptop | 10 | 484 MB/s, the most it took | 389 / 776 ms | 440 / 833 ms |

WarpStream, which works in a similar way, [publishes](https://www.warpstream.com/pricing)
250 ms at the median and 500 ms at 99% for a confirmation in its default setting. That was measured
on AWS and this wasn't, so it shows the range and not who is faster. In
WarpStream every server writes to the bucket; here only the leader does, so the
speed of one server is the limit.

### Several servers with disks

Start three servers with the same list and the same secret, each with its own
number. An entry is `ID=HOST:PORT:CLUSTER_PORT`: clients use the first port,
and the servers use the second among themselves. Here all three run on one
machine:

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

Not a way to spread writes: one server puts them all in order, in a cluster and
in a bucket. With a bucket, the others do share the reads and the connections. Not ready for the open internet: see its [limits](#status). No Kafka Connect and no Kafka
Streams server parts.

## Status

v0.1 is a preview. Known limits:

- **By default a restart starts empty.** Messages are kept in files in the data folder, which the system deletes when the server stops.
- **`--durable` is new.** Servers of a cluster always work this way. It syncs each message to disk before confirming it. A restart brings back topics, messages, offsets, transactions, logins and access rules, but not schemas or the progress of share groups. If a write to disk fails, the server stops.
- **`--durable` uses more CPU.** While a sync runs, the server's threads check for its end instead of sleeping, for up to 3 ms at a time.
- **With `--durable`, `journal.log` only grows.** Deleting messages doesn't make it smaller, and a start reads all of it.
- **The TLS code has had no security audit.** It is [Blood's own](https://github.com/anomalyco/blood/tree/dev/pkg/tls), and its authors call it early. For the open internet, put a proxy you trust in front. It has no client certificates, and a new certificate needs a restart.
- **A login gives full control.** Access rules limit topics for Kafka clients, but not the HTTP side or admin requests such as changing the rules.
- **Clusters are new.** The list of servers is fixed when they start. Schemas and the progress of share groups stay on one server and are lost when another one takes over. The encryption between the servers has had no security audit.
- **`--bucket` is new.** It was tested with s0 and a simulated store, not with S3 on AWS. Schemas and the progress of share groups aren't saved in the bucket.
- **Whoever can read the bucket can read everything in it**, including the secret with which the servers know each other. Messages aren't encrypted there by tailbird.
- **With `--bucket`, every server keeps an index of all batches in memory.** Many small batches need more of it than a few large ones.
- **With `--bucket`, compacted topics keep all their messages**, not only the last one for each key.

The full tests run on macOS with Apple silicon. Linux builds start and work with
Kafka's tools, but the full tests haven't run there.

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
