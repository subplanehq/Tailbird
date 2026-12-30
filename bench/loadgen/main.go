// Loads a Kafka broker through franz-go and prints one JSON line for each load.
// Usage: loadgen -broker 127.0.0.1:9092 [-acks all] wait|hold|warm|run|stream
package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	partitions = 4
	consumers  = 4
	size       = 1024
)

var (
	broker = flag.String("broker", "127.0.0.1:9092", "")
	id     = flag.String("client-id", "loadgen", "with ,zone=NAME, the servers of that zone serve stream")
	acks   = flag.String("acks", "leader", "leader or all")
)

func client(opts ...kgo.Opt) *kgo.Client {
	a := kgo.LeaderAck()
	if *acks == "all" {
		a = kgo.AllISRAcks()
	}
	c, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(*broker), kgo.RequiredAcks(a), kgo.DisableIdempotentWrite(),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerLinger(0),
	}, opts...)...)
	if err != nil {
		log.Fatal(err)
	}
	return c
}

func create(c *kgo.Client, topic string) {
	req := kmsg.NewPtrCreateTopicsRequest()
	t := kmsg.NewCreateTopicsRequestTopic()
	t.Topic, t.NumPartitions, t.ReplicationFactor = topic, partitions, 1
	req.Topics = append(req.Topics, t)
	res, err := req.RequestWith(context.Background(), c)
	if err != nil {
		log.Fatal(err)
	}
	if code := res.Topics[0].ErrorCode; code != 0 {
		log.Fatalf("create %s: error %d", topic, code)
	}
	time.Sleep(500 * time.Millisecond) // until every partition has a leader
}

func remove(c *kgo.Client, topic string) {
	req := kmsg.NewPtrDeleteTopicsRequest()
	t := kmsg.NewDeleteTopicsRequestTopic()
	t.Topic = kmsg.StringPtr(topic)
	req.Topics, req.TopicNames = append(req.Topics, t), []string{topic}
	if _, err := req.RequestWith(context.Background(), c); err != nil {
		log.Fatal(err)
	}
}

// wait returns once the broker has created a topic.
func wait() {
	for {
		c := client(kgo.RequestRetries(0), kgo.DialTimeout(time.Second))
		req := kmsg.NewPtrCreateTopicsRequest()
		t := kmsg.NewCreateTopicsRequestTopic()
		t.Topic, t.NumPartitions, t.ReplicationFactor = "ready", 1, 1
		req.Topics = append(req.Topics, t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		res, err := req.RequestWith(ctx, c)
		cancel()
		c.Close()
		if err == nil && (res.Topics[0].ErrorCode == 0 || res.Topics[0].ErrorCode == 36) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func value(n uint64) []byte {
	v := bytes.Repeat([]byte("tailbird"), size/8)
	binary.BigEndian.PutUint64(v, n)
	return v
}

func print(load string, seconds float64, messages int64, lat []time.Duration) {
	r := map[string]any{"load": load, "seconds": seconds, "messages": messages,
		"per_s": float64(messages) / seconds, "mb_per_s": float64(messages) * size / 1e6 / seconds}
	if len(lat) > 0 {
		slices.Sort(lat)
		r["p50_ms"] = float64(lat[len(lat)/2].Microseconds()) / 1000
		r["p99_ms"] = float64(lat[len(lat)*99/100].Microseconds()) / 1000
	}
	json.NewEncoder(os.Stdout).Encode(r)
}

// single: each connection sends one message and waits for its answer before the next.
func single(topic string, conns int, d time.Duration) {
	var wg sync.WaitGroup
	lats := make([][]time.Duration, conns)
	clients := make([]*kgo.Client, conns)
	for i := range clients {
		clients[i] = client(kgo.DefaultProduceTopic(topic))
		defer clients[i].Close()
		if err := clients[i].ProduceSync(context.Background(), &kgo.Record{Value: value(0), Partition: int32(i % partitions)}).FirstErr(); err != nil {
			log.Fatal(err)
		}
	}
	start := time.Now()
	for i, c := range clients {
		wg.Go(func() {
			v := value(uint64(i))
			for time.Since(start) < d {
				t := time.Now()
				if err := c.ProduceSync(context.Background(), &kgo.Record{Value: v, Partition: int32(i % partitions)}).FirstErr(); err != nil {
					log.Fatal(err)
				}
				lats[i] = append(lats[i], time.Since(t))
			}
		})
	}
	wg.Wait()
	all := slices.Concat(lats...)
	print(fmt.Sprintf("single-%d", conns), time.Since(start).Seconds(), int64(len(all)), all)
}

// batched: one client sends n messages as fast as it can, in batches it picks itself.
func batched(topic string, n int) {
	c := client(kgo.DefaultProduceTopic(topic), kgo.ProducerLinger(2*time.Millisecond), kgo.MaxBufferedRecords(20000))
	defer c.Close()
	var bad atomic.Int64
	start := time.Now()
	for i := range n {
		c.Produce(context.Background(), &kgo.Record{Value: value(uint64(i)), Partition: int32(i % partitions)}, func(_ *kgo.Record, err error) {
			if err != nil {
				bad.Add(1)
				log.Print(err)
			}
		})
	}
	if err := c.Flush(context.Background()); err != nil {
		log.Fatal(err)
	}
	if bad.Load() > 0 {
		log.Fatalf("%d messages failed", bad.Load())
	}
	print("batched", time.Since(start).Seconds(), int64(n), nil)
}

// read: consumers read them all back at the same time, each all of them. They only look at whole
// batches: unpacking every message takes longer than any of the brokers needs to send it.
func read(topic string, n int) {
	clients := make([]*kgo.Client, consumers)
	for i := range clients {
		clients[i] = client()
		defer clients[i].Close()
	}
	id := topicID(clients[0], topic)
	var wg sync.WaitGroup
	start := time.Now()
	for _, c := range clients {
		wg.Go(func() { fetch(c, topic, id, n) })
	}
	wg.Wait()
	print("read", time.Since(start).Seconds(), int64(consumers*n), nil)
}

func topicID(c *kgo.Client, topic string) [16]byte {
	req := kmsg.NewPtrMetadataRequest()
	t := kmsg.NewMetadataRequestTopic()
	t.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, t)
	res, err := req.RequestWith(context.Background(), c)
	if err != nil {
		log.Fatal(err)
	}
	return res.Topics[0].TopicID
}

// fetch reads n messages with the requests of an ordinary consumer, and checks that no offset is missing.
func fetch(c *kgo.Client, topic string, id [16]byte, n int) {
	next := [partitions]int64{}
	for got := 0; got < n; {
		req := kmsg.NewPtrFetchRequest()
		req.MaxWaitMillis, req.MinBytes, req.MaxBytes, req.SessionEpoch = 5000, 1, 50<<20, -1
		t := kmsg.NewFetchRequestTopic()
		t.Topic, t.TopicID = topic, id
		for i := range next {
			p := kmsg.NewFetchRequestTopicPartition()
			p.Partition, p.FetchOffset, p.PartitionMaxBytes = int32(i), next[i], 1<<20
			t.Partitions = append(t.Partitions, p)
		}
		req.Topics = append(req.Topics, t)
		res, err := req.RequestWith(context.Background(), c)
		if err != nil {
			log.Fatal(err)
		}
		if res.ErrorCode != 0 || len(res.Topics) != 1 {
			log.Fatalf("fetch: error %d, %d topics", res.ErrorCode, len(res.Topics))
		}
		for _, p := range res.Topics[0].Partitions {
			if p.ErrorCode != 0 {
				log.Fatalf("fetch partition %d: error %d", p.Partition, p.ErrorCode)
			}
			for b := p.RecordBatches; len(b) >= 61; { // a batch starts with its offset and length, and has its count at byte 57
				size := 12 + int(binary.BigEndian.Uint32(b[8:]))
				if size > len(b) {
					break // the limit cut this one short
				}
				if first := int64(binary.BigEndian.Uint64(b)); first != next[p.Partition] {
					log.Fatalf("partition %d: a batch starts at %d, not %d", p.Partition, first, next[p.Partition])
				}
				count := int(binary.BigEndian.Uint32(b[57:]))
				next[p.Partition] += int64(count)
				got += count
				b = b[size:]
			}
		}
	}
}

// consume reads n messages like an application, and checks that each arrived once, in order.
func consume(topic string, n int) {
	c := client(kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	defer c.Close()
	next := [partitions]uint64{}
	for p := range next {
		next[p] = uint64(p)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	got := 0
	for got < n {
		f := c.PollFetches(ctx)
		if err := f.Err(); err != nil {
			log.Fatalf("after %d of %d: %v", got, n, err)
		}
		f.EachRecord(func(r *kgo.Record) {
			if v := binary.BigEndian.Uint64(r.Value); v != next[r.Partition] || len(r.Value) != size {
				log.Fatalf("partition %d offset %d holds message %d, not %d", r.Partition, r.Offset, v, next[r.Partition])
			}
			next[r.Partition] += partitions
			got++
		})
	}
}

func main() {
	seconds := flag.Float64("seconds", 2, "how long each load with waiting runs")
	n := flag.Int("messages", 300000, "how many messages the batched load sends")
	rate := flag.Float64("rate", 0, "MB each second that stream sends in all, 0 for as much as possible")
	producers, readers := flag.Int("producers", 4, "clients that send in stream"), flag.Int("consumers", 4, "clients that read in stream")
	parts := flag.Int("partitions", 24, "partitions of the topic in stream")
	flag.Parse()
	d := time.Duration(*seconds * float64(time.Second))
	if flag.Arg(0) == "wait" {
		wait()
		return
	}
	if flag.Arg(0) == "stream" {
		stream(*rate, *producers, *readers, *parts, d)
		return
	}
	admin := client()
	defer admin.Close()
	with := func(topic string, load func()) {
		create(admin, topic)
		load()
		remove(admin, topic)
	}
	switch flag.Arg(0) {
	case "hold": // leaves the messages in the broker, to measure its memory
		create(admin, "hold")
		batched("hold", *n)
	case "warm": // the same loads, not to be counted
		with("warm", func() { single("warm", 64, d) })
		with("warm-bulk", func() { batched("warm-bulk", *n); consume("warm-bulk", *n); read("warm-bulk", *n) })
	case "run":
		with("one", func() { single("one", 1, d) })
		with("many", func() { single("many", 64, d) })
		with("bulk", func() { batched("bulk", *n); read("bulk", *n) })
	default:
		log.Fatal("say wait, hold, warm, run or stream")
	}
}
