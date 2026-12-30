// Loads a Kafka broker through franz-go and prints one JSON line for each load.
// Usage: loadgen -broker 127.0.0.1:9092 -seconds 4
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
	size       = 1024
	// tailbird stops when it gets a batch over 128 KB.
	maxBatch = 100 << 10
)

var broker = flag.String("broker", "127.0.0.1:9092", "")

func client(opts ...kgo.Opt) *kgo.Client {
	c, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(*broker), kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite(),
		kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.ProducerBatchMaxBytes(maxBatch),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RecordRetries(0), kgo.ProducerLinger(0),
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

// read: one consumer reads them all back and checks that each arrived once, in order.
func read(topic string, n int) {
	c := client(kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	defer c.Close()
	next := [partitions]uint64{}
	for p := range next {
		next[p] = uint64(p)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	start, got := time.Now(), 0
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
	print("read", time.Since(start).Seconds(), int64(got), nil)
}

func main() {
	seconds := flag.Float64("seconds", 4, "how long each load with waiting runs")
	n := flag.Int("messages", 400000, "how many messages the batched load sends")
	bulk := flag.Bool("bulk", false, "only the batched load and reading it back")
	flag.Parse()
	d := time.Duration(*seconds * float64(time.Second))
	admin := client()
	defer admin.Close()
	for _, t := range []string{"one", "many", "bulk"} {
		create(admin, t)
	}
	if !*bulk {
		single("one", 1, d)
		single("many", 64, d)
	}
	batched("bulk", *n)
	read("bulk", *n)
}
