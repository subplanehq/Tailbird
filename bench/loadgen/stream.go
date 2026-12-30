package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Producers send 1 KB messages at a steady rate, or as fast as they can, while consumers read along. It
// prints how long the confirmations took, and how long it took from sending until a consumer had the message.
func stream(rate float64, producers, consumers, parts int, d time.Duration) {
	common := []kgo.Opt{kgo.ClientID(*id), kgo.SeedBrokers(strings.Split(*broker, ",")...), kgo.FetchMaxBytes(64 << 20), kgo.FetchMaxPartitionBytes(16 << 20)}
	admin, err := kgo.NewClient(common...)
	if err != nil {
		log.Fatal(err)
	}
	defer admin.Close()
	topic := fmt.Sprintf("stream-%d", time.Now().UnixNano())
	req := kmsg.NewPtrCreateTopicsRequest()
	t := kmsg.NewCreateTopicsRequestTopic()
	t.Topic, t.NumPartitions, t.ReplicationFactor = topic, int32(parts), 1
	req.Topics = append(req.Topics, t)
	if res, err := req.RequestWith(context.Background(), admin); err != nil || res.Topics[0].ErrorCode != 0 {
		log.Fatal("create: ", err, res)
	}
	time.Sleep(200 * time.Millisecond)
	var mu sync.Mutex
	var acks, ends []time.Duration
	var sent, got, failed atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	var readers, writers sync.WaitGroup
	begin := time.Now()
	from, until := begin.Add(d/5), begin.Add(d) // the start isn't counted
	for i := range consumers {
		offsets := map[int32]kgo.Offset{}
		for p := i; p < parts; p += consumers {
			offsets[int32(p)] = kgo.NewOffset().AtStart()
		}
		c, err := kgo.NewClient(append(common, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}))...)
		if err != nil {
			log.Fatal(err)
		}
		readers.Add(1)
		go func() {
			defer readers.Done()
			defer c.Close()
			var mine []time.Duration
			for ctx.Err() == nil {
				c.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
					got.Add(1)
					at := time.Unix(0, int64(binary.BigEndian.Uint64(r.Value)))
					if at.After(from) {
						mine = append(mine, time.Since(at))
					}
				})
			}
			mu.Lock()
			ends = append(ends, mine...)
			mu.Unlock()
		}()
	}
	var counted atomic.Int64
	for range producers {
		c, err := kgo.NewClient(append(common, kgo.ProducerLinger(10*time.Millisecond), kgo.ProducerBatchMaxBytes(1<<20), kgo.MaxBufferedRecords(50000),
			kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.RecordPartitioner(kgo.UniformBytesPartitioner(256<<10, true, true, nil)))...)
		if err != nil {
			log.Fatal(err)
		}
		writers.Add(1)
		go func() {
			defer writers.Done()
			defer c.Close()
			body := make([]byte, size)
			rand.New(rand.NewSource(1)).Read(body)
			var mine []time.Duration
			var lock sync.Mutex
			each := time.Duration(0)
			if rate > 0 {
				each = time.Duration(float64(size*producers) / (rate * 1e6) * 1e9)
			}
			for n, next := 0, time.Now(); time.Now().Before(until); n++ {
				if each > 0 {
					next = next.Add(each)
					if w := time.Until(next); w > time.Millisecond {
						time.Sleep(w)
					}
				}
				value := slices.Clone(body)
				at := time.Now()
				binary.BigEndian.PutUint64(value, uint64(at.UnixNano()))
				c.Produce(ctx, &kgo.Record{Topic: topic, Value: value}, func(_ *kgo.Record, err error) {
					if err != nil {
						failed.Add(1)
						return
					}
					sent.Add(1)
					now := time.Now()
					if now.After(from) && now.Before(until) {
						counted.Add(1)
					}
					if at.After(from) {
						lock.Lock()
						mine = append(mine, now.Sub(at))
						lock.Unlock()
					}
				})
			}
			if err := c.Flush(ctx); err != nil {
				log.Print(err)
			}
			mu.Lock()
			acks = append(acks, mine...)
			mu.Unlock()
		}()
	}
	writers.Wait()
	for wait := time.Now().Add(20 * time.Second); got.Load() < sent.Load() && time.Now().Before(wait); {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	readers.Wait()
	ms := func(all []time.Duration, q float64) float64 {
		if len(all) == 0 {
			return -1
		}
		slices.Sort(all)
		return float64(all[int(float64(len(all)-1)*q)].Microseconds()) / 1000
	}
	out, _ := json.Marshal(map[string]any{
		"mb_s": float64(counted.Load()) * size / 1e6 / until.Sub(from).Seconds(), "sent": sent.Load(), "read": got.Load(), "failed": failed.Load(),
		"ack_p50": ms(acks, 0.5), "ack_p99": ms(acks, 0.99), "end_p50": ms(ends, 0.5), "end_p99": ms(ends, 0.99)})
	fmt.Println(string(out))
}
