package main

import (
	"flag"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/nats-io/nats.go"
)

func payloadBytes(n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = byte(i % 251)
	}
	return p
}

func main() {
	mode := flag.String("mode", "pub", "pub, pub_headers, pubsub, req, js_pub, js_pub_async, or js_fetch")
	server := flag.String("server", "nats://127.0.0.1:4222", "NATS server URL")
	subject := flag.String("subject", "bench.e2e", "NATS subject")
	size := flag.Int("size", 64, "payload size bytes")
	count := flag.Int("count", 1000, "operation count")
	subs := flag.Int("subs", 1, "subscriber count (1 or 4)")
	warmup := flag.Int("warmup", 0, "warmup operations")
	flag.Parse()

	var err error
	switch *mode {
	case "pub", "pub_headers":
		err = runPub(*server, *subject, *size, *count, *warmup, *mode == "pub_headers")
	case "pubsub":
		err = runPubSub(*server, *subject, *size, *count, *subs)
	case "req":
		err = runReq(*server, *subject, *size, *count, *warmup)
	case "js_pub":
		err = runJSPub(*server, *subject, *size, *count, *warmup)
	case "js_pub_async":
		err = runJSPubAsync(*server, *subject, *size, *count, *warmup)
	case "js_fetch":
		err = runJSFetch(*server, *subject, *size, *count)
	default:
		err = fmt.Errorf("unknown mode %q", *mode)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "go-e2e: %v\n", err)
		os.Exit(1)
	}
}

func runPub(server, subject string, size, count, warmup int, withHeaders bool) error {
	payload := payloadBytes(size)
	nc, err := nats.Connect(server)
	if err != nil {
		return err
	}
	defer nc.Close()
	msg := &nats.Msg{Subject: subject, Data: payload}
	if withHeaders {
		msg.Header = nats.Header{
			"X-Bench":      []string{"one"},
			"Content-Type": []string{"application/octet-stream"},
		}
	}
	publish := func() error {
		if withHeaders {
			return nc.PublishMsg(msg)
		}
		return nc.Publish(subject, payload)
	}
	for range warmup {
		if err := publish(); err != nil {
			return err
		}
	}
	if warmup > 0 {
		if err := nc.Flush(); err != nil {
			return err
		}
	}
	start := time.Now()
	for range count {
		if err := publish(); err != nil {
			return err
		}
	}
	if err := nc.Flush(); err != nil {
		return err
	}
	elapsed := time.Since(start).Nanoseconds()
	mps := int64(0)
	if elapsed > 0 {
		mps = int64(count) * 1_000_000_000 / elapsed
	}
	bps := int64(0)
	if elapsed > 0 {
		bps = int64(count) * int64(size) * 1_000_000_000 / elapsed
	}
	md := "pub"
	if withHeaders {
		md = "pub_headers"
	}
	fmt.Printf("lang=go mode=%s size=%d count=%d elapsed_ns=%d msgs_per_sec=%d bytes_per_sec=%d\n", md, size, count, elapsed, mps, bps)
	return nil
}

func runPubSub(server, subject string, size, count, subs int) error {
	if subs != 1 && subs != 4 {
		return fmt.Errorf("pubsub supports -subs 1 or 4")
	}
	payload := payloadBytes(size)
	subConn, err := nats.Connect(server)
	if err != nil {
		return err
	}
	defer subConn.Close()
	subscriptions := make([]*nats.Subscription, 0, subs)
	for range subs {
		sub, err := subConn.SubscribeSync(subject)
		if err != nil {
			return err
		}
		subscriptions = append(subscriptions, sub)
	}
	if err := subConn.Flush(); err != nil {
		return err
	}
	pubConn, err := nats.Connect(server)
	if err != nil {
		return err
	}
	defer pubConn.Close()

	start := time.Now()
	for range count {
		if err := pubConn.Publish(subject, payload); err != nil {
			return err
		}
	}
	if err := pubConn.Flush(); err != nil {
		return err
	}
	for _, sub := range subscriptions {
		for range count {
			if _, err := sub.NextMsg(5 * time.Second); err != nil {
				return err
			}
		}
	}
	elapsed := time.Since(start).Nanoseconds()
	deliveries := count * subs
	mps := int64(0)
	if elapsed > 0 {
		mps = int64(deliveries) * 1_000_000_000 / elapsed
	}
	bps := int64(0)
	if elapsed > 0 {
		bps = int64(deliveries) * int64(size) * 1_000_000_000 / elapsed
	}
	fmt.Printf("lang=go mode=pubsub subs=%d size=%d count=%d elapsed_ns=%d msgs_per_sec=%d bytes_per_sec=%d\n", subs, size, count, elapsed, mps, bps)
	return nil
}

func runReq(server, subject string, size, count, warmup int) error {
	payload := payloadBytes(size)
	respConn, err := nats.Connect(server)
	if err != nil {
		return err
	}
	defer respConn.Close()
	total := count + warmup
	ready := make(chan error, 1)
	handled := make(chan struct{}, total)
	go func() {
		_, err := respConn.Subscribe(subject, func(m *nats.Msg) {
			_ = m.Respond(m.Data)
			handled <- struct{}{}
		})
		if err != nil {
			ready <- err
			return
		}
		ready <- respConn.Flush()
	}()
	select {
	case err := <-ready:
		if err != nil {
			return err
		}
	case <-time.After(5 * time.Second):
		return fmt.Errorf("responder not ready")
	}

	nc, err := nats.Connect(server)
	if err != nil {
		return err
	}
	defer nc.Close()
	for range warmup {
		if _, err := nc.Request(subject, payload, 5*time.Second); err != nil {
			return err
		}
	}
	samples := make([]int64, 0, count)
	var sum int64
	for range count {
		start := time.Now()
		if _, err := nc.Request(subject, payload, 5*time.Second); err != nil {
			return err
		}
		d := time.Since(start).Nanoseconds()
		samples = append(samples, d)
		sum += d
	}
	for range total {
		select {
		case <-handled:
		case <-time.After(10 * time.Second):
			return fmt.Errorf("responder timeout")
		}
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	n := len(samples)
	if n == 0 {
		return fmt.Errorf("no request samples")
	}
	percentile := func(p int) int64 {
		idx := (n - 1) * p / 100
		return samples[idx]
	}
	rps := int64(0)
	if sum > 0 {
		rps = int64(n) * 1_000_000_000 / sum
	}
	fmt.Printf("lang=go mode=req size=%d count=%d elapsed_ns=%d req_per_sec=%d p50_ns=%d p95_ns=%d p99_ns=%d avg_ns=%d\n", size, n, sum, rps, percentile(50), percentile(95), percentile(99), sum/int64(n))
	return nil
}

func setupJSStream(js nats.JetStreamContext, subject string) error {
	_ = js.DeleteStream("BENCH_JS")
	_, err := js.AddStream(&nats.StreamConfig{
		Name:     "BENCH_JS",
		Subjects: []string{subject},
		Storage:  nats.MemoryStorage,
	})
	return err
}

func runJSPub(server, subject string, size, count, warmup int) error {
	payload := payloadBytes(size)
	nc, err := nats.Connect(server)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		return err
	}
	if err := setupJSStream(js, subject); err != nil {
		return err
	}
	for range warmup {
		if _, err := js.Publish(subject, payload); err != nil {
			return err
		}
	}
	start := time.Now()
	for range count {
		if _, err := js.Publish(subject, payload); err != nil {
			return err
		}
	}
	elapsed := time.Since(start).Nanoseconds()
	mps := int64(0)
	if elapsed > 0 {
		mps = int64(count) * 1_000_000_000 / elapsed
	}
	bps := int64(0)
	if elapsed > 0 {
		bps = int64(count) * int64(size) * 1_000_000_000 / elapsed
	}
	fmt.Printf("lang=go mode=js_pub size=%d count=%d elapsed_ns=%d msgs_per_sec=%d bytes_per_sec=%d\n", size, count, elapsed, mps, bps)
	return nil
}

func runJSPubAsync(server, subject string, size, count, warmup int) error {
	payload := payloadBytes(size)
	nc, err := nats.Connect(server)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := nc.JetStream(nats.PublishAsyncMaxPending(128))
	if err != nil {
		return err
	}
	if err := setupJSStream(js, subject); err != nil {
		return err
	}
	for range warmup {
		if _, err := js.Publish(subject, payload); err != nil {
			return err
		}
	}
	start := time.Now()
	for i := range count {
		fut, err := js.PublishAsync(subject, payload)
		if err != nil {
			return err
		}
		if (i+1)%128 == 0 {
			select {
			case <-fut.Ok():
			case err := <-fut.Err():
				return err
			case <-time.After(15 * time.Second):
				return fmt.Errorf("async publish timeout")
			}
		}
	}
	select {
	case <-js.PublishAsyncComplete():
	case <-time.After(15 * time.Second):
		return fmt.Errorf("async publish complete timeout")
	}
	elapsed := time.Since(start).Nanoseconds()
	mps := int64(0)
	if elapsed > 0 {
		mps = int64(count) * 1_000_000_000 / elapsed
	}
	bps := int64(0)
	if elapsed > 0 {
		bps = int64(count) * int64(size) * 1_000_000_000 / elapsed
	}
	fmt.Printf("lang=go mode=js_pub_async size=%d count=%d elapsed_ns=%d msgs_per_sec=%d bytes_per_sec=%d\n", size, count, elapsed, mps, bps)
	return nil
}

func runJSFetch(server, subject string, size, count int) error {
	payload := payloadBytes(size)
	nc, err := nats.Connect(server)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		return err
	}
	if err := setupJSStream(js, subject); err != nil {
		return err
	}
	for range count {
		if _, err := js.Publish(subject, payload); err != nil {
			return err
		}
	}
	_, err = js.AddConsumer("BENCH_JS", &nats.ConsumerConfig{
		Durable:       "BENCH",
		FilterSubject: subject,
		AckPolicy:     nats.AckExplicitPolicy,
	})
	if err != nil {
		return err
	}
	sub, err := js.PullSubscribe(subject, "BENCH")
	if err != nil {
		return err
	}
	start := time.Now()
	got := 0
	for got < count {
		batch := min(256, count-got)
		msgs, err := sub.Fetch(batch, nats.MaxWait(5*time.Second))
		if err != nil {
			return err
		}
		if len(msgs) == 0 {
			return fmt.Errorf("JetStream fetch returned no messages")
		}
		for _, m := range msgs {
			if err := m.Ack(); err != nil {
				return err
			}
			got++
		}
	}
	if err := nc.Flush(); err != nil {
		return err
	}
	elapsed := time.Since(start).Nanoseconds()
	mps := int64(0)
	if elapsed > 0 {
		mps = int64(count) * 1_000_000_000 / elapsed
	}
	bps := int64(0)
	if elapsed > 0 {
		bps = int64(count) * int64(size) * 1_000_000_000 / elapsed
	}
	fmt.Printf("lang=go mode=js_fetch size=%d count=%d elapsed_ns=%d msgs_per_sec=%d bytes_per_sec=%d\n", size, count, elapsed, mps, bps)
	return nil
}
