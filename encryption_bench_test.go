package bus_test

import (
	"context"
	"net/http/httptest"
	"testing"

	"ella.to/bus"
)

func createEncryptedBenchClient(b *testing.B) *bus.Client {
	b.Helper()
	handler, err := bus.CreateHandler(b.TempDir(), []string{"a"}, "secret", 4096, nil)
	if err != nil {
		b.Fatal(err)
	}
	server := httptest.NewServer(handler)
	b.Cleanup(func() {
		handler.Close()
		server.Close()
	})
	return bus.NewClient(server.URL)
}

func encryptedBatch(n int) []bus.PutOpt {
	opts := make([]bus.PutOpt, 0, n)
	for range n {
		opts = append(opts, bus.Batch(bus.WithSubject("a.b.c"), bus.WithData(`{"n":1}`)))
	}
	return opts
}

func BenchmarkEncryptedPut(b *testing.B) {
	client := createEncryptedBenchClient(b)
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		if err := client.Put(ctx, bus.WithSubject("a.b.c"), bus.WithData(`{"n":1}`)).Error(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncryptedPutBatch100(b *testing.B) {
	client := createEncryptedBenchClient(b)
	ctx := context.Background()
	opts := encryptedBatch(100)

	b.ReportAllocs()
	for b.Loop() {
		if err := client.Put(ctx, opts...).Error(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*100)/b.Elapsed().Seconds(), "events/sec")
}

// BenchmarkEncryptedConsume10k reads a log of 10,000 encrypted events from
// the beginning.
func BenchmarkEncryptedConsume10k(b *testing.B) {
	const total = 10_000

	client := createEncryptedBenchClient(b)
	ctx := context.Background()
	opts := encryptedBatch(1000)
	for range total / 1000 {
		if err := client.Put(ctx, opts...).Error(); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	for b.Loop() {
		count := 0
		for _, err := range client.Get(ctx, bus.WithSubject("a.b.c"), bus.WithStartFrom(bus.StartOldest)) {
			if err != nil {
				b.Fatal(err)
			}
			if count++; count == total {
				break
			}
		}
	}
	b.ReportMetric(float64(b.N*total)/b.Elapsed().Seconds(), "events/sec")
}
