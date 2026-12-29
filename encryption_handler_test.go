package bus_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"ella.to/bus"
)

func createEncryptedBusServer(t *testing.T, secret string, blockSize int) *bus.Client {
	t.Helper()
	handler, err := bus.CreateHandler(t.TempDir(), []string{"a"}, secret, blockSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(func() {
		handler.Close()
		server.Close()
	})
	return bus.NewClient(server.URL)
}

// Regression: consumers of an encrypted log received "unexpected EOF" for
// every record because the ciphertext size was used to read the plaintext.
func TestEncryptedPutGet(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []bus.GetOpt
	}{
		{"oldest", []bus.GetOpt{bus.WithStartFrom(bus.StartOldest)}},
		{"manual ack", []bus.GetOpt{bus.WithStartFrom(bus.StartOldest), bus.WithAckStrategy(bus.AckManual)}},
		{"newest", []bus.GetOpt{bus.WithStartFrom(bus.StartNewest)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// a small block size makes every payload span several blocks
			client := createEncryptedBusServer(t, "secret", 16)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			const total = 5
			publish := func() {
				for i := range total {
					if err := client.Put(ctx, bus.WithSubject("a.b"), bus.WithData(map[string]int{"n": i})).Error(); err != nil {
						t.Error(err)
					}
				}
			}

			// the last event can arrive before its Put returns: wait for the
			// publisher before ctx is canceled
			var wg sync.WaitGroup
			defer wg.Wait()

			if tc.name == "newest" {
				wg.Go(func() {
					time.Sleep(200 * time.Millisecond)
					publish()
				})
			} else {
				publish()
			}

			got := 0
			for event, err := range client.Get(ctx, append(tc.opts, bus.WithSubject("a.b"))...) {
				if err != nil {
					t.Fatalf("get failed after %d events: %v", got, err)
				}
				if want := fmt.Sprintf(`{"n":%d}`, got); string(event.Payload) != want {
					t.Fatalf("event %d: expected payload %s, got %s", got, want, event.Payload)
				}
				if tc.name == "manual ack" {
					if err := event.Ack(ctx); err != nil {
						t.Fatal(err)
					}
				}
				got++
				if got == total {
					return
				}
			}
			if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				t.Fatalf("stream ended after %d events", got)
			}
			t.Fatalf("received %d of %d events", got, total)
		})
	}
}

func TestEncryptionRequiresBlockSize(t *testing.T) {
	if _, err := bus.CreateHandler(t.TempDir(), []string{"a"}, "secret", 0, nil); err == nil {
		t.Fatal("expected an error for a zero block size")
	}
}
