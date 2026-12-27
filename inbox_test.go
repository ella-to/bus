package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ella.to/immuta"
)

// newInboxServer starts a server whose handler is wrapped by wrap, and
// counts the connections it accepts.
func newInboxServer(t *testing.T, wrap func(http.Handler) http.Handler) (*Client, *atomic.Int64) {
	t.Helper()

	storage, err := immuta.New(immuta.WithLogsDirPath(t.TempDir()), immuta.WithNamespaces("a"))
	if err != nil {
		t.Fatal(err)
	}

	var handler http.Handler = NewHandler(storage, nil)
	if wrap != nil {
		handler = wrap(handler)
	}

	conns := &atomic.Int64{}
	server := httptest.NewUnstartedServer(handler)
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			conns.Add(1)
		}
	}
	server.Start()
	t.Cleanup(func() {
		storage.Close()
		server.Close()
	})

	return NewClient(server.URL), conns
}

// serveReplies acks every event of subject with data until ctx is done.
func serveReplies(ctx context.Context, client *Client, subject string, data any) {
	events := client.Get(ctx, WithSubject(subject), WithStartFrom(StartOldest))
	go func() {
		for event, err := range events {
			if err != nil {
				return
			}
			_ = event.Ack(ctx, WithData(data))
		}
	}()
}

func TestRequestReplyReusesConnections(t *testing.T) {
	client, conns := newInboxServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// a reply over inboxCoalesceSize takes the other flush path
	for i, reply := range []string{"small", strings.Repeat("x", 64<<10)} {
		subject := fmt.Sprintf("a.req%d", i)
		serveReplies(ctx, client, subject, reply)
		want, _ := json.Marshal(reply)

		for range 50 {
			resp := client.Put(ctx, WithSubject(subject), WithData("q"), WithRequestReply())
			// Error() reports string payloads as errors, so check err only
			if resp.err != nil {
				t.Fatal(resp.err)
			}
			if string(resp.Payload) != string(want) {
				t.Fatalf("unexpected reply of %d bytes", len(resp.Payload))
			}
		}
	}

	if n := conns.Load(); n > 20 {
		t.Fatalf("100 requests opened %d connections", n)
	}
}

func TestConfirmFromManyConsumers(t *testing.T) {
	client, _ := newInboxServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for range 3 {
		serveReplies(ctx, client, "a.confirm", "ok")
	}

	// fewer, as many
	for _, n := range []int{1, 2, 3} {
		if err := client.Put(ctx, WithSubject("a.confirm"), WithData("q"), WithConfirm(n)).Error(); err != nil {
			t.Fatalf("confirm %d: %v", n, err)
		}
	}

	// more confirms than consumers must keep waiting
	short, cancelShort := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancelShort()
	if err := client.Put(short, WithSubject("a.confirm"), WithData("q"), WithConfirm(4)).Error(); err == nil {
		t.Fatal("expected a timeout")
	}
}

// TestRequestReplyWithoutInboxLimit talks to a server that predates limit.
func TestRequestReplyWithoutInboxLimit(t *testing.T) {
	client, _ := newInboxServer(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			qs := r.URL.Query()
			qs.Del("limit")
			r.URL.RawQuery = qs.Encode()
			next.ServeHTTP(w, r)
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	serveReplies(ctx, client, "a.req", map[string]int{"n": 1})
	for range 20 {
		resp := client.Put(ctx, WithSubject("a.req"), WithData("q"), WithRequestReply())
		if err := resp.Error(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestRequestReplySurvivesDroppedStream drops the first inbox stream before
// the reply is sent; the client must resubscribe.
func TestRequestReplySurvivesDroppedStream(t *testing.T) {
	var streams atomic.Int64
	resubscribed := make(chan struct{})

	client, _ := newInboxServer(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Query().Get("subject"), "_bus_.") {
				switch streams.Add(1) {
				case 1:
					w.WriteHeader(http.StatusOK)
					_ = http.NewResponseController(w).Flush()
					return
				case 2:
					time.AfterFunc(100*time.Millisecond, func() { close(resubscribed) })
				}
			}
			next.ServeHTTP(w, r)
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	events := client.Get(ctx, WithSubject("a.req"), WithStartFrom(StartOldest))
	go func() {
		for event, err := range events {
			if err != nil {
				return
			}
			<-resubscribed
			_ = event.Ack(ctx, WithData(map[string]int{"n": 1}))
		}
	}()

	resp := client.Put(ctx, WithSubject("a.req"), WithData("q"), WithRequestReply())
	if err := resp.Error(); err != nil {
		t.Fatal(err)
	}
	if string(resp.Payload) != `{"n":1}` {
		t.Fatalf("unexpected reply %s", resp.Payload)
	}
}

func TestAckSkipsRequestWithoutManualAck(t *testing.T) {
	var acks atomic.Int64
	client, _ := newInboxServer(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				acks.Add(1)
			}
			next.ServeHTTP(w, r)
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := client.Put(ctx, WithSubject("a.b"), WithData("x")).Error(); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		strategy string
		want     int64
	}{{AckNone, 0}, {AckManual, 1}} {
		for event, err := range client.Get(ctx, WithSubject("a.b"), WithStartFrom(StartOldest), WithAckStrategy(tc.strategy)) {
			if err != nil {
				t.Fatal(err)
			}
			if err := event.Ack(ctx); err != nil {
				t.Fatal(err)
			}
			break
		}
		if got := acks.Load(); got != tc.want {
			t.Fatalf("%s: %d ack requests, want %d", tc.strategy, got, tc.want)
		}
	}
}

func TestInboxLimitEndsResponse(t *testing.T) {
	client, _ := newInboxServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := client.openInbox(ctx, "_bus_.x", 2)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	for i := range 2 {
		if err := client.Put(ctx, WithSubject("_bus_.x"), WithData(i)).err; err != nil {
			t.Fatal(err)
		}
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(body), "event: msg\n"); n != 2 {
		t.Fatalf("got %d events, want 2", n)
	}
}

// TestScanCompactMatchesScan compares the fast scan with the general one,
// which a leading space forces.
func TestScanCompactMatchesScan(t *testing.T) {
	values := []string{"", "e_1", `q"uote`, `back\slash`, "é", `\`}
	for _, id := range values {
		for _, trace := range values {
			for _, key := range values {
				for _, subject := range values {
					e := Event{Id: id, TraceId: trace, Key: key, Subject: subject, Payload: []byte(`{"subject":"no"}`)}
					record := e.appendJSON(nil)
					gotId, gotSubject, err := scanIdSubject(record)
					wantId, wantSubject, wantErr := scanIdSubject(append([]byte{' '}, record...))
					if err != nil || wantErr != nil {
						t.Fatalf("%s: %v %v", record, err, wantErr)
					}
					if string(gotId) != string(wantId) || string(gotSubject) != string(wantSubject) ||
						string(gotId) != id || string(gotSubject) != subject {
						t.Fatalf("%s: got (%s, %s), want (%s, %s)", record, gotId, gotSubject, id, subject)
					}
				}
			}
		}
	}
}

func TestParseEventHints(t *testing.T) {
	record := []byte(`{"id":"e_1","subject":"a.b","created_at":"0001-01-01T00:00:00Z","payload":1}`)
	for _, hint := range []Event{
		{},
		{Id: "e_1", Subject: "a.b"},
		{Id: "e_", Subject: "a.b.c"},
		{Id: "e_2", Subject: "a.c"},
		{Id: `e_1","subject":"a.b`, Subject: `a.b","created_at`},
	} {
		e := hint
		n, err := tryParseEvent(record, &e)
		if err != nil || n != len(record) {
			t.Fatalf("%+v: %d %v", hint, n, err)
		}
		if e.Id != "e_1" || e.Subject != "a.b" || !e.CreatedAt.IsZero() || string(e.Payload) != "1" {
			t.Fatalf("hint %+v: got %+v", hint, e)
		}
	}

	e := Event{Id: "stale", Subject: "stale"}
	if _, err := tryParseEvent([]byte(`{"payload":1}`), &e); err != nil || e.Id != "" || e.Subject != "" {
		t.Fatalf("hints leaked into the event: %+v %v", e, err)
	}
}

// TestBatchIdsAreUnique also exercises the pooled batch buffers concurrently.
func TestBatchIdsAreUnique(t *testing.T) {
	client, _ := newInboxServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const publishers, batches, size = 4, 20, 25
	var wg sync.WaitGroup
	for p := range publishers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range batches {
				opts := make([]PutOpt, size)
				for i := range opts {
					opts[i] = Batch(WithSubject(fmt.Sprintf("a.p%d.s%d", p, i%3)), WithData(fmt.Sprintf("%d-%d-%d", p, b, i)))
				}
				if err := client.Put(ctx, opts...).Error(); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()

	const total = publishers * batches * size
	ids, payloads := map[string]bool{}, map[string]bool{}
	for event, err := range client.Get(ctx, WithSubject("a.>"), WithStartFrom(StartOldest)) {
		if err != nil {
			t.Fatal(err)
		}
		var p, b, i int
		if _, err := fmt.Sscanf(string(event.Payload), `"%d-%d-%d"`, &p, &b, &i); err != nil {
			t.Fatal(err)
		}
		if want := fmt.Sprintf("a.p%d.s%d", p, i%3); event.Subject != want {
			t.Fatalf("payload %s has subject %s", event.Payload, event.Subject)
		}
		ids[event.Id] = true
		payloads[string(event.Payload)] = true
		if len(payloads) == total {
			break
		}
	}
	if len(ids) != total {
		t.Fatalf("%d unique ids for %d events", len(ids), total)
	}
}
