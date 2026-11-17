package bus

import (
	"context"
	"ella.to/immuta"
	"encoding/json"
	"io"
	"testing"
	"time"
)

var benchEvent = Event{
	Id:        "e_cu1p3negk05q0chhe123",
	TraceId:   "trace-1234",
	Subject:   "a.b.c",
	CreatedAt: time.Date(2025, 1, 18, 6, 55, 35, 123456789, time.UTC),
	Payload:   json.RawMessage(`{"key": "value", "n": 42}`),
}

func BenchmarkEventAppendJSON(b *testing.B) {
	b.ReportAllocs()
	var buf []byte
	for b.Loop() {
		buf = benchEvent.appendJSON(buf[:0])
	}
}

func BenchmarkExtractIdSubject(b *testing.B) {
	record := benchEvent.appendJSON(nil)

	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := extractIdSubject(record); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTryParseEvent(b *testing.B) {
	record := benchEvent.appendJSON(nil)

	b.ReportAllocs()
	var e Event
	for b.Loop() {
		if _, err := tryParseEvent(record, &e); err != nil {
			b.Fatal(err)
		}
	}
}

func TestExtractIdSubject(t *testing.T) {
	cases := []struct {
		name    string
		input   string
		id      string
		subject string
		wantErr bool
	}{
		{
			name:    "simple",
			input:   `{"id":"e_1","subject":"a.b.c","created_at":"2025-01-18T06:55:35Z"}`,
			id:      "e_1",
			subject: "a.b.c",
		},
		{
			name:    "subject before id with payload",
			input:   `{"subject":"a.b","payload":{"x":[1,2,{"y":"}"}]},"id":"e_2","index":10}`,
			id:      "e_2",
			subject: "a.b",
		},
		{
			name:    "escaped strings",
			input:   `{"id":"e_3","key":"we\"ird","subject":"a.b","created_at":"2025-01-18T06:55:35Z"}`,
			id:      "e_3",
			subject: "a.b",
		},
		{
			name:    "missing subject",
			input:   `{"id":"e_4"}`,
			wantErr: true,
		},
		{
			name:    "not json",
			input:   `hello`,
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id, subject, err := extractIdSubject([]byte(tc.input))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got id=%q subject=%q", id, subject)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if id != tc.id || subject != tc.subject {
				t.Fatalf("expected (%q, %q), got (%q, %q)", tc.id, tc.subject, id, subject)
			}
		})
	}
}

func TestAppendJSONStringEscaping(t *testing.T) {
	in := "a\"b\\c\nd\re\tf\x01g"
	out := string(appendJSONString(nil, in))
	want := "a\\\"b\\\\c\\nd\\re\\tf\\u0001g"
	if out != want {
		t.Fatalf("expected %q, got %q", want, out)
	}

	// round trip through the parser
	quoted := append(append([]byte{'"'}, out...), '"')
	got, _, err := parseString(quoted)
	if err != nil {
		t.Fatal(err)
	}
	if got != in {
		t.Fatalf("round trip mismatch: expected %q, got %q", in, got)
	}
}

func TestParseStringUnicodeEscapes(t *testing.T) {
	cases := []struct {
		input string
		want  string
	}{
		{"\"\\u0041\"", "A"},
		{"\"\\u00e9\"", "é"},
		{"\"\\ud83d\\ude00\"", "😀"}, // surrogate pair
		{"\"pre\\u0041post\"", "preApost"},
	}

	for _, tc := range cases {
		got, n, err := parseString([]byte(tc.input))
		if err != nil {
			t.Fatalf("%s: %s", tc.input, err)
		}
		if n != len(tc.input) {
			t.Fatalf("%s: consumed %d bytes, expected %d", tc.input, n, len(tc.input))
		}
		if got != tc.want {
			t.Fatalf("%s: expected %q, got %q", tc.input, tc.want, got)
		}
	}
}

// BenchmarkAppendEventsParallel measures the server-side append path without
// HTTP in front of it.
func BenchmarkAppendEventsParallel(b *testing.B) {
	storage, err := immuta.New(immuta.WithLogsDirPath(b.TempDir()), immuta.WithNamespaces("a"))
	if err != nil {
		b.Fatal(err)
	}
	defer storage.Close()
	h := NewHandler(storage, nil)

	event := Event{Id: "e_d0b8r0bmgk01aaa0ab0g", Subject: "a.b.c", CreatedAt: time.Now(), Payload: []byte(`{"n":1}`)}

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := h.appendEvents(context.Background(), "a", []Event{event}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestParseEventArray(t *testing.T) {
	events, err := parseEventArray([]byte(` [ {"subject":"a.b","payload":{"x":[1,2]}} ,{"subject":"a.c","key":"k","payload":"s"}] `))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Subject != "a.b" || string(events[0].Payload) != `{"x":[1,2]}` || events[1].Key != "k" {
		t.Fatalf("unexpected events: %+v", events)
	}
	if events, err := parseEventArray([]byte(`[]`)); err != nil || len(events) != 0 {
		t.Fatalf("empty array: %v %v", events, err)
	}
	for _, bad := range []string{`[`, `[{"subject":"a.b"}`, `[{"subject":"a.b"} {"subject":"a.c"}]`, `[{"subject":"a.b","payload":nope}]`, `[] x`, `{}`} {
		if _, err := parseEventArray([]byte(bad)); err == nil {
			t.Fatalf("%s: expected an error", bad)
		}
	}
}

func TestTryParseEventPayloadBoundaries(t *testing.T) {
	for _, tc := range []struct{ in, payload string }{
		{`{"subject":"a.b","payload": {"s":"}{,\"x","n":[1,{"y":2}]} , "id":"e_1"}`, `{"s":"}{,\"x","n":[1,{"y":2}]}`},
		{`{"subject":"a.b","payload":"a,b}\"c"}`, `"a,b}\"c"`},
		{`{"subject":"a.b","payload":42 ,"id":"e_1"}`, `42`},
		{`{"subject":"a.b","payload":null}`, ``},
		{`{"subject":"a.b","extra":{"z":"}"},"payload":[true]}`, `[true]`},
	} {
		var e Event
		if _, err := tryParseEvent([]byte(tc.in), &e); err != nil {
			t.Fatalf("%s: %v", tc.in, err)
		}
		if string(e.Payload) != tc.payload {
			t.Fatalf("%s: payload %q, want %q", tc.in, e.Payload, tc.payload)
		}
	}
	var e Event
	if _, err := tryParseEvent([]byte(`{"subject":"a.b","payload":{"x":1`), &e); err != io.ErrUnexpectedEOF {
		t.Fatalf("truncated payload: expected io.ErrUnexpectedEOF, got %v", err)
	}
}

func TestCompiledSubjectMatchesMatchSubject(t *testing.T) {
	subjects := []string{"a", "a.b", "a.b.c", "a.b.c.d", "a.bc", "a.c", "ab.c", "a.b.cd", "b.b.c"}
	patterns := []string{"a.b", "a.b.c", "a.>", "a.b.>", "a.*", "a.*.c", "a.*.>", "a.b.*", "ab.>", "a.bc.>"}
	for _, p := range patterns {
		m := compileSubject(p)
		for _, s := range subjects {
			if got, want := m.match(s), MatchSubject(s, p); got != want {
				t.Errorf("pattern %q subject %q: compiled %v, MatchSubject %v", p, s, got, want)
			}
		}
	}
}
