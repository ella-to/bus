package bus

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"ella.to/sse"
)

type Client struct {
	http   *http.Client // publishes and acks
	stream *http.Client // event streams
	host   string
}

var (
	_ Putter = (*Client)(nil)
	_ Getter = (*Client)(nil)
	_ Acker  = (*Client)(nil)
)

// POST /
func (c *Client) Put(ctx context.Context, opts ...PutOpt) *Response {
	opt := &putOpt{}
	for _, o := range opts {
		if err := o.configurePut(opt); err != nil {
			return &Response{err: err}
		}
		if len(opt.batch) == 1 && cap(opt.batch) < len(opts) {
			// every option of a batch Put is one item
			opt.batch = slices.Grow(opt.batch, len(opts)-1)
		}
	}

	// If batch mode is enabled, ensure there are no other top-level options set
	if opt.hasBatch {
		// disallow mixing batch with other options
		if opt.event.Subject != "" || opt.event.Key != "" || opt.event.ResponseSubject != "" || opt.event.TraceId != "" || opt.event.Id != "" || !opt.event.CreatedAt.IsZero() || opt.confirmCount != 0 {
			return &Response{err: errors.New("cannot mix batch with other options")}
		}

		if len(opt.batch) == 0 {
			return &Response{err: errors.New("batch has no items")}
		}

		size := 2
		for i := range opt.batch {
			size += 256 + len(opt.batch[i].Payload)
		}
		body := make([]byte, 0, size)
		body = append(body, '[')
		for i := range opt.batch {
			if i > 0 {
				body = append(body, ',')
			}
			body = opt.batch[i].appendJSON(body)
		}
		body = append(body, ']')

		url := c.host + "/"
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return &Response{err: err}
		}

		resp, err := c.http.Do(req)
		if err != nil {
			return &Response{err: err}
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusAccepted {
			return &Response{err: newReaderError(resp.Body)}
		}

		// Success for batch: don't expose single event headers
		return &Response{}
	}

	// single event path

	// When a reply is expected, the subscription to the response subject
	// must be established BEFORE the event is published: response subjects
	// are ephemeral inbox subjects routed in memory by the server, so a
	// reply sent before the requester is connected would be lost.
	var replies iter.Seq2[*Event, error]
	if opt.event.ResponseSubject != "" {
		replyCtx, cancelReplies := context.WithCancel(ctx)
		defer cancelReplies()

		replies = c.replies(replyCtx, cancelReplies, opt.event.ResponseSubject, max(opt.confirmCount, 1))
	}

	body := opt.event.appendJSON(make([]byte, 0, 256+len(opt.event.Payload)))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.host+"/", bytes.NewReader(body))
	if err != nil {
		return &Response{err: err}
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return &Response{err: err}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		return &Response{err: newReaderError(resp.Body)}
	}

	id := resp.Header.Get(HeaderEventId)
	createdAt, err := time.Parse(time.RFC3339Nano, resp.Header.Get(HeaderEventCreatedAt))
	if err != nil {
		return &Response{err: err}
	}
	index, err := strconv.ParseInt(resp.Header.Get(HeaderEventIndex), 10, 64)
	if err != nil {
		return &Response{err: err}
	}

	response := &Response{
		Id:        id,
		CreatedAt: createdAt,
		Index:     index,
	}

	if replies == nil {
		return response
	}

	waitingForConfirm := opt.confirmCount > 0

	for event, err := range replies {
		if err != nil {
			response.err = err
			return response
		}

		if !waitingForConfirm {
			response.Payload = event.Payload
			return response
		}

		opt.confirmCount--
		if opt.confirmCount == 0 {
			return response
		}
	}

	return response
}

// GET /?subject=...&start=...&ack=...&redelivery=...
func (c *Client) Get(ctx context.Context, opts ...GetOpt) iter.Seq2[*Event, error] {
	opt := &getOpt{}
	for _, o := range opts {
		if err := o.configureGet(opt); err != nil {
			return newIterError(err)
		}
	}

	addr, err := url.Parse(c.host)
	if err != nil {
		return newIterError(err)
	}

	qs := url.Values{}
	qs.Set("subject", opt.subject)
	qs.Set("start", opt.start)
	qs.Set("ack", opt.ackStrategy)
	qs.Set("redelivery", opt.redelivery.String())
	if opt.redeliverySet {
		qs.Set("redelivery_count", strconv.Itoa(opt.redeliveryCount))
	}
	addr.RawQuery = qs.Encode()

	// NOTE: the receiver reconnects transparently and the server assigns a
	// new consumer id on every (re)connection, so the id has to be re-read
	// from the response headers each time. The callback runs synchronously
	// inside Receive, so no locking is needed.
	var consumerId string
	httpReceiver, err := sse.CreateHttpReceiver(addr.String(),
		sse.WithHttpReceiverClient(c.stream),
		sse.WithHttpReceiverContext(ctx),
		sse.WithHttpReceiverRespHeader(func(header http.Header) {
			consumerId = header.Get(HeaderConsumerId)
		}),
	)
	if err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return newIterError(err)
	}

	// call the meta function if it's set
	// this is useful if the golang client wants to get access to the consumer id
	// for example, to ack the event using cli
	if opt.metaFn != nil {
		opt.metaFn(map[string]string{
			"consumer-id": consumerId,
		})
	}

	// the server drops acks of consumers that did not ask for manual acking,
	// so do not spend a round trip on them
	var acker Acker = noopAcker{}
	if opt.ackStrategy == AckManual {
		acker = c
	}

	// The connection is opened before iteration starts (Put relies on the
	// subscription existing before it publishes), so it must also be
	// released if the caller never ranges over the result.
	stopRelease := context.AfterFunc(ctx, func() { _ = httpReceiver.Close() })

	return func(yield func(*Event, error) bool) {
		defer stopRelease()
		defer func() { _ = httpReceiver.Close() }()

		var msg sse.Message
		var subject string // of the last event

		for {
			if err := httpReceiver.ReceiveInto(&msg); err != nil {
				if ctx.Err() != nil {
					// the caller is done; report why and stop
					yield(nil, ctx.Err())
					return
				}
				if !yield(nil, err) {
					return
				}
				continue
			}

			switch msg.Event {
			case msgType:
				if msg.Data == "" {
					continue
				}

				event, err := c.parseMessage(&msg, subject, acker)
				if err != nil {
					if !yield(nil, err) {
						return
					}
					continue
				}
				subject = event.Subject

				// re-read on every event: a transparent reconnect may have
				// changed the consumer id, and acks must target the current
				// server-side consumer
				event.consumerId = consumerId

				if !yield(event, nil) {
					return
				}

			case errorType:
				if msg.Data == "" {
					continue
				}

				if !yield(nil, fmt.Errorf("%s", msg.Data)) {
					return
				}

			case doneType:
				return
			}
		}
	}
}

// noopAcker acks the events of consumers that do not use manual acking.
type noopAcker struct{}

func (noopAcker) Ack(ctx context.Context, consumerId string, eventId string) error {
	return ctx.Err()
}

// parseMessage decodes the event carried by msg. subject is the expected
// subject: when it is right, its string is shared instead of allocated.
//
// Every event owns its bytes: Payload aliases msg.Data, which the receiver
// allocates per message and nothing else refers to.
func (c *Client) parseMessage(msg *sse.Message, subject string, acker Acker) (*Event, error) {
	event := &Event{Id: msg.Id, Subject: subject, acker: acker, putter: c}
	if _, err := tryParseEvent(unsafeBytes(msg.Data), event); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			err = errors.New("incomplete event")
		}
		return nil, fmt.Errorf("failed to parse event '%s': %w", msg.Data, err)
	}
	return event, nil
}

// replies subscribes to an inbox subject and returns its next n events. The
// server ends the response after the last one, which leaves the connection
// reusable; a plain Get can only stop by closing it. If the stream cannot be
// opened or drops, replies falls back to Get, which retries and reconnects.
func (c *Client) replies(ctx context.Context, cancel context.CancelFunc, subject string, n int) iter.Seq2[*Event, error] {
	fallback := func() iter.Seq2[*Event, error] {
		return c.Get(ctx, WithSubject(subject), WithAckStrategy(AckNone))
	}

	resp, err := c.openInbox(ctx, subject, n)
	if err != nil {
		return fallback()
	}

	return func(yield func(*Event, error) bool) {
		defer resp.Body.Close()

		br := inboxReaders.Get().(*bufio.Reader)
		br.Reset(io.LimitReader(resp.Body, maxInboxStream))
		defer func() {
			br.Reset(nil)
			inboxReaders.Put(br)
		}()

		for n > 0 {
			msg, err := sse.ReadMessage(br)
			if err != nil {
				if ctx.Err() != nil {
					yield(nil, ctx.Err())
					return
				}
				resp.Body.Close()
				for event, err := range fallback() {
					if !yield(event, err) {
						return
					}
				}
				return
			}

			switch msg.Event {
			case msgType:
				n--
				if n == 0 && resp.Header.Get(headerInboxLimit) != "" {
					// read the end of the response, sent along with the last
					// event, so the connection goes back to the pool
					stop := time.AfterFunc(time.Second, cancel)
					_, _ = br.ReadByte()
					stop.Stop()
				}
				event, err := c.parseMessage(msg, subject, noopAcker{})
				if err == nil {
					event.consumerId = resp.Header.Get(HeaderConsumerId)
				}
				if !yield(event, err) {
					return
				}
			case errorType:
				if !yield(nil, errors.New(msg.Data)) {
					return
				}
			case doneType:
				return
			}
		}
	}
}

// maxInboxStream bounds how much one inbox subscription reads before it is
// reopened.
const maxInboxStream = 64 << 20

var inboxReaders = sync.Pool{
	New: func() any { return bufio.NewReaderSize(nil, 4096) },
}

// openInbox opens a subscription to an inbox subject for n events.
func (c *Client) openInbox(ctx context.Context, subject string, n int) (*http.Response, error) {
	inboxURL := c.host + "?subject=" + url.QueryEscape(subject) + "&limit=" + strconv.Itoa(n)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, inboxURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	resp, err := c.stream.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}
	return resp, nil
}

// unsafeBytes views s as a byte slice.
func unsafeBytes(s string) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

// PUT /ack?consumer_id=...&event_id=...
func (c *Client) Ack(ctx context.Context, consumerId string, eventId string) error {
	ackURL := c.host + "?consumer_id=" + url.QueryEscape(consumerId) + "&event_id=" + url.QueryEscape(eventId)

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, ackURL, nil)
	if err != nil {
		return err
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		return newReaderError(resp.Body)
	}

	return nil
}

func NewClient(host string) *Client {
	// the default transport keeps only 2 idle connections per host, which
	// forces most connections of a concurrent publisher through TIME_WAIT
	// and exhausts ephemeral ports under load
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = 256
	// measured: 16 concurrent publishers take 18.6 us per publish with a
	// 64 KB read buffer and 32 us with the 4 KB default
	transport.ReadBufferSize = 64 << 10

	// Event streams get their own transport with the default buffer: the
	// SSE receiver reads through its own 32 KB buffer, and request/reply
	// opens one stream per call (103 KB per call instead of 175 KB).
	streamTransport := http.DefaultTransport.(*http.Transport).Clone()
	streamTransport.MaxIdleConns = 0
	streamTransport.MaxIdleConnsPerHost = 256

	return &Client{
		http:   &http.Client{Transport: transport},
		stream: &http.Client{Transport: streamTransport},
		host:   host,
	}
}

func newReaderError(r io.Reader) error {
	msg, err := io.ReadAll(r)
	if err != nil {
		return err
	}

	return errors.New(strings.TrimSpace(string(msg)))
}

func newIterError(err error) iter.Seq2[*Event, error] {
	return func(yield func(*Event, error) bool) {
		yield(nil, err)
	}
}
