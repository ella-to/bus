package bus

import (
	"time"

	"github.com/rs/xid"
)

func newInboxSubject() string {
	return newId("_bus_.")
}

func newEventId() string {
	return newId("e_")
}

func newConsumerId() string {
	return newId("c_")
}

func newId(prefix string) string {
	// build prefix + 20 encoded bytes in one allocation
	var buf [32]byte
	b := append(buf[:0], prefix...)
	b = append(b, make([]byte, 20)...)
	xid.New().Encode(b[len(prefix):])
	return string(b)
}

// eventIds hands out event ids that share one allocation.
type eventIds struct {
	ids string
}

const eventIdSize = len("e_") + 20

func newEventIds(n int) eventIds {
	b := make([]byte, n*eventIdSize)
	now := time.Now() // ids of the same second are ordered by a counter
	for i := range n {
		id := b[i*eventIdSize:][:eventIdSize]
		copy(id, "e_")
		xid.NewWithTime(now).Encode(id[2:])
	}
	return eventIds{ids: unsafeString(b)}
}

func (e *eventIds) next() string {
	id := e.ids[:eventIdSize]
	e.ids = e.ids[eventIdSize:]
	return id
}
