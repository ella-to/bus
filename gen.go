package bus

import (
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
