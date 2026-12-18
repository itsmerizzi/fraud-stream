package engine

import (
	"encoding/binary"
	"errors"
	"math"
	"time"
)

// Encode appends the changelog value of the card to b: uvarint N, 8 bytes of
// Avg, uvarint country length and bytes, varint Last, uvarint number of events
// and each event as a varint of the nanoseconds since the previous one (the
// first since Last). Times are Unix nanoseconds; the zero time is 0.
func (c *Card) Encode(b []byte) []byte {
	b = binary.AppendUvarint(b, uint64(c.N))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(c.Avg))
	b = binary.AppendUvarint(b, uint64(len(c.Country)))
	b = append(b, c.Country...)
	last := nanos(c.Last)
	b = binary.AppendVarint(b, last)
	b = binary.AppendUvarint(b, uint64(len(c.Times)))
	prev := last
	for _, t := range c.Times {
		n := nanos(t)
		b = binary.AppendVarint(b, n-prev)
		prev = n
	}
	return b
}

var errShort = errors.New("card state: truncated or malformed")

// DecodeCard is the inverse of Encode. Times come back in UTC.
func DecodeCard(b []byte) (*Card, error) {
	var c Card
	uv := func() (uint64, bool) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	sv := func() (int64, bool) {
		v, n := binary.Varint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	n, ok := uv()
	if !ok || len(b) < 8 {
		return nil, errShort
	}
	c.N = int64(n)
	c.Avg = math.Float64frombits(binary.LittleEndian.Uint64(b))
	b = b[8:]
	l, ok := uv()
	if !ok || uint64(len(b)) < l {
		return nil, errShort
	}
	c.Country, b = string(b[:l]), b[l:]
	last, ok := sv()
	if !ok {
		return nil, errShort
	}
	c.Last = fromNanos(last)
	count, ok := uv()
	if !ok || count > uint64(len(b)) { // every event takes at least one byte
		return nil, errShort
	}
	prev := last
	for range count {
		d, ok := sv()
		if !ok {
			return nil, errShort
		}
		prev += d
		c.Times = append(c.Times, fromNanos(prev))
	}
	return &c, nil
}

func nanos(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func fromNanos(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}
