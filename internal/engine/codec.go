package engine

import (
	"encoding/binary"
	"errors"
	"math"
)

// Encode appends the changelog value of the card to b: uvarint N, 8 bytes of
// Avg, uvarint country length and bytes, varint Last (Unix ns), uvarint number
// of events and each event as a varint of the nanoseconds since the previous
// one (the first since Last).
func (c *Card) Encode(b []byte) []byte {
	b = binary.AppendUvarint(b, uint64(c.N))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(c.Avg))
	b = binary.AppendUvarint(b, uint64(len(c.Country)))
	b = append(b, c.Country...)
	b = binary.AppendVarint(b, c.Last)
	b = binary.AppendUvarint(b, uint64(len(c.Times)))
	prev := c.Last
	for _, t := range c.Times {
		b = binary.AppendVarint(b, t-prev)
		prev = t
	}
	return b
}

var errShort = errors.New("card state: truncated or malformed")

// DecodeCard is the inverse of Encode.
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
	if c.Last, ok = sv(); !ok {
		return nil, errShort
	}
	count, ok := uv()
	if !ok || count > uint64(len(b)) { // every event takes at least one byte
		return nil, errShort
	}
	prev := c.Last
	for range count {
		d, ok := sv()
		if !ok {
			return nil, errShort
		}
		prev += d
		c.Times = append(c.Times, prev)
	}
	return &c, nil
}
