// Package gen produces simulated card transactions and injects fraud patterns.
//
// Everything about a card (home country, usual amount) is derived from its ID,
// so a pool of millions of cards needs no memory and the output depends only on
// the seed (except the time part of the UUID v7).
package gen

import (
	"encoding/binary"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// Values of the x-injected-pattern record header (the ground truth label).
const (
	PatternVelocity = "velocity_burst"
	PatternSpike    = "amount_spike"
	PatternTravel   = "impossible_travel"
)

const (
	burstLen        = 20 // transactions in one velocity burst, spread over 40s
	spikeMinFactor  = 20 // a spike is at least 20x the card's usual amount
	minTravelKm     = 5000
	avgPatternLen   = float64(burstLen+1+2) / 3 // events per pattern, patterns equally likely
	merchantCount   = 100_000
	maxTravelGapMin = 10
)

// Event is the JSON payload sent to Kafka. Pattern is the ground truth label;
// it travels in a header, never in the payload.
type Event struct {
	ID          string    `json:"transaction_id"`
	CardID      string    `json:"card_id"`
	AmountCents int64     `json:"amount_cents"`
	Currency    string    `json:"currency"`
	MerchantID  string    `json:"merchant_id"`
	Country     string    `json:"country"`
	Timestamp   time.Time `json:"timestamp"`
	Pattern     string    `json:"-"`
}

type country struct {
	code, currency string
	lat, lon       float64
}

var countries = []country{
	{"BR", "BRL", -14.2, -51.9}, {"US", "USD", 37.1, -95.7}, {"GB", "GBP", 55.4, -3.4},
	{"DE", "EUR", 51.2, 10.5}, {"JP", "JPY", 36.2, 138.3}, {"AU", "AUD", -25.3, 133.8},
	{"IN", "INR", 20.6, 79.0}, {"ZA", "ZAR", -30.6, 22.9}, {"MX", "MXN", 23.6, -102.6},
	{"CA", "CAD", 56.1, -106.3},
}

// distanceKm is the great-circle distance between two countries (haversine).
func distanceKm(a, b country) float64 {
	rad := math.Pi / 180
	dLat, dLon := (b.lat-a.lat)*rad, (b.lon-a.lon)*rad
	h := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(a.lat*rad)*math.Cos(b.lat*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * 6371 * math.Asin(math.Sqrt(h))
}

// CardID returns the ID of card number i.
func CardID(i int) string { return "card-" + strconv.Itoa(i) }

func cardHash(card string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(card))
	return h.Sum32()
}

func homeOf(card string) country { return countries[cardHash(card)%uint32(len(countries))] }

// usualAmount is the card's typical amount in cents (5.00 to 205.00).
func usualAmount(card string) int64 { return 500 + int64(cardHash(card)>>8)%20000 }

// Generator is not safe for concurrent use.
type Generator struct {
	rng    *rand.Rand
	src    *rand.ChaCha8 // also the entropy source of the UUIDs
	cards  int
	startP float64 // chance that a fresh slot starts a fraud pattern
	now    func() time.Time
	queue  []Event // rest of the pattern being emitted
}

// New returns a generator over cards cards where about fraudRatio of the events
// belong to an injected pattern.
func New(seed uint64, cards int, fraudRatio float64, now func() time.Time) *Generator {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], seed)
	src := rand.NewChaCha8(key)
	// A slot is one pattern (avgPatternLen events) or one normal event. Solve
	// p*L / (p*L + 1-p) = ratio for p.
	p := fraudRatio / (avgPatternLen - fraudRatio*(avgPatternLen-1))
	return &Generator{rng: rand.New(src), src: src, cards: cards, startP: p, now: now}
}

// Next returns the next event. Pattern events come out contiguously, in time order.
func (g *Generator) Next() Event {
	if len(g.queue) == 0 {
		if g.rng.Float64() >= g.startP {
			return g.normal(g.randomCard(), g.now())
		}
		switch g.rng.IntN(3) {
		case 0:
			g.velocityBurst()
		case 1:
			g.amountSpike()
		default:
			g.impossibleTravel()
		}
	}
	e := g.queue[0]
	g.queue = g.queue[1:]
	return e
}

func (g *Generator) randomCard() string { return CardID(g.rng.IntN(g.cards)) }

func (g *Generator) event(card string, cents int64, c country, ts time.Time, pattern string) Event {
	id, err := uuid.NewV7FromReader(g.src)
	if err != nil { // ChaCha8 never fails
		panic(err)
	}
	return Event{
		ID: id.String(), CardID: card, AmountCents: cents, Currency: c.currency,
		MerchantID: "m-" + strconv.Itoa(g.rng.IntN(merchantCount)), Country: c.code,
		Timestamp: ts, Pattern: pattern,
	}
}

// normal is a typical purchase: 0.5x to 1.5x the usual amount, at home.
func (g *Generator) normal(card string, ts time.Time) Event {
	u := usualAmount(card)
	return g.event(card, u/2+g.rng.Int64N(u), homeOf(card), ts, "")
}

// velocityBurst: burstLen normal-sized purchases on one card within 40 seconds.
func (g *Generator) velocityBurst() {
	card, start := g.randomCard(), g.now().Add(-40*time.Second)
	for i := range burstLen {
		g.queue = append(g.queue, g.normalAs(card, start.Add(time.Duration(i)*2*time.Second), PatternVelocity))
	}
}

// amountSpike: one purchase 20x to 50x the card's usual amount.
func (g *Generator) amountSpike() {
	card := g.randomCard()
	cents := usualAmount(card) * int64(spikeMinFactor+g.rng.IntN(31))
	g.queue = append(g.queue, g.event(card, cents, homeOf(card), g.now(), PatternSpike))
}

// impossibleTravel: a purchase at home, then one in a country over 5000 km away
// within 10 minutes.
func (g *Generator) impossibleTravel() {
	card := g.randomCard()
	home := homeOf(card)
	var far []country
	for _, c := range countries {
		if distanceKm(home, c) > minTravelKm {
			far = append(far, c)
		}
	}
	dest := far[g.rng.IntN(len(far))]
	second := g.now()
	first := second.Add(-time.Duration(1+g.rng.IntN(maxTravelGapMin)) * time.Minute)
	u := usualAmount(card)
	g.queue = append(g.queue,
		g.event(card, u/2+g.rng.Int64N(u), home, first, PatternTravel),
		g.event(card, u/2+g.rng.Int64N(u), dest, second, PatternTravel))
}

func (g *Generator) normalAs(card string, ts time.Time, pattern string) Event {
	e := g.normal(card, ts)
	e.Pattern = pattern
	return e
}
