package engine

import (
	"reflect"
	"testing"
	"time"
)

var allRules = Rules{
	Velocity: Velocity{Threshold: 5, Window: 60 * time.Second},
	Spike:    Spike{Factor: 10, MinHistory: 3},
	Travel:   Travel{MaxKmh: 900},
}

func fire(c *Card, amount int64, country string, sec int) []string {
	return allRules.Apply(c, Event{AmountCents: amount, Country: country, Time: at(sec)})
}

func TestSpike(t *testing.T) {
	c := &Card{}
	for i := 0; i < 3; i++ { // history: 3 x 1000 -> average 1000
		if got := fire(c, 1000, "BR", i*100); got != nil {
			t.Fatalf("normal event fired %v", got)
		}
	}
	if got := fire(c, 10000, "BR", 400); got != nil { // exactly Factor x average is not above it
		t.Fatalf("10x exactly must not fire, got %v", got)
	}
	// the 10000 above entered the average (now 3250): 10x is 32500
	if got := fire(c, 32501, "BR", 500); !reflect.DeepEqual(got, []string{RuleSpike}) {
		t.Fatalf("above 10x must fire, got %v", got)
	}
	if c.N != 4 {
		t.Fatalf("flagged amount must stay out of the average, N = %d", c.N)
	}
}

func TestSpikeNeedsHistory(t *testing.T) {
	c := &Card{}
	fire(c, 100, "BR", 0)
	fire(c, 100, "BR", 100)
	if got := fire(c, 1_000_000, "BR", 200); got != nil { // only 2 events of history
		t.Fatalf("card below MinHistory must not be flagged, got %v", got)
	}
	c = &Card{}
	for i := 0; i < 3; i++ {
		fire(c, 100, "BR", i*100)
	}
	if got := fire(c, 1_000_000, "BR", 300); got == nil { // 3 events of history
		t.Fatal("card with MinHistory events must be flagged")
	}
}

func TestTravel(t *testing.T) {
	c := &Card{}
	fire(c, 100, "BR", 0)
	// BR -> US is about 7,500 km: 10 minutes is impossible
	if got := fire(c, 100, "US", 600); !reflect.DeepEqual(got, []string{RuleTravel}) {
		t.Fatalf("got %v", got)
	}
	// the card is now "in" the US: US -> US never fires, whatever the gap
	if got := fire(c, 100, "US", 601); got != nil {
		t.Fatalf("same country fired %v", got)
	}
}

func TestTravelSpeedEdge(t *testing.T) {
	d := distanceKm(coords["BR"], coords["US"])
	if d < 5000 || d > 12000 {
		t.Fatalf("distance BR-US %.0f km looks wrong", d)
	}
	secs := int(d / 900 * 3600)
	c := &Card{}
	fire(c, 100, "BR", 0)
	if got := fire(c, 100, "US", secs+60); got != nil { // a bit slower than 900 km/h: possible
		t.Fatalf("plausible speed fired %v", got)
	}
	c = &Card{}
	fire(c, 100, "BR", 0)
	if got := fire(c, 100, "US", secs-60); got == nil { // a bit faster: impossible
		t.Fatal("speed above the limit must fire")
	}
}

func TestTravelEdges(t *testing.T) {
	c := &Card{}
	if got := fire(c, 100, "BR", 0); got != nil {
		t.Fatalf("first event of a card fired %v", got)
	}
	if got := fire(c, 100, "US", 0); got == nil { // two countries at the same instant
		t.Fatal("different countries at the same time must fire")
	}
	// a late event (before the newest) says nothing about where the card is now
	c = &Card{}
	fire(c, 100, "BR", 1000)
	if got := fire(c, 100, "JP", 900); got != nil {
		t.Fatalf("late event fired %v", got)
	}
	if c.Country != "BR" || !c.Last.Equal(at(1000)) {
		t.Fatalf("late event must not move the card: %s %v", c.Country, c.Last)
	}
	// an unknown country is ignored by the rule and does not erase the last known one
	if got := fire(c, 100, "XX", 1001); got != nil || c.Country != "BR" {
		t.Fatalf("unknown country: fired %v, country %q", got, c.Country)
	}
}

func TestAllRulesListed(t *testing.T) {
	c := &Card{}
	for i := 0; i < 3; i++ {
		fire(c, 1000, "BR", i)
	}
	// 4th and 5th events make 5 in the window; the 5th is also a spike from another country
	fire(c, 1000, "BR", 3)
	got := fire(c, 50000, "JP", 4)
	if want := []string{RuleSpike, RuleTravel, RuleVelocity}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestCardCodecRoundTrip(t *testing.T) {
	cards := []*Card{
		{},
		{N: 7, Avg: 12345.678, Country: "BR", Last: at(100), Times: []time.Time{at(50), at(60), at(60), at(100)}},
		{N: 1, Avg: 1, Country: "JP", Last: at(5)}, // events evicted, last kept
		{Times: []time.Time{at(1)}},                // no Last
	}
	for _, want := range cards {
		got, err := DecodeCard(want.Encode(nil))
		if err != nil {
			t.Fatal(err)
		}
		if got.N != want.N || got.Avg != want.Avg || got.Country != want.Country || !got.Last.Equal(want.Last) || len(got.Times) != len(want.Times) {
			t.Fatalf("round trip: got %+v want %+v", got, want)
		}
		for i := range want.Times {
			if !got.Times[i].Equal(want.Times[i]) {
				t.Fatalf("time %d: got %v want %v", i, got.Times[i], want.Times[i])
			}
		}
	}
	good := cards[1].Encode(nil)
	for n := range good { // every truncation must be an error, never a panic
		if _, err := DecodeCard(good[:n]); err == nil {
			t.Fatalf("truncated to %d bytes decoded without error", n)
		}
	}
}
