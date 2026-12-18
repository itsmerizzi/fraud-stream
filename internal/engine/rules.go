package engine

import (
	"math"
	"time"
)

// Names of the rules, as they appear in a decision.
const (
	RuleVelocity = "velocity"
	RuleSpike    = "amount_spike"
	RuleTravel   = "impossible_travel"
)

// Spike flags an amount above Factor times the card's running average, once the
// card has at least MinHistory transactions so that a new card is not flagged.
type Spike struct {
	Factor     float64
	MinHistory int64
}

// Travel flags two transactions on one card from different countries when the
// distance between them over the time between them exceeds MaxKmh.
type Travel struct{ MaxKmh float64 }

// Rules is the full rule set.
type Rules struct {
	Velocity Velocity
	Spike    Spike
	Travel   Travel
}

// Event is what the rules need from a transaction.
type Event struct {
	AmountCents int64
	Country     string
	Time        time.Time
}

// Apply evaluates the rules for an event on its card, updates the card's state
// and returns the names of the rules that fired (nil if none).
func (r Rules) Apply(c *Card, e Event) (fired []string) {
	spike := c.N >= r.Spike.MinHistory && float64(e.AmountCents) > r.Spike.Factor*c.Avg
	if spike {
		fired = append(fired, RuleSpike)
	} else { // a flagged amount stays out of the average, so fraud does not move the baseline
		c.N++
		c.Avg += (float64(e.AmountCents) - c.Avg) / float64(c.N)
	}

	// An event older than the newest one is judged by the velocity rule only; its
	// country says nothing about where the card is now.
	if _, known := coords[e.Country]; known && e.Time.UnixNano() >= c.Last {
		if c.Country != "" && c.Country != e.Country && r.Travel.impossible(c.Country, e.Country, time.Duration(e.Time.UnixNano()-c.Last)) {
			fired = append(fired, RuleTravel)
		}
		c.Country, c.Last = e.Country, e.Time.UnixNano()
	}

	if r.Velocity.Observe(c, e.Time) {
		fired = append(fired, RuleVelocity)
	}
	return fired
}

func (t Travel) impossible(from, to string, dt time.Duration) bool {
	if dt <= 0 { // different countries at the same instant
		return true
	}
	return distanceKm(coords[from], coords[to])/dt.Hours() > t.MaxKmh
}

// coords holds the centre of each country the generator uses (lat, lon).
// shortcut: country centroids, so neighbours look about 1000+ km apart; use real city data if that matters.
var coords = map[string][2]float64{
	"BR": {-14.2, -51.9}, "US": {37.1, -95.7}, "GB": {55.4, -3.4}, "DE": {51.2, 10.5},
	"JP": {36.2, 138.3}, "AU": {-25.3, 133.8}, "IN": {20.6, 79.0}, "ZA": {-30.6, 22.9},
	"MX": {23.6, -102.6}, "CA": {56.1, -106.3},
}

// distanceKm is the great-circle distance between two points (haversine).
func distanceKm(a, b [2]float64) float64 {
	rad := math.Pi / 180
	dLat, dLon := (b[0]-a[0])*rad, (b[1]-a[1])*rad
	h := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(a[0]*rad)*math.Cos(b[0]*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * 6371 * math.Asin(math.Sqrt(h))
}
