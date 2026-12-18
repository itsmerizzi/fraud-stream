package investigate

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
)

// Action is where a record goes after an attempt.
type Action int

const (
	Result Action = iota // publish the result
	Retry                // publish to a retry topic
	DLQ                  // publish to the dead-letter topic
)

// Policy has the delay of each retry topic: Delays[0] is retry-1, and so on. The first
// attempt runs from the main topic, so MaxAttempts is len(Delays)+1.
type Policy struct{ Delays []time.Duration }

func (p Policy) MaxAttempts() int { return len(p.Delays) + 1 }

// Route says where a record goes after attempt number `attempt` (1 = first) ended ok or
// failed. For Retry it also returns the retry level (1-based).
func (p Policy) Route(attempt int, ok bool) (Action, int) {
	switch {
	case ok:
		return Result, 0
	case attempt <= len(p.Delays):
		return Retry, attempt
	}
	return DLQ, 0
}

// Backoff is how long a record waits in retry topic `level`: the level's delay with
// "equal jitter", d/2 plus a random part of d/2, so records that failed together do not
// come back together. rnd is a random number in [0,1).
func (p Policy) Backoff(level int, rnd float64) time.Duration {
	d := p.Delays[level-1]
	return d/2 + time.Duration(rnd*float64(d/2))
}

// ParseDelays reads "2s,8s,30s".
func ParseDelays(s string) ([]time.Duration, error) {
	var out []time.Duration
	for _, f := range strings.Split(s, ",") {
		d, err := time.ParseDuration(strings.TrimSpace(f))
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("retry delay %q: want a positive duration", f)
		}
		out = append(out, d)
	}
	return out, nil
}

// Outcome names the result of one call to the service, for logs and metrics.
const (
	OutOK      = "ok"
	Out500     = "500"
	Out429     = "429"
	OutTimeout = "timeout"
	OutError   = "error"
)

// Classify turns the HTTP status (0 when there was no response) and the transport error
// into an outcome.
func Classify(status int, err error) string {
	if err != nil {
		var ne net.Error
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
			return OutTimeout
		}
		return OutError
	}
	switch {
	case status == 200:
		return OutOK
	case status == 429:
		return Out429
	case status >= 500:
		return Out500
	}
	return OutError
}
