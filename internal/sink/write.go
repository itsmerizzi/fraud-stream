package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Strategy is how a batch of rows is sent to Postgres.
type Strategy string

const (
	Row   Strategy = "row"   // one INSERT per row, one round trip each
	Multi Strategy = "multi" // multi-row INSERT, as many rows per statement as the parameter limit allows
	Copy  Strategy = "copy"  // COPY into a staging table, then INSERT ... SELECT
	// Discard writes nothing: records are parsed and their offsets committed. It is the ceiling of
	// everything before the database, to compare the real strategies with (benchmarks only).
	Discard Strategy = "discard"
)

func ParseStrategy(s string) (Strategy, error) {
	switch st := Strategy(s); st {
	case Row, Multi, Copy, Discard:
		return st, nil
	}
	return "", fmt.Errorf("unknown strategy %q: row, multi, copy or discard", s)
}

// Table is a destination: its name and the order of the values in every row.
type Table struct {
	Name string
	Cols []string
}

var (
	Decisions      = Table{"decisions", []string{"transaction_id", "card_id", "decision", "rules", "processed_at"}}
	Investigations = Table{"investigations", []string{"transaction_id", "card_id", "score", "verdict", "attempts", "latency_ms", "investigated_at"}}
)

// maxParams is the protocol limit of bind parameters in one statement.
const maxParams = 65535

// Write inserts rows into t inside tx and returns how many were really inserted: a row whose
// transaction ID is already there is skipped (ON CONFLICT DO NOTHING), so writing the same
// rows again changes nothing. That is what makes a re-delivered record harmless.
func Write(ctx context.Context, tx pgx.Tx, s Strategy, t Table, rows [][]any) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	cols := strings.Join(t.Cols, ", ")
	const conflict = " ON CONFLICT (transaction_id) DO NOTHING"
	var inserted int64
	switch s {
	case Discard:
		inserted = int64(len(rows))
	case Row:
		stmt := "INSERT INTO " + t.Name + " (" + cols + ") VALUES " + placeholders(1, len(t.Cols)) + conflict
		for _, r := range rows {
			tag, err := tx.Exec(ctx, stmt, r...)
			if err != nil {
				return inserted, err
			}
			inserted += tag.RowsAffected()
		}
	case Multi:
		per := maxParams / len(t.Cols)
		for len(rows) > 0 {
			chunk := rows[:min(per, len(rows))]
			rows = rows[len(chunk):]
			args := make([]any, 0, len(chunk)*len(t.Cols))
			for _, r := range chunk {
				args = append(args, r...)
			}
			tag, err := tx.Exec(ctx, "INSERT INTO "+t.Name+" ("+cols+") VALUES "+placeholders(len(chunk), len(t.Cols))+conflict, args...)
			if err != nil {
				return inserted, err
			}
			inserted += tag.RowsAffected()
		}
	case Copy:
		// COPY cannot do ON CONFLICT: one duplicate key aborts the whole load. So the rows go
		// into an empty temporary table, which has no unique index and takes anything, and
		// INSERT ... SELECT moves them to the real table with ON CONFLICT DO NOTHING.
		// The table is private to the session and dropped at commit, so replicas do not collide.
		if _, err := tx.Exec(ctx, "CREATE TEMP TABLE staging_"+t.Name+" (LIKE "+t.Name+") ON COMMIT DROP"); err != nil {
			return 0, err
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"staging_" + t.Name}, t.Cols, pgx.CopyFromRows(rows)); err != nil {
			return 0, err
		}
		tag, err := tx.Exec(ctx, "INSERT INTO "+t.Name+" ("+cols+") SELECT "+cols+" FROM staging_"+t.Name+conflict)
		if err != nil {
			return 0, err
		}
		inserted = tag.RowsAffected()
	default:
		return 0, errors.New("unknown strategy " + string(s))
	}
	return inserted, nil
}

// placeholders returns "($1,$2),($3,$4)" style text for rows x cols parameters.
func placeholders(rows, cols int) string {
	var b strings.Builder
	n := 1
	for r := range rows {
		if r > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('(')
		for c := range cols {
			if c > 0 {
				b.WriteByte(',')
			}
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			n++
		}
		b.WriteByte(')')
	}
	return b.String()
}

// ParseDecision turns a record of topic decisions into a row of Decisions.
func ParseDecision(v []byte) ([]any, error) {
	var d struct {
		ID          string    `json:"transaction_id"`
		Card        string    `json:"card_id"`
		Decision    string    `json:"decision"`
		Rules       []string  `json:"rules"`
		ProcessedAt time.Time `json:"processed_at"`
	}
	if err := json.Unmarshal(v, &d); err != nil {
		return nil, err
	}
	id, err := uuid.Parse(d.ID)
	if err != nil {
		return nil, err
	}
	if d.Rules == nil {
		d.Rules = []string{}
	}
	return []any{[16]byte(id), d.Card, d.Decision, d.Rules, d.ProcessedAt}, nil
}

// ParseResult turns a record of topic investigation-results into a row of Investigations.
func ParseResult(v []byte) ([]any, error) {
	var r struct {
		ID             string    `json:"transaction_id"`
		Card           string    `json:"card_id"`
		Score          float64   `json:"score"`
		Verdict        string    `json:"verdict"`
		Attempts       int       `json:"attempts"`
		LatencyMs      int64     `json:"latency_ms"`
		InvestigatedAt time.Time `json:"investigated_at"`
	}
	if err := json.Unmarshal(v, &r); err != nil {
		return nil, err
	}
	id, err := uuid.Parse(r.ID)
	if err != nil {
		return nil, err
	}
	return []any{[16]byte(id), r.Card, r.Score, r.Verdict, int32(r.Attempts), r.LatencyMs, r.InvestigatedAt}, nil
}
