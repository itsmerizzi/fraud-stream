package sink

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestPlaceholders(t *testing.T) {
	if got := placeholders(2, 3); got != "($1,$2,$3),($4,$5,$6)" {
		t.Fatalf("got %s", got)
	}
}

func TestParseDecision(t *testing.T) {
	row, err := ParseDecision([]byte(`{"transaction_id":"0198f4a0-7c2e-7a4b-9d3e-1b2c3d4e5f60","card_id":"card-1","decision":"approved","processed_at":"2026-01-02T03:04:05Z"}`))
	if err != nil || len(row) != len(Decisions.Cols) {
		t.Fatalf("row %v err %v", row, err)
	}
	if rules := row[3].([]string); rules == nil {
		t.Fatal("rules must be an empty array, not NULL")
	}
	if _, err := ParseDecision([]byte(`{"transaction_id":"nope"}`)); err == nil {
		t.Fatal("an invalid transaction ID must be rejected")
	}
}

// Needs the compose Postgres: make test-db. Skipped when SINK_TEST_DSN is not set.
// For every strategy: writing the same rows again, with a duplicate inside the batch, adds nothing.
func TestWriteIsIdempotent(t *testing.T) {
	dsn := os.Getenv("SINK_TEST_DSN")
	if dsn == "" {
		t.Skip("SINK_TEST_DSN not set")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()

	for _, s := range []Strategy{Row, Multi, Copy} {
		t.Run(string(s), func(t *testing.T) {
			// Each write is its own committed transaction, as in the sink (one per flush).
			write := func(rows [][]any) (int64, error) {
				tx, err := conn.Begin(ctx)
				if err != nil {
					return 0, err
				}
				defer func() { _ = tx.Rollback(ctx) }()
				n, err := Write(ctx, tx, s, Decisions, rows)
				if err != nil {
					return 0, err
				}
				return n, tx.Commit(ctx)
			}
			mk := func() []any {
				row, err := ParseDecision([]byte(`{"transaction_id":"` + uuid.NewString() + `","card_id":"c","decision":"approved","rules":["velocity"],"processed_at":"2026-01-02T03:04:05Z"}`))
				if err != nil {
					t.Fatal(err)
				}
				return row
			}
			a, b := mk(), mk()
			ids := [][16]byte{a[0].([16]byte), b[0].([16]byte)}
			defer func() { _, _ = conn.Exec(ctx, "DELETE FROM decisions WHERE transaction_id = ANY($1)", ids) }()
			if n, err := write([][]any{a, b, a}); err != nil || n != 2 {
				t.Fatalf("first write: inserted %d err %v, want 2 (a duplicate inside the batch)", n, err)
			}
			if n, err := write([][]any{b, a}); err != nil || n != 0 {
				t.Fatalf("second write: inserted %d err %v, want 0", n, err)
			}
			var rows int
			if err := conn.QueryRow(ctx, "SELECT count(*) FROM decisions WHERE transaction_id = ANY($1)", ids).Scan(&rows); err != nil || rows != 2 {
				t.Fatalf("rows %d err %v, want 2", rows, err)
			}
		})
	}
}
