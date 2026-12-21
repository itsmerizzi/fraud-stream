package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/itsmerizzi/fraud-stream/internal/engine"
)

// restore loads the state of the given partitions from their changelog partitions
// (the same numbers as the input partitions, see produceChangelog) into the store.
// It reads each one from its start to its end (the last stable offset: only
// committed transactions) and returns when all are done, so no record of those
// partitions is processed with missing state.
func restore(ctx context.Context, cl *kgo.Client, broker, topic string, parts []int32, store *engine.Store) error {
	begin := time.Now()
	adm := kadm.NewClient(cl)
	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return err
	}
	ends, err := adm.ListCommittedOffsets(ctx, topic) // read_committed end: the last stable offset
	if err != nil {
		return err
	}
	end := map[int32]int64{}
	assign := map[int32]kgo.Offset{}
	for _, p := range parts {
		s, okS := starts.Lookup(topic, p)
		e, okE := ends.Lookup(topic, p)
		if !okS || !okE || s.Err != nil || e.Err != nil {
			return fmt.Errorf("offsets of %s/%d: %v %v", topic, p, s.Err, e.Err)
		}
		if e.Offset > s.Offset {
			end[p], assign[p] = e.Offset, kgo.NewOffset().AtStart()
		} else {
			mRestoreSeconds.WithLabelValues(fmt.Sprint(p)).Set(0)
			mRestoreCards.WithLabelValues(fmt.Sprint(p)).Set(0)
		}
	}
	if len(assign) == 0 {
		return nil
	}

	// KeepControlRecords: with transactions the last offset of a partition is a commit marker,
	// which a reader skips; seeing it is how we know we reached the end.
	rc, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(broker, ",")...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: assign}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.KeepControlRecords())
	if err != nil {
		return err
	}
	defer rc.Close()

	records := map[int32]int{}
	for len(end) > 0 {
		pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		fetches := rc.PollFetches(pctx)
		cancel()
		if err := fetches.Err0(); err != nil {
			return err
		}
		if fetches.NumRecords() == 0 && pctx.Err() != nil {
			return fmt.Errorf("no changelog records for 30s, still waiting for partitions %v", end)
		}
		var decodeErr error
		fetches.EachRecord(func(r *kgo.Record) {
			if e, ok := end[r.Partition]; ok {
				if !r.Attrs.IsControl() && r.Value != nil {
					c, err := engine.DecodeCard(r.Value)
					if err != nil {
						decodeErr = fmt.Errorf("%s/%d@%d: %w", topic, r.Partition, r.Offset, err)
						return
					}
					store.Restore(r.Partition, string(r.Key), c)
					records[r.Partition]++
				}
				if r.Offset+1 >= e {
					delete(end, r.Partition)
					d := time.Since(begin)
					n := store.PartitionCards(r.Partition) // distinct cards: the changelog keeps several versions of a card until compaction
					mRestoredCards.Add(float64(n))
					mRestoreCards.WithLabelValues(fmt.Sprint(r.Partition)).Set(float64(n))
					mRestoreSeconds.WithLabelValues(fmt.Sprint(r.Partition)).Set(d.Seconds())
					log.Printf("restore: partition %d: %d cards from %d records in %v", r.Partition, n, records[r.Partition], d.Round(time.Millisecond))
				}
			}
		})
		if decodeErr != nil {
			return decodeErr
		}
	}
	return nil
}
