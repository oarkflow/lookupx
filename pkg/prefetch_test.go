package lookupx

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestPrefetchOrderAndCheckpoints(t *testing.T) {
	ix := limitTestIndex(t)
	records := make([]SourceRecord, 6503)
	for i := range records {
		r := &records[i]
		r.ID = fmt.Sprint(i % 1200)
		r.Seq = uint64(i + 1)
		r.AddKeyword(ix.FieldID("tags"), fmt.Sprint(i), true)
		r.AddText(ix.FieldID("body"), "office visit", true)
	}
	cp := NewMemoryCheckpoint()
	opt := BulkOptions{Prefetch: true, BatchSize: 2048, Checkpoint: cp, Name: "prefetch", Resume: true}
	stats, err := ix.IndexFrom(t.Context(), SliceSource{Records: records}, opt)
	if err != nil || stats.Indexed != 6503 || stats.LastSeq != 6503 {
		t.Fatalf("stats=%+v error=%v", stats, err)
	}
	for i := len(records) - 1200; i < len(records); i++ {
		r := ix.Search(SearchRequest{Query: Term{"tags", fmt.Sprint(i)}})
		if r.Total != 1 || len(r.Hits) != 1 || r.Hits[0].ID != records[i].ID {
			t.Fatalf("wrong version for row %d: %v", i, r.Hits)
		}
	}
	stats, err = ix.IndexFrom(t.Context(), SliceSource{Records: records}, opt)
	if err != nil || stats.Indexed != 0 {
		t.Fatalf("resume: %+v, %v", stats, err)
	}
}

func TestPrefetchStopsOnError(t *testing.T) {
	ix := limitTestIndex(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	rows := make(chan SourceRecord, 2048)
	for range cap(rows) {
		rows <- SourceRecord{} // missing ID, then a blocking read on the open channel
	}
	_, err := ix.IndexFrom(ctx, ChannelSource{C: rows}, BulkOptions{Prefetch: true, BatchSize: 3072})
	if err == nil || ctx.Err() != nil {
		t.Fatalf("ingestion error=%v, context error=%v", err, ctx.Err())
	}
	cancel()
	_, err = ix.IndexFrom(ctx, SliceSource{}, BulkOptions{Prefetch: true})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}
