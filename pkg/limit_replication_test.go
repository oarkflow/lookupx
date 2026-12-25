package lookupx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func limitWALIndex(t *testing.T, dir string) *Index {
	t.Helper()
	ix, err := New(Config{
		EnableWAL: true,
		WALPath:   filepath.Join(dir, "wal.log"),
		Schema: Schema{Fields: map[string]FieldOptions{
			"title":    {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true, TermSearch: true},
			"category": {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ix.Close() })
	return ix
}

func TestReplicationPrimaryReplicaPromotion(t *testing.T) {
	ctx := context.Background()
	primary := limitWALIndex(t, t.TempDir())
	replicaIx := limitWALIndex(t, t.TempDir())
	primary.Upsert("1", Document{"title": "red hammer", "category": "tools"})
	primary.Upsert("2", Document{"title": "blue drill", "category": "tools"})
	primary.Delete("2")
	primary.Upsert("3", Document{"title": "green saw", "category": "tools"})

	p := &ReplicationPrimary{Index: primary, Token: "secret", Term: 1}
	srv := httptest.NewServer(p.Handler())
	defer srv.Close()

	// Auth required.
	resp, err := http.Get(srv.URL + "/entries?after=0")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d", resp.StatusCode)
	}

	statePath := filepath.Join(t.TempDir(), "replica.state")
	replica := &ReplicationReplica{
		Index: replicaIx, PrimaryURL: srv.URL, Token: "secret",
		Name: "r1", StatePath: statePath, AllowPrivate: true,
	}
	n, err := replica.SyncOnce(ctx)
	if err != nil || n != 4 {
		t.Fatalf("sync n=%d err=%v", n, err)
	}
	if got := replicaIx.Count(MatchAll{}); got != 2 {
		t.Fatalf("replica count=%d want 2", got)
	}
	if _, ok := replicaIx.Get("2"); ok {
		t.Fatal("deleted doc replicated as present")
	}
	st := replica.Status()
	if st.Lag != 0 || st.AppliedSeq != 4 || st.Role != "replica" {
		t.Fatalf("replica status %+v", st)
	}
	if pst := p.Status(); pst.Acks["r1"] != 4 || pst.Lag != 0 {
		t.Fatalf("primary status %+v", pst)
	}
	// Idempotent re-sync.
	n, err = replica.SyncOnce(ctx)
	if err != nil || n != 0 {
		t.Fatalf("re-sync n=%d err=%v", n, err)
	}
	// More writes, then replica restart resumes from persisted state.
	primary.Upsert("4", Document{"title": "yellow level", "category": "tools"})
	replica2 := &ReplicationReplica{
		Index: replicaIx, PrimaryURL: srv.URL, Token: "secret",
		Name: "r1", StatePath: statePath, AllowPrivate: true,
	}
	n, err = replica2.SyncOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("resume sync n=%d err=%v", n, err)
	}
	if got := replicaIx.Count(MatchAll{}); got != 3 {
		t.Fatalf("replica count after resume=%d", got)
	}
	// Promotion bumps term and fences the old primary.
	term, err := replica2.Promote()
	if err != nil || term != 2 {
		t.Fatalf("promote term=%d err=%v", term, err)
	}
	if _, err := replica2.SyncOnce(ctx); err == nil {
		t.Fatal("promoted node must not sync as replica")
	}
	// A fresh replica at term 2 rejects stale term-1 entries.
	fresh := &ReplicationReplica{Index: limitWALIndex(t, t.TempDir()),
		StatePath: filepath.Join(t.TempDir(), "s")}
	if _, err := fresh.ApplyEntries([]ReplicationEntry{
		{Seq: 1, Op: "upsert", ID: "x", Doc: Document{"title": "new era", "category": "tools"}},
	}, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := fresh.ApplyEntries([]ReplicationEntry{
		{Seq: 2, Op: "upsert", ID: "y", Doc: Document{"title": "stale primary", "category": "tools"}},
	}, 1); err == nil {
		t.Fatal("stale term entries must be rejected")
	}
	// Promoted replica accepts writes and can serve as new primary.
	replicaIx.Upsert("5", Document{"title": "promoted write", "category": "tools"})
	newPrimary := &ReplicationPrimary{Index: replicaIx, Token: "secret", Term: term}
	entries, seq, err := newPrimary.Entries(0, 100)
	if err != nil || seq == 0 || len(entries) == 0 {
		t.Fatalf("new primary entries=%d seq=%d err=%v", len(entries), seq, err)
	}
}
