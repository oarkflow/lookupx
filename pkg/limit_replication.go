package lookupx

// WAL-shipping replication: one primary, N replicas, HTTP transport.
//
// Model (honest scope): asynchronous primary->replica shipping of WAL
// entries with per-entry sequence numbers. Replicas apply idempotently
// (entries at or below the applied sequence are skipped; upsert/delete
// by ID), persist appliedSeq+term+role after each batch, and ack the
// primary so lag is observable. This is NOT consensus: there is no
// automatic election and no quorum write. Promotion is explicit
// (Promote) and bumps the term/epoch; a replica rejects entries from
// a lower term, which fences a stale primary that comes back after
// promotion (split-brain guard). Writes acknowledged by the old
// primary but not yet shipped before a crash are lost on promotion —
// check lag == 0 (or accept the loss) before promoting. The primary
// must run with WAL enabled; entries are read from its WAL file, so
// WAL truncation must not pass the slowest replica ack
// (TruncateWALGuarded with the min ack).

import (
	"bufio"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ReplicationEntry is one shipped WAL record.
type ReplicationEntry struct {
	Seq    uint64        `json:"seq"`
	Op     string        `json:"op"` // upsert|delete|row
	ID     string        `json:"id"`
	Doc    Document      `json:"doc,omitempty"`
	Values []SourceValue `json:"values,omitempty"`
}

type replicationEntriesResponse struct {
	Term       uint64             `json:"term"`
	PrimarySeq uint64             `json:"primary_seq"`
	Entries    []ReplicationEntry `json:"entries"`
}

// ReplicationStatus is the observable state of a primary or replica.
type ReplicationStatus struct {
	Role       string            `json:"role"` // primary|replica
	Term       uint64            `json:"term"`
	AppliedSeq uint64            `json:"applied_seq,omitempty"`
	PrimarySeq uint64            `json:"primary_seq,omitempty"`
	Lag        uint64            `json:"lag"`
	Acks       map[string]uint64 `json:"acks,omitempty"`
}

const replicationTokenHeader = "X-LookupX-Replication-Token"

// ReplicationPrimary serves WAL entries to replicas. Token is required.
type ReplicationPrimary struct {
	Index   *Index
	WALPath string // defaults to Index WAL path
	Token   string
	Term    uint64

	mu   sync.Mutex
	acks map[string]uint64
}

func (p *ReplicationPrimary) walPath() string {
	if p.WALPath != "" {
		return p.WALPath
	}
	return p.Index.cfg.WALPath
}

func (p *ReplicationPrimary) authorized(r *http.Request) bool {
	if p.Token == "" {
		return false
	}
	got := r.Header.Get(replicationTokenHeader)
	return subtle.ConstantTimeCompare([]byte(got), []byte(p.Token)) == 1
}

// Entries returns WAL entries with seq > after (up to limit).
func (p *ReplicationPrimary) Entries(after uint64, limit int) ([]ReplicationEntry, uint64, error) {
	if limit <= 0 {
		limit = 500
	}
	f, err := os.Open(p.walPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil, p.Index.WALSeq(), nil
	}
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	var out []ReplicationEntry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 64<<20)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec walRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			continue // torn tail: not yet a committed entry
		}
		if rec.Seq <= after {
			continue
		}
		out = append(out, ReplicationEntry{
			Seq: rec.Seq, Op: rec.Op, ID: rec.ID, Doc: rec.Doc, Values: rec.Values,
		})
		if len(out) >= limit {
			break
		}
	}
	return out, p.Index.WALSeq(), sc.Err()
}

// Status reports primary sequence and per-replica acks/lag.
// Ack records a replica's applied sequence (lag tracking; do not
// truncate the WAL past the minimum ack).
func (p *ReplicationPrimary) Ack(replica string, seq uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.acks == nil {
		p.acks = map[string]uint64{}
	}
	if seq > p.acks[replica] {
		p.acks[replica] = seq
	}
}

func (p *ReplicationPrimary) Status() ReplicationStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	acks := map[string]uint64{}
	var minAck uint64
	first := true
	for name, seq := range p.acks {
		acks[name] = seq
		if first || seq < minAck {
			minAck = seq
			first = false
		}
	}
	primarySeq := p.Index.WALSeq()
	lag := uint64(0)
	if !first && primarySeq > minAck {
		lag = primarySeq - minAck
	}
	return ReplicationStatus{
		Role: "primary", Term: p.Term, PrimarySeq: primarySeq, Lag: lag, Acks: acks,
	}
}

// Handler serves GET /entries?after=&limit=, POST /ack, GET /status.
// Mount under any prefix; all routes require the replication token.
func (p *ReplicationPrimary) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/entries", func(w http.ResponseWriter, r *http.Request) {
		if !p.authorized(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		after, _ := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		entries, primarySeq, err := p.Entries(after, limit)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, replicationEntriesResponse{Term: p.Term, PrimarySeq: primarySeq, Entries: entries})
	})
	mux.HandleFunc("/ack", func(w http.ResponseWriter, r *http.Request) {
		if !p.authorized(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var body struct {
			Replica string `json:"replica"`
			Seq     uint64 `json:"seq"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Replica == "" {
			http.Error(w, "bad ack", http.StatusBadRequest)
			return
		}
		p.mu.Lock()
		if p.acks == nil {
			p.acks = map[string]uint64{}
		}
		if body.Seq > p.acks[body.Replica] {
			p.acks[body.Replica] = body.Seq
		}
		p.mu.Unlock()
		writeJSON(w, map[string]bool{"ok": true})
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		if !p.authorized(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		writeJSON(w, p.Status())
	})
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// --- Replica ---

type replicationState struct {
	AppliedSeq uint64 `json:"applied_seq"`
	Term       uint64 `json:"term"`
	Role       string `json:"role"`
}

// ReplicationReplica pulls entries from a primary and applies them.
// StatePath persists appliedSeq/term/role across restarts.
type ReplicationReplica struct {
	Index        *Index
	PrimaryURL   string // base URL of ReplicationPrimary.Handler
	Token        string
	Name         string
	StatePath    string
	AllowPrivate bool
	Client       *http.Client
	BatchSize    int

	mu             sync.Mutex
	state          replicationState
	loaded         bool
	lastPrimarySeq uint64
}

func (r *ReplicationReplica) loadState() error {
	if r.loaded {
		return nil
	}
	r.state = replicationState{Role: "replica"}
	if r.StatePath != "" {
		data, err := os.ReadFile(r.StatePath)
		if err == nil {
			if err := json.Unmarshal(data, &r.state); err != nil {
				return err
			}
			if r.state.Role == "" {
				r.state.Role = "replica"
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	r.loaded = true
	return nil
}

func (r *ReplicationReplica) saveState() error {
	if r.StatePath == "" {
		return nil
	}
	data, err := json.Marshal(r.state)
	if err != nil {
		return err
	}
	return FileWatermarkStore{Path: r.StatePath}.Save(string(data))
}

// Status reports replica role/term/applied/lag (lag vs last seen
// primary sequence).
func (r *ReplicationReplica) Status() ReplicationStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	_ = r.loadState()
	lag := uint64(0)
	if r.lastPrimarySeq > r.state.AppliedSeq {
		lag = r.lastPrimarySeq - r.state.AppliedSeq
	}
	return ReplicationStatus{
		Role: r.state.Role, Term: r.state.Term,
		AppliedSeq: r.state.AppliedSeq, PrimarySeq: r.lastPrimarySeq, Lag: lag,
	}
}

// ApplyEntries applies entries from term, rejecting stale primaries
// (term below the replica's known term) and skipping already-applied
// sequences. State is persisted after the batch.
func (r *ReplicationReplica) ApplyEntries(entries []ReplicationEntry, term uint64) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.loadState(); err != nil {
		return 0, err
	}
	if r.state.Role == "primary" {
		return 0, errors.New("replication: this node is primary (promoted); refusing replica apply")
	}
	if term < r.state.Term {
		return 0, fmt.Errorf("replication: stale primary term %d < known term %d (split-brain fence)", term, r.state.Term)
	}
	applied := 0
	for _, e := range entries {
		if e.Seq <= r.state.AppliedSeq {
			continue
		}
		var err error
		switch e.Op {
		case "upsert":
			err = r.Index.Upsert(e.ID, e.Doc)
		case "delete":
			err = r.Index.Delete(e.ID)
		case "row":
			r.Index.mu.Lock()
			err = r.Index.applyRecordLocked(&SourceRecord{ID: e.ID, Values: e.Values}, true)
			r.Index.mu.Unlock()
		default:
			err = fmt.Errorf("replication: unknown op %q", e.Op)
		}
		if err != nil {
			return applied, err
		}
		r.state.AppliedSeq = e.Seq
		applied++
	}
	if term > r.state.Term {
		r.state.Term = term
	}
	if err := r.saveState(); err != nil {
		return applied, err
	}
	return applied, nil
}

// Promote makes this replica the primary: role flips, term bumps so
// the old primary is fenced, state persists. Returns the new term.
// Serve a ReplicationPrimary{Index: r.Index, Term: newTerm} afterwards.
func (r *ReplicationReplica) Promote() (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.loadState(); err != nil {
		return 0, err
	}
	if r.state.Role == "primary" {
		return r.state.Term, nil
	}
	r.state.Role = "primary"
	r.state.Term++
	if err := r.saveState(); err != nil {
		return 0, err
	}
	return r.state.Term, nil
}

func (r *ReplicationReplica) client() (*http.Client, error) {
	u, err := url.Parse(r.PrimaryURL)
	if err != nil {
		return nil, err
	}
	if err := checkEgressHost(u.Hostname(), r.AllowPrivate); err != nil {
		return nil, err
	}
	if r.Client != nil {
		return r.Client, nil
	}
	return &http.Client{Timeout: 30 * time.Second}, nil
}

// SyncOnce pulls one batch, applies it, and acks the primary.
func (r *ReplicationReplica) SyncOnce(ctx context.Context) (int, error) {
	r.mu.Lock()
	err := r.loadState()
	appliedSeq := r.state.AppliedSeq
	role := r.state.Role
	r.mu.Unlock()
	if err != nil {
		return 0, err
	}
	if role == "primary" {
		return 0, errors.New("replication: this node is primary; not syncing as replica")
	}
	client, err := r.client()
	if err != nil {
		return 0, err
	}
	limit := r.BatchSize
	if limit <= 0 {
		limit = 500
	}
	entriesURL := fmt.Sprintf("%s/entries?after=%d&limit=%d",
		strings.TrimSuffix(r.PrimaryURL, "/"), appliedSeq, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, entriesURL, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set(replicationTokenHeader, r.Token)
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("replication entries: %s", resp.Status)
	}
	var body replicationEntriesResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return 0, err
	}
	r.mu.Lock()
	r.lastPrimarySeq = body.PrimarySeq
	r.mu.Unlock()
	applied, err := r.ApplyEntries(body.Entries, body.Term)
	if err != nil {
		return applied, err
	}
	// Ack (best-effort: lag reporting only, apply already durable).
	name := r.Name
	if name == "" {
		name = "replica"
	}
	ackBody, _ := json.Marshal(map[string]any{
		"replica": name, "seq": r.Status().AppliedSeq,
	})
	ackReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimSuffix(r.PrimaryURL, "/")+"/ack", strings.NewReader(string(ackBody)))
	if err == nil {
		ackReq.Header.Set(replicationTokenHeader, r.Token)
		ackReq.Header.Set("Content-Type", "application/json")
		if ackResp, err := client.Do(ackReq); err == nil {
			ackResp.Body.Close()
		}
	}
	return applied, nil
}

// Run syncs until ctx is cancelled.
func (r *ReplicationReplica) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = time.Second
	}
	for {
		n, err := r.SyncOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		if n == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(interval):
			}
		}
	}
}
