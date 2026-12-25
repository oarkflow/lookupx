package lookupx

import (
	"os"
	"strconv"
	"sync"

	"github.com/oarkflow/fh"
)

// Replication primary endpoints, mounted per index:
//   GET  /v1/indexes/:id/replication/entries?after=&limit=
//   POST /v1/indexes/:id/replication/ack     {name, seq}
//   GET  /v1/indexes/:id/replication/status
// Requires index:admin scope (auth middleware) AND the replication
// token (LOOKUPX_REPLICATION_TOKEN env, X-Replication-Token header or
// Bearer). Without the env token the endpoints return 503 — replication
// is opt-in. Async WAL shipping only; no consensus (see
// limit_replication.go).

var replicationPrimaries sync.Map // *Index -> *ReplicationPrimary

func replicationPrimaryFor(ix *Index) (*ReplicationPrimary, bool) {
	token := os.Getenv("LOOKUPX_REPLICATION_TOKEN")
	if token == "" {
		return nil, false
	}
	if v, ok := replicationPrimaries.Load(ix); ok {
		p := v.(*ReplicationPrimary)
		p.Token = token
		return p, true
	}
	p := &ReplicationPrimary{Index: ix, Token: token, Term: 1}
	actual, _ := replicationPrimaries.LoadOrStore(ix, p)
	return actual.(*ReplicationPrimary), true
}

func replicationAuthorized(c fh.Ctx, p *ReplicationPrimary) bool {
	got := c.Get(replicationTokenHeader)
	if got == "" {
		got = c.Get("X-Replication-Token")
	}
	if got == "" {
		auth := c.Get("Authorization")
		if len(auth) > 7 && auth[:7] == "Bearer " {
			got = auth[7:]
		}
	}
	return got != "" && subtleEqual(got, p.Token)
}

func subtleEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	var diff byte
	for i := 0; i < len(a); i++ {
		diff |= a[i] ^ b[i]
	}
	return diff == 0
}

func (s *MultiServer) replicationEntriesFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		p, ok := replicationPrimaryFor(ix)
		if !ok {
			return fhError(c, 503, "replication disabled: set LOOKUPX_REPLICATION_TOKEN")
		}
		if !replicationAuthorized(c, p) {
			return fhError(c, 401, "invalid replication token")
		}
		after, _ := strconv.ParseUint(c.Query("after"), 10, 64)
		limit, _ := strconv.Atoi(c.Query("limit"))
		entries, primarySeq, err := p.Entries(after, limit)
		if err != nil {
			return fhError(c, 500, err.Error())
		}
		if entries == nil {
			entries = []ReplicationEntry{}
		}
		return c.JSON(map[string]any{"entries": entries, "primary_seq": primarySeq, "term": p.Term})
	})
}

func (s *MultiServer) replicationAckFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		p, ok := replicationPrimaryFor(ix)
		if !ok {
			return fhError(c, 503, "replication disabled: set LOOKUPX_REPLICATION_TOKEN")
		}
		if !replicationAuthorized(c, p) {
			return fhError(c, 401, "invalid replication token")
		}
		var body struct {
			Name    string `json:"name"`
			Replica string `json:"replica"`
			Seq     uint64 `json:"seq"`
		}
		if err := decodeJSONStrict(c, &body, false); err != nil {
			return fhError(c, 400, err.Error())
		}
		name := body.Replica
		if name == "" {
			name = body.Name
		}
		p.Ack(name, body.Seq)
		return c.JSON(map[string]any{"ok": true})
	})
}

func (s *MultiServer) replicationStatusFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		p, ok := replicationPrimaryFor(ix)
		if !ok {
			return fhError(c, 503, "replication disabled: set LOOKUPX_REPLICATION_TOKEN")
		}
		if !replicationAuthorized(c, p) {
			return fhError(c, 401, "invalid replication token")
		}
		return c.JSON(p.Status())
	})
}
