package pkg

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

var ErrInvalidCursor = errors.New("invalid or stale partition cursor")

type partitionCursor struct {
	Signature string
	Ordinal   int
	ID        DocID
	Score     float64
	Offset    int
}

func (p partitionCursor) before(score float64, part int, id DocID) bool {
	if p.Score != score {
		return p.Score > score
	}
	if p.Ordinal != part {
		return p.Ordinal < part
	}
	return p.ID < id
}

func cursorSignature(mans []PersistentManifest, sig [32]byte, q Query) string {
	h := sha256.New()
	h.Write(sig[:])
	fmt.Fprintf(h, "%#v", q)
	for _, man := range mans {
		fmt.Fprintf(h, "/%q/%d", man.IndexID, man.Generation)
	}
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

func (p partitionCursor) encode() string {
	data, _ := json.Marshal(p)
	return base64.RawURLEncoding.EncodeToString(data)
}

// A managed router has an immutable schema and config for its lifetime.
type partitionSignatures struct {
	config [32]byte
	schema string
}

func (ix *Index) servingSignatures() *partitionSignatures {
	ix.partitionSignatureOnce.Do(func() {
		ix.partitionSignatures = partitionSignatures{partitionConfigSignature(ix.cfg), summarySchema(ix.cfg)}
	})
	return &ix.partitionSignatures
}

type partitionPlan struct {
	ctx   context.Context
	store PersistentStore
	cfg   Config
	sig   [32]byte
	trace *ProfileEvent
}

func (p partitionPlan) visit(man PersistentManifest, fn func(*Index)) error {
	select {
	case partitionSearchSlots <- struct{}{}:
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
	defer func() { <-partitionSearchSlots }()
	ix, release, err := servingPartitions.acquireTracked(p.ctx, p.store, man, p.cfg, p.sig, p.trace)
	if err != nil {
		return err
	}
	defer release()
	fn(ix)
	return p.ctx.Err()
}

type rankedRef struct {
	part  int
	id    DocID
	score float64
	hit   Hit
}

// Merge two already ranked pages. Equal scores use catalog order then local
// DocID, the same order used before either side is truncated.
func mergePage(out, old []rankedRef, hits []Hit, part, limit int) []rankedRef {
	out = out[:0]
	for len(out) < limit && (len(hits) > 0 || len(old) > 0) {
		if len(hits) == 0 || len(old) > 0 && old[0].score >= hits[0].Score {
			out = append(out, old[0])
			old = old[1:]
		} else {
			out = append(out, rankedRef{part: part, id: hits[0].DocID, score: hits[0].Score})
			hits = hits[1:]
		}
	}
	return out
}

// SearchPartitionedPersistentResult streams unranked pages in catalog order.
// Ranked pages retain only the best offset+limit references until projection.
func SearchPartitionedPersistentResult(ctx context.Context, store PersistentStore, manifests []PersistentManifest, cfg Config, req SearchRequest, dst []Hit) (Result, error) {
	started := time.Now()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if store == nil {
		return Result{}, errors.New("persistent store required")
	}
	if len(req.Sort) > 0 || len(req.Facets) > 0 || req.AfterDocID != 0 {
		return Result{}, fmt.Errorf("%w: field sorting, facets or after_doc_id", ErrPartitionedSearchUnsupported)
	}
	if req.Limit <= 0 {
		req.Limit = 20
	}
	if req.Offset < 0 || req.Limit >= math.MaxInt-req.Offset {
		return Result{}, fmt.Errorf("%w: invalid page window", ErrPartitionedSearchUnsupported)
	}
	if req.Query == nil {
		req.Query = MatchAll{}
	}
	signatures := req.signatures
	if signatures == nil {
		signatures = &partitionSignatures{partitionConfigSignature(cfg), summarySchema(cfg)}
	}
	plan := partitionPlan{ctx: ctx, store: store, cfg: cfg, sig: signatures.config}
	if req.Profile {
		plan.trace = &ProfileEvent{Clause: "partition_plan"}
	}
	var cursor partitionCursor
	if req.Cursor != "" {
		if req.Offset != 0 || len(req.Cursor) > 2048 {
			return Result{}, ErrInvalidCursor
		}
		signature := cursorSignature(manifests, plan.sig, req.Query)
		if req.Cursor != "*" {
			data, err := base64.RawURLEncoding.DecodeString(req.Cursor)
			if err != nil || json.Unmarshal(data, &cursor) != nil || cursor.Signature != signature || cursor.Offset < 0 || cursor.Offset > math.MaxInt-req.Limit-1 || cursor.Ordinal < 0 || cursor.Ordinal >= len(manifests) {
				return Result{}, ErrInvalidCursor
			}
			req.after = &cursor
		}
		cursor.Signature = signature
	}
	limit := req.Limit
	if req.Cursor != "" {
		req.Limit++
	}
	schema := signatures.schema
	res := Result{Hits: dst[:0]}
	if unfilteredPartitionQuery(req.Query) {
		if req.after != nil {
			req.Offset = cursor.Offset
		}
		var err error
		res, err = browsePartitionedPersistent(ctx, store, manifests, cfg, req, dst, plan.sig, schema, plan.trace)
		if err != nil {
			return Result{}, err
		}
		if len(res.Hits) > limit {
			res.Hits = res.Hits[:limit]
			cursor.Offset = req.Offset + limit
			res.NextCursor = cursor.encode()
		}
		if req.Profile {
			res.Profile = []ProfileEvent{*plan.trace, {Clause: "browse", Hits: len(res.Hits), TookNS: res.Took}}
		}
		if req.SkipTotal {
			res.Total = -1
		}
		return res, nil
	}
	matches := make([]bool, len(manifests))
	count := 0
	for i, man := range manifests {
		matches[i] = man.Summary == nil || man.Summary.Schema != schema || man.Summary.match(req.Query, cfg)
		if matches[i] {
			count++
		}
	}
	global, ranked := globalTermFromQuery(req.Query)
	vector, isVector := req.Query.(VectorQuery)
	if isVector && req.Cursor != "" {
		return Result{}, fmt.Errorf("%w: vector cursor", ErrPartitionedSearchUnsupported)
	}
	rule, latest := req.Query.(latestPerGroupQuery)
	latest = latest && count > 1
	var grouped partitionLatestQuery
	var cached []*Bitmap
	if latest {
		grouped = partitionLatestQuery{rule: rule, maxima: acquireGroupMaxima()}
		cached = make([]*Bitmap, len(manifests))
		defer releaseGroupMaxima(grouped.maxima)
	}
	if ranked && len(manifests) > 1 && count > 0 {
		req.corpus = &scoreCorpus{df: make(map[scoreTerm]int), lengths: make(map[string]fieldLength)}
	}
	if req.countOnly {
		req.corpus = nil
	}
	if req.corpus != nil || latest {
		// Keep the first pass bounded even for very broad grouping requests.
		budget := 8 << 20
		for i, man := range manifests {
			needStats := req.corpus != nil
			if needStats && req.corpus.observeSummary(man, schema, cfg, global) {
				needStats = false
				if plan.trace != nil {
					plan.trace.SummaryReads++
				}
			}
			if !(latest && matches[i]) && !needStats {
				continue
			}
			if err := plan.visit(man, func(ix *Index) {
				if needStats {
					req.corpus.observe(ix, global)
				}
				if latest && matches[i] {
					bm := grouped.accumulate(ix)
					size := 8*(cap(bm.words)+cap(bm.sparse)) + 48
					if size <= budget {
						cached[i] = bm
						budget -= size
					}
				}
			}); err != nil {
				return Result{}, err
			}
		}
	}
	prepared := time.Since(started)
	window := req.Offset + req.Limit
	var page, scratch []rankedRef
	var local []Hit
	remaining := req.Offset
	var next partitionCursor
	for i, man := range manifests {
		if !matches[i] {
			continue
		}
		lr := req
		lr.Profile = false
		lr.Cursor = ""
		lr.ordinal = i
		if latest {
			grouped.matches = cached[i]
			lr.Query = grouped
		}
		if ranked || isVector {
			lr.WithDocs = false
			lr.Limit = window
			lr.Offset = 0
		} else {
			if req.SkipTotal && len(res.Hits) >= req.Limit {
				break
			}
			lr.Offset = remaining
			lr.Limit = req.Limit - len(res.Hits)
			if req.after != nil {
				if i < cursor.Ordinal {
					if req.SkipTotal {
						continue
					}
					lr.Limit = 0
				}
				if i == cursor.Ordinal {
					lr.AfterDocID = cursor.ID
				}
			}
			if lr.Offset > 0 {
				lr.SkipTotal = false
			}
		}
		var total int
		if err := plan.visit(man, func(ix *Index) {
			if lr.Limit == 0 || req.countOnly {
				total = ix.Count(lr.Query)
				return
			}
			var r Result
			var measured time.Time
			if req.Profile {
				measured = time.Now()
			}
			r, local = ix.SearchInto(lr, local[:0])
			total = r.Total
			if req.Profile {
				res.Profile = append(res.Profile, ix.explain(lr.Query, time.Since(measured), len(local))...)
			}
			if ranked || isVector {
				page, scratch = mergePage(scratch, page, local, i, window), page
				// Copy only candidates that made the merged page before releasing
				// this mapping. Deep offsets retain references only until final paging.
				if window <= 1024 {
					ix.mu.RLock()
					for j := range page {
						r := &page[j]
						if r.part != i {
							continue
						}
						r.hit = Hit{ID: strings.Clone(ix.externalID(r.id)), DocID: r.id, Score: r.score}
						if req.WithDocs {
							r.hit.Doc = ix.projectLocked(r.id, req.Projection)
						}
					}
					ix.mu.RUnlock()
				}
			} else {
				if remaining > 0 {
					remaining -= min(remaining, total)
				}
				for _, hit := range local {
					if ix.mappedRelease != nil {
						hit.ID = strings.Clone(hit.ID)
					}
					res.Hits = append(res.Hits, hit)
					if len(res.Hits) == limit {
						next = partitionCursor{Signature: cursor.Signature, Ordinal: i, ID: hit.DocID, Score: hit.Score}
					}
				}
			}
			clear(local)
		}); err != nil {
			return Result{}, err
		}
		if !req.SkipTotal {
			if total < 0 || total > math.MaxInt-res.Total {
				return Result{}, errors.New("partitioned total out of range")
			}
			res.Total += total
		}
	}
	if ranked || isVector {
		if isVector {
			k := vector.K
			if k <= 0 {
				k = 10
			}
			page = page[:min(k, len(page))]
			res.Total = min(k, res.Total)
		}
		page = page[min(req.Offset, len(page)):]
		if len(page) > limit {
			last := page[limit-1]
			res.NextCursor = partitionCursor{Signature: cursor.Signature, Ordinal: last.part, ID: last.id, Score: last.score}.encode()
			page = page[:limit]
		}
		// Only winning documents need to be materialized. Each partition is
		// reacquired at most once and no mapped pointers escape the lease.
		res.Hits = append(res.Hits, make([]Hit, len(page))...)
		byPart := make(map[int][]int)
		for j, r := range page {
			if r.hit.DocID != 0 {
				res.Hits[j] = r.hit
				continue
			}
			byPart[r.part] = append(byPart[r.part], j)
		}
		for part, slots := range byPart {
			if err := plan.visit(manifests[part], func(ix *Index) {
				ix.mu.RLock()
				defer ix.mu.RUnlock()
				for _, j := range slots {
					r := page[j]
					h := Hit{ID: strings.Clone(ix.externalID(r.id)), DocID: r.id, Score: r.score}
					if req.WithDocs {
						h.Doc = ix.projectLocked(r.id, req.Projection)
					}
					res.Hits[j] = h
				}
			}); err != nil {
				return Result{}, err
			}
		}
	} else if len(res.Hits) > limit {
		res.NextCursor = next.encode()
		res.Hits = res.Hits[:limit]
	}
	if req.SkipTotal {
		res.Total = -1
	}
	res.Took = time.Since(started).Nanoseconds()
	if req.Profile {
		plan.trace.Partitions = count
		plan.trace.Pruned = len(manifests) - count
		plan.trace.TookNS = prepared.Nanoseconds()
		res.Profile = append(res.Profile, *plan.trace, ProfileEvent{Clause: "partition_search", TookNS: res.Took, Hits: len(res.Hits)})
	}
	return res, nil
}

func (c *scoreCorpus) observe(ix *Index, q GlobalTerm) {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	c.n += float64(ix.countLiveLocked(ix.live))
	for _, field := range ix.globalTermFields(q) {
		fi := ix.fields[field]
		if fi == nil {
			continue
		}
		l := c.lengths[field]
		l.docs += fi.exists.Count()
		l.tokens += fi.totalTokens
		c.lengths[field] = l
		seen := map[string]bool{}
		add := func(t string) {
			if seen[t] {
				return
			}
			seen[t] = true
			n := ix.countLiveLocked(fi.terms[t])
			id := fi.termOne[t]
			if id == 0 {
				id = fi.unique[t]
			}
			if id != 0 && !ix.isDeletedOrExpiredLocked(id) {
				n++
			}
			if n != 0 {
				c.df[scoreTerm{field, strings.Clone(t)}] += n
			}
		}
		for _, word := range q.Words {
			t := normalizeSpecialString(field, word, ix.cfg.Schema.Fields[field].Lowercase)
			add(t)
			if q.Fuzzy && t != "" {
				fi.eachFuzzy(t, 1, 128, add)
			}
		}
	}
}
