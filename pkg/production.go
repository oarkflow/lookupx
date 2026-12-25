package lookupx

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"sync"
	"time"
)

// HNSW is a multi-level Hierarchical Navigable Small World graph for
// approximate nearest-neighbor search (geometric level assignment,
// greedy upper-level descent, level-0 beam search with ef). Search is
// approximate; SearchFiltered with a small allowed set is exact.
// Recall is measurable against brute force (see tests).
type HNSW struct {
	mu     sync.RWMutex
	M      int
	ann    *VectorANN
	ids    map[string]DocID
	rev    map[DocID]string
	nextID DocID
	metric string
}

func NewHNSW(m int, metric string) *HNSW {
	if m <= 0 {
		m = 16
	}
	if metric == "" {
		metric = "cosine"
	}
	ann := newVectorANNWithOptions(FieldOptions{VectorM: m, VectorMetric: metric, VectorEFSearch: 128, VectorEFConstruction: 200}, 1024)
	return &HNSW{M: m, ann: ann, ids: map[string]DocID{}, rev: map[DocID]string{}, nextID: 1, metric: metric}
}

func (h *HNSW) Add(id string, vector []float64) {
	h.mu.Lock()
	doc, ok := h.ids[id]
	if !ok {
		doc = h.nextID
		h.nextID++
		h.ids[id] = doc
		h.rev[doc] = id
	}
	h.mu.Unlock()
	h.ann.Add(doc, vector)
}

func (h *HNSW) Search(vector []float64, k int) []VectorHit {
	return h.search(vector, k, nil)
}

func (h *HNSW) SearchFiltered(vector []float64, k int, allowed map[string]struct{}) []VectorHit {
	var bm *Bitmap
	if allowed != nil {
		bm = NewBitmap()
		h.mu.RLock()
		for id := range allowed {
			if doc, ok := h.ids[id]; ok {
				bm.Add(doc)
			}
		}
		h.mu.RUnlock()
	}
	return h.search(vector, k, bm)
}

func (h *HNSW) search(vector []float64, k int, allowed *Bitmap) []VectorHit {
	if k <= 0 {
		k = 10
	}
	hits := h.ann.Search(vector, k, h.metric, 0, 0, false, allowed, nil, nil, k)
	out := make([]VectorHit, 0, len(hits))
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, hit := range hits {
		out = append(out, VectorHit{ID: h.rev[hit.DocID], Score: hit.Score})
	}
	return out
}

// Levels returns the maximum HNSW level currently in the graph.
func (h *HNSW) Levels() int { return h.ann.Levels() }

type VectorHit struct {
	ID    string  `json:"id"`
	Score float64 `json:"score"`
}

func appendBounded(xs []string, id string, max int) []string {
	for _, x := range xs {
		if x == id {
			return xs
		}
	}
	xs = append(xs, id)
	if len(xs) > max {
		xs = xs[1:]
	}
	return xs
}
func vectorScore(a, b []float64, metric string) float64 {
	switch metric {
	case "l2":
		return l2(a, b)
	case "dot":
		return dot(a, b)
	default:
		return cosine(a, b)
	}
}

// ImmutableSegment is a compact binary snapshot intended for mmap-friendly use.
type ImmutableSegment struct {
	Docs   map[string]Document `json:"docs"`
	Schema Schema              `json:"schema"`
}

// SaveSegment writes an LXS2 checksummed envelope (0600, atomic).
// Deprecated: prefer FileSegmentStore generations (codec v1) for real
// persistence; ImmutableSegment is a docs-only interchange snapshot.
func (ix *Index) SaveSegment(path string) error {
	ix.mu.RLock()
	seg := ImmutableSegment{Schema: ix.cfg.Schema, Docs: map[string]Document{}}
	for id, did := range ix.extToDoc {
		if !ix.isDeletedOrExpiredLocked(did) {
			seg.Docs[id] = cloneDoc(ix.docs[did])
		}
	}
	ix.mu.RUnlock()
	payload, err := json.Marshal(seg)
	if err != nil {
		return err
	}
	return writeEnvelopeFile(path, segmentMagic, payload)
}

// LoadSegment reads LXS2; legacy LXS1 (no checksum) requires
// AllowLegacyUnchecksummed opt-in. Docs are validated before any upsert
// so a corrupt segment cannot partially apply.
func (ix *Index) LoadSegment(path string) error {
	data, err := readFileBounded(path, MaxSegmentFileBytes)
	if err != nil {
		return err
	}
	var payload []byte
	switch {
	case len(data) >= 4 && string(data[:4]) == segmentMagic:
		payload, err = decodeEnvelope(data, segmentMagic)
		if err != nil {
			return err
		}
	case len(data) >= 12 && string(data[:4]) == "LXS1":
		if !AllowLegacyUnchecksummed.Load() {
			return fmt.Errorf("%w: LXS1 segment has no checksum; migrate with AllowLegacyUnchecksummed", ErrLegacyFormat)
		}
		n := binary.LittleEndian.Uint64(data[4:12])
		if n != uint64(len(data)-12) {
			return fmt.Errorf("%w: LXS1 segment size", ErrCorrupt)
		}
		payload = data[12:]
	default:
		return fmt.Errorf("%w: invalid lookupx segment", ErrCorrupt)
	}
	var seg ImmutableSegment
	if err := json.Unmarshal(payload, &seg); err != nil {
		return fmt.Errorf("%w: segment decode: %v", ErrCorrupt, err)
	}
	lim := ix.storageLimits()
	for id, doc := range seg.Docs {
		if id == "" {
			return fmt.Errorf("%w: segment doc with empty id", ErrCorrupt)
		}
		if err := checkAdmission(doc, lim); err != nil {
			return err
		}
	}
	for id, doc := range seg.Docs {
		if err := ix.upsert(id, doc, false); err != nil {
			return err
		}
	}
	return nil
}

// NetworkReplicaClient replicates mutations to another LookupX HTTP node.
type NetworkReplicaClient struct {
	BaseURL string
	APIKey  string
	Client  *http.Client
}

func (c NetworkReplicaClient) Upsert(id string, doc Document) error {
	body, _ := json.Marshal(doc)
	req, err := http.NewRequest(http.MethodPut, c.BaseURL+"/docs/"+url.PathEscape(id), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		req.Header.Set("X-API-Key", c.APIKey)
	}
	hc := c.Client
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("replica %s: %s", id, resp.Status)
	}
	return nil
}
func (c NetworkReplicaClient) Delete(id string) error {
	req, err := http.NewRequest(http.MethodDelete, c.BaseURL+"/docs/"+url.PathEscape(id), nil)
	if err != nil {
		return err
	}
	if c.APIKey != "" {
		req.Header.Set("X-API-Key", c.APIKey)
	}
	hc := c.Client
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("replica %s: %s", id, resp.Status)
	}
	return nil
}

// PostingKernel centralizes set kernels so SIMD/build-tag implementations can replace it.
type PostingKernel interface {
	And(dst, a, b []uint64) []uint64
	Or(dst, a, b []uint64) []uint64
}
type DefaultPostingKernel struct{}

func (DefaultPostingKernel) And(dst, a, b []uint64) []uint64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if cap(dst) < n {
		dst = make([]uint64, n)
	} else {
		dst = dst[:n]
	}
	for i := 0; i < n; i++ {
		dst[i] = a[i] & b[i]
	}
	return dst
}
func (DefaultPostingKernel) Or(dst, a, b []uint64) []uint64 {
	n := len(a)
	if len(b) > n {
		n = len(b)
	}
	if cap(dst) < n {
		dst = make([]uint64, n)
	} else {
		dst = dst[:n]
	}
	for i := range dst {
		dst[i] = 0
	}
	copy(dst, a)
	for i, w := range b {
		dst[i] |= w
	}
	return dst
}

// LearnedRanker is a low-level hook for business/ML reranking without forcing a dependency.
type LearnedRanker func(Hit, Document) float64

func (ix *Index) Rerank(req SearchRequest, ranker LearnedRanker) Result {
	res := ix.Search(req)
	if ranker == nil {
		return res
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	for i := range res.Hits {
		res.Hits[i].Score = ranker(res.Hits[i], ix.docs[res.Hits[i].DocID])
	}
	sort.SliceStable(res.Hits, func(i, j int) bool { return res.Hits[i].Score > res.Hits[j].Score })
	return res
}

func StableShard(id string, shards int) int {
	if shards <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return int(h.Sum32()) % shards
}
func Decay(value, origin, scale float64) float64 {
	if scale <= 0 {
		return 1
	}
	return math.Exp(-math.Abs(value-origin) / scale)
}
