package lookupx

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
)

// searchAfterCursor is the decoded SearchAfter pagination cursor over
// (score desc, docID asc), optionally with sort key values.
type searchAfterCursor struct {
	Score float64 `json:"s"`
	DocID DocID   `json:"d"`
	Sort  []any   `json:"k,omitempty"`
}

func (c *searchAfterCursor) encode() string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeSearchAfter(s string) (*searchAfterCursor, error) {
	if s == "" {
		return nil, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("%w: search_after cursor", ErrInvalidQuery)
	}
	var c searchAfterCursor
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("%w: search_after cursor", ErrInvalidQuery)
	}
	return &c, nil
}

// before reports whether (score,id) sorts strictly after the cursor.
func (c *searchAfterCursor) before(score float64, id DocID) bool {
	if score != c.Score {
		return score < c.Score
	}
	return id > c.DocID
}

// Update merges partial fields into an existing document (partial update).
// Requires retained source documents.
func (ix *Index) Update(id string, partial Document) error {
	ix.mu.RLock()
	did, ok := ix.extToDoc[id]
	var cur Document
	if ok && !ix.isDeletedOrExpiredLocked(did) && int(did) < len(ix.docs) {
		cur = cloneDoc(ix.docs[did])
	}
	ix.mu.RUnlock()
	if cur == nil {
		if ix.cfg.DisableSource {
			return fmt.Errorf("%w: partial update requires source documents", ErrInvalidDocument)
		}
		return fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	for k, v := range partial {
		if v == nil {
			delete(cur, k)
		} else {
			cur[k] = v
		}
	}
	return ix.Upsert(id, cur)
}

// DeleteByQuery deletes every live document matching q and returns the count.
func (ix *Index) DeleteByQuery(q Query) (int, error) {
	if err := ix.Validate(q); err != nil {
		return 0, err
	}
	bm := q.eval(ix)
	var ids []string
	ix.mu.RLock()
	bm.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			ids = append(ids, ix.externalID(id))
		}
		return true
	})
	ix.mu.RUnlock()
	n := 0
	for _, id := range ids {
		if id == "" {
			continue
		}
		if err := ix.Delete(id); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// UpdateByQuery applies a partial update to every document matching q.
func (ix *Index) UpdateByQuery(q Query, partial Document) (int, error) {
	if err := ix.Validate(q); err != nil {
		return 0, err
	}
	bm := q.eval(ix)
	var ids []string
	ix.mu.RLock()
	bm.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			ids = append(ids, ix.externalID(id))
		}
		return true
	})
	ix.mu.RUnlock()
	n := 0
	for _, id := range ids {
		if id == "" {
			continue
		}
		if err := ix.Update(id, partial); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}
