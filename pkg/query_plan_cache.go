package lookupx

import (
	"sync"
)

type QueryPlanCache struct {
	mu    sync.RWMutex
	max   int
	order []string
	plans map[string]Query
}

func NewQueryPlanCache(max int) *QueryPlanCache {
	if max <= 0 {
		max = 1024
	}
	return &QueryPlanCache{max: max, plans: map[string]Query{}}
}
func (c *QueryPlanCache) Get(key string) (Query, bool) {
	c.mu.RLock()
	q, ok := c.plans[key]
	c.mu.RUnlock()
	return q, ok
}
func (c *QueryPlanCache) Put(key string, q Query) {
	if c == nil || key == "" || q == nil || len(key) > 8192 {
		return
	}
	c.mu.Lock()
	if _, ok := c.plans[key]; !ok {
		c.order = append(c.order, key)
		for len(c.order) > c.max {
			old := c.order[0]
			copy(c.order, c.order[1:])
			c.order = c.order[:len(c.order)-1]
			delete(c.plans, old)
		}
	}
	c.plans[key] = q
	c.mu.Unlock()
}
func (c *QueryPlanCache) Clear() {
	c.mu.Lock()
	c.order = nil
	c.plans = map[string]Query{}
	c.mu.Unlock()
}

func (ix *Index) CompileLookupQuery(raw string) Query {
	ex := extras(ix)
	key := "lookup:" + raw
	if q, ok := ex.planner.Get(key); ok {
		return q
	}
	q := parseLookupQueryComposite(raw)
	ex.planner.Put(key, q)
	return q
}
