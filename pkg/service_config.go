package pkg

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

// Config-driven multi-index service and partition routing helpers: load a
// ServiceConfig from disk, build its MultiIndexManager, and route composite
// lookups to the partition that owns a given group/date key.

type ServiceConfig struct {
	Server struct {
		Addr    string   `json:"addr"`
		APIKeys []string `json:"api_keys"`
		DataDir string   `json:"data_dir"`
	} `json:"server"`
	Indexes []ServiceIndexConfig `json:"indexes"`
}
type ServiceIndexConfig struct {
	ID              string                `json:"id"`
	Schema          string                `json:"schema"`
	InitialCapacity int                   `json:"initial_capacity"`
	Persistent      bool                  `json:"persistent"`
	Source          SQLTableReloadRequest `json:"source"`
}

func LoadServiceConfig(path string) (ServiceConfig, error) {
	var c ServiceConfig
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	err = json.Unmarshal(b, &c)
	return c, err
}
func BuildManagerFromConfig(ctx context.Context, c ServiceConfig) (*MultiIndexManager, error) {
	m := NewMultiIndexManager()
	for _, ic := range c.Indexes {
		schema := TupleLookupSchema()
		if ic.Schema != "" && !strings.Contains(strings.ToLower(ic.Schema), "record") {
			schema = TupleLookupSchema()
		}
		_, err := m.Register(IndexDefinition{ID: ic.ID, Config: Config{Schema: schema, DisableSource: true, InitialCapacity: ic.InitialCapacity, Clock: StaticClock{T: time.Unix(0, 0)}}})
		if err != nil {
			return nil, err
		}
	}
	return m, nil
}

type PartitionRouter struct{ Manager *MultiIndexManager }

func (r PartitionRouter) PartitionID(indexID string, groupID uint32, date_key string) string {
	month := date_key
	if len(month) >= 7 {
		month = month[:7]
	}
	return cleanIndexID(fmt.Sprintf("%s-wi%d-%s", indexID, groupID, month))
}
func (r PartitionRouter) SearchTuple(indexID, term string, groupID uint32, date_key string, limit int, dst []Hit) []Hit {
	if r.Manager == nil {
		return dst[:0]
	}
	if ix, ok := r.Manager.Get(r.PartitionID(indexID, groupID, date_key)); ok {
		return ix.TupleLookup(term, groupID, date_key, limit, dst)
	}
	if ix, ok := r.Manager.Get(indexID); ok {
		return ix.TupleLookup(term, groupID, date_key, limit, dst)
	}
	return dst[:0]
}

// Small HTTP extension handler. Call from MultiServer by registering under /v1 if
// the app wants async tasks/persistence endpoints.
