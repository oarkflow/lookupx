package lookupx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return c, err
	}
	return c, validateServiceConfig(c)
}
func validateServiceConfig(c ServiceConfig) error {
	seen := map[string]bool{}
	for _, ic := range c.Indexes {
		if !ValidIndexID(ic.ID) {
			return errors.New("invalid index id in service config")
		}
		if seen[ic.ID] {
			return errors.New("duplicate index id in service config")
		}
		seen[ic.ID] = true
		switch strings.ToLower(strings.TrimSpace(ic.Schema)) {
		case "", "record", "tuple", "lookup":
		default:
			return errors.New("unknown schema in service config")
		}
		if ic.InitialCapacity < 0 {
			return errors.New("initial_capacity must be >= 0")
		}
		if ic.Persistent {
			return errors.New("persistent service indexes are not supported by BuildManagerFromConfig; use BCL config with disk storage")
		}
		if ic.Source.Driver != "" || ic.Source.DSN != "" || ic.Source.Table != "" {
			return errors.New("service config SQL source is not wired by BuildManagerFromConfig; use BCL config")
		}
	}
	return nil
}

func BuildManagerFromConfig(ctx context.Context, c ServiceConfig) (*MultiIndexManager, error) {
	if err := validateServiceConfig(c); err != nil {
		return nil, err
	}
	m := NewMultiIndexManager()
	for _, ic := range c.Indexes {
		schema := TupleLookupSchema()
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
