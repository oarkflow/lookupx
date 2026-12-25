package lookupx

import "testing"

// Startup/rebuild warming keys partitions by ManagedIndex.Config while user
// queries key them by Index.cfg. Build-only knobs such as initial_capacity
// differ between the two and must not split the cache key, or warming is
// wasted and the first query pays every cold partition open.
func TestPartitionConfigSignatureIgnoresBuildOnlyFields(t *testing.T) {
	base := Config{Schema: Schema{Fields: map[string]FieldOptions{"code": {Kind: FieldKeyword, Indexed: true, Stored: true}}}}
	withBuild := base
	withBuild.InitialCapacity = 1_000_000
	withBuild.CollectTook = true
	withBuild.SlowQueryNanos = 5
	if partitionConfigSignature(base) != partitionConfigSignature(withBuild) {
		t.Fatal("build-only config fields changed the partition cache key")
	}
	changed := base
	changed.Schema = Schema{Fields: map[string]FieldOptions{"code": {Kind: FieldText, Indexed: true, Stored: true}}}
	if partitionConfigSignature(base) == partitionConfigSignature(changed) {
		t.Fatal("schema change must change the partition cache key")
	}
}
