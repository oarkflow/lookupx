package lookupx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func storageFixConfig() Config {
	return Config{Schema: Schema{Fields: map[string]FieldOptions{
		"code":        {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true, Prefix: true},
		"description": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true, Phrase: true},
		"amount":      {Kind: FieldFloat, Indexed: true, Stored: true, Sortable: true, Facetable: true},
		"category":    {Kind: FieldKeyword, Indexed: true, Stored: true, Facetable: true},
	}}}
}

func storageFixIndex(t *testing.T, n int) *Index {
	t.Helper()
	ix, err := New(storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	cats := []string{"alpha", "beta", "gamma", "delta"}
	for i := 0; i < n; i++ {
		doc := Document{
			"code":        fmt.Sprintf("code-%05d", i),
			"description": fmt.Sprintf("office visit established patient evaluation number %d common words here", i%97),
			"amount":      float64(i%1000) + 0.5,
			"category":    cats[i%len(cats)],
		}
		if err := ix.Upsert(fmt.Sprintf("doc-%d", i), doc); err != nil {
			t.Fatal(err)
		}
	}
	return ix
}

func TestStoragePathContainment(t *testing.T) {
	root := t.TempDir()
	store := FileSegmentStore{Root: root}
	ix := storageFixIndex(t, 5)
	defer ix.Close()
	for _, id := range []string{"../escape", "..", "a/b", "/abs", "a\\b", ""} {
		if _, err := store.SaveIndex(context.Background(), id, ix); err == nil {
			t.Fatalf("SaveIndex(%q) succeeded, want containment error", id)
		}
		if _, _, err := store.LoadIndex(context.Background(), id, storageFixConfig()); err == nil {
			t.Fatalf("LoadIndex(%q) succeeded, want containment error", id)
		}
	}
	// Crafted CURRENT pointing outside.
	base := filepath.Join(root, "victim")
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "CURRENT"), []byte("../../etc"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.LoadIndex(context.Background(), "victim", storageFixConfig()); !errors.Is(err, ErrPathEscape) {
		t.Fatalf("crafted CURRENT err=%v, want ErrPathEscape", err)
	}
	// Retention never deletes outside root even with crafted manifest Path.
	if _, err := store.SaveIndex(context.Background(), "keep", ix); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.MkdirAll(outside, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := safeRemoveAllContained(root, outside); !errors.Is(err, ErrPathEscape) {
		t.Fatalf("safeRemoveAllContained err=%v", err)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatal("outside dir was removed")
	}
}

func TestStorageFileLockExclusion(t *testing.T) {
	dir := t.TempDir()
	l1, err := LockDataDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LockDataDir(dir); !errors.Is(err, ErrLocked) {
		t.Fatalf("second lock err=%v, want ErrLocked", err)
	}
	if err := l1.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := LockDataDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	_ = l2.Close()
}

func TestCodecRoundTripAndSize(t *testing.T) {
	ix := storageFixIndex(t, 5000)
	defer ix.Close()
	ix.mu.RLock()
	dump, err := ix.persistentDumpLocked()
	ix.mu.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	var codecBuf bytes.Buffer
	if err := encodePersistentCodec(&codecBuf, dump); err != nil {
		t.Fatal(err)
	}
	// Old format: gob+gzip BestSpeed via encodePersistentLocked path.
	var oldBuf bytes.Buffer
	ix.mu.RLock()
	err = ix.encodePersistentLocked(&oldBuf)
	ix.mu.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("codec bytes=%d old gob+gzip bytes=%d ratio=%.3f", codecBuf.Len(), oldBuf.Len(), float64(codecBuf.Len())/float64(oldBuf.Len()))
	if float64(codecBuf.Len()) > 0.6*float64(oldBuf.Len()) {
		t.Fatalf("codec not >=40%% smaller: codec=%d old=%d", codecBuf.Len(), oldBuf.Len())
	}
	decoded, err := decodePersistentCodec(codecBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if err := validateDump(decoded); err != nil {
		t.Fatal(err)
	}
	// Full store round trip + search equivalence.
	store := FileSegmentStore{Root: t.TempDir()}
	man, err := store.SaveIndex(context.Background(), "idx", ix)
	if err != nil {
		t.Fatal(err)
	}
	if man.Format != FormatCodecV1 || man.Checksum == "" || man.Files["index.gob"] != man.Checksum {
		t.Fatalf("manifest=%+v", man)
	}
	loaded, _, err := store.LoadIndex(context.Background(), "idx", storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	if got := loaded.Count(Term{Field: "category", Value: "alpha"}); got != 1250 {
		t.Fatalf("category alpha count=%d want 1250", got)
	}
	if got := loaded.Count(Term{Field: "description", Value: "office"}); got != 5000 {
		t.Fatalf("description office count=%d want 5000", got)
	}
	if doc, ok := loaded.Get("doc-42"); !ok || doc["code"] != "code-00042" {
		t.Fatalf("get doc-42 ok=%v doc=%v", ok, doc)
	}
	// Permissions private.
	if fi, err := os.Stat(filepath.Join(man.Path, "index.gob")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("payload mode=%v err=%v", fi.Mode(), err)
	}
}

func TestStorageCorruptionDetected(t *testing.T) {
	ix := storageFixIndex(t, 200)
	defer ix.Close()
	store := FileSegmentStore{Root: t.TempDir()}
	man, err := store.SaveIndex(context.Background(), "idx", ix)
	if err != nil {
		t.Fatal(err)
	}
	// Bitflip payload.
	payload := filepath.Join(man.Path, "index.gob")
	data, err := os.ReadFile(payload)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0xff
	if err := os.WriteFile(payload, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.LoadIndex(context.Background(), "idx", storageFixConfig()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bitflip load err=%v, want ErrCorrupt", err)
	}
	// Torn/partial generation (kill-mid-save simulation): tmp files and an
	// incomplete generation dir must not affect CURRENT.
	man2, err := store.SaveIndex(context.Background(), "idx", ix)
	if err != nil {
		t.Fatal(err)
	}
	partial := filepath.Join(filepath.Dir(man2.Path), "generation-99999999999999999999")
	if err := os.MkdirAll(partial, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(partial, ".index-123.tmp"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, man3, err := store.LoadIndex(context.Background(), "idx", storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	if man3.Generation != man2.Generation {
		t.Fatalf("loaded gen %d want %d", man3.Generation, man2.Generation)
	}
	// Retention with DeleteDangling removes partial, keeps current.
	removed, err := RetainGenerations(context.Background(), store.Root, "idx", GenerationPolicy{KeepLast: 1, DeleteDangling: true})
	if err != nil {
		t.Fatal(err)
	}
	foundPartial := false
	for _, r := range removed {
		if r == partial {
			foundPartial = true
		}
		if r == man2.Path {
			t.Fatal("retention removed CURRENT generation")
		}
	}
	if !foundPartial {
		t.Fatalf("partial generation not removed: %v", removed)
	}
	// Checksum-less manifest refused without legacy opt-in.
	manPath := filepath.Join(man2.Path, "manifest.json")
	mb, _ := os.ReadFile(manPath)
	var m PersistentManifest
	if err := json.Unmarshal(mb, &m); err != nil {
		t.Fatal(err)
	}
	m.Checksum = ""
	m.Files = nil
	mb, _ = json.Marshal(m)
	if err := os.WriteFile(manPath, mb, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.LoadIndex(context.Background(), "idx", storageFixConfig()); !errors.Is(err, ErrLegacyFormat) {
		t.Fatalf("checksum-less load err=%v, want ErrLegacyFormat", err)
	}
}

func TestReadOnlyAndReaderLease(t *testing.T) {
	ix := storageFixIndex(t, 10)
	ix.SetReadOnly(true)
	if err := ix.Upsert("x", Document{"code": "c"}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only upsert err=%v", err)
	}
	ix.SetReadOnly(false)
	release, err := ix.AcquireReader()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := ix.CloseIndexSafely(ctx); err == nil {
		t.Fatal("CloseIndexSafely should time out while lease held")
	}
	release()
	// closing flag was set; second close drains and closes.
	if err := ix.CloseIndexSafely(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := ix.AcquireReader(); !errors.Is(err, ErrClosed) {
		t.Fatalf("acquire after close err=%v", err)
	}
}

func TestForceMergeReclaims(t *testing.T) {
	ix := storageFixIndex(t, 1000)
	defer ix.Close()
	for i := 0; i < 600; i++ {
		if err := ix.Delete(fmt.Sprintf("doc-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := ix.ForceMerge(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := ix.Stats()
	if st.LiveDocs != 400 || st.DeletedDocs != 0 {
		t.Fatalf("after merge live=%d deleted=%d", st.LiveDocs, st.DeletedDocs)
	}
	ix.mu.RLock()
	next := ix.nextDocID
	err := ix.checkPostingsLocked()
	ix.mu.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	if next != 401 {
		t.Fatalf("nextDocID=%d want 401 (renumbered)", next)
	}
	if got := ix.Count(Term{Field: "description", Value: "office"}); got != 400 {
		t.Fatalf("office count=%d want 400", got)
	}
	if _, ok := ix.Get("doc-999"); !ok {
		t.Fatal("doc-999 lost in merge")
	}
	if _, ok := ix.Get("doc-0"); ok {
		t.Fatal("deleted doc-0 survived merge")
	}
	// Persist merged.
	store := FileSegmentStore{Root: t.TempDir()}
	if _, err := ix.ForceMergeAndPersist(context.Background(), store, "idx"); err != nil {
		t.Fatal(err)
	}
	loaded, _, err := store.LoadIndex(context.Background(), "idx", storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	if loaded.Stats().LiveDocs != 400 {
		t.Fatalf("loaded live=%d", loaded.Stats().LiveDocs)
	}
}

func TestWALStrictReplayAndGuardedTruncate(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	cfg := storageFixConfig()
	cfg.EnableWAL = true
	cfg.WALPath = walPath
	DurabilitySync.ApplyToConfig(&cfg)
	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := ix.Upsert(fmt.Sprintf("d%d", i), Document{"code": fmt.Sprintf("c%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	seq := ix.WALSeq()
	if seq != 5 {
		t.Fatalf("walSeq=%d want 5", seq)
	}
	// Guarded truncate refuses without snapshot coverage.
	if err := ix.TruncateWALGuarded(0); err == nil {
		t.Fatal("truncate without snapshot coverage succeeded")
	}
	// Enveloped snapshot covers seq; truncate then allowed.
	if err := ix.SaveSnapshotEnveloped(context.Background(), filepath.Join(dir, "snap.lxsn")); err != nil {
		t.Fatal(err)
	}
	if err := ix.TruncateWALGuarded(0); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(walPath); fi.Size() != 0 {
		t.Fatalf("wal size after truncate=%d", fi.Size())
	}
	_ = ix.Close()

	// Corrupt WAL: strict replay errors and counts; legacy mode skips+counts.
	bad := filepath.Join(dir, "bad.log")
	good := walRecord{Seq: 1, Op: "upsert", ID: "a", Doc: Document{"code": "x"}}
	good.CRC = walCRC(good)
	gb, _ := json.Marshal(good)
	legacy := walRecord{Seq: 2, Op: "upsert", ID: "b", Doc: Document{"code": "y"}} // CRC=0
	lb, _ := json.Marshal(legacy)
	content := string(gb) + "\n" + string(lb) + "\n{\"torn\":"
	if err := os.WriteFile(bad, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	ix2, err := New(storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer ix2.Close()
	rep, err := ix2.ReplayWALStrict(bad, false)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("strict replay err=%v rep=%+v", err, rep)
	}
	if rep.Applied != 1 || rep.Corrupt != 1 {
		t.Fatalf("rep=%+v", rep)
	}
	ix3, err := New(storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer ix3.Close()
	rep, err = ix3.ReplayWALStrict(bad, true)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Applied != 2 || rep.Corrupt != 1 {
		t.Fatalf("legacy rep=%+v", rep)
	}
	if ix3.WALCorruptCount() != 1 {
		t.Fatalf("corrupt count=%d", ix3.WALCorruptCount())
	}
}

func TestCheckpointBindingMismatch(t *testing.T) {
	dir := t.TempDir()
	bound := BoundCheckpointStore{Path: filepath.Join(dir, "cp.json")}
	ix, err := New(storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	recs := make([]SourceRecord, 10)
	for i := range recs {
		recs[i] = SourceRecord{ID: fmt.Sprintf("r%d", i), Seq: uint64(i + 1)}
		recs[i].AddKeyword(ix.FieldID("code"), fmt.Sprintf("c%d", i), true)
	}
	opt := BulkOptions{Name: "src", Checkpoint: bound, SourceFingerprint: "fp-A", CheckpointEvery: 5}
	if _, err := ix.IndexFrom(context.Background(), SliceSource{Records: recs}, opt); err != nil {
		t.Fatal(err)
	}
	// Resume with different source fingerprint refused.
	opt.Resume = true
	opt.SourceFingerprint = "fp-B"
	if _, err := ix.IndexFrom(context.Background(), SliceSource{Records: recs}, opt); !errors.Is(err, ErrCheckpointMismatch) {
		t.Fatalf("resume mismatch err=%v", err)
	}
	// Byte budget honored.
	ix2, err := New(storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer ix2.Close()
	if _, err := ix2.IndexFrom(context.Background(), SliceSource{Records: recs}, BulkOptions{MaxPartitionBytes: 10}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("byte budget err=%v", err)
	}
}

func TestBackupRestoreRollback(t *testing.T) {
	ix := storageFixIndex(t, 100)
	defer ix.Close()
	root := t.TempDir()
	store := FileSegmentStore{Root: root}
	man1, err := store.SaveIndex(context.Background(), "idx", ix)
	if err != nil {
		t.Fatal(err)
	}
	backupDir := filepath.Join(t.TempDir(), "backup")
	backup, err := BackupIndex(context.Background(), root, "idx", backupDir)
	if err != nil {
		t.Fatal(err)
	}
	if backup.Generation != man1.Generation || len(backup.Files) == 0 {
		t.Fatalf("backup=%+v", backup)
	}
	// Mutate + save gen2, then restore backup (gen3) and rollback to gen1.
	if err := ix.Upsert("extra", Document{"code": "extra"}); err != nil {
		t.Fatal(err)
	}
	man2, err := store.SaveIndex(context.Background(), "idx", ix)
	if err != nil {
		t.Fatal(err)
	}
	man3, err := RestoreBackup(context.Background(), root, "idx", backupDir)
	if err != nil {
		t.Fatal(err)
	}
	loaded, _, err := store.LoadIndex(context.Background(), "idx", storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Stats().LiveDocs != 100 {
		t.Fatalf("restored live=%d want 100", loaded.Stats().LiveDocs)
	}
	_ = loaded.Close()
	if _, err := RollbackGeneration(context.Background(), root, "idx", man2.Generation); err != nil {
		t.Fatal(err)
	}
	loaded, man, err := store.LoadIndex(context.Background(), "idx", storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	if man.Generation != man2.Generation || loaded.Stats().LiveDocs != 101 {
		t.Fatalf("rollback gen=%d live=%d", man.Generation, loaded.Stats().LiveDocs)
	}
	_ = man3
	// Retention for both layouts keeps CURRENT.
	if _, err := CompactPersistentGenerations(context.Background(), store, "idx", GenerationPolicy{KeepLast: 1}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.LoadIndex(context.Background(), "idx", storageFixConfig()); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionLimits(t *testing.T) {
	ix, err := New(storageFixConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	ix.SetStorageLimits(StorageLimits{MaxFieldBytes: 16, MaxDocBytes: 1024, MaxFields: 4})
	if err := ix.Upsert("big", Document{"description": strings.Repeat("x", 100)}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("admission err=%v", err)
	}
	if err := ix.Upsert("nan", Document{"amount": nanValue()}); err == nil {
		t.Fatal("NaN accepted")
	}
}

func nanValue() float64 {
	var zero float64
	return zero / zero
}

func TestDurabilityModes(t *testing.T) {
	var cfg Config
	DurabilitySync.ApplyToConfig(&cfg)
	if !cfg.WALSyncEveryWrite || !cfg.StrictRecovery || DurabilityOf(cfg) != DurabilitySync {
		t.Fatalf("sync cfg=%+v", cfg)
	}
	DurabilityBatch.ApplyToConfig(&cfg)
	if cfg.WALSyncEveryWrite || !cfg.StrictRecovery || DurabilityOf(cfg) != DurabilityBatch {
		t.Fatalf("batch cfg=%+v", cfg)
	}
	if m, err := ParseDurabilityMode("bogus"); err == nil || m != "" {
		t.Fatalf("parse bogus m=%q err=%v", m, err)
	}
	if PartitionSearchConcurrency() < 2 {
		t.Fatalf("partition concurrency=%d", PartitionSearchConcurrency())
	}
}

// ---- Fuzz targets ----------------------------------------------------------

func FuzzDecodePersistentCodec(f *testing.F) {
	ix, err := New(storageFixConfig())
	if err != nil {
		f.Fatal(err)
	}
	_ = ix.Upsert("a", Document{"code": "x", "description": "hello world", "amount": 1.5})
	ix.mu.RLock()
	dump, err := ix.persistentDumpLocked()
	ix.mu.RUnlock()
	if err != nil {
		f.Fatal(err)
	}
	var buf bytes.Buffer
	if err := encodePersistentCodec(&buf, dump); err != nil {
		f.Fatal(err)
	}
	f.Add(buf.Bytes())
	f.Add([]byte("LXSC\x01garbage"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		dump, err := decodePersistentCodec(data)
		if err == nil {
			_ = validateDump(dump)
		}
		var d2 persistentDump
		_ = decodePersistent(bytes.NewReader(data), &d2)
	})
}

func FuzzDecodeEnvelope(f *testing.F) {
	data, _ := encodeEnvelope(snapshotMagic, []byte("hello"))
	f.Add(data)
	f.Add([]byte("LXSN"))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = decodeEnvelope(data, snapshotMagic)
		_, _ = decodeEnvelope(data, codecMagic)
	})
}

func FuzzWALReplayStrict(f *testing.F) {
	f.Add([]byte("{\"seq\":1,\"op\":\"upsert\",\"id\":\"a\",\"doc\":{\"code\":\"x\"}}\n"))
	f.Add([]byte("not json\n{\"torn\""))
	f.Fuzz(func(t *testing.T, data []byte) {
		dir := t.TempDir()
		path := filepath.Join(dir, "wal.log")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		ix, err := New(storageFixConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer ix.Close()
		_, _ = ix.ReplayWALStrict(path, true)
	})
}
