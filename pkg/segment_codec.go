package lookupx

// Storage hardening + compressed segment codec (format v1, "LXSC").
//
// This file owns: storage error taxonomy, durability modes, admission
// limits, path containment, generation ID allocation, the checksummed
// envelope used by snapshots/segments, the delta+varint/FOR postings codec
// with front-coded dictionaries, dictionary-encoded string columns and
// bit-packed doc-values/norms, dump validation, checkpoint binding, strict
// WAL replay / guarded truncation, and backup/retention/rollback/migration
// helpers. Stdlib only; no new dependencies.

import (
	"bufio"
	"bytes"
	"compress/flate"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ---- Error taxonomy -------------------------------------------------------

var (
	// ErrCorrupt marks checksum/envelope/invariant failures in stored data.
	ErrCorrupt = errors.New("lookupx: corrupt stored data")
	// ErrClosed is returned by mutations/reads on a closed index. It aliases
	// os.ErrClosed so existing errors.Is(err, os.ErrClosed) checks keep working.
	ErrClosed = os.ErrClosed
	// ErrReadOnly is returned by mutations on read-only (mapped/frozen) indexes.
	ErrReadOnly = errors.New("lookupx: index is read-only")
	// ErrLocked is returned when another process holds the data-dir lock.
	ErrLocked = errors.New("lookupx: data directory is locked by another process")
	// ErrNotFound aliases os.ErrNotExist for storage lookups.
	ErrNotFound = os.ErrNotExist
	// ErrPathEscape marks index IDs / manifest paths escaping the data root.
	ErrPathEscape = errors.New("lookupx: path escapes data root")
	// ErrTooLarge marks admission/decode size-limit violations.
	ErrTooLarge = errors.New("lookupx: size limit exceeded")
	// ErrCheckpointMismatch marks resume state that does not match its binding.
	ErrCheckpointMismatch = errors.New("lookupx: checkpoint binding mismatch")
	// ErrLegacyFormat marks checksum-less legacy data refused without opt-in.
	ErrLegacyFormat = errors.New("lookupx: legacy format requires explicit opt-in")
)

// AllowLegacyUnchecksummed, when true, permits loading generations whose
// manifest carries no checksum (pre-checksum format). Default false: such
// data is refused with ErrLegacyFormat. Set only for explicit migration.
var AllowLegacyUnchecksummed atomic.Bool

// Decode bounds (decompression-bomb guards). Vars so operators/tests can tune.
var (
	MaxSegmentFileBytes     int64 = 8 << 30
	MaxInflatedSegmentBytes int64 = 16 << 30
	MaxSnapshotFileBytes    int64 = 8 << 30
)

// ---- Durability modes -----------------------------------------------------

// DurabilityMode makes the WAL durability contract explicit.
//
//	off:   no WAL fsync, lenient recovery (fastest; acknowledged writes may
//	       be lost on OS crash). Only for rebuildable indexes.
//	batch: fsync at Flush/checkpoint boundaries, strict recovery (default
//	       recommendation for servers).
//	sync:  fsync every WAL append, strict recovery (strongest).
type DurabilityMode string

const (
	DurabilityOff   DurabilityMode = "off"
	DurabilityBatch DurabilityMode = "batch"
	DurabilitySync  DurabilityMode = "sync"
)

// DefaultDurability is the safe server default.
const DefaultDurability = DurabilityBatch

func ParseDurabilityMode(s string) (DurabilityMode, error) {
	switch DurabilityMode(strings.ToLower(strings.TrimSpace(s))) {
	case "", DurabilityBatch:
		return DurabilityBatch, nil
	case DurabilityOff:
		return DurabilityOff, nil
	case DurabilitySync:
		return DurabilitySync, nil
	}
	return "", fmt.Errorf("unknown durability mode %q (want off|batch|sync)", s)
}

// ApplyToConfig maps the mode onto the existing Config switches. Core/HTTP
// layers should call this (or set the fields) instead of leaving the unsafe
// zero values in place for server use.
func (m DurabilityMode) ApplyToConfig(cfg *Config) {
	switch m {
	case DurabilityOff:
		cfg.WALSyncEveryWrite = false
		cfg.StrictRecovery = false
	case DurabilitySync:
		cfg.WALSyncEveryWrite = true
		cfg.StrictRecovery = true
	default: // batch
		cfg.WALSyncEveryWrite = false
		cfg.StrictRecovery = true
	}
}

// DurabilityOf reports the effective mode implied by a Config.
func DurabilityOf(cfg Config) DurabilityMode {
	if cfg.WALSyncEveryWrite {
		return DurabilitySync
	}
	if cfg.StrictRecovery {
		return DurabilityBatch
	}
	return DurabilityOff
}

// ---- Admission limits -----------------------------------------------------

// StorageLimits bounds document/field/term sizes at write time so a single
// pathological document cannot OOM the index. Zero fields use defaults.
type StorageLimits struct {
	MaxDocBytes   int // estimated encoded size per document
	MaxFieldBytes int // per string value
	MaxFields     int // fields per document
	MaxTermBytes  int // per indexed term (checked on string values)
	MaxVectorDim  int
}

func DefaultStorageLimits() StorageLimits {
	return StorageLimits{MaxDocBytes: 16 << 20, MaxFieldBytes: 4 << 20, MaxFields: 4096, MaxTermBytes: 64 << 10, MaxVectorDim: 65536}
}

func (l StorageLimits) withDefaults() StorageLimits {
	d := DefaultStorageLimits()
	if l.MaxDocBytes <= 0 {
		l.MaxDocBytes = d.MaxDocBytes
	}
	if l.MaxFieldBytes <= 0 {
		l.MaxFieldBytes = d.MaxFieldBytes
	}
	if l.MaxFields <= 0 {
		l.MaxFields = d.MaxFields
	}
	if l.MaxTermBytes <= 0 {
		l.MaxTermBytes = d.MaxTermBytes
	}
	if l.MaxVectorDim <= 0 {
		l.MaxVectorDim = d.MaxVectorDim
	}
	return l
}

// estimateValueBytes is a cheap recursive size estimate (no encoding).
func estimateValueBytes(v any, depth int) int {
	if depth > 16 {
		return 64
	}
	switch x := v.(type) {
	case nil:
		return 8
	case string:
		return len(x) + 16
	case []byte:
		return len(x) + 16
	case Document:
		n := 16
		for k, e := range x {
			n += len(k) + estimateValueBytes(e, depth+1)
		}
		return n
	case map[string]any:
		n := 16
		for k, e := range x {
			n += len(k) + estimateValueBytes(e, depth+1)
		}
		return n
	case []any:
		n := 16
		for _, e := range x {
			n += estimateValueBytes(e, depth+1)
		}
		return n
	case []string:
		n := 16
		for _, e := range x {
			n += len(e) + 16
		}
		return n
	case []float64:
		return len(x)*8 + 16
	default:
		return 32
	}
}

func checkAdmission(doc Document, lim StorageLimits) error {
	lim = lim.withDefaults()
	if len(doc) > lim.MaxFields {
		return fmt.Errorf("%w: document has %d fields (max %d)", ErrTooLarge, len(doc), lim.MaxFields)
	}
	total := 0
	for name, v := range doc {
		if s, ok := v.(string); ok && len(s) > lim.MaxFieldBytes {
			return fmt.Errorf("%w: field %q is %d bytes (max %d)", ErrTooLarge, name, len(s), lim.MaxFieldBytes)
		}
		if vec, ok := v.([]float64); ok && len(vec) > lim.MaxVectorDim {
			return fmt.Errorf("%w: field %q vector dim %d (max %d)", ErrTooLarge, name, len(vec), lim.MaxVectorDim)
		}
		total += len(name) + estimateValueBytes(v, 0)
		if total > lim.MaxDocBytes {
			return fmt.Errorf("%w: document exceeds %d bytes", ErrTooLarge, lim.MaxDocBytes)
		}
	}
	return nil
}

// ---- Path containment -----------------------------------------------------

// validateStorageIndexID rejects IDs that could escape the data root.
// Manager-level ID policy lives in the HTTP layer; this is storage defense.
func validateStorageIndexID(id string) error {
	clean := cleanIndexID(id)
	if clean == "" || clean != id && strings.ContainsAny(id, `/\`) {
		// IDs containing separators are never valid storage IDs.
		if strings.ContainsAny(id, `/\`) {
			return fmt.Errorf("%w: index id %q contains a path separator", ErrPathEscape, id)
		}
	}
	if clean == "" || clean == "." || clean == ".." || strings.Contains(clean, "..") {
		return fmt.Errorf("%w: invalid index id %q", ErrPathEscape, id)
	}
	if filepath.IsAbs(id) {
		return fmt.Errorf("%w: absolute index id %q", ErrPathEscape, id)
	}
	for _, r := range clean {
		ok := r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.'
		if !ok {
			return fmt.Errorf("%w: index id %q contains illegal character %q", ErrPathEscape, id, r)
		}
	}
	return nil
}

// containedJoin joins elems under root and verifies the result stays inside
// root (lexically; symlinks resolved for the existing prefix).
func containedJoin(root string, elems ...string) (string, error) {
	if root == "" {
		return "", errors.New("store root required")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	joined := absRoot
	for _, e := range elems {
		if e == "" || filepath.IsAbs(e) {
			return "", fmt.Errorf("%w: %q", ErrPathEscape, e)
		}
		joined = filepath.Join(joined, e)
	}
	rel, err := filepath.Rel(absRoot, joined)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: %q escapes %q", ErrPathEscape, joined, absRoot)
	}
	// Resolve symlinks on the deepest existing ancestor and re-check.
	// Root itself may not exist yet (first save), so resolve root through
	// its own deepest existing ancestor too.
	resolveExisting := func(path string) string {
		probe := path
		var suffix []string
		for {
			if _, err := os.Lstat(probe); err == nil {
				break
			}
			parent := filepath.Dir(probe)
			if parent == probe {
				break
			}
			suffix = append([]string{filepath.Base(probe)}, suffix...)
			probe = parent
		}
		resolved, err := filepath.EvalSymlinks(probe)
		if err != nil {
			return path
		}
		for _, part := range suffix {
			resolved = filepath.Join(resolved, part)
		}
		return resolved
	}
	resolvedJoined := resolveExisting(joined)
	resolvedRoot := resolveExisting(absRoot)
	rel2, err := filepath.Rel(resolvedRoot, resolvedJoined)
	if err != nil || rel2 == ".." || strings.HasPrefix(rel2, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: %q resolves outside %q", ErrPathEscape, joined, absRoot)
	}
	return joined, nil
}

// storeIndexDir validates the ID and returns the contained index directory.
func storeIndexDir(root, indexID string) (string, error) {
	if err := validateStorageIndexID(indexID); err != nil {
		return "", err
	}
	return containedJoin(root, cleanIndexID(indexID))
}

// validateGenerationName accepts only generation-<digits> directory names
// (the CURRENT pointer contents are untrusted input).
func validateGenerationName(name string) error {
	if !strings.HasPrefix(name, "generation-") {
		return fmt.Errorf("%w: invalid generation name %q", ErrPathEscape, name)
	}
	rest := strings.TrimPrefix(name, "generation-")
	if rest == "" {
		return fmt.Errorf("%w: invalid generation name %q", ErrPathEscape, name)
	}
	for _, r := range rest {
		if r < '0' || r > '9' {
			return fmt.Errorf("%w: invalid generation name %q", ErrPathEscape, name)
		}
	}
	return nil
}

// generationDirFor derives (never trusts) the generation directory for a
// manifest under root/indexID, verifying containment.
func generationDirFor(root, indexID string, generation uint64) (string, error) {
	base, err := storeIndexDir(root, indexID)
	if err != nil {
		return "", err
	}
	return containedJoin(base, fmt.Sprintf("generation-%020d", generation))
}

// safeRemoveAllContained removes target only if it is strictly inside root.
func safeRemoveAllContained(root, target string) error {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(absRoot, absTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: refusing to remove %q outside %q", ErrPathEscape, absTarget, absRoot)
	}
	if fi, err := os.Lstat(absTarget); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return os.Remove(absTarget) // remove the link, never its target tree
	}
	return os.RemoveAll(absTarget)
}

// mkdirAllPrivate creates dirs 0700 (documents are not world-readable).
func mkdirAllPrivate(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return err
	}
	// Tighten pre-existing leaf dir created by older versions (best effort).
	_ = os.Chmod(path, 0o700)
	return nil
}

// ---- Generation IDs -------------------------------------------------------

var lastGeneration atomic.Uint64

// nextGenerationID returns a process-monotonic generation ID with a random
// offset so concurrent processes/clock rollback do not collide; callers
// create the directory O_EXCL-style (Mkdir) and retry on collision.
func nextGenerationID() uint64 {
	var rb [3]byte
	_, _ = rand.Read(rb[:])
	candidate := uint64(time.Now().UnixNano()) + uint64(rb[0])<<16 + uint64(rb[1])<<8 + uint64(rb[2])
	for {
		last := lastGeneration.Load()
		next := candidate
		if next <= last {
			next = last + 1
		}
		if lastGeneration.CompareAndSwap(last, next) {
			return next
		}
	}
}

// createGenerationDir allocates a fresh generation directory under base.
func createGenerationDir(base string) (gen uint64, genDir string, err error) {
	for attempt := 0; attempt < 100; attempt++ {
		gen = nextGenerationID()
		genDir = filepath.Join(base, fmt.Sprintf("generation-%020d", gen))
		err = os.Mkdir(genDir, 0o700)
		if err == nil {
			return gen, genDir, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return 0, "", err
		}
	}
	return 0, "", fmt.Errorf("%w: cannot allocate generation directory", ErrLocked)
}

// saveMu serializes in-process saves per index directory.
var saveLocks sync.Map // map[string]*sync.Mutex

func lockSave(base string) func() {
	m, _ := saveLocks.LoadOrStore(base, &sync.Mutex{})
	mu := m.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// DataDirLock is an advisory inter-process lock on a data root/index dir.
type DataDirLock struct {
	release func() error
	once    sync.Once
	err     error
}

func (l *DataDirLock) Close() error {
	if l == nil {
		return nil
	}
	l.once.Do(func() {
		if l.release != nil {
			l.err = l.release()
		}
	})
	return l.err
}

// LockDataDir takes a non-blocking flock on <dir>/.lookupx.lock, failing
// fast with ErrLocked if another process holds it.
func LockDataDir(dir string) (*DataDirLock, error) {
	if err := mkdirAllPrivate(dir); err != nil {
		return nil, err
	}
	release, err := acquireFileLock(filepath.Join(dir, ".lookupx.lock"))
	if err != nil {
		return nil, err
	}
	return &DataDirLock{release: release}, nil
}

// renameReplace renames tmp over dst, handling Windows' refusal to replace.
func renameReplace(tmp, dst string) error {
	if err := os.Rename(tmp, dst); err != nil {
		// Windows: destination must not exist. Remove then rename (the tmp
		// file is already synced; a crash in between leaves no pointer,
		// which loaders treat as not-found rather than corrupt).
		if rmErr := os.Remove(dst); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return err
		}
		return os.Rename(tmp, dst)
	}
	return nil
}

// ---- Checksummed envelope -------------------------------------------------
//
// Layout: magic(4) | version(1) | uvarint compressedLen | sha256(compressed)
// | flate(payload). Used for the codec segment (LXSC), snapshots (LXSN)
// and immutable segments (LXS2). Legacy LXS1/JSON remain readable only via
// explicit legacy paths.

const (
	codecMagic    = "LXSC"
	snapshotMagic = "LXSN"
	segmentMagic  = "LXS2"
	envelopeV1    = 1

	// FormatCodecV1 is the PersistentManifest.Format for codec generations.
	FormatCodecV1 = "lookupx-codec-v1"
	// FormatGobV3 is the legacy gob/gzip generation format.
	FormatGobV3 = "lookupx-gob-segment-v3-gzip-no-ext-map"
)

func encodeEnvelope(magic string, payload []byte) ([]byte, error) {
	var comp bytes.Buffer
	fw, err := flate.NewWriter(&comp, flate.BestCompression)
	if err != nil {
		return nil, err
	}
	if _, err := fw.Write(payload); err != nil {
		return nil, err
	}
	if err := fw.Close(); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(comp.Bytes())
	var out bytes.Buffer
	out.WriteString(magic)
	out.WriteByte(envelopeV1)
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], uint64(comp.Len()))
	out.Write(tmp[:n])
	out.Write(sum[:])
	out.Write(comp.Bytes())
	return out.Bytes(), nil
}

func decodeEnvelope(data []byte, magic string) ([]byte, error) {
	if len(data) < 4+1+1+sha256.Size {
		return nil, fmt.Errorf("%w: envelope too short", ErrCorrupt)
	}
	if string(data[:4]) != magic {
		return nil, fmt.Errorf("%w: bad magic %q", ErrCorrupt, data[:4])
	}
	if data[4] != envelopeV1 {
		return nil, fmt.Errorf("%w: unsupported envelope version %d", ErrCorrupt, data[4])
	}
	rest := data[5:]
	compLen, n := binary.Uvarint(rest)
	if n <= 0 {
		return nil, fmt.Errorf("%w: bad envelope length", ErrCorrupt)
	}
	rest = rest[n:]
	if uint64(len(rest)) != uint64(sha256.Size)+compLen {
		return nil, fmt.Errorf("%w: envelope length mismatch (have %d, want %d)", ErrCorrupt, len(rest), uint64(sha256.Size)+compLen)
	}
	wantSum := rest[:sha256.Size]
	comp := rest[sha256.Size:]
	if sum := sha256.Sum256(comp); !bytes.Equal(sum[:], wantSum) {
		return nil, fmt.Errorf("%w: envelope checksum mismatch", ErrCorrupt)
	}
	fr := flate.NewReader(bytes.NewReader(comp))
	defer fr.Close()
	payload, err := io.ReadAll(io.LimitReader(fr, MaxInflatedSegmentBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: inflate: %v", ErrCorrupt, err)
	}
	if int64(len(payload)) > MaxInflatedSegmentBytes {
		return nil, fmt.Errorf("%w: inflated payload exceeds %d bytes", ErrTooLarge, MaxInflatedSegmentBytes)
	}
	return payload, nil
}

// writeEnvelopeFile atomically writes an enveloped payload (0600, fsync,
// rename, dir fsync).
func writeEnvelopeFile(path, magic string, payload []byte) error {
	data, err := encodeEnvelope(magic, payload)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := mkdirAllPrivate(dir); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".envelope-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := renameReplace(tmpPath, path); err != nil {
		return err
	}
	return syncDir(dir)
}

func readEnvelopeFile(path, magic string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %s exceeds %d bytes", ErrTooLarge, path, maxBytes)
	}
	return decodeEnvelope(data, magic)
}

// ---- Codec primitives -----------------------------------------------------

type codecWriter struct{ buf bytes.Buffer }

func (w *codecWriter) uvarint(v uint64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	w.buf.Write(tmp[:n])
}
func (w *codecWriter) varint(v int64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutVarint(tmp[:], v)
	w.buf.Write(tmp[:n])
}
func (w *codecWriter) byteVal(b byte) { w.buf.WriteByte(b) }
func (w *codecWriter) bytesVal(b []byte) {
	w.uvarint(uint64(len(b)))
	w.buf.Write(b)
}
func (w *codecWriter) stringVal(s string) { w.bytesVal([]byte(s)) }
func (w *codecWriter) boolVal(b bool) {
	if b {
		w.buf.WriteByte(1)
	} else {
		w.buf.WriteByte(0)
	}
}

// frontCoded writes sorted strings with shared-prefix compression,
// restarting every 16 entries.
func (w *codecWriter) frontCoded(sorted []string) {
	w.uvarint(uint64(len(sorted)))
	prev := ""
	for i, s := range sorted {
		shared := 0
		if i%16 != 0 {
			for shared < len(prev) && shared < len(s) && prev[shared] == s[shared] {
				shared++
			}
		}
		w.uvarint(uint64(shared))
		w.uvarint(uint64(len(s) - shared))
		w.buf.WriteString(s[shared:])
		prev = s
	}
}

// docList writes delta+varint doc IDs with a skip table every 128 docs
// (skip entry: docID, byte offset into the delta stream).
func (w *codecWriter) docList(ids []DocID) {
	w.uvarint(uint64(len(ids)))
	var stream bytes.Buffer
	type skip struct {
		id  DocID
		off int
	}
	var skips []skip
	var prev DocID
	var tmp [binary.MaxVarintLen64]byte
	for i, id := range ids {
		if i%128 == 0 && i > 0 {
			skips = append(skips, skip{id, stream.Len()})
		}
		delta := uint64(id - prev)
		if i == 0 {
			delta = uint64(id)
		}
		n := binary.PutUvarint(tmp[:], delta)
		stream.Write(tmp[:n])
		prev = id
	}
	w.uvarint(uint64(len(skips)))
	var prevSkip DocID
	prevOff := 0
	for _, s := range skips {
		w.uvarint(uint64(s.id - prevSkip))
		w.uvarint(uint64(s.off - prevOff))
		prevSkip, prevOff = s.id, s.off
	}
	w.bytesVal(stream.Bytes())
}

// bitPacked writes values with a fixed bit width (FOR-style packing).
func (w *codecWriter) bitPacked(vals []uint64) {
	w.uvarint(uint64(len(vals)))
	var maxV uint64
	for _, v := range vals {
		if v > maxV {
			maxV = v
		}
	}
	width := bits.Len64(maxV)
	w.byteVal(byte(width))
	if width == 0 {
		return
	}
	packed := make([]byte, (len(vals)*width+7)/8)
	for i, v := range vals {
		bitPos := i * width
		for b := 0; b < width; b++ {
			if v>>uint(b)&1 == 1 {
				packed[(bitPos+b)/8] |= 1 << uint((bitPos+b)%8)
			}
		}
	}
	w.buf.Write(packed)
}

// dictStrings writes a dictionary-encoded string column: front-coded sorted
// dictionary + bit-packed codes.
func (w *codecWriter) dictStrings(col []string) {
	dictIndex := map[string]uint64{}
	var dict []string
	codes := make([]uint64, len(col))
	for i, s := range col {
		code, ok := dictIndex[s]
		if !ok {
			code = uint64(len(dict))
			dictIndex[s] = code
			dict = append(dict, s)
		}
		codes[i] = code
	}
	// Sort dictionary for front-coding; remap codes.
	sorted := append([]string(nil), dict...)
	sort.Strings(sorted)
	remap := make([]uint64, len(dict))
	for newCode, s := range sorted {
		remap[dictIndex[s]] = uint64(newCode)
	}
	for i := range codes {
		codes[i] = remap[codes[i]]
	}
	w.frontCoded(sorted)
	w.bitPacked(codes)
}

// floatColumn writes float64s as XOR-delta varints of their bit patterns.
func (w *codecWriter) floatColumn(vals []float64) {
	w.uvarint(uint64(len(vals)))
	var prev uint64
	for _, v := range vals {
		b := math.Float64bits(v)
		w.uvarint(b ^ prev)
		prev = b
	}
}

type codecReader struct {
	data []byte
	off  int
	err  error
}

func (r *codecReader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
	}
}
func (r *codecReader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.data[r.off:])
	if n <= 0 {
		r.fail("truncated varint at %d", r.off)
		return 0
	}
	r.off += n
	return v
}
func (r *codecReader) varint() int64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Varint(r.data[r.off:])
	if n <= 0 {
		r.fail("truncated varint at %d", r.off)
		return 0
	}
	r.off += n
	return v
}
func (r *codecReader) byteVal() byte {
	if r.err != nil || r.off >= len(r.data) {
		r.fail("truncated byte at %d", r.off)
		return 0
	}
	b := r.data[r.off]
	r.off++
	return b
}
func (r *codecReader) boolVal() bool { return r.byteVal() != 0 }
func (r *codecReader) bytesVal() []byte {
	n := r.uvarint()
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.data)-r.off) {
		r.fail("bytes length %d exceeds remaining %d", n, len(r.data)-r.off)
		return nil
	}
	b := r.data[r.off : r.off+int(n)]
	r.off += int(n)
	return b
}
func (r *codecReader) stringVal() string { return string(r.bytesVal()) }

// count reads a bounded element count (each element needs >=1 byte).
func (r *codecReader) count(what string) int {
	n := r.uvarint()
	if r.err != nil {
		return 0
	}
	if n > uint64(len(r.data))+1 || n > 1<<31 {
		r.fail("%s count %d implausible", what, n)
		return 0
	}
	return int(n)
}

func (r *codecReader) frontCoded() []string {
	n := r.count("dictionary")
	out := make([]string, 0, n)
	prev := ""
	for i := 0; i < n; i++ {
		shared := int(r.uvarint())
		suffixLen := int(r.uvarint())
		if r.err != nil {
			return nil
		}
		if shared > len(prev) || suffixLen < 0 || suffixLen > len(r.data)-r.off {
			r.fail("front-coded entry out of bounds")
			return nil
		}
		s := prev[:shared] + string(r.data[r.off:r.off+suffixLen])
		r.off += suffixLen
		out = append(out, s)
		prev = s
	}
	return out
}

func (r *codecReader) docList() []DocID {
	n := r.count("doclist")
	nSkips := r.count("doclist skips")
	var prevSkip DocID
	prevOff := 0
	for i := 0; i < nSkips; i++ {
		prevSkip += DocID(r.uvarint())
		prevOff += int(r.uvarint())
		_ = prevSkip
		_ = prevOff
	}
	stream := r.bytesVal()
	if r.err != nil {
		return nil
	}
	out := make([]DocID, 0, n)
	off := 0
	var prev DocID
	for i := 0; i < n; i++ {
		delta, m := binary.Uvarint(stream[off:])
		if m <= 0 {
			r.fail("doclist delta truncated")
			return nil
		}
		off += m
		if i > 0 && delta == 0 {
			r.fail("doclist not strictly increasing")
			return nil
		}
		prev += DocID(delta)
		out = append(out, prev)
	}
	if off != len(stream) {
		r.fail("doclist stream has trailing bytes")
		return nil
	}
	return out
}

func (r *codecReader) bitPacked() []uint64 {
	n := r.count("bitpacked")
	width := int(r.byteVal())
	if r.err != nil {
		return nil
	}
	if width > 64 {
		r.fail("bit width %d", width)
		return nil
	}
	if width == 0 {
		return make([]uint64, n)
	}
	need := (n*width + 7) / 8
	if need > len(r.data)-r.off {
		r.fail("bitpacked truncated")
		return nil
	}
	packed := r.data[r.off : r.off+need]
	r.off += need
	out := make([]uint64, n)
	for i := 0; i < n; i++ {
		var v uint64
		bitPos := i * width
		for b := 0; b < width; b++ {
			if packed[(bitPos+b)/8]>>uint((bitPos+b)%8)&1 == 1 {
				v |= 1 << uint(b)
			}
		}
		out[i] = v
	}
	return out
}

func (r *codecReader) dictStrings() []string {
	dict := r.frontCoded()
	codes := r.bitPacked()
	if r.err != nil {
		return nil
	}
	out := make([]string, len(codes))
	for i, c := range codes {
		if c >= uint64(len(dict)) {
			r.fail("dictionary code %d out of range", c)
			return nil
		}
		out[i] = dict[c]
	}
	return out
}

func (r *codecReader) floatColumn() []float64 {
	n := r.count("float column")
	out := make([]float64, n)
	var prev uint64
	for i := 0; i < n; i++ {
		prev ^= r.uvarint()
		out[i] = math.Float64frombits(prev)
	}
	return out
}

// ---- persistentDump codec -------------------------------------------------

// bitmapDocIDs flattens dense words or sparse ids into a sorted doc list.
func bitmapDocIDs(words []uint64, sparse []DocID) []DocID {
	if len(sparse) > 0 {
		return append([]DocID(nil), sparse...)
	}
	var out []DocID
	for wi, word := range words {
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			out = append(out, DocID(wi*64+bit))
			word &^= 1 << uint(bit)
		}
	}
	return out
}

// writePostings merges dense/sparse/singleton representations into one
// front-coded dictionary + delta-varint posting lists.
func (w *codecWriter) writePostings(dense map[string][]uint64, sparse map[string][]DocID, one map[string]DocID) {
	terms := make([]string, 0, len(dense)+len(sparse)+len(one))
	for t := range dense {
		terms = append(terms, t)
	}
	for t := range sparse {
		if _, dup := dense[t]; !dup {
			terms = append(terms, t)
		}
	}
	for t := range one {
		if _, dup := dense[t]; !dup {
			if _, dup2 := sparse[t]; !dup2 {
				terms = append(terms, t)
			}
		}
	}
	sort.Strings(terms)
	w.frontCoded(terms)
	for _, t := range terms {
		if id, ok := one[t]; ok {
			if _, hasDense := dense[t]; !hasDense {
				if _, hasSparse := sparse[t]; !hasSparse {
					w.docList([]DocID{id})
					continue
				}
			}
		}
		w.docList(bitmapDocIDs(dense[t], sparse[t]))
	}
}

func (r *codecReader) readPostings() (dense map[string][]uint64, sparse map[string][]DocID, one map[string]DocID) {
	terms := r.frontCoded()
	sparse = map[string][]DocID{}
	one = map[string]DocID{}
	for _, t := range terms {
		ids := r.docList()
		if r.err != nil {
			return nil, nil, nil
		}
		if len(ids) == 1 {
			one[t] = ids[0]
		} else if len(ids) > 1 {
			sparse[t] = ids
		}
	}
	return nil, sparse, one
}

func (w *codecWriter) writeTermDocMap(m map[string]DocID) {
	terms := make([]string, 0, len(m))
	for t := range m {
		terms = append(terms, t)
	}
	sort.Strings(terms)
	w.frontCoded(terms)
	for _, t := range terms {
		w.uvarint(uint64(m[t]))
	}
}
func (r *codecReader) readTermDocMap() map[string]DocID {
	terms := r.frontCoded()
	out := make(map[string]DocID, len(terms))
	for _, t := range terms {
		out[t] = DocID(r.uvarint())
	}
	return out
}

func (w *codecWriter) writePositions(m map[string]map[DocID][]uint32) {
	terms := make([]string, 0, len(m))
	for t := range m {
		terms = append(terms, t)
	}
	sort.Strings(terms)
	w.frontCoded(terms)
	for _, t := range terms {
		docs := m[t]
		ids := make([]DocID, 0, len(docs))
		for id := range docs {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		w.docList(ids)
		for _, id := range ids {
			pos := docs[id]
			w.uvarint(uint64(len(pos)))
			var prev uint32
			for i, p := range pos {
				if i == 0 {
					w.uvarint(uint64(p))
				} else {
					w.uvarint(uint64(p - prev))
				}
				prev = p
			}
		}
	}
}
func (r *codecReader) readPositions() map[string]map[DocID][]uint32 {
	terms := r.frontCoded()
	out := make(map[string]map[DocID][]uint32, len(terms))
	// Arena: all position slices share one backing array instead of
	// one allocation per (term, doc). cap==len so appends reallocate.
	var arena []uint32
	for _, t := range terms {
		ids := r.docList()
		docs := make(map[DocID][]uint32, len(ids))
		for _, id := range ids {
			n := r.count("positions")
			start := len(arena)
			arena = append(arena, make([]uint32, n)...)
			pos := arena[start : start+n : start+n]
			var prev uint32
			for i := 0; i < n; i++ {
				d := uint32(r.uvarint())
				if i == 0 {
					pos[i] = d
				} else {
					pos[i] = prev + d
				}
				prev = pos[i]
			}
			docs[id] = pos
		}
		out[t] = docs
	}
	return out
}

func (w *codecWriter) writeExtraTF(m map[string]map[DocID]uint16) {
	terms := make([]string, 0, len(m))
	for t := range m {
		terms = append(terms, t)
	}
	sort.Strings(terms)
	w.frontCoded(terms)
	for _, t := range terms {
		docs := m[t]
		ids := make([]DocID, 0, len(docs))
		for id := range docs {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		w.docList(ids)
		for _, id := range ids {
			w.uvarint(uint64(docs[id]))
		}
	}
}
func (r *codecReader) readExtraTF() map[string]map[DocID]uint16 {
	terms := r.frontCoded()
	out := make(map[string]map[DocID]uint16, len(terms))
	for _, t := range terms {
		ids := r.docList()
		docs := make(map[DocID]uint16, len(ids))
		for _, id := range ids {
			docs[id] = uint16(r.uvarint())
		}
		out[t] = docs
	}
	return out
}

func gobBlock(v any) ([]byte, error) {
	var buf bytes.Buffer
	err := gob.NewEncoder(&buf).Encode(v)
	return buf.Bytes(), err
}

// encodeDumpCodec serializes a persistentDump in the compressed codec
// format (before envelope compression).
type dumpExtras struct {
	Geo            map[string]map[DocID][2]float64
	MultiStrings   map[string]map[DocID][]string
	MultiNums      map[string]map[DocID][]float64
	Compounds      map[string][]string
	CompoundFields map[string]fieldDump
}

func encodeDumpCodec(d *persistentDump) ([]byte, error) {
	w := &codecWriter{}
	cfgBytes, err := gobBlock(d.Config)
	if err != nil {
		return nil, err
	}
	w.bytesVal(cfgBytes)
	w.uvarint(uint64(d.NextDocID))
	w.dictStrings(d.DocToExt)
	w.boolVal(d.ExtToDoc != nil)
	if d.ExtToDoc != nil {
		w.writeTermDocMap(d.ExtToDoc)
	}
	// Stored documents: gob block (envelope flate compresses it).
	var docsBytes []byte
	if d.Docs != nil {
		if docsBytes, err = gobBlock(d.Docs); err != nil {
			return nil, err
		}
	}
	w.boolVal(d.Docs != nil)
	if d.Docs != nil {
		w.bytesVal(docsBytes)
	}
	w.docList(bitmapDocIDs(d.Deleted, nil))
	w.docList(bitmapDocIDs(d.Live, nil))
	// Expires
	expIDs := make([]DocID, 0, len(d.Expires))
	for id := range d.Expires {
		expIDs = append(expIDs, id)
	}
	sort.Slice(expIDs, func(i, j int) bool { return expIDs[i] < expIDs[j] })
	w.docList(expIDs)
	for _, id := range expIDs {
		w.varint(d.Expires[id])
	}
	w.boolVal(d.HasTTL)
	w.boolVal(d.HasDeletes)
	w.boolVal(d.Frozen)
	// Fields
	fieldNames := make([]string, 0, len(d.Fields))
	for name := range d.Fields {
		fieldNames = append(fieldNames, name)
	}
	sort.Strings(fieldNames)
	w.frontCoded(fieldNames)
	for _, name := range fieldNames {
		fd := d.Fields[name]
		w.writePostings(fd.Terms, fd.TermsSparse, fd.TermOne)
		w.writePostings(fd.Prefix, fd.PrefixSparse, fd.PrefixOne)
		w.writePostings(fd.Suffix, fd.SuffixSparse, fd.SuffixOne)
		w.writePostings(fd.Ngram, fd.NgramSparse, fd.NgramOne)
		w.writeTermDocMap(fd.Unique)
		w.docList(bitmapDocIDs(fd.Exists, nil))
		docLengths := fd.DocLengths
		if uint64(len(docLengths)) > uint64(d.NextDocID) {
			docLengths = docLengths[:d.NextDocID]
		}
		lengths := make([]uint64, len(docLengths))
		for i, v := range docLengths {
			lengths[i] = uint64(v)
		}
		w.bitPacked(lengths) // norms, bit-packed
		w.uvarint(fd.TotalTokens)
		w.writePositions(fd.Positions)
		w.writeExtraTF(fd.ExtraTF)
	}
	// Numeric dense + exists
	numNames := make([]string, 0, len(d.NumericDense))
	for name := range d.NumericDense {
		numNames = append(numNames, name)
	}
	sort.Strings(numNames)
	w.frontCoded(numNames)
	for _, name := range numNames {
		col := d.NumericDense[name]
		if uint64(len(col)) > uint64(d.NextDocID) {
			col = col[:d.NextDocID] // dense columns grow by doubling; trim slack
		}
		w.floatColumn(col)
		w.docList(bitmapDocIDs(d.NumericExists[name], nil))
	}
	// Numeric exists without dense column
	var extraExists []string
	for name := range d.NumericExists {
		if _, ok := d.NumericDense[name]; !ok {
			extraExists = append(extraExists, name)
		}
	}
	sort.Strings(extraExists)
	w.frontCoded(extraExists)
	for _, name := range extraExists {
		w.docList(bitmapDocIDs(d.NumericExists[name], nil))
	}
	// String columns (dictionary-encoded)
	colNames := make([]string, 0, len(d.StringColumns))
	for name := range d.StringColumns {
		colNames = append(colNames, name)
	}
	sort.Strings(colNames)
	w.frontCoded(colNames)
	for _, name := range colNames {
		col := d.StringColumns[name]
		if uint64(len(col)) > uint64(d.NextDocID) {
			col = col[:d.NextDocID]
		}
		w.dictStrings(col)
	}
	// Sparse strings
	sparseNames := make([]string, 0, len(d.Strings))
	for name := range d.Strings {
		sparseNames = append(sparseNames, name)
	}
	sort.Strings(sparseNames)
	w.frontCoded(sparseNames)
	for _, name := range sparseNames {
		m := d.Strings[name]
		ids := make([]DocID, 0, len(m))
		for id := range m {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		w.docList(ids)
		vals := make([]string, len(ids))
		for i, id := range ids {
			vals[i] = m[id]
		}
		w.dictStrings(vals)
	}
	// IP4
	ipNames := make([]string, 0, len(d.IP4))
	for name := range d.IP4 {
		ipNames = append(ipNames, name)
	}
	sort.Strings(ipNames)
	w.frontCoded(ipNames)
	for _, name := range ipNames {
		m := d.IP4[name]
		ids := make([]DocID, 0, len(m))
		for id := range m {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		w.docList(ids)
		vals := make([]uint64, len(ids))
		for i, id := range ids {
			vals[i] = uint64(m[id])
		}
		w.bitPacked(vals)
	}
	// Vectors
	vecNames := make([]string, 0, len(d.Vectors))
	for name := range d.Vectors {
		vecNames = append(vecNames, name)
	}
	sort.Strings(vecNames)
	w.frontCoded(vecNames)
	for _, name := range vecNames {
		m := d.Vectors[name]
		ids := make([]DocID, 0, len(m))
		for id := range m {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		w.docList(ids)
		for _, id := range ids {
			w.floatColumn(m[id])
		}
	}
	// Composite (gob block; derived accelerator)
	w.boolVal(d.Composite != nil)
	if d.Composite != nil {
		cb, err := gobBlock(d.Composite)
		if err != nil {
			return nil, err
		}
		w.bytesVal(cb)
	}
	// Extras: geo / multi-value / compounds (appended section; older
	// decoders reject trailing bytes, older payloads decode with nil).
	extras := dumpExtras{Geo: d.Geo, MultiStrings: d.MultiStrings, MultiNums: d.MultiNums, Compounds: d.Compounds, CompoundFields: d.CompoundFields}
	eb, err := gobBlock(extras)
	if err != nil {
		return nil, err
	}
	w.bytesVal(eb)
	return w.buf.Bytes(), nil
}

func docIDsToWords(ids []DocID) []uint64 {
	if len(ids) == 0 {
		return nil
	}
	words := make([]uint64, int(ids[len(ids)-1])/64+1)
	for _, id := range ids {
		words[int(id)/64] |= 1 << uint(id%64)
	}
	return words
}

func decodeDumpCodec(payload []byte) (*persistentDump, error) {
	r := &codecReader{data: payload}
	d := &persistentDump{}
	cfgBytes := r.bytesVal()
	if r.err == nil {
		if err := gob.NewDecoder(bytes.NewReader(cfgBytes)).Decode(&d.Config); err != nil {
			r.fail("config block: %v", err)
		}
	}
	d.NextDocID = DocID(r.uvarint())
	d.DocToExt = r.dictStrings()
	if r.boolVal() {
		d.ExtToDoc = r.readTermDocMap()
	}
	if r.boolVal() {
		docsBytes := r.bytesVal()
		if r.err == nil {
			if err := gob.NewDecoder(bytes.NewReader(docsBytes)).Decode(&d.Docs); err != nil {
				r.fail("docs block: %v", err)
			}
		}
	}
	d.Deleted = docIDsToWords(r.docList())
	d.Live = docIDsToWords(r.docList())
	expIDs := r.docList()
	if len(expIDs) > 0 {
		d.Expires = make(map[DocID]int64, len(expIDs))
		for _, id := range expIDs {
			d.Expires[id] = r.varint()
		}
	}
	d.HasTTL = r.boolVal()
	d.HasDeletes = r.boolVal()
	d.Frozen = r.boolVal()
	d.Fields = map[string]fieldDump{}
	for _, name := range r.frontCoded() {
		var fd fieldDump
		fd.Terms, fd.TermsSparse, fd.TermOne = r.readPostings()
		fd.Prefix, fd.PrefixSparse, fd.PrefixOne = r.readPostings()
		fd.Suffix, fd.SuffixSparse, fd.SuffixOne = r.readPostings()
		fd.Ngram, fd.NgramSparse, fd.NgramOne = r.readPostings()
		fd.Unique = r.readTermDocMap()
		fd.Exists = docIDsToWords(r.docList())
		lengths := r.bitPacked()
		fd.DocLengths = make([]uint32, len(lengths))
		for i, v := range lengths {
			fd.DocLengths[i] = uint32(v)
		}
		fd.TotalTokens = r.uvarint()
		fd.Positions = r.readPositions()
		fd.ExtraTF = r.readExtraTF()
		d.Fields[name] = fd
	}
	d.NumericDense = map[string][]float64{}
	d.NumericExists = map[string][]uint64{}
	for _, name := range r.frontCoded() {
		d.NumericDense[name] = r.floatColumn()
		d.NumericExists[name] = docIDsToWords(r.docList())
	}
	for _, name := range r.frontCoded() {
		d.NumericExists[name] = docIDsToWords(r.docList())
	}
	d.StringColumns = map[string][]string{}
	for _, name := range r.frontCoded() {
		d.StringColumns[name] = r.dictStrings()
	}
	d.Strings = map[string]map[DocID]string{}
	for _, name := range r.frontCoded() {
		ids := r.docList()
		vals := r.dictStrings()
		if r.err == nil && len(vals) != len(ids) {
			r.fail("sparse strings length mismatch")
		}
		m := make(map[DocID]string, len(ids))
		for i, id := range ids {
			if i < len(vals) {
				m[id] = vals[i]
			}
		}
		d.Strings[name] = m
	}
	d.IP4 = map[string]map[DocID]uint32{}
	for _, name := range r.frontCoded() {
		ids := r.docList()
		vals := r.bitPacked()
		m := make(map[DocID]uint32, len(ids))
		for i, id := range ids {
			if i < len(vals) {
				m[id] = uint32(vals[i])
			}
		}
		d.IP4[name] = m
	}
	d.Vectors = map[string]map[DocID][]float64{}
	for _, name := range r.frontCoded() {
		ids := r.docList()
		m := make(map[DocID][]float64, len(ids))
		for _, id := range ids {
			m[id] = r.floatColumn()
		}
		d.Vectors[name] = m
	}
	if r.boolVal() {
		cb := r.bytesVal()
		if r.err == nil {
			var comp compositeDump
			if err := gob.NewDecoder(bytes.NewReader(cb)).Decode(&comp); err != nil {
				r.fail("composite block: %v", err)
			} else {
				d.Composite = &comp
			}
		}
	}
	if r.err == nil && r.off < len(r.data) {
		eb := r.bytesVal()
		if r.err == nil {
			var extras dumpExtras
			if err := gob.NewDecoder(bytes.NewReader(eb)).Decode(&extras); err != nil {
				r.fail("extras block: %v", err)
			} else {
				d.Geo, d.MultiStrings, d.MultiNums = extras.Geo, extras.MultiStrings, extras.MultiNums
				d.Compounds, d.CompoundFields = extras.Compounds, extras.CompoundFields
			}
		}
	}
	if r.err != nil {
		return nil, r.err
	}
	if r.off != len(r.data) {
		return nil, fmt.Errorf("%w: codec trailing bytes %d", ErrCorrupt, len(r.data)-r.off)
	}
	return d, nil
}

// encodePersistentCodec writes the enveloped codec format.
func encodePersistentCodec(w io.Writer, d *persistentDump) error {
	payload, err := encodeDumpCodec(d)
	if err != nil {
		return err
	}
	data, err := encodeEnvelope(codecMagic, payload)
	if err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}

func decodePersistentCodec(data []byte) (*persistentDump, error) {
	payload, err := decodeEnvelope(data, codecMagic)
	if err != nil {
		return nil, err
	}
	return decodeDumpCodec(payload)
}

// ---- Schema fingerprint + dump validation ---------------------------------

// SchemaHash is a stable fingerprint of a schema (field names + options).
func SchemaHash(schema Schema) string {
	names := make([]string, 0, len(schema.Fields))
	for name := range schema.Fields {
		names = append(names, name)
	}
	sort.Strings(names)
	h := sha256.New()
	for _, name := range names {
		opt := schema.Fields[name]
		opt.Boost = 0 // boost does not change stored layout
		b, _ := json.Marshal(opt)
		fmt.Fprintf(h, "%s=%s\n", name, b)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// validateDump checks structural invariants before a dump is restored into
// a live index, so corruption fails at load instead of panicking later.
func validateDump(d *persistentDump) error {
	if d == nil {
		return fmt.Errorf("%w: nil dump", ErrCorrupt)
	}
	if d.NextDocID == 0 {
		return fmt.Errorf("%w: nextDocID is zero", ErrCorrupt)
	}
	if len(d.DocToExt) > 0 && uint64(len(d.DocToExt)) != uint64(d.NextDocID) {
		return fmt.Errorf("%w: docToExt length %d != nextDocID %d", ErrCorrupt, len(d.DocToExt), d.NextDocID)
	}
	if len(d.DocToExt) > 0 && d.DocToExt[0] != "" {
		return fmt.Errorf("%w: docToExt[0] must be reserved empty", ErrCorrupt)
	}
	if d.Docs != nil && uint64(len(d.Docs)) > uint64(d.NextDocID) {
		return fmt.Errorf("%w: docs length exceeds nextDocID", ErrCorrupt)
	}
	checkWords := func(what string, words []uint64) error {
		for wi, word := range words {
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				if DocID(wi*64+bit) >= d.NextDocID {
					return fmt.Errorf("%w: %s contains doc %d >= nextDocID", ErrCorrupt, what, wi*64+bit)
				}
				word &^= 1 << uint(bit)
			}
		}
		return nil
	}
	if err := checkWords("live", d.Live); err != nil {
		return err
	}
	if err := checkWords("deleted", d.Deleted); err != nil {
		return err
	}
	// live ∩ deleted = ∅
	for i := 0; i < len(d.Live) && i < len(d.Deleted); i++ {
		if d.Live[i]&d.Deleted[i] != 0 {
			return fmt.Errorf("%w: doc both live and deleted", ErrCorrupt)
		}
	}
	for ext, id := range d.ExtToDoc {
		if id == 0 || id >= d.NextDocID {
			return fmt.Errorf("%w: extToDoc[%q]=%d out of range", ErrCorrupt, ext, id)
		}
		if d.DocToExt[id] != ext {
			return fmt.Errorf("%w: extToDoc[%q]=%d but docToExt=%q", ErrCorrupt, ext, id, d.DocToExt[id])
		}
	}
	for name, fd := range d.Fields {
		if _, ok := d.Config.Schema.Fields[name]; !ok && len(d.Config.Schema.Fields) > 0 {
			return fmt.Errorf("%w: field %q not in schema", ErrCorrupt, name)
		}
		for _, group := range []struct {
			dense  map[string][]uint64
			sparse map[string][]DocID
			one    map[string]DocID
		}{
			{fd.Terms, fd.TermsSparse, fd.TermOne},
			{fd.Prefix, fd.PrefixSparse, fd.PrefixOne},
			{fd.Suffix, fd.SuffixSparse, fd.SuffixOne},
			{fd.Ngram, fd.NgramSparse, fd.NgramOne},
		} {
			for term, words := range group.dense {
				if _, dup := group.one[term]; dup {
					return fmt.Errorf("%w: field %s term %q in both dense and singleton", ErrCorrupt, name, term)
				}
				if err := checkWords("posting", words); err != nil {
					return err
				}
			}
			for term, ids := range group.sparse {
				if _, dup := group.one[term]; dup {
					return fmt.Errorf("%w: field %s term %q in both sparse and singleton", ErrCorrupt, name, term)
				}
				var prev DocID
				for i, id := range ids {
					if id >= d.NextDocID || i > 0 && id <= prev {
						return fmt.Errorf("%w: field %s term %q posting out of range/order", ErrCorrupt, name, term)
					}
					prev = id
				}
			}
			for _, id := range group.one {
				if id == 0 || id >= d.NextDocID {
					return fmt.Errorf("%w: field %s singleton out of range", ErrCorrupt, name)
				}
			}
		}
		if uint64(len(fd.DocLengths)) > 2*uint64(d.NextDocID)+16 {
			return fmt.Errorf("%w: field %s docLengths too long", ErrCorrupt, name)
		}
		for term, docs := range fd.Positions {
			_ = term
			for id := range docs {
				if id >= d.NextDocID {
					return fmt.Errorf("%w: field %s positions doc out of range", ErrCorrupt, name)
				}
			}
		}
	}
	for name, col := range d.StringColumns {
		if uint64(len(col)) > 2*uint64(d.NextDocID)+16 {
			return fmt.Errorf("%w: string column %s too long", ErrCorrupt, name)
		}
	}
	for name, col := range d.NumericDense {
		if uint64(len(col)) > 2*uint64(d.NextDocID)+16 {
			return fmt.Errorf("%w: numeric column %s too long", ErrCorrupt, name)
		}
	}
	return nil
}

// restoreValidatedDump validates, restores into a temp index, runs posting
// invariants, and only then swaps state into ix (atomic-ish restore).
func restoreValidatedDump(ix *Index, d *persistentDump) error {
	if err := validateDump(d); err != nil {
		return err
	}
	cfg := d.Config
	if ix.cfg.Schema.Fields != nil {
		cfg.Schema = ix.cfg.Schema
	}
	cfg.InitialCapacity = 0
	tmp, err := New(cfg)
	if err != nil {
		return err
	}
	if err := tmp.restorePersistentDump(d); err != nil {
		_ = tmp.Close()
		return err
	}
	tmp.mu.RLock()
	err = tmp.checkPostingsLocked()
	tmp.mu.RUnlock()
	if err != nil {
		_ = tmp.Close()
		return fmt.Errorf("%w: post-restore invariants: %v", ErrCorrupt, err)
	}
	// Swap state under both locks (order: ix then tmp is safe; tmp is private).
	ix.mu.Lock()
	tmp.mu.Lock()
	ix.nextDocID, ix.extToDoc, ix.docToExt, ix.docs = tmp.nextDocID, tmp.extToDoc, tmp.docToExt, tmp.docs
	ix.deleted, ix.live, ix.expires, ix.hasTTL, ix.hasDeletes = tmp.deleted, tmp.live, tmp.expires, tmp.hasTTL, tmp.hasDeletes
	ix.fields, ix.fieldList, ix.fieldIDs = tmp.fields, tmp.fieldList, tmp.fieldIDs
	ix.termSearchFields, ix.globalSearchFields = tmp.termSearchFields, tmp.globalSearchFields
	ix.numeric, ix.numericDense, ix.numericExists = tmp.numeric, tmp.numericDense, tmp.numericExists
	ix.numSorted, ix.numDirty = tmp.numSorted, tmp.numDirty
	ix.strings, ix.mappedStrings, ix.mappedIDs = tmp.strings, tmp.mappedStrings, tmp.mappedIDs
	ix.vectors, ix.anns = tmp.vectors, tmp.anns
	ix.ip4, ix.ip4Sorted, ix.ip4Dirty = tmp.ip4, tmp.ip4Sorted, tmp.ip4Dirty
	ix.aliasColumns = tmp.aliasColumns
	ix.geo, ix.multiStrings, ix.multiNums = tmp.geo, tmp.multiStrings, tmp.multiNums
	ix.compounds, ix.compoundIndexes = tmp.compounds, tmp.compoundIndexes
	tmp.mu.Unlock()
	ix.mu.Unlock()
	// Transfer extras (frozen/composite) then drop temp registration.
	if tex := extras(tmp); tex != nil {
		ex := extras(ix)
		tex.mu.RLock()
		ex.mu.Lock()
		ex.frozen = tex.frozen
		ex.composite = tex.composite
		ex.mu.Unlock()
		tex.mu.RUnlock()
	}
	extraIndexes.Delete(tmp)
	return nil
}

// ---- Checkpoint binding ---------------------------------------------------

// CheckpointBinding ties a resume checkpoint to the exact source, schema
// and index state it was taken against. Resume on mismatch is refused.
type CheckpointBinding struct {
	SourceFingerprint string `json:"source_fingerprint,omitempty"`
	SchemaHash        string `json:"schema_hash,omitempty"`
	Generation        uint64 `json:"generation,omitempty"`
	WALSeq            uint64 `json:"wal_seq,omitempty"`
	LastSeq           uint64 `json:"last_seq"`
}

// SourceFingerprintOf derives a fingerprint from a SourceIdentity if present.
func SourceFingerprintOf(src Source) string {
	if id, ok := src.(SourceIdentity); ok {
		if s := id.ResumeIdentity(); s != "" {
			sum := sha256.Sum256([]byte(s))
			return hex.EncodeToString(sum[:])
		}
	}
	return ""
}

func (b CheckpointBinding) verifyAgainst(other CheckpointBinding) error {
	if b.SourceFingerprint != "" && other.SourceFingerprint != "" && b.SourceFingerprint != other.SourceFingerprint {
		return fmt.Errorf("%w: source fingerprint changed", ErrCheckpointMismatch)
	}
	if b.SchemaHash != "" && other.SchemaHash != "" && b.SchemaHash != other.SchemaHash {
		return fmt.Errorf("%w: schema changed", ErrCheckpointMismatch)
	}
	if b.Generation != 0 && other.Generation != 0 && b.Generation != other.Generation {
		return fmt.Errorf("%w: generation changed (%d != %d)", ErrCheckpointMismatch, b.Generation, other.Generation)
	}
	return nil
}

// BoundCheckpointStore persists CheckpointBindings (JSON, 0600, atomic).
type BoundCheckpointStore struct{ Path string }

func (s BoundCheckpointStore) loadAll() (map[string]CheckpointBinding, error) {
	b, err := os.ReadFile(s.Path)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]CheckpointBinding{}, nil
	}
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > 16<<20 {
		return nil, fmt.Errorf("%w: checkpoint file too large", ErrTooLarge)
	}
	var all map[string]CheckpointBinding
	if err := json.Unmarshal(b, &all); err != nil {
		return nil, fmt.Errorf("%w: checkpoint decode: %v", ErrCorrupt, err)
	}
	if all == nil {
		all = map[string]CheckpointBinding{}
	}
	return all, nil
}

func (s BoundCheckpointStore) LoadBinding(ctx context.Context, name string) (CheckpointBinding, bool, error) {
	if err := ctx.Err(); err != nil {
		return CheckpointBinding{}, false, err
	}
	all, err := s.loadAll()
	if err != nil {
		return CheckpointBinding{}, false, err
	}
	b, ok := all[name]
	return b, ok, nil
}

func (s BoundCheckpointStore) SaveBinding(ctx context.Context, name string, b CheckpointBinding) error {
	fileCheckpointMu.Lock()
	defer fileCheckpointMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	all, err := s.loadAll()
	if err != nil {
		return err
	}
	all[name] = b
	data, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		return err
	}
	return writeCheckpoint(ctx, s.Path, data)
}

// CheckpointStore interface adapters (seq-only view of the binding).
func (s BoundCheckpointStore) Load(ctx context.Context, name string) (uint64, error) {
	b, _, err := s.LoadBinding(ctx, name)
	return b.LastSeq, err
}
func (s BoundCheckpointStore) Save(ctx context.Context, name string, seq uint64) error {
	b, _, _ := s.LoadBinding(ctx, name)
	b.LastSeq = seq
	return s.SaveBinding(ctx, name, b)
}
func (s BoundCheckpointStore) Reset(ctx context.Context, name string) error {
	fileCheckpointMu.Lock()
	defer fileCheckpointMu.Unlock()
	all, err := s.loadAll()
	if err != nil {
		return err
	}
	delete(all, name)
	data, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		return err
	}
	return writeCheckpoint(ctx, s.Path, data)
}

// ---- WAL: strict replay + guarded truncate --------------------------------

// WALReplayReport surfaces what replay did instead of silently skipping.
type WALReplayReport struct {
	Applied      uint64
	SkippedOld   uint64 // seq <= snapshot seq
	Corrupt      uint64 // malformed / CRC mismatch / CRC=0 legacy / apply error
	CorruptLines []int
	LastSeq      uint64
}

// ReplayWALStrict replays a WAL counting corrupt records. In strict mode
// (default unless legacyAllowed) the first corrupt record is an error and
// walSeq does not advance past it. CRC=0 legacy records are corrupt unless
// legacyAllowed. This is the safe replacement for Index.ReplayWAL.
func (ix *Index) ReplayWALStrict(path string, legacyAllowed bool) (WALReplayReport, error) {
	var rep WALReplayReport
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return rep, nil
	}
	if err != nil {
		return rep, err
	}
	defer f.Close()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.closed {
		return rep, ErrClosed
	}
	snapshotSeq := ix.walSeq
	var previous uint64
	rd := bufio.NewReaderSize(f, 64<<10)
	lineNo := 0
	corrupt := func(reason string) error {
		rep.Corrupt++
		rep.CorruptLines = append(rep.CorruptLines, lineNo)
		if ex := extras(ix); ex != nil {
			ex.mu.Lock()
			ex.walCorrupt++
			ex.mu.Unlock()
		}
		if !legacyAllowed {
			return fmt.Errorf("%w: wal replay %s:%d: %s", ErrCorrupt, path, lineNo, reason)
		}
		return nil
	}
	for {
		line, readErr := rd.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			lineNo++
			if int64(len(line)) > MaxSnapshotFileBytes {
				if err := corrupt("record too large"); err != nil {
					return rep, err
				}
			} else {
				var r walRecord
				dec := json.NewDecoder(bytes.NewReader(line))
				dec.UseNumber()
				switch {
				case dec.Decode(&r) != nil || !json.Valid(line):
					if err := corrupt("malformed record"); err != nil {
						return rep, err
					}
				case r.CRC == 0 && !legacyAllowed:
					if err := corrupt("legacy record without CRC"); err != nil {
						return rep, err
					}
				case r.CRC != 0 && walCRC(r) != r.CRC:
					if err := corrupt("checksum mismatch"); err != nil {
						return rep, err
					}
				case r.Seq > 0 && previous >= r.Seq && r.Seq > snapshotSeq:
					if err := corrupt("sequence out of order"); err != nil {
						return rep, err
					}
				default:
					previous = r.Seq
					if r.Seq > 0 && r.Seq <= snapshotSeq {
						rep.SkippedOld++
						break
					}
					var applyErr error
					switch r.Op {
					case "upsert":
						applyErr = ix.upsertLocked(r.ID, r.Doc, false)
					case "row":
						applyErr = ix.applyRecordLocked(&SourceRecord{ID: r.ID, Values: r.Values}, false)
					case "delete":
						applyErr = ix.deleteLocked(r.ID, false)
					default:
						applyErr = errors.New("unknown operation")
					}
					if applyErr != nil {
						if err := corrupt("apply: " + applyErr.Error()); err != nil {
							return rep, err
						}
					} else {
						rep.Applied++
						ix.replayed++
						if r.Seq > ix.walSeq {
							ix.walSeq = r.Seq
						}
					}
				}
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return rep, readErr
		}
	}
	rep.LastSeq = ix.walSeq
	return rep, nil
}

// MarkSnapshotSeq records that a durable snapshot covers WAL seq.
func (ix *Index) MarkSnapshotSeq(seq uint64) {
	ex := extras(ix)
	ex.mu.Lock()
	if seq > ex.snapshotSeq {
		ex.snapshotSeq = seq
	}
	ex.mu.Unlock()
}

// SnapshotSeq returns the WAL seq covered by the last durable snapshot.
func (ix *Index) SnapshotSeq() uint64 {
	ex := extras(ix)
	ex.mu.RLock()
	defer ex.mu.RUnlock()
	return ex.snapshotSeq
}

// WALCorruptCount returns corrupt WAL records seen by strict replay.
func (ix *Index) WALCorruptCount() uint64 {
	ex := extras(ix)
	ex.mu.RLock()
	defer ex.mu.RUnlock()
	return ex.walCorrupt
}

// TruncateWALGuarded truncates the WAL only when a durable snapshot covers
// snapshotSeq >= current walSeq (or the caller passes the covered seq).
// It fsyncs file+dir and never leaves a poisoned handle on failure.
func (ix *Index) TruncateWALGuarded(coveredSeq uint64) error {
	ix.snapshotMu.Lock()
	defer ix.snapshotMu.Unlock()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.cfg.WALPath == "" {
		return nil
	}
	if coveredSeq == 0 {
		if ex := extras(ix); ex != nil {
			ex.mu.RLock()
			coveredSeq = ex.snapshotSeq
			ex.mu.RUnlock()
		}
	}
	if coveredSeq < ix.walSeq {
		return fmt.Errorf("%w: refusing to truncate WAL at seq %d; snapshot covers only %d", ErrCorrupt, ix.walSeq, coveredSeq)
	}
	if ix.wal != nil {
		if err := ix.wal.Close(); err != nil {
			ix.wal = nil
			return fmt.Errorf("close WAL before truncate: %w", err)
		}
		ix.wal = nil
	}
	f, err := os.OpenFile(ix.cfg.WALPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		ix.wal = nil // never retain a closed/poisoned handle
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		ix.wal = nil
		return err
	}
	ix.wal = f
	return syncDir(filepath.Dir(ix.cfg.WALPath))
}

// WALSeq returns the current WAL sequence.
func (ix *Index) WALSeq() uint64 {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.walSeq
}

var _ = crc32.ChecksumIEEE

// ---- Backup / retention / rollback / migration ----------------------------

// BackupManifest describes a copied generation backup.
type BackupManifest struct {
	IndexID    string            `json:"index_id"`
	Generation uint64            `json:"generation"`
	CreatedAt  time.Time         `json:"created_at"`
	Format     string            `json:"format"`
	Files      map[string]string `json:"files"` // name -> sha256
	Source     string            `json:"source"`
}

// payloadFileName returns the payload file for a manifest format.
func payloadFileName(format string) string {
	if format == string(LayoutMMapParts) || format == string(LayoutMMapParts)+"+lxcs" {
		return "segment.dat"
	}
	return "index.gob"
}

// generationFiles lists files that belong to a generation (for checksums).
func generationFiles(genDir string) ([]string, error) {
	ents, err := os.ReadDir(genDir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range ents {
		if e.IsDir() {
			continue
		}
		if strings.HasSuffix(e.Name(), ".tmp") {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names, nil
}

// checksumGenerationFiles hashes every file in a generation directory.
func checksumGenerationFiles(genDir string) (map[string]string, error) {
	names, err := generationFiles(genDir)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, name := range names {
		sum, err := ChecksumFile(filepath.Join(genDir, name))
		if err != nil {
			return nil, err
		}
		out[name] = sum
	}
	return out, nil
}

func copyFileSynced(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// BackupIndex copies the current generation of an index to destDir with a
// checksum manifest, verifying payload checksums before and after copy.
func BackupIndex(ctx context.Context, root, indexID, destDir string) (BackupManifest, error) {
	base, err := storeIndexDir(root, indexID)
	if err != nil {
		return BackupManifest{}, err
	}
	cur, err := os.ReadFile(filepath.Join(base, "CURRENT"))
	if err != nil {
		return BackupManifest{}, fmt.Errorf("%w: read CURRENT: %v", ErrNotFound, err)
	}
	genName := strings.TrimSpace(string(cur))
	if err := validateGenerationName(genName); err != nil {
		return BackupManifest{}, err
	}
	genDir, err := containedJoin(base, genName)
	if err != nil {
		return BackupManifest{}, err
	}
	mb, err := os.ReadFile(filepath.Join(genDir, "manifest.json"))
	if err != nil {
		return BackupManifest{}, err
	}
	var man PersistentManifest
	if err := json.Unmarshal(mb, &man); err != nil {
		return BackupManifest{}, fmt.Errorf("%w: manifest decode: %v", ErrCorrupt, err)
	}
	man.Path = genDir
	if err := verifyPayload(man); err != nil {
		return BackupManifest{}, err
	}
	if err := mkdirAllPrivate(destDir); err != nil {
		return BackupManifest{}, err
	}
	files, err := generationFiles(genDir)
	if err != nil {
		return BackupManifest{}, err
	}
	backup := BackupManifest{IndexID: cleanIndexID(indexID), Generation: man.Generation, CreatedAt: time.Now().UTC(), Format: man.Format, Files: map[string]string{}, Source: genDir}
	for _, name := range files {
		if err := ctx.Err(); err != nil {
			return BackupManifest{}, err
		}
		if err := copyFileSynced(filepath.Join(genDir, name), filepath.Join(destDir, name)); err != nil {
			return BackupManifest{}, err
		}
		sum, err := ChecksumFile(filepath.Join(destDir, name))
		if err != nil {
			return BackupManifest{}, err
		}
		backup.Files[name] = sum
	}
	data, err := json.MarshalIndent(backup, "", "  ")
	if err != nil {
		return BackupManifest{}, err
	}
	if err := writeSyncedFile(filepath.Join(destDir, "backup-manifest.json"), data, 0o600); err != nil {
		return BackupManifest{}, err
	}
	return backup, syncDir(destDir)
}

// RestoreBackup verifies a backup directory against its checksum manifest
// and installs it as a new generation, atomically advancing CURRENT.
// The previous generation is retained (rollback via RollbackGeneration).
func RestoreBackup(ctx context.Context, root, indexID, backupDir string) (PersistentManifest, error) {
	base, err := storeIndexDir(root, indexID)
	if err != nil {
		return PersistentManifest{}, err
	}
	data, err := os.ReadFile(filepath.Join(backupDir, "backup-manifest.json"))
	if err != nil {
		return PersistentManifest{}, err
	}
	var backup BackupManifest
	if err := json.Unmarshal(data, &backup); err != nil {
		return PersistentManifest{}, fmt.Errorf("%w: backup manifest: %v", ErrCorrupt, err)
	}
	for name, want := range backup.Files {
		if filepath.Base(name) != name {
			return PersistentManifest{}, fmt.Errorf("%w: backup file %q", ErrPathEscape, name)
		}
		got, err := ChecksumFile(filepath.Join(backupDir, name))
		if err != nil {
			return PersistentManifest{}, err
		}
		if got != want {
			return PersistentManifest{}, fmt.Errorf("%w: backup file %s checksum mismatch", ErrCorrupt, name)
		}
	}
	if err := mkdirAllPrivate(base); err != nil {
		return PersistentManifest{}, err
	}
	unlock := lockSave(base)
	defer unlock()
	gen, genDir, err := createGenerationDir(base)
	if err != nil {
		return PersistentManifest{}, err
	}
	cleanup := func(err error) (PersistentManifest, error) {
		_ = safeRemoveAllContained(base, genDir)
		return PersistentManifest{}, err
	}
	for name := range backup.Files {
		if err := ctx.Err(); err != nil {
			return cleanup(err)
		}
		if err := copyFileSynced(filepath.Join(backupDir, name), filepath.Join(genDir, name)); err != nil {
			return cleanup(err)
		}
	}
	// Rewrite manifest with the new generation identity.
	mb, err := os.ReadFile(filepath.Join(genDir, "manifest.json"))
	if err != nil {
		return cleanup(err)
	}
	var man PersistentManifest
	if err := json.Unmarshal(mb, &man); err != nil {
		return cleanup(fmt.Errorf("%w: manifest decode: %v", ErrCorrupt, err))
	}
	man.Generation = gen
	man.IndexID = cleanIndexID(indexID)
	man.Path = genDir
	man.CreatedAt = time.Now().UTC()
	if man.Files == nil {
		man.Files, _ = checksumGenerationFiles(genDir)
		delete(man.Files, "manifest.json")
	}
	mb, err = json.MarshalIndent(man, "", "  ")
	if err != nil {
		return cleanup(err)
	}
	if err := writeSyncedFile(filepath.Join(genDir, "manifest.json"), mb, 0o600); err != nil {
		return cleanup(err)
	}
	if err := syncDir(genDir); err != nil {
		return cleanup(err)
	}
	if err := verifyPayload(man); err != nil {
		return cleanup(err)
	}
	if err := replaceCurrentPointer(base, filepath.Base(genDir)); err != nil {
		return cleanup(err)
	}
	return man, syncDir(base)
}

// RollbackGeneration atomically points CURRENT at an existing generation
// after verifying its payload checksum.
func RollbackGeneration(ctx context.Context, root, indexID string, generation uint64) (PersistentManifest, error) {
	base, err := storeIndexDir(root, indexID)
	if err != nil {
		return PersistentManifest{}, err
	}
	genDir, err := generationDirFor(root, indexID, generation)
	if err != nil {
		return PersistentManifest{}, err
	}
	mb, err := os.ReadFile(filepath.Join(genDir, "manifest.json"))
	if err != nil {
		return PersistentManifest{}, fmt.Errorf("%w: generation %d manifest: %v", ErrNotFound, generation, err)
	}
	var man PersistentManifest
	if err := json.Unmarshal(mb, &man); err != nil {
		return PersistentManifest{}, fmt.Errorf("%w: manifest decode: %v", ErrCorrupt, err)
	}
	man.Path = genDir // derived, never trusted from disk
	if man.Generation != generation {
		return PersistentManifest{}, fmt.Errorf("%w: manifest generation %d != requested %d", ErrCorrupt, man.Generation, generation)
	}
	if err := verifyPayload(man); err != nil {
		return PersistentManifest{}, err
	}
	unlock := lockSave(base)
	defer unlock()
	if err := replaceCurrentPointer(base, filepath.Base(genDir)); err != nil {
		return PersistentManifest{}, err
	}
	return man, syncDir(base)
}

// RetainGenerations applies a retention policy to either store layout.
// It never removes CURRENT, derives paths (never trusts manifest.Path),
// validates before deleting, and fsyncs the base dir afterwards.
func RetainGenerations(ctx context.Context, root, indexID string, policy GenerationPolicy) ([]string, error) {
	if policy.KeepLast <= 0 {
		policy.KeepLast = 2
	}
	base, err := storeIndexDir(root, indexID)
	if err != nil {
		return nil, err
	}
	ents, err := os.ReadDir(base)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	curBytes, _ := os.ReadFile(filepath.Join(base, "CURRENT"))
	currentName := strings.TrimSpace(string(curBytes))
	type genInfo struct {
		name string
		gen  uint64
		man  PersistentManifest
		ok   bool
	}
	var gens []genInfo
	for _, e := range ents {
		if !e.IsDir() || validateGenerationName(e.Name()) != nil {
			continue
		}
		gi := genInfo{name: e.Name()}
		fmt.Sscanf(strings.TrimPrefix(e.Name(), "generation-"), "%d", &gi.gen)
		if b, err := os.ReadFile(filepath.Join(base, e.Name(), "manifest.json")); err == nil {
			if json.Unmarshal(b, &gi.man) == nil {
				gi.ok = true
				gi.man.Path = filepath.Join(base, e.Name())
			}
		}
		gens = append(gens, gi)
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i].gen > gens[j].gen })
	now := time.Now()
	var removed []string
	for i, g := range gens {
		if err := ctx.Err(); err != nil {
			return removed, err
		}
		if g.name == currentName || i < policy.KeepLast {
			continue
		}
		if !g.ok && !policy.DeleteDangling {
			continue // dangling/corrupt manifest: keep unless policy says delete
		}
		if policy.MaxAge > 0 && g.ok && now.Sub(g.man.CreatedAt) < policy.MaxAge {
			continue
		}
		target := filepath.Join(base, g.name) // derived from directory listing
		if err := safeRemoveAllContained(base, target); err != nil {
			return removed, err
		}
		removed = append(removed, target)
	}
	if len(removed) > 0 {
		if err := syncDir(base); err != nil {
			return removed, err
		}
	}
	return removed, nil
}

// RepairFromSource rebuilds an index from a source into a fresh generation
// when the stored payload is corrupt (RepairPersistentIndex cannot).
func RepairFromSource(ctx context.Context, store PersistentStore, indexID string, cfg Config, src Source, opt BulkOptions) (PersistentManifest, BulkStats, error) {
	ix, err := New(cfg)
	if err != nil {
		return PersistentManifest{}, BulkStats{}, err
	}
	defer ix.Close()
	stats, err := ix.IndexFrom(ctx, src, opt)
	if err != nil {
		return PersistentManifest{}, stats, err
	}
	if err := ix.Flush(); err != nil {
		return PersistentManifest{}, stats, err
	}
	man, err := store.SaveIndex(ctx, indexID, ix)
	return man, stats, err
}

// MigrateGeneration loads the current generation (any readable format,
// including legacy with opt-in) and re-saves it in the current codec
// format. Returns the new manifest.
func MigrateGeneration(ctx context.Context, root, indexID string, cfg Config, allowLegacy bool) (PersistentManifest, error) {
	if allowLegacy {
		AllowLegacyUnchecksummed.Store(true)
		defer AllowLegacyUnchecksummed.Store(false)
	}
	store := FileSegmentStore{Root: root}
	ix, _, err := store.LoadIndex(ctx, indexID, cfg)
	if err != nil {
		// Try mapped layout.
		mstore := FileMMapSegmentStore{Root: root}
		ix, _, err = mstore.LoadIndex(ctx, indexID, cfg)
		if err != nil {
			return PersistentManifest{}, err
		}
	}
	defer ix.Close()
	return store.SaveIndex(ctx, indexID, ix)
}

// FormatVersionOf reports a manifest format's codec version (0 = legacy).
func FormatVersionOf(format string) int {
	switch format {
	case FormatCodecV1:
		return 1
	case string(LayoutMMapParts):
		return 1
	default:
		return 0
	}
}

// ---- Enveloped snapshot (replacement for JSON snapshot v3) ----------------
//
// Index.SaveSnapshot/LoadSnapshot live in index.go (core-owned) and still
// write checksum-less JSON. These are the hardened equivalents; core should
// switch SaveSnapshot/LoadSnapshot to delegate here.

type envelopedSnapshot struct {
	WALSeq uint64
	Dump   *persistentDump
}

// SaveSnapshotEnveloped writes a checksummed codec snapshot atomically and
// records the covered WAL seq for guarded truncation.
func (ix *Index) SaveSnapshotEnveloped(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ix.snapshotMu.Lock()
	defer ix.snapshotMu.Unlock()
	ix.mu.RLock()
	dump, err := ix.persistentDumpLocked()
	walSeq := ix.walSeq
	ix.mu.RUnlock()
	if err != nil {
		return err
	}
	payload, err := encodeDumpCodec(dump)
	if err != nil {
		return err
	}
	// Prefix WAL seq as uvarint before codec payload.
	var buf bytes.Buffer
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], walSeq)
	buf.Write(tmp[:n])
	buf.Write(payload)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := writeEnvelopeFile(path, snapshotMagic, buf.Bytes()); err != nil {
		return err
	}
	ix.MarkSnapshotSeq(walSeq)
	return nil
}

// LoadSnapshotEnveloped validates and atomically restores an enveloped
// snapshot. Legacy JSON snapshots are refused unless legacyAllowed.
func (ix *Index) LoadSnapshotEnveloped(ctx context.Context, path string, legacyAllowed bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := readFileBounded(path, MaxSnapshotFileBytes)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(data) < 4 || string(data[:4]) != snapshotMagic {
		if !legacyAllowed {
			return fmt.Errorf("%w: snapshot has no checksum envelope; pass legacyAllowed only for migration", ErrLegacyFormat)
		}
		return ix.loadSnapshotJSON(path)
	}
	payload, err := decodeEnvelope(data, snapshotMagic)
	if err != nil {
		return err
	}
	walSeq, n := binary.Uvarint(payload)
	if n <= 0 {
		return fmt.Errorf("%w: snapshot wal seq", ErrCorrupt)
	}
	dump, err := decodeDumpCodec(payload[n:])
	if err != nil {
		return err
	}
	if err := restoreValidatedDump(ix, dump); err != nil {
		return err
	}
	ix.mu.Lock()
	if walSeq > ix.walSeq {
		ix.walSeq = walSeq
	}
	ix.mu.Unlock()
	ix.MarkSnapshotSeq(walSeq)
	return nil
}

// ShutdownIndexes flushes and safely closes indexes (graceful shutdown).
// Manager-level shutdown in multi.go should call this for every index.
func ShutdownIndexes(ctx context.Context, indexes ...*Index) error {
	var errs []error
	for _, ix := range indexes {
		if ix == nil {
			continue
		}
		if err := ix.CloseIndexSafely(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
