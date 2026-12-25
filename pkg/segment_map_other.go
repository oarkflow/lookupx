//go:build !unix

package lookupx

import "os"

const segmentMappingUsesOS = false

func mapSegmentFile(path string) ([]byte, func() error, error) {
	data, err := os.ReadFile(path)
	return data, func() error { return nil }, err
}

// acquireFileLock fallback (non-unix): exclusive-create lock file.
// Weaker than flock (stale lock after crash must be removed manually),
// but still fails fast instead of silently sharing a data directory.
func acquireFileLock(path string) (func() error, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		if os.IsExist(err) {
			return nil, ErrLocked
		}
		return nil, err
	}
	_ = f.Close()
	return func() error { return os.Remove(path) }, nil
}
