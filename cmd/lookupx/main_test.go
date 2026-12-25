package main

import (
	lookup "github.com/oarkflow/lookupx/pkg"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestFitTerminalLineTruncatesVisibleWidthOnly(t *testing.T) {
	colored := "\033[36m|\033[0m  idx  1,234 rows seen"
	visibleLen := func(s string) int {
		n := 0
		for i := 0; i < len(s); {
			if s[i] == 0x1b {
				if end := strings.IndexByte(s[i:], 'm'); end >= 0 {
					i += end + 1
					continue
				}
			}
			_, size := utf8.DecodeRuneInString(s[i:])
			n++
			i += size
		}
		return n
	}
	if got := fitTerminalLine(colored, 200); got != colored {
		t.Fatalf("line narrower than width must be unchanged, got %q", got)
	}
	for _, width := range []int{2, 5, 10, 20} {
		got := fitTerminalLine(colored, width)
		if v := visibleLen(got); v > width-1 {
			t.Fatalf("width=%d: visible length %d exceeds limit %d, line=%q", width, v, width-1, got)
		}
		if !strings.HasSuffix(got, "\033[0m") {
			t.Fatalf("width=%d: truncated line must still reset color, got %q", width, got)
		}
	}
}

func TestCleanupPreservesPublishedAndResumablePartitions(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"catalog-bactive-p000000", "catalog-bresume-p000000", "catalog-b000000000000000000000abc-p000000", "other-bkeep-p000000", "catalog-business-p000000", "catalog-b000000000000000000000def-p000000"} {
		if err := os.MkdirAll(filepath.Join(root, name), 0755); err != nil {
			t.Fatal(err)
		}
	}
	catalog := filepath.Join(root, "catalog", "partitions.json")
	published := lookup.PartitionDataset{BuildID: "active", Complete: true, Generations: []lookup.PersistentManifest{{IndexID: "catalog-bactive-p000000"}}}
	if err := published.Save(catalog); err != nil {
		t.Fatal(err)
	}
	progress := lookup.PartitionDataset{BuildID: "resume", Fingerprint: "stable-source", Generations: []lookup.PersistentManifest{{IndexID: "catalog-bresume-p000000"}}}
	if err := progress.Save(catalog + ".progress.json"); err != nil {
		t.Fatal(err)
	}
	previous := lookup.PartitionDataset{BuildID: "000000000000000000000def", Complete: true, Generations: []lookup.PersistentManifest{{IndexID: "catalog-b000000000000000000000def-p000000"}}}
	if err := previous.Save(catalog + ".previous"); err != nil {
		t.Fatal(err)
	}
	removed, err := lookup.CleanupUnreferencedPartitionBuilds(root, "catalog")
	if err != nil || removed != 1 {
		t.Fatalf("removed=%d err=%v", removed, err)
	}
	for _, name := range []string{"catalog-bactive-p000000", "catalog-bresume-p000000", "other-bkeep-p000000", "catalog-business-p000000", "catalog-b000000000000000000000def-p000000"} {
		if _, err := os.Stat(filepath.Join(root, name)); err != nil {
			t.Fatalf("deleted referenced partition %s: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "catalog-b000000000000000000000abc-p000000")); !os.IsNotExist(err) {
		t.Fatalf("orphan still exists: %v", err)
	}
}
