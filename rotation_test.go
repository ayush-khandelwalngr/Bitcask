package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Uses seed, mustGet and mustPut from bitcask_test.go.
// Note: do not reopen a directory with several segments until recovery across
// segments exists. These tests stay within a single open DB.

func openRotating(t *testing.T, opts Options) (*DB, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	db, err := OpenWithOptions(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db, dir
}

// statSize returns the size of one segment file.
func statSize(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

func segmentCount(t *testing.T, dir string) int {
	t.Helper()
	ids, err := listSegmentIds(dir)
	if err != nil {
		t.Fatal(err)
	}
	return len(ids)
}

func TestRotationExactSizes(t *testing.T) {
	db, dir := openRotating(t, Options{MaxSegmentSize: 60})
	seed(t, db) // records of 30, 29 and 38 bytes

	// 30 + 29 = 59 fits in 60. The third record (38) would reach 97, so it rotates.
	if got := statSize(t, segmentPath(dir, 1)); got != 59 {
		t.Fatalf("segment 1 = %d bytes, want 59", got)
	}
	if got := statSize(t, segmentPath(dir, 2)); got != 38 {
		t.Fatalf("segment 2 = %d bytes, want 38", got)
	}
	if n := segmentCount(t, dir); n != 2 {
		t.Fatalf("segments = %d, want 2", n)
	}
	mustGet(t, db, "name", "ayush")
	mustGet(t, db, "city", "agra")
	mustGet(t, db, "surname", "khandelwal")
}

func TestRotationManyKeys(t *testing.T) {
	db, dir := openRotating(t, Options{MaxSegmentSize: 100})

	const n = 30
	for i := 0; i < n; i++ {
		mustPut(t, db, fmt.Sprintf("key-%02d", i), fmt.Sprintf("value-%02d", i))
	}
	if got := segmentCount(t, dir); got < 3 {
		t.Fatalf("expected several segments, got %d", got)
	}
	for i := 0; i < n; i++ {
		mustGet(t, db, fmt.Sprintf("key-%02d", i), fmt.Sprintf("value-%02d", i))
	}
}

func TestRotationOverwriteAndDeleteAcrossSegments(t *testing.T) {
	db, _ := openRotating(t, Options{MaxSegmentSize: 60})

	mustPut(t, db, "name", "ayush")   // segment 1
	mustPut(t, db, "city", "agra")    // segment 1
	mustPut(t, db, "name", "ayush k") // rotates, lands in segment 2
	mustGet(t, db, "name", "ayush k")
	mustGet(t, db, "city", "agra")

	if err := db.Delete("city"); err != nil { // tombstone in a later segment
		t.Fatal(err)
	}
	mustBeMissing(t, db, "city")
	mustGet(t, db, "name", "ayush k")
}

func TestRotationLargeRecord(t *testing.T) {
	db, dir := openRotating(t, Options{MaxSegmentSize: 50})

	big := strings.Repeat("x", 200) // record is 21 + 3 + 200 = 224 bytes, over the limit
	mustPut(t, db, "big", big)
	if n := segmentCount(t, dir); n != 1 {
		t.Fatalf("an oversized first record must not rotate: segments = %d, want 1", n)
	}
	if got := statSize(t, segmentPath(dir, 1)); got != 224 {
		t.Fatalf("segment 1 = %d bytes, want 224", got)
	}

	mustPut(t, db, "k", "v") // active segment is non-empty and over the limit, so this rotates
	if n := segmentCount(t, dir); n != 2 {
		t.Fatalf("segments = %d, want 2 (and no empty ones)", n)
	}
	mustGet(t, db, "big", big)
	mustGet(t, db, "k", "v")
}

func TestConcurrentRotation(t *testing.T) {
	db, _ := openRotating(t, Options{
		MaxSegmentSize: 200,
		SyncPolicy:     SyncInterval,
		SyncInterval:   time.Millisecond, // the sync loop runs while segments rotate
	})

	var wg sync.WaitGroup
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("k%d", i%20)
				switch i % 3 {
				case 0:
					if err := db.Put(key, fmt.Sprintf("v-%d-%d", g, i)); err != nil {
						t.Error(err)
					}
				case 1:
					if _, err := db.Get(key); err != nil && !errors.Is(err, ErrNotFound) {
						t.Error(err)
					}
				case 2:
					if err := db.Delete(key); err != nil && !errors.Is(err, ErrNotFound) {
						t.Error(err)
					}
				}
			}
		}(g)
	}
	wg.Wait()

	// Every key still in the index must be readable from whichever segment holds it.
	db.mu.RLock()
	keys := make([]string, 0, len(db.index))
	for k := range db.index {
		keys = append(keys, k)
	}
	db.mu.RUnlock()
	for _, k := range keys {
		if _, err := db.Get(k); err != nil {
			t.Fatalf("Get(%q) after concurrent rotation: %v", k, err)
		}
	}
}
