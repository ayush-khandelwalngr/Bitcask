package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func openPath(t *testing.T, path string) *DB {
	t.Helper()
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func openTemp(t *testing.T) (*DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.log")
	return openPath(t, path), path
}

func reopen(t *testing.T, db *DB, path string) *DB {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return openPath(t, path)
}

func mustPut(t *testing.T, db *DB, k, v string) {
	t.Helper()
	if err := db.Put(k, v); err != nil {
		t.Fatalf("Put(%q): %v", k, err)
	}
}

func mustGet(t *testing.T, db *DB, k, want string) {
	t.Helper()
	got, err := db.Get(k)
	if err != nil {
		t.Fatalf("Get(%q): %v", k, err)
	}
	if got != want {
		t.Fatalf("Get(%q) = %q, want %q", k, got, want)
	}
}

func mustBeMissing(t *testing.T, db *DB, k string) {
	t.Helper()
	if _, err := db.Get(k); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(%q) error = %v, want ErrNotFound", k, err)
	}
}

// fileSize returns the total size of all segment files in dir.
func fileSize(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".log" {
			continue
		}
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		total += info.Size()
	}
	return total
}

// seed writes the three-key example: records of 30, 29 and 38 bytes, 97 total.
func seed(t *testing.T, db *DB) {
	t.Helper()
	mustPut(t, db, "name", "ayush")
	mustPut(t, db, "city", "agra")
	mustPut(t, db, "surname", "khandelwal")
}

func TestPutGet(t *testing.T) {
	db, path := openTemp(t)
	seed(t, db)
	mustGet(t, db, "name", "ayush")
	mustGet(t, db, "city", "agra")
	mustGet(t, db, "surname", "khandelwal")
	mustBeMissing(t, db, "nope")
	if got := fileSize(t, path); got != 97 {
		t.Fatalf("file size = %d, want 97", got)
	}
}

func TestOverwrite(t *testing.T) {
	db, path := openTemp(t)
	mustPut(t, db, "name", "ayush")
	mustPut(t, db, "name", "ayush k")
	mustGet(t, db, "name", "ayush k")
	// 30 + 32: the old record stays in the file as garbage.
	if got := fileSize(t, path); got != 62 {
		t.Fatalf("file size = %d, want 62", got)
	}
}

func TestDelete(t *testing.T) {
	db, path := openTemp(t)
	seed(t, db)
	if err := db.Delete("city"); err != nil {
		t.Fatal(err)
	}
	mustBeMissing(t, db, "city")
	// 97 + tombstone (21 header + 4 key bytes)
	if got := fileSize(t, path); got != 122 {
		t.Fatalf("file size = %d, want 122", got)
	}
	if err := db.Delete("city"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second Delete error = %v, want ErrNotFound", err)
	}
	if got := fileSize(t, path); got != 122 {
		t.Fatalf("failed Delete must not write; size = %d, want 122", got)
	}
}

func TestEmptyValue(t *testing.T) {
	db, path := openTemp(t)
	mustPut(t, db, "k", "")
	mustGet(t, db, "k", "")
	db = reopen(t, db, path)
	mustGet(t, db, "k", "")
}

func TestRestart(t *testing.T) {
	db, path := openTemp(t)
	seed(t, db)
	db = reopen(t, db, path)
	mustGet(t, db, "name", "ayush")
	mustGet(t, db, "city", "agra")
	mustGet(t, db, "surname", "khandelwal")
	if got := fileSize(t, path); got != 97 {
		t.Fatalf("reopen must not change the file; size = %d, want 97", got)
	}
}

func TestDeleteSurvivesRestart(t *testing.T) {
	db, path := openTemp(t)
	seed(t, db)
	if err := db.Delete("city"); err != nil {
		t.Fatal(err)
	}
	db = reopen(t, db, path)
	mustBeMissing(t, db, "city")
	mustGet(t, db, "name", "ayush")
	mustGet(t, db, "surname", "khandelwal")
}

func TestOverwriteWinsAfterRestart(t *testing.T) {
	db, path := openTemp(t)
	mustPut(t, db, "name", "ayush")
	mustPut(t, db, "name", "ayush k")
	db = reopen(t, db, path)
	mustGet(t, db, "name", "ayush k")
}

func TestPutAfterDeleteAfterRestart(t *testing.T) {
	db, path := openTemp(t)
	mustPut(t, db, "k", "v1")
	if err := db.Delete("k"); err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "k", "v2")
	db = reopen(t, db, path)
	mustGet(t, db, "k", "v2")
}

func TestTornTail(t *testing.T) {
	db, path := openTemp(t)
	seed(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(segmentPath(path, 1), 97-5); err != nil {
		t.Fatal(err)
	}

	db = openPath(t, path)
	mustGet(t, db, "name", "ayush")
	mustGet(t, db, "city", "agra")
	mustBeMissing(t, db, "surname")
	if got := fileSize(t, path); got != 59 {
		t.Fatalf("torn tail should be truncated to 59, got %d", got)
	}

	// New writes must land at the truncated end, not at the old end.
	mustPut(t, db, "surname", "khandelwal")
	db = reopen(t, db, path)
	mustGet(t, db, "surname", "khandelwal")
	mustGet(t, db, "name", "ayush")
}

func TestCorruptByte(t *testing.T) {
	db, path := openTemp(t)
	seed(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	f, err := os.OpenFile(segmentPath(path, 1), os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, 40); err != nil { // inside the second record (30..58)
		t.Fatal(err)
	}
	b[0] ^= 0xFF
	if _, err := f.WriteAt(b, 40); err != nil {
		t.Fatal(err)
	}
	f.Close()

	db = openPath(t, path)
	mustGet(t, db, "name", "ayush")
	mustBeMissing(t, db, "city")
	mustBeMissing(t, db, "surname") // dropped too: replay stops at the first bad record
	if got := fileSize(t, path); got != 30 {
		t.Fatalf("file should be truncated to 30, got %d", got)
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	cases := []*Record{
		{timestamp: 123456789, key: []byte("name"), value: []byte("ayush")},
		{timestamp: 42, key: []byte("city"), tombstone: true},
		{timestamp: 7, key: []byte("k"), value: []byte{}},
	}
	for _, in := range cases {
		buf := in.Encode()
		if want := headerSize + len(in.key) + len(in.value); len(buf) != want {
			t.Fatalf("encoded length = %d, want %d", len(buf), want)
		}
		out, err := DecodeRecord(buf)
		if err != nil {
			t.Fatalf("decode %q: %v", in.key, err)
		}
		if out.timestamp != in.timestamp || out.tombstone != in.tombstone ||
			string(out.key) != string(in.key) || string(out.value) != string(in.value) {
			t.Fatalf("round trip mismatch: got %+v, want %+v", out, in)
		}
	}
}

func TestDecodeTruncatedInput(t *testing.T) {
	buf := (&Record{timestamp: 1, key: []byte("name"), value: []byte("ayush")}).Encode()
	for n := 0; n < len(buf); n++ {
		if _, err := DecodeRecord(buf[:n]); err == nil {
			t.Fatalf("decoding %d of %d bytes should fail", n, len(buf))
		}
	}
}

func TestDecodeDetectsAnyFlippedByte(t *testing.T) {
	orig := (&Record{timestamp: 1, key: []byte("name"), value: []byte("ayush")}).Encode()
	for i := 0; i < len(orig); i++ {
		buf := append([]byte(nil), orig...)
		buf[i] ^= 0xFF
		if _, err := DecodeRecord(buf); err == nil {
			t.Fatalf("flipping byte %d went undetected", i)
		}
	}
}

func TestDecodeHugeLengths(t *testing.T) {
	hdr := make([]byte, headerSize)
	hdr[12], hdr[13], hdr[14], hdr[15] = 0xFF, 0xFF, 0xFF, 0xFF
	hdr[16], hdr[17], hdr[18], hdr[19] = 0xFF, 0xFF, 0xFF, 0xFF
	if _, err := DecodeRecord(hdr); err == nil {
		t.Fatal("header claiming ~8GB of data should be rejected")
	}
}

func TestConcurrentMixedOperations(t *testing.T) {
	db, path := openTemp(t)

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

	snapshot := make(map[string]Index, len(db.index))
	for k, v := range db.index {
		snapshot[k] = v
	}

	// The index built live must equal the index rebuilt by replaying the file.
	db2 := reopen(t, db, path)
	if !reflect.DeepEqual(snapshot, db2.index) {
		t.Fatalf("index after restart differs from live index\nlive:     %v\nreplayed: %v", snapshot, db2.index)
	}
}

func TestConcurrentOwnKeys(t *testing.T) {
	db, path := openTemp(t)

	const goroutines, keysEach = 20, 50
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < keysEach; i++ {
				k, v := fmt.Sprintf("g%d-k%d", g, i), fmt.Sprintf("value-%d-%d", g, i)
				if err := db.Put(k, v); err != nil {
					t.Error(err)
					return
				}
				got, err := db.Get(k)
				if err != nil || got != v {
					t.Errorf("Get(%q) = %q, %v; want %q", k, got, err, v)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	db = reopen(t, db, path)
	for g := 0; g < goroutines; g++ {
		for i := 0; i < keysEach; i++ {
			mustGet(t, db, fmt.Sprintf("g%d-k%d", g, i), fmt.Sprintf("value-%d-%d", g, i))
		}
	}
}
