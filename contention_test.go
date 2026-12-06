package main

import (
	"fmt"
	"testing"
)

// Uses prefilled() and benchKeys from get_bench_test.go.

func prefilledWithKeys(b *testing.B) (*DB, []string) {
	b.Helper()
	db := prefilled(b)
	keys := make([]string, benchKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
	}
	return db, keys
}

// Full Get, but with the keys built once, so Sprintf is out of the timed loop.
func BenchmarkGetPrecomputed(b *testing.B) {
	db, keys := prefilledWithKeys(b)
	defer db.Close()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, err := db.Get(keys[i%benchKeys]); err != nil {
				b.Error(err)
				return
			}
			i++
		}
	})
}

// RLock plus map lookup only. No file read.
func BenchmarkLockAndMapOnly(b *testing.B) {
	db, keys := prefilledWithKeys(b)
	defer db.Close()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			db.mu.RLock()
			_, ok := db.index[keys[i%benchKeys]]
			db.mu.RUnlock()
			if !ok {
				b.Error("missing key")
				return
			}
			i++
		}
	})
}

// pread only. No db lock. Concurrent map reads are safe because nothing writes
// during this benchmark. Each goroutine reuses its own buffer.
func BenchmarkReadAtOnly(b *testing.B) {
	db, keys := prefilledWithKeys(b)
	defer db.Close()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		buf := make([]byte, 100)
		i := 0
		for pb.Next() {
			e := db.index[keys[i%benchKeys]]
			if _, err := db.active.file.ReadAt(buf[:e.valueSize], e.valuePos); err != nil {
				b.Error(err)
				return
			}
			i++
		}
	})
}
