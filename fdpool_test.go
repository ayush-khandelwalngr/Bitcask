package main

import (
	"os"
	"sync/atomic"
	"testing"
)

// Uses prefilledWithKeys() from contention_test.go.
// Each goroutine reads through its own *os.File opened on the same path.
// If this scales and ReadAtOnly does not, the limit is per file handle.
// If it does not scale either, the limit is in the kernel for this file.
func BenchmarkReadAtManyHandles(b *testing.B) {
	db, keys := prefilledWithKeys(b)
	defer db.Close()

	const handles = 16
	files := make([]*os.File, handles)
	for i := range files {
		f, err := os.Open(db.active.file.Name())
		if err != nil {
			b.Fatal(err)
		}
		files[i] = f
		defer f.Close()
	}

	var next atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		f := files[int(next.Add(1))%handles]
		buf := make([]byte, 100)
		i := 0
		for pb.Next() {
			e := db.index[keys[i%benchKeys]]
			if _, err := f.ReadAt(buf[:e.valueSize], e.valuePos); err != nil {
				b.Error(err)
				return
			}
			i++
		}
	})
}
