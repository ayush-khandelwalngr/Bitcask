package main

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

const benchKeys = 10000

func prefilled(b *testing.B) *DB {
	b.Helper()
	db, err := Open(filepath.Join(b.TempDir(), "get.log"))
	if err != nil {
		b.Fatal(err)
	}
	val := strings.Repeat("x", 100)
	for i := 0; i < benchKeys; i++ {
		if err := db.Put(fmt.Sprintf("key-%d", i), val); err != nil {
			b.Fatal(err)
		}
	}
	return db
}

func BenchmarkGet(b *testing.B) {
	db := prefilled(b)
	defer db.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Get(fmt.Sprintf("key-%d", i%benchKeys)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetParallel(b *testing.B) {
	db := prefilled(b)
	defer db.Close()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, err := db.Get(fmt.Sprintf("key-%d", i%benchKeys)); err != nil {
				b.Error(err)
				return
			}
			i++
		}
	})
}
