package main

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSyncPolicies(t *testing.T) {
	cases := map[string]Options{
		"never":    {SyncPolicy: SyncNever},
		"interval": {SyncPolicy: SyncInterval, SyncInterval: 10 * time.Millisecond},
		"always":   {SyncPolicy: SyncAlways},
	}
	for name, opts := range cases {
		opts := opts
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "p.log")
			db, err := OpenWithOptions(path, opts)
			if err != nil {
				t.Fatal(err)
			}
			if db.policy != opts.SyncPolicy {
				t.Fatalf("policy = %v, want %v", db.policy, opts.SyncPolicy)
			}
			seed(t, db)
			if err := db.Delete("city"); err != nil {
				t.Fatal(err)
			}
			time.Sleep(30 * time.Millisecond) // lets the interval syncer run a few times

			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil { // closing twice must be safe
				t.Fatal(err)
			}
			time.Sleep(30 * time.Millisecond) // a leaked syncer would misbehave here

			db2 := openPath(t, path)
			mustGet(t, db2, "name", "ayush")
			mustGet(t, db2, "surname", "khandelwal")
			mustBeMissing(t, db2, "city")
		})
	}
}

func benchPut(b *testing.B, opts Options) {
	db, err := OpenWithOptions(filepath.Join(b.TempDir(), "bench.log"), opts)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	val := strings.Repeat("x", 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Put(fmt.Sprintf("key-%d", i), val); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPutNever(b *testing.B) {
	benchPut(b, Options{SyncPolicy: SyncNever})
}

func BenchmarkPutInterval(b *testing.B) {
	benchPut(b, Options{SyncPolicy: SyncInterval, SyncInterval: 100 * time.Millisecond})
}

func BenchmarkPutAlways(b *testing.B) {
	benchPut(b, Options{SyncPolicy: SyncAlways})
}
