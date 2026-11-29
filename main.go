package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log"
	"os"
	"sync"
	"time"
)

const headerSize = 21 // crc(4) + timestamp(8) + keyLen(4) + valueLen(4) + tombstone(1)

var ErrNotFound = errors.New("key not found")

type SyncPolicy int

const (
	SyncNever SyncPolicy = iota
	SyncAlways
	SyncInterval
)

type Options struct {
	SyncPolicy   SyncPolicy
	SyncInterval time.Duration
}

type Log struct {
	file       *os.File
	nextOffset int64
}

type Index struct {
	timestamp int64
	valuePos  int64
	valueSize int64
}

type Record struct {
	timestamp int64
	key       []byte
	value     []byte
	tombstone bool
}

type DB struct {
	log       *Log
	index     map[string]Index
	mu        sync.RWMutex
	done      chan struct{}
	policy    SyncPolicy
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func Open(path string) (*DB, error) {
	return OpenWithOptions(path, Options{})
}

func OpenWithOptions(path string, opts Options) (*DB, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", path, err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}

	db := &DB{
		index:  make(map[string]Index),
		done:   make(chan struct{}),
		policy: opts.SyncPolicy,
	}

	startPoint := db.ReAdd(data)
	if startPoint < int64(len(data)) {
		if err := file.Truncate(startPoint); err != nil {
			file.Close()
			return nil, err
		}
	}

	db.log = &Log{file: file, nextOffset: startPoint}

	if opts.SyncPolicy == SyncInterval {
		syncInterval := opts.SyncInterval
		if syncInterval <= 0 {
			syncInterval = time.Second
		}

		db.wg.Add(1)
		go db.SyncLoop(syncInterval)
	}
	return db, nil
}

func (db *DB) SyncLoop(interval time.Duration) {
	defer db.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			// No db.mu here: os.File is safe for concurrent use, and a slow
			// fsync must not block Put and Get.
			if err := db.log.file.Sync(); err != nil {
				log.Printf("sync: %v", err)
			}
		case <-db.done:
			return
		}
	}
}

// ReAdd replays the log into the index and returns the offset where the last
// good record ends. It runs inside Open, before the DB is shared, and must not
// call Put/Delete/Get: those take db.mu, and db.log does not exist yet.
func (db *DB) ReAdd(fileData []byte) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()

	var startingPoint int64

	for startingPoint < int64(len(fileData)) {
		record, err := DecodeRecord(fileData[startingPoint:])
		if err != nil {
			break
		}

		if record.tombstone {
			delete(db.index, string(record.key))
		} else {
			db.index[string(record.key)] = Index{
				timestamp: record.timestamp,
				valueSize: int64(len(record.value)),
				valuePos:  startingPoint + headerSize + int64(len(record.key)),
			}
		}

		startingPoint += int64(headerSize + len(record.key) + len(record.value))
	}
	return startingPoint
}

func DecodeRecord(data []byte) (*Record, error) {
	if len(data) < headerSize {
		return nil, errors.New("data too short for a header")
	}
	crc := binary.LittleEndian.Uint32(data[0:4])
	timestamp := int64(binary.LittleEndian.Uint64(data[4:12]))
	// Convert to int BEFORE adding, so a corrupt header cannot wrap a uint32.
	keyLen := int(binary.LittleEndian.Uint32(data[12:16]))
	valueLen := int(binary.LittleEndian.Uint32(data[16:20]))
	tombstone := data[20] == 1

	totalLen := headerSize + keyLen + valueLen
	if len(data) < totalLen {
		return nil, errors.New("data too short for key and value")
	}

	if crc != crc32.ChecksumIEEE(data[4:totalLen]) {
		return nil, errors.New("crc mismatch")
	}

	return &Record{
		timestamp: timestamp,
		key:       data[headerSize : headerSize+keyLen],
		value:     data[headerSize+keyLen : totalLen],
		tombstone: tombstone,
	}, nil
}

func (r *Record) Encode() []byte {
	data := make([]byte, headerSize+len(r.key)+len(r.value))

	binary.LittleEndian.PutUint64(data[4:12], uint64(r.timestamp))
	binary.LittleEndian.PutUint32(data[12:16], uint32(len(r.key)))
	binary.LittleEndian.PutUint32(data[16:20], uint32(len(r.value)))
	if r.tombstone {
		data[20] = 1
	}
	copy(data[headerSize:], r.key)
	copy(data[headerSize+len(r.key):], r.value)

	// CRC last: it covers everything after itself.
	binary.LittleEndian.PutUint32(data[0:4], crc32.ChecksumIEEE(data[4:]))
	return data
}

func (l *Log) Append(record *Record) (int64, error) {
	data := record.Encode()

	nowStartingPoint := l.nextOffset
	if _, err := l.file.Write(data); err != nil {
		return 0, err
	}

	l.nextOffset += int64(len(data))
	return nowStartingPoint, nil
}

// appendRecord is the only place that writes records, so Put and Delete both
// follow the sync policy. The caller must hold db.mu.
func (db *DB) appendRecord(record *Record) (int64, error) {
	offset, err := db.log.Append(record)
	if err != nil {
		return 0, err
	}

	if db.policy == SyncAlways {
		if err := db.log.file.Sync(); err != nil {
			return 0, err
		}
	}
	return offset, nil
}

func (db *DB) Put(key, value string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	record := &Record{
		key:       []byte(key),
		value:     []byte(value),
		timestamp: time.Now().UnixNano(),
	}

	recordStart, err := db.appendRecord(record)
	if err != nil {
		return err
	}

	db.index[key] = Index{
		timestamp: record.timestamp,
		valuePos:  recordStart + headerSize + int64(len(key)), // key length, not value length
		valueSize: int64(len(value)),
	}
	return nil
}

func (db *DB) Get(key string) (string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	index, ok := db.index[key]
	if !ok {
		return "", ErrNotFound
	}

	value := make([]byte, index.valueSize)
	if _, err := db.log.file.ReadAt(value, index.valuePos); err != nil {
		return "", err
	}
	return string(value), nil
}

func (db *DB) Delete(key string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if _, ok := db.index[key]; !ok {
		return ErrNotFound
	}

	rec := &Record{
		timestamp: time.Now().UnixNano(),
		key:       []byte(key),
		tombstone: true,
	}
	if _, err := db.appendRecord(rec); err != nil {
		return err
	}
	delete(db.index, key)
	return nil
}

func (db *DB) Close() error {
	var err error
	db.closeOnce.Do(func() {
		close(db.done)
		db.wg.Wait() // stop the sync loop before closing the file
		db.mu.Lock()
		defer db.mu.Unlock()
		if db.log != nil && db.log.file != nil {
			err = db.log.file.Sync()
			if cerr := db.log.file.Close(); err == nil {
				err = cerr
			}
		}
	})
	return err
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: go run . <write|read|delete|dump> [key]")
	}

	db, err := OpenWithOptions("bitcask.log", Options{SyncPolicy: SyncAlways})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	switch os.Args[1] {
	case "write":
		for _, kv := range [][2]string{{"name", "ayush"}, {"city", "agra"}, {"surname", "khandelwal"}} {
			if err := db.Put(kv[0], kv[1]); err != nil {
				log.Fatal(err)
			}
		}
		fmt.Println("wrote 3 keys")

	case "read":
		key := "name"
		if len(os.Args) > 2 {
			key = os.Args[2]
		}
		v, err := db.Get(key)
		if err != nil {
			fmt.Printf("get %q: %v\n", key, err)
			return
		}
		fmt.Printf("get %q = %q\n", key, v)

	case "delete":
		key := "name"
		if len(os.Args) > 2 {
			key = os.Args[2]
		}
		if err := db.Delete(key); err != nil {
			fmt.Printf("delete %q: %v\n", key, err)
			return
		}
		fmt.Printf("deleted %q\n", key)

	case "dump":
		db.mu.RLock()
		fmt.Println("index has", len(db.index), "keys, file ends at", db.log.nextOffset)
		for k, e := range db.index {
			fmt.Printf("  %q -> valuePos=%d valueSize=%d\n", k, e.valuePos, e.valueSize)
		}
		db.mu.RUnlock()
	}
}
