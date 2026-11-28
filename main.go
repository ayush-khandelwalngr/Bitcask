package main

import (
	"sync"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log"
	"os"
	"time"
)

const headerSize = 21 // crc(4) + timestamp(8) + keyLen(4) + valueLen(4) + tombstone(1)

var ErrNotFound = errors.New("key not found")

type Record struct {
	timestamp int64
	key       []byte
	value     []byte
	tombstone bool
}

type Index struct {
	valuePos  int64
	valueSize int64
	timestamp int64
}

type Log struct {
	file       *os.File
	nextOffset int64
}

type DB struct {
	log   *Log
	index map[string]Index
	mu sync.RWMutex
}

func Open(path string) (*DB, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644) // O_TRUNC: temporary
	if err != nil {
		return nil, err
	}

	data, err := os.ReadFile(path)
	if err != nil {
		f.Close()
		return nil, err
	}

	db := &DB{
		index: make(map[string]Index),
	}

	lastRec := db.ReAdd(data)
	if lastRec < int64(len(data)) {
		if err := f.Truncate(lastRec); err != nil {
			f.Close()
			return nil, err
		}
	}

	db.log = &Log{file: f, nextOffset: lastRec}

	return db, nil
}

func (r *Record) Encode() []byte {
	buf := make([]byte, headerSize+len(r.key)+len(r.value))
	binary.LittleEndian.PutUint64(buf[4:12], uint64(r.timestamp))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(r.key)))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(r.value)))
	if r.tombstone {
		buf[20] = 1
	}
	copy(buf[headerSize:], r.key)
	copy(buf[headerSize+len(r.key):], r.value)
	binary.LittleEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:]))
	return buf
}

func DecodeRecord(buf []byte) (*Record, error) { // 4(crc) + 8(timestamp) + 4(keyLen) + 4(valueLen) + 1(tombstone)
	if len(buf) < headerSize {
		return nil, errors.New("buffer too small")
	}

	crc := binary.LittleEndian.Uint32(buf[0:4])
	keyLen := binary.LittleEndian.Uint32(buf[12 : 16])
	valueLen := binary.LittleEndian.Uint32(buf[16 : 20])
		
	total := headerSize + int(keyLen) + int(valueLen)
	if len(buf) < int(total) {
		return nil, errors.New("buffer too small for key and value")
	}

	if crc32.ChecksumIEEE(buf[4:total]) != crc {
		return nil, errors.New("crc mismatch")
	}

	rec := &Record{
		timestamp: int64(binary.LittleEndian.Uint64(buf[4:12])),
		key:       buf[headerSize : headerSize+int(keyLen)],
		value:     buf[headerSize+int(keyLen) : total],
		tombstone: buf[20] == 1,
	}

	return rec, nil
}

func (db *DB) ReAdd(data []byte) int64 { 
	var offset int64 = 0
	for offset < int64(len(data)) {
		rec, err := DecodeRecord(data[offset:])
		if err != nil {
			break
		}
		if !rec.tombstone {
			db.index[string(rec.key)] = Index{
				valuePos:  offset + headerSize + int64(len(rec.key)),
				valueSize: int64(len(rec.value)),
				timestamp: rec.timestamp,
			}
		} else {
			delete(db.index, string(rec.key))
		}
		offset += headerSize + int64(len(rec.key)) + int64(len(rec.value))
	}
	return offset
}

func (l *Log) Append(r *Record) (int64, error) {
	buf := r.Encode()
	start := l.nextOffset
	if _, err := l.file.Write(buf); err != nil {
		return 0, err
	}
	l.nextOffset += int64(len(buf))
	return start, nil
}

func (db *DB) Put(key, value string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	rec := &Record{
		timestamp: time.Now().UnixNano(),
		key:       []byte(key),
		value:     []byte(value),
	}
	off, err := db.log.Append(rec)
	if err != nil {
		return err
	}
	db.index[key] = Index{
		valuePos:  off + headerSize + int64(len(key)),
		valueSize: int64(len(value)),
		timestamp: rec.timestamp,
	}
	return nil
}

func (db *DB) Get(key string) (string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	Ind, ok := db.index[key]
	if !ok {
		return "", ErrNotFound
	}
	buf := make([]byte, Ind.valueSize)
	if _, err := db.log.file.ReadAt(buf, Ind.valuePos); err != nil {
		return "", err
	}
	return string(buf), nil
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
	if _, err := db.log.Append(rec); err != nil {
		return err
	}
	delete(db.index, key)
	return nil
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.log.file.Sync(); err != nil {
		return err
	}
	return db.log.file.Close()
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: go run main.go <write|read|delete|dump> [key]")
	}

	db, err := Open("bitcask.log")
	if err != nil {
		log.Fatal(err)
	}
	defer db.log.file.Close()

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
		fmt.Println("index has", len(db.index), "keys, file ends at", db.log.nextOffset)
		for k, e := range db.index {
			fmt.Printf("  %q -> valuePos=%d valueSize=%d\n", k, e.valuePos, e.valueSize)
		}
	}
}