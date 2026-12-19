package main

import (
	"os"
	"strings"
	"testing"
	"time"
)

func checkBitmap(t *testing.T, store *Store, want string, args ...string) {
	t.Helper()
	var out strings.Builder
	executeCommand(&out, store, args)
	if got := out.String(); got != want+"\r\n" {
		t.Fatalf("%q: got %q, want %q", args, got, want)
	}
}

func TestBitmapStages(t *testing.T) {
	store, err := NewStore(time.Hour, "master", persistenceConfig{}, make(map[string]entry), nil)
	if err != nil {
		t.Fatal(err)
	}
	run := func(want string, args ...string) { t.Helper(); checkBitmap(t, store, want, args...) }
	run(":0", "SETBIT", "flags", "1", "1")
	run(":1", "GETBIT", "flags", "1")
	run("+OK", "SET", "letter", "A")
	run(":1", "GETBIT", "letter", "7")
	run(":0", "SETBIT", "flags", "7", "1")
	run("$1\r\nA", "GET", "flags")
	run(":0", "SETBIT", "flags", "16", "1")
	run("$3\r\nA\x00\x80", "GET", "flags")
	run(":3", "BITCOUNT", "flags")
	run("+OK", "SET", "other", "C")
	run(":1", "BITOP", "AND", "out", "letter", "other")
	run("$1\r\nA", "GET", "out")
	run(":3", "BITOP", "AND", "out", "flags", "letter")
	run("$3\r\nA\x00\x00", "GET", "out")
	run(":3", "bitop", "or", "flags", "other", "flags", "missing")
	run("$3\r\nC\x00\x80", "GET", "flags")
	run(":1", "SETBIT", "flags", "1", "0")
	run(":0", "GETBIT", "flags", "1")
	run(":0", "GETBIT", "missing", "100")
	run(":0", "BITCOUNT", "missing")
	run("$-1", "GET", "missing")
	run(":0", "BITOP", "OR", "out", "missing")
	run("$-1", "GET", "out")
	run(":1", "RPUSH", "lst", "a")
	run("-"+wrongTypeError, "BITOP", "AND", "flags", "letter", "lst")
	run("$3\r\n\x03\x00\x80", "GET", "flags")
	run("-ERR bit offset is not an integer or out of range", "GETBIT", "flags", "4294967296")
	run("-ERR bit is not an integer or out of range", "SETBIT", "flags", "1", "2")
	run("-ERR wrong number of arguments for 'setbit' command", "SETBIT", "flags", "1")
}

func TestBitmapTransactionsAndPersistence(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "bitmap")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	log := &aofLog{file: f}
	state := &storeState{strings: make(map[string]entry), watchers: make(map[string]map[*transactionWatch]struct{}), aof: log, replicas: make(map[*replicaStream]int64)}
	store := &Store{direct: state, writeOffset: new(int64)}
	replica := &replicaStream{updates: make(chan string, 10)}
	state.replicas[replica] = 0
	checkBitmap(t, store, "+OK", "SET", "temp", "A", "PX", "60000")
	deadline := state.strings["temp"].expiresAt
	watch := &transactionWatch{}
	store.Watch(watch, []string{"temp"})
	checkBitmap(t, store, ":1", "SETBIT", "temp", "7", "0")
	if !deadline.Equal(state.strings["temp"].expiresAt) || !watch.dirty {
		t.Fatal("TTL or WATCH lost")
	}
	if got := store.Exec([][]string{{"SETBIT", "x", "0", "1"}, {"GETBIT", "x", "0"}}, &transactionWatch{}); got != "*2\r\n:0\r\n:1\r\n" {
		t.Fatal(got)
	}
	checkBitmap(t, store, ":0", "BITOP", "AND", "temp", "missing")
	if len(replica.updates) != 4 || *store.writeOffset == 0 {
		t.Fatal("replication missing")
	}
	if _, err = f.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	restored := &Store{direct: &storeState{strings: make(map[string]entry)}}
	if err = log.replay(restored); err != nil {
		t.Fatal(err)
	}
	checkBitmap(t, restored, "$-1", "GET", "temp")
	checkBitmap(t, restored, "$1\r\n\x80", "GET", "x")
}
