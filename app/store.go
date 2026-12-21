package main

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

type cmdKind int

const (
	cmdSet cmdKind = iota
	cmdGet
	cmdPersistenceConfig
	cmdKeys
	cmdReplicationInfo
	cmdRegisterReplica
	cmdRemoveReplica
	cmdReplicaAck
	cmdWait
	cmdWaitTimeout
	cmdIncr
	cmdExec
	cmdWatch
	cmdUnwatch
	cmdType
	cmdXAdd
	cmdXRange
	cmdXRead
	cmdXReadTimeout
	cmdRPush
	cmdLRange
	cmdLPush
	cmdLLen
	cmdLPop
	cmdBLPop
	cmdBLPopTimeout
	cmdSubscribe
	cmdRemoveSubscriber
	cmdPublish
	cmdSortedSet
	cmdBitmap
	cmdStrlen
	cmdClearBitmap
	cmdPubSubReply
	cmdUnsubscribe
	cmdDefaultLogin
	cmdGetPasswords
	cmdAddPasswords
)

type entry struct {
	val       string
	expiresAt time.Time // Zero means the key has no expiry.
}

// Each operation fills only the reply fields its caller expects.
type reply struct {
	config      persistenceConfig
	val         string   // String result or the complete RESP reply for EXEC.
	integer     int64    // Numeric result or the write offset reported by SET and EXEC.
	length      int      // List length returned by push and LLEN.
	values      []string // List elements or the key and element returned by BLPOP.
	entries     []streamEntry
	streams     []streamRead
	replication replicationState
	ok          bool   // True when an operation found a value or confirmed a write.
	err         string // Protocol error text, sometimes including the error class.
}

type streamEntry struct {
	id     streamID
	fields []string // Alternating field names and values in insertion order.
}

// kind selects the operation and determines which arguments it reads.
type command struct {
	username string // Connection identity for commands executed inside EXEC.

	kind    cmdKind
	key     string
	val     string
	id      streamID     // Requested XADD ID or the timestamp supplied for generation.
	idMode  streamIDMode // Which parts of the XADD ID the store generates.
	startID streamID
	endID   streamID
	cursors []streamCursor // One cursor per stream in XREAD.
	block   bool           // Whether the store may register the request as a waiter.
	values  []string       // List elements, XADD fields and values, or SET options.
	keys    []string       // Key arguments for operations such as WATCH and BLPOP.
	start   int
	stop    int
	count   int               // Requested element count for LPOP or replica count for WAIT.
	ttl     time.Duration     // SET lifetime measured from the time the store applies it.
	queued  [][]string        // EXEC batch, with one argument slice per queued command.
	watch   *transactionWatch // Watch state belonging to the requesting connection.
	replica *replicaStream    // Connection being registered, removed, or acknowledged.
	offset  int64             // Replica ACK offset or the client's write offset for WAIT and EXEC.
	reply   chan reply        // One-slot channel for the result, also used to identify timed-out waiters.

	subscriber *pubSubClient
}

// Store serializes access to the in-memory data through its command channel.
type Store struct {
	username string       // Belongs to this connection, never shared database state.
	cmds     chan command // Shared inbox for requests from connection goroutines.
	// direct is only used while executing a transaction on the store goroutine.
	direct *storeState
	// writeOffset belongs to the client (or the current EXEC batch).
	writeOffset *int64
}

// Only Store.loop accesses this state.
type storeState struct {
	// Only the default user is supported. No hashes means nopass.
	passwordHashes []string

	config         persistenceConfig
	sortedSets     map[string]map[string]float64
	subscribers    map[string]map[*pubSubClient]struct{}
	aof            *aofLog
	replication    replicationState         // Local role and position in the replication stream.
	replicas       map[*replicaStream]int64 // Latest acknowledged offset per registered replica.
	replicaWaiters []command                // WAIT requests pending an ACK or timeout.
	strings        map[string]entry
	lists          map[string][]string                       // Index 0 is the head.
	streams        map[string][]streamEntry                  // Entries are sorted by ID and appended at the tail.
	blocked        []command                                 // BLPOP waiters in registration order.
	streamWaiters  []command                                 // XREAD waiters with a saved cursor for each requested stream.
	watchers       map[string]map[*transactionWatch]struct{} // Watched key to all interested connections.
}

func NewStore(cleanupInterval time.Duration, replicationRole string, config persistenceConfig, initialStrings map[string]entry, aof *aofLog) (*Store, error) {
	state := &storeState{
		config:      config,
		sortedSets:  make(map[string]map[string]float64),
		subscribers: make(map[string]map[*pubSubClient]struct{}),
		replication: newReplicationState(replicationRole),
		replicas:    make(map[*replicaStream]int64),
		strings:     initialStrings,
		lists:       make(map[string][]string),
		streams:     make(map[string][]streamEntry),
		watchers:    make(map[string]map[*transactionWatch]struct{}),
	}
	if aof != nil {
		if err := aof.replay(&Store{direct: state}); err != nil {
			return nil, err
		}
		state.aof = aof
	}
	s := &Store{cmds: make(chan command), username: defaultUsername}
	go s.loop(cleanupInterval, state)
	return s, nil
}

func (s *Store) loop(cleanupInterval time.Duration, state *storeState) {
	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case cmd := <-s.cmds:
			state.execute(cmd)
		case <-ticker.C:
			state.expireStrings(time.Now())
		}
	}
}

func (s *storeState) execute(cmd command) {
	switch cmd.kind {
	case cmdDefaultLogin:
		cmd.reply <- reply{ok: len(s.passwordHashes) == 0}
	case cmdGetPasswords:
		// The list is append-only. Existing hashes never change.
		cmd.reply <- reply{values: s.passwordHashes}
	case cmdAddPasswords:
		for _, hash := range cmd.values {
			if !matchesPassword(s.passwordHashes, hash) {
				s.passwordHashes = append(s.passwordHashes, hash)
			}
		}
		cmd.reply <- reply{}
	case cmdSubscribe:
		if cmd.subscriber.closed {
			cmd.reply <- reply{}
			return
		}
		if s.subscribers[cmd.key] == nil {
			s.subscribers[cmd.key] = make(map[*pubSubClient]struct{})
		}
		s.subscribers[cmd.key][cmd.subscriber] = struct{}{}
		cmd.subscriber.channels[cmd.key] = struct{}{}
		frame := subscriptionFrame(cmd.key, len(cmd.subscriber.channels))
		cmd.reply <- reply{ok: s.enqueuePubSub(cmd.subscriber, frame)}
	case cmdRemoveSubscriber:
		s.removeSubscriber(cmd.subscriber)
		cmd.reply <- reply{}
	case cmdUnsubscribe:
		cmd.reply <- s.unsubscribe(cmd.subscriber, cmd.keys)
	case cmdPublish:
		var delivered int64
		frame := encodeArray([]string{"message", cmd.key, cmd.val})
		for client := range s.subscribers[cmd.key] {
			if s.enqueuePubSub(client, frame) {
				delivered++
			}
		}
		cmd.reply <- reply{integer: delivered}
	case cmdPubSubReply:
		cmd.reply <- reply{ok: s.enqueuePubSub(cmd.subscriber, cmd.val)}
	case cmdSortedSet:
		var response strings.Builder
		s.executeSortedSet(&response, cmd.values)
		cmd.reply <- reply{val: response.String()}
	case cmdClearBitmap:
		cmd.reply <- s.clearBitmapDestination(cmd.key)
	case cmdBitmap:
		result := s.executeBitmap(cmd.values)
		result.replication = s.replication
		cmd.reply <- result
    case cmdStrlen:
        item, ok := s.bitmapSource(cmd.values[1])
        if !ok {
            cmd.reply <- reply{err: wrongTypeError}
            break
        }
        cmd.reply <- reply{integer: int64(len(item.val))}
	case cmdSet:
		item := entry{val: cmd.val}
		if cmd.ttl > 0 {
			item.expiresAt = time.Now().Add(cmd.ttl)
		}
		err := s.storeString(cmd.key, item, cmd.values)
		cmd.reply <- reply{integer: s.replication.offset, ok: err == "", err: err}
	case cmdGet:
		item, ok := s.liveString(cmd.key)
		cmd.reply <- reply{val: item.val, ok: ok}
	case cmdPersistenceConfig:
		cmd.reply <- reply{config: s.config}
	case cmdKeys:
		s.expireStrings(time.Now())
		keys := make(map[string]struct{})
		for key := range s.strings {
			keys[key] = struct{}{}
		}
		for key := range s.lists {
			keys[key] = struct{}{}
		}
		for key := range s.streams {
			keys[key] = struct{}{}
		}
		for key := range s.sortedSets {
			keys[key] = struct{}{}
		}
		values := make([]string, 0, len(keys))
		for key := range keys {
			values = append(values, key)
		}
		slices.Sort(values)
		cmd.reply <- reply{values: values}
	case cmdReplicationInfo:
		cmd.reply <- reply{replication: s.replication}
	case cmdRegisterReplica:
		if s.replication.role == "master" {
			s.replicas[cmd.replica] = 0
		}
		cmd.reply <- reply{replication: s.replication}
	case cmdRemoveReplica:
		s.removeReplica(cmd.replica)
		cmd.reply <- reply{}
	case cmdReplicaAck:
		s.recordReplicaAck(cmd.replica, cmd.offset)
		cmd.reply <- reply{}
	case cmdWait:
		s.waitForReplicas(cmd)
	case cmdWaitTimeout:
		s.expireReplicaWait(cmd.reply)
	case cmdIncr:
		cmd.reply <- s.incrementString(cmd.key)
	case cmdExec:
		if s.checkAndClearWatch(cmd.watch) {
			cmd.reply <- reply{val: "*-1\r\n", integer: cmd.offset}
			return
		}
		var response strings.Builder
		// Each existing command handler appends one RESP value to the EXEC array.
		_, _ = fmt.Fprintf(&response, "*%d\r\n", len(cmd.queued))
		offset := cmd.offset
		store := &Store{direct: s, writeOffset: &offset, username: cmd.username}
		for _, args := range cmd.queued {
			executeCommand(&response, store, args)
		}
		cmd.reply <- reply{val: response.String(), integer: offset}
	case cmdWatch:
		s.watchKeys(cmd.watch, cmd.keys)
		cmd.reply <- reply{}
	case cmdUnwatch:
		s.clearWatch(cmd.watch)
		cmd.reply <- reply{}
	case cmdType:
		cmd.reply <- reply{val: s.keyType(cmd.key)}
	case cmdXAdd:
		result := s.appendStream(cmd)
		cmd.reply <- result
		if result.err == "" {
			s.wakeStreamReaders(cmd.key)
		}
	case cmdXRange:
		cmd.reply <- s.readStreamRange(cmd.key, cmd.startID, cmd.endID, false)
	case cmdXRead:
		for i := range cmd.cursors {
			cursor := &cmd.cursors[i]
			if cursor.startAtTail {
				entries := s.streams[cursor.key]
				if len(entries) > 0 {
					cursor.after = entries[len(entries)-1].id
				}
				cursor.startAtTail = false
			}
		}
		result := s.readStreams(cmd.cursors)
		if cmd.block && result.err == "" && len(result.streams) == 0 {
			s.streamWaiters = append(s.streamWaiters, cmd)
		} else {
			cmd.reply <- result
		}
	case cmdXReadTimeout:
		s.streamWaiters = expireWaiter(s.streamWaiters, cmd.reply)
	case cmdRPush:
		s.lists[cmd.key] = append(s.lists[cmd.key], cmd.values...)
		s.finishPush(cmd)
	case cmdLPush:
		prefix := slices.Clone(cmd.values)
		slices.Reverse(prefix)
		s.lists[cmd.key] = append(prefix, s.lists[cmd.key]...)
		s.finishPush(cmd)
	case cmdLRange:
		cmd.reply <- reply{values: listRange(s.lists[cmd.key], cmd.start, cmd.stop)}
	case cmdLLen:
		cmd.reply <- reply{length: len(s.lists[cmd.key])}
	case cmdLPop:
		values := s.popList(cmd.key, cmd.count)
		cmd.reply <- reply{values: values, ok: len(values) > 0}
	case cmdBLPop:
		s.blockingPop(cmd)
	case cmdBLPopTimeout:
		s.blocked = expireWaiter(s.blocked, cmd.reply)
	}
}

// Bitmap writes store their final bytes using the same path as SET.
func (s *storeState) storeString(key string, item entry, options []string) string {
	if s.aof != nil {
		args := append([]string{"SET", key, item.val}, options...)
		if err := s.aof.append(args); err != nil {
			return "could not persist SET to AOF: " + err.Error()
		}
	}
	delete(s.lists, key)
	delete(s.streams, key)
	delete(s.sortedSets, key)
	s.strings[key] = item
	s.markKeyModified(key)
	s.propagateSet(command{key: key, val: item.val, values: options})
	return ""
}

func (item entry) expired(now time.Time) bool {
	return !item.expiresAt.IsZero() && now.After(item.expiresAt)
}

func (s *storeState) liveString(key string) (entry, bool) {
	item, ok := s.strings[key]
	if ok && item.expired(time.Now()) {
		delete(s.strings, key)
		s.markKeyModified(key)
		return entry{}, false
	}
	return item, ok
}

func (s *storeState) incrementString(key string) reply {
	item, exists := s.liveString(key)
	var value int64
	if exists {
		parsed, err := strconv.ParseInt(item.val, 10, 64)
		if err != nil || strconv.FormatInt(parsed, 10) != item.val {
			return reply{err: "ERR value is not an integer or out of range"}
		}
		value = parsed
	} else if len(s.lists[key]) > 0 || len(s.streams[key]) > 0 || s.sortedSets[key] != nil {
		return reply{err: wrongTypeError}
	}
	if value == math.MaxInt64 {
		return reply{err: "ERR increment or decrement would overflow"}
	}
	value++
	item.val = strconv.FormatInt(value, 10)
	s.strings[key] = item
	s.markKeyModified(key)
	return reply{integer: value}
}

func (s *storeState) keyType(key string) string {
	if _, ok := s.liveString(key); ok {
		return "string"
	}
	if _, ok := s.streams[key]; ok {
		return "stream"
	}
	if _, ok := s.sortedSets[key]; ok {
		return "zset"
	}
	return "none"
}

func (s *storeState) appendStream(cmd command) reply {
	if _, ok := s.liveString(cmd.key); ok || len(s.lists[cmd.key]) > 0 || s.sortedSets[cmd.key] != nil {
		return reply{err: wrongTypeError}
	}
	entries := s.streams[cmd.key]
	var last streamID
	if len(entries) > 0 {
		last = entries[len(entries)-1].id
	}
	id := cmd.id
	if cmd.idMode == generateFullID {
		// The clock can move backward, or the client can supply a future ID.
		id.milliseconds = max(uint64(max(time.Now().UnixMilli(), 0)), last.milliseconds)
	}
	if cmd.idMode != explicitID {
		switch {
		case cmd.idMode == generateFullID && id.milliseconds == last.milliseconds &&
			last.sequence == math.MaxUint64 && last.milliseconds < math.MaxUint64:
			id.milliseconds++
		case id.milliseconds == last.milliseconds:
			id.sequence = last.sequence
			if last.sequence < math.MaxUint64 {
				id.sequence++
			}
		case id.milliseconds == 0:
			id.sequence = 1
		}
	}
	if id == (streamID{}) {
		return reply{err: "ERR The ID specified in XADD must be greater than 0-0"}
	}
	if !id.after(last) {
		return reply{err: "ERR The ID specified in XADD is equal or smaller than the target stream top item"}
	}
	s.streams[cmd.key] = append(entries, streamEntry{id: id, fields: slices.Clone(cmd.values)})
	s.markKeyModified(cmd.key)
	return reply{val: id.String()}
}

func (s *storeState) readStreamRange(key string, start, end streamID, exclusiveStart bool) reply {
	if _, ok := s.liveString(key); ok || len(s.lists[key]) > 0 {
		return reply{err: wrongTypeError}
	}
	entries := s.streams[key]
	// The two searches find the slice boundaries. The end index is exclusive.
	first := sort.Search(len(entries), func(i int) bool {
		id := entries[i].id
		if exclusiveStart {
			return id.after(start)
		}
		return !start.after(id)
	})
	pastEnd := sort.Search(len(entries), func(i int) bool {
		return entries[i].id.after(end)
	})
	if first >= pastEnd {
		return reply{}
	}
	// Field slices are copied on insertion and immutable thereafter.
	return reply{entries: slices.Clone(entries[first:pastEnd])}
}

func (s *storeState) readStreams(cursors []streamCursor) reply {
	end := streamID{milliseconds: math.MaxUint64, sequence: math.MaxUint64}
	var streams []streamRead
	for _, cursor := range cursors {
		result := s.readStreamRange(cursor.key, cursor.after, end, true)
		if result.err != "" {
			return result
		}
		if len(result.entries) > 0 {
			streams = append(streams, streamRead{key: cursor.key, entries: result.entries})
		}
	}
	return reply{streams: streams}
}

func (s *storeState) wakeStreamReaders(key string) {
	s.streamWaiters = slices.DeleteFunc(s.streamWaiters, func(waiter command) bool {
		watchesKey := slices.ContainsFunc(waiter.cursors, func(cursor streamCursor) bool {
			return cursor.key == key
		})
		if !watchesKey {
			return false
		}
		result := s.readStreams(waiter.cursors)
		if result.err == "" && len(result.streams) == 0 {
			return false
		}
		waiter.reply <- result
		return true
	})
}

func (s *storeState) expireStrings(now time.Time) {
	for key, item := range s.strings {
		if item.expired(now) {
			delete(s.strings, key)
			s.markKeyModified(key)
		}
	}
}

func listRange(list []string, start, stop int) []string {
	size := len(list)
	if start < 0 {
		start += size
	}
	if stop < 0 {
		stop += size
	}
	start = max(start, 0)
	stop = min(stop, size-1)
	if start > stop {
		return []string{}
	}
	// The client receives a copy because the store can mutate the list later.
	return slices.Clone(list[start : stop+1])
}

func (s *storeState) popList(key string, count int) []string {
	list := s.lists[key]
	count = min(count, len(list))
	if count <= 0 {
		return []string{}
	}

	values := slices.Clone(list[:count])
	clear(list[:count])
	if count == len(list) {
		delete(s.lists, key)
	} else {
		s.lists[key] = list[count:]
	}
	s.markKeyModified(key)
	return values
}

func (s *storeState) blockingPop(cmd command) {
	for _, key := range cmd.keys {
		if len(s.lists[key]) > 0 {
			s.replyWithListHead(key, cmd.reply)
			return
		}
	}
	if !cmd.block {
		cmd.reply <- reply{}
		return
	}
	// Keep the list check and queue registration in the same store turn.
	s.blocked = append(s.blocked, cmd)
}

func (s *storeState) finishPush(cmd command) {
	s.markKeyModified(cmd.key)
	// Report the length before any blocked clients consume the pushed items.
	cmd.reply <- reply{length: len(s.lists[cmd.key])}
	s.blocked = slices.DeleteFunc(s.blocked, func(waiter command) bool {
		if len(s.lists[cmd.key]) == 0 || !slices.Contains(waiter.keys, cmd.key) {
			return false
		}
		s.replyWithListHead(cmd.key, waiter.reply)
		return true
	})
}

func (s *storeState) replyWithListHead(key string, result chan<- reply) {
	value := s.popList(key, 1)[0]
	result <- reply{values: []string{key, value}}
}

func expireWaiter(waiters []command, result chan reply) []command {
	// A missing waiter has already received its result.
	index := slices.IndexFunc(waiters, func(waiter command) bool {
		return waiter.reply == result
	})
	if index >= 0 {
		waiters = slices.Delete(waiters, index, index+1)
		result <- reply{}
	}
	return waiters
}

func (s *Store) request(cmd command) reply {
	// During EXEC the direct path sends before this goroutine receives.
	cmd.reply = make(chan reply, 1)
	if s.direct != nil {
		s.direct.execute(cmd)
	} else {
		s.cmds <- cmd
	}
	return <-cmd.reply
}

func (s *Store) Exec(queued [][]string, watch *transactionWatch) string {
	result := s.request(command{kind: cmdExec, queued: queued, watch: watch, offset: s.lastWriteOffset(), username: s.username})
	if s.writeOffset != nil {
		*s.writeOffset = result.integer
	}
	return result.val
}

func (s *Store) Set(key, val string, ttl time.Duration, options ...string) string {
	result := s.request(command{kind: cmdSet, key: key, val: val, ttl: ttl, values: options})
	if s.writeOffset != nil {
		*s.writeOffset = result.integer
	}
	return result.err
}

func (s *Store) Get(key string) (string, bool) {
	r := s.request(command{kind: cmdGet, key: key})
	return r.val, r.ok
}

func (s *Store) ReplicationInfo() replicationState {
	return s.request(command{kind: cmdReplicationInfo}).replication
}

func (s *Store) Incr(key string) reply {
	return s.request(command{kind: cmdIncr, key: key})
}

func (s *Store) Type(key string) string {
	return s.request(command{kind: cmdType, key: key}).val
}

func (s *Store) XAdd(key string, id streamID, mode streamIDMode, fields []string) reply {
	return s.request(command{kind: cmdXAdd, key: key, id: id, idMode: mode, values: fields})
}

func (s *Store) XRange(key string, start, end streamID) reply {
	return s.request(command{kind: cmdXRange, key: key, startID: start, endID: end})
}

func (s *Store) XRead(cursors []streamCursor) reply {
	return s.request(command{kind: cmdXRead, cursors: cursors})
}

func (s *Store) BlockingXRead(cursors []streamCursor, timeout time.Duration) reply {
	// The store resolves "$" by updating its own copy of the cursors.
	cmd := command{kind: cmdXRead, cursors: slices.Clone(cursors), block: true}
	return s.waitForReply(cmd, cmdXReadTimeout, timeout)
}

func (s *Store) RPush(key string, values ...string) int {
	return s.request(command{kind: cmdRPush, key: key, values: values}).length
}

func (s *Store) LPush(key string, values ...string) int {
	return s.request(command{kind: cmdLPush, key: key, values: values}).length
}

func (s *Store) LRange(key string, start, stop int) []string {
	return s.request(command{kind: cmdLRange, key: key, start: start, stop: stop}).values
}

func (s *Store) LLen(key string) int {
	return s.request(command{kind: cmdLLen, key: key}).length
}

func (s *Store) LPop(key string, count int) ([]string, bool) {
	r := s.request(command{kind: cmdLPop, key: key, count: count})
	return r.values, r.ok
}

func (s *Store) BLPop(keys []string, timeout time.Duration) []string {
	return s.waitForReply(command{kind: cmdBLPop, keys: keys, block: true}, cmdBLPopTimeout, timeout).values
}

func (s *Store) waitForReply(cmd command, timeoutKind cmdKind, timeout time.Duration) reply {
	if s.direct != nil {
		// A blocking command in EXEC checks for data and replies immediately.
		cmd.block = false
		return s.request(cmd)
	}
	cmd.reply = make(chan reply, 1)
	s.cmds <- cmd
	if timeout == 0 {
		return <-cmd.reply
	}

	// Only this client's handler waits on the timer. The store keeps serving
	// other clients and decides which event resolves the waiting request.
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-cmd.reply:
		return r
	case <-timer.C:
		s.cmds <- command{kind: timeoutKind, reply: cmd.reply}
	}
	return <-cmd.reply
}
