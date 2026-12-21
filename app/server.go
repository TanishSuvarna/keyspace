package main

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"time"
)

func handleClient(conn net.Conn, store *Store) {
	defer conn.Close()
	var writeOffset int64
	store = &Store{cmds: store.cmds, writeOffset: &writeOffset}
	// A later password change affects new connections, not existing sessions.
	if store.request(command{kind: cmdDefaultLogin}).ok {
		store.username = defaultUsername
	}
	reader := bufio.NewReader(conn)
	// A nil queue means ordinary command processing. MULTI starts an empty queue.
	var queued [][]string
	var subscriber *pubSubClient
	defer func() {
		if subscriber != nil {
			_ = conn.Close()
			store.request(command{kind: cmdRemoveSubscriber, subscriber: subscriber})
		}
	}()
	var watch transactionWatch
	defer store.Unwatch(&watch)

	for {
		args, err := parseCommand(reader)
		if err != nil {
			if err != io.EOF {
				fmt.Println("Parse error:", err)
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		name := strings.ToLower(args[0])
		// Check before MULTI, subscriptions and replication can take over.
		if store.username == "" && name != "auth" {
			_, _ = io.WriteString(conn, "-NOAUTH Authentication required.\r\n")
			continue
		}
		if subscriber != nil {
			stillSubscribed, connected := subscriber.handleCommand(store, name, args)
			if !connected {
				return
			}
			if !stillSubscribed {
				subscriber = nil
			}
			continue
		}
		switch name {
		case "psync":
			if queued != nil {
				writeError(conn, "PSYNC inside MULTI is not allowed")
				continue
			}
			if handlePSync(conn, reader, store, args) {
				return
			}
		case "watch":
			if len(args) < 2 {
				writeArgumentError(conn, name)
			} else if queued != nil {
				writeError(conn, "WATCH inside MULTI is not allowed")
			} else {
				store.Watch(&watch, args[1:])
				writeSimpleString(conn, "OK")
			}
		case "multi":
			if len(args) != 1 {
				writeArgumentError(conn, name)
			} else if queued != nil {
				writeError(conn, "MULTI calls can not be nested")
			} else {
				queued = make([][]string, 0)
				writeSimpleString(conn, "OK")
			}
		case "exec", "discard":
			if len(args) != 1 {
				writeArgumentError(conn, name)
				continue
			}
			if queued == nil {
				writeError(conn, strings.ToUpper(name)+" without MULTI")
				continue
			}
			if name == "discard" {
				store.Unwatch(&watch)
				writeSimpleString(conn, "OK")
			} else {
				_, _ = io.WriteString(conn, store.Exec(queued, &watch))
			}
			queued = nil
		default:
			if queued != nil {
				queued = append(queued, args)
				writeSimpleString(conn, "QUEUED")
				continue
			}
			if name == "unwatch" && len(args) == 1 {
				store.Unwatch(&watch)
			}
			if name == "subscribe" {
				if len(args) < 2 {
					writeArgumentError(conn, name)
					continue
				}
				subscriber = newPubSubClient(conn)
				if !subscriber.subscribe(store, args[1:]) {
					return
				}
				continue
			}
			executeCommand(conn, store, args)
		}
	}
}

// executeCommand writes a RESP result to the client socket or the EXEC buffer.
func executeCommand(w io.Writer, store *Store, args []string) {
	name := strings.ToLower(args[0])
	switch name {
	case "acl":
		handleACL(w, store, args)
	case "auth":
		handleAuth(w, store, args)
	case "unwatch":
		// EXEC clears the watches before running queued commands.
		if len(args) != 1 {
			writeArgumentError(w, name)
			return
		}
		writeSimpleString(w, "OK")
	case "ping":
		writeSimpleString(w, "PONG")
	case "setbit", "getbit", "bitcount", "bitop":
		handleBitmap(w, store, args)
	case "geoadd", "geopos", "geodist", "geosearch", "zadd", "zrank", "zrange", "zcard", "zscore", "zrem":
		result := store.request(command{kind: cmdSortedSet, values: args})
		_, _ = io.WriteString(w, result.val)
	case "publish":
		handlePublish(w, store, args)
	case "unsubscribe":
		replyWithoutSubscriptions(w, args[1:])
	case "wait":
		handleWait(w, store, args)
	case "replconf":
		writeSimpleString(w, "OK")
	case "info":
		handleInfo(w, store, args)
	case "config":
		handleConfig(w, store, args)
	case "keys":
		if len(args) != 2 {
			writeArgumentError(w, name)
			return
		}
		if args[1] != "*" {
			writeError(w, "only KEYS * is supported")
			return
		}
		writeArray(w, store.request(command{kind: cmdKeys}).values)
	case "strlen":
        handleStrlen(w, store, args)
	case "echo":
		if len(args) < 2 {
			writeArgumentError(w, name)
			return
		}
		writeBulkString(w, args[1])
	case "set":
		handleSet(w, store, args)
	case "get":
		if len(args) < 2 {
			writeArgumentError(w, name)
			return
		}
		if value, ok := store.Get(args[1]); ok {
			writeBulkString(w, value)
		} else {
			_, _ = io.WriteString(w, "$-1\r\n")
		}
	case "incr":
		if len(args) != 2 {
			writeArgumentError(w, name)
			return
		}
		result := store.Incr(args[1])
		if result.err != "" {
			_, _ = io.WriteString(w, "-"+result.err+"\r\n")
			return
		}
		writeInteger(w, result.integer)
	case "type":
		if len(args) != 2 {
			writeArgumentError(w, name)
			return
		}
		writeSimpleString(w, store.Type(args[1]))
	case "xadd":
		handleXAdd(w, store, args)
	case "xrange":
		handleXRange(w, store, args)
	case "xread":
		handleXRead(w, store, args)
	case "rpush":
		if len(args) < 3 {
			writeArgumentError(w, name)
			return
		}
		writeInteger(w, int64(store.RPush(args[1], args[2:]...)))
	case "lpush":
		if len(args) < 3 {
			writeArgumentError(w, name)
			return
		}
		writeInteger(w, int64(store.LPush(args[1], args[2:]...)))
	case "lrange":
		handleLRange(w, store, args)
	case "llen":
		if len(args) < 2 {
			writeArgumentError(w, name)
			return
		}
		writeInteger(w, int64(store.LLen(args[1])))
	case "lpop":
		handleLPop(w, store, args)
	case "blpop":
		handleBLPop(w, store, args)
	default:
		writeError(w, "unknown command")
	}
}

func handleInfo(w io.Writer, store *Store, args []string) {
	if len(args) > 2 {
		writeArgumentError(w, "info")
		return
	}
	if len(args) == 2 {
		switch strings.ToLower(args[1]) {
		case "replication", "default", "all", "everything":
		default:
			writeBulkString(w, "")
			return
		}
	}
	replication := store.ReplicationInfo()
	info := "# Replication\r\nrole:" + replication.role + "\r\n"
	if replication.id != "" {
		info += fmt.Sprintf("master_replid:%s\r\nmaster_repl_offset:%d\r\n", replication.id, replication.offset)
	}
	writeBulkString(w, info)
}

// Replication passes io.Discard so SET can update the store without replying.
func handleSet(w io.Writer, store *Store, args []string) {
	if len(args) < 3 {
		writeArgumentError(w, "set")
		return
	}
	ttl, err := parseSetTTL(args)
	if err != nil {
		writeError(w, err.Error())
		return
	}
	if message := store.Set(args[1], args[2], ttl, args[3:]...); message != "" {
		writeError(w, message)
		return
	}
	writeSimpleString(w, "OK")
}

func handleLRange(w io.Writer, store *Store, args []string) {
	if len(args) < 4 {
		writeArgumentError(w, "lrange")
		return
	}
	start, startErr := strconv.Atoi(args[2])
	stop, stopErr := strconv.Atoi(args[3])
	if startErr != nil || stopErr != nil {
		writeError(w, "value is not an integer or out of range")
		return
	}
	writeArray(w, store.LRange(args[1], start, stop))
}

func handleLPop(w io.Writer, store *Store, args []string) {
	switch len(args) {
	case 2:
		items, ok := store.LPop(args[1], 1)
		if !ok {
			_, _ = io.WriteString(w, "$-1\r\n")
			return
		}
		writeBulkString(w, items[0])
	case 3:
		count, err := strconv.Atoi(args[2])
		if err != nil || count < 0 {
			writeError(w, "value is out of range, must be positive")
			return
		}
		items, _ := store.LPop(args[1], count)
		writeArray(w, items)
	default:
		writeArgumentError(w, "lpop")
	}
}

func handleBLPop(w io.Writer, store *Store, args []string) {
	if len(args) < 3 {
		writeArgumentError(w, "blpop")
		return
	}
	seconds, err := strconv.ParseFloat(args[len(args)-1], 64)
	nanoseconds := math.Ceil(seconds * float64(time.Second))
	if err != nil || math.IsNaN(seconds) || seconds < 0 || nanoseconds >= float64(math.MaxInt64) {
		writeError(w, "invalid BLPOP timeout")
		return
	}
	items := store.BLPop(args[1:len(args)-1], time.Duration(nanoseconds))
	if items == nil {
		// RESP2 represents a timed-out BLPOP as a null array.
		_, _ = io.WriteString(w, "*-1\r\n")
		return
	}
	writeArray(w, items)
}

func parseSetTTL(args []string) (time.Duration, error) {
	var ttl time.Duration

	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "EX":
			if i+1 >= len(args) {
				return 0, fmt.Errorf("syntax error")
			}
			sec, err := strconv.Atoi(args[i+1])
			if err != nil || sec <= 0 {
				return 0, fmt.Errorf("invalid expire time in SET command")
			}
			ttl = time.Duration(sec) * time.Second
			i++

		case "PX":
			if i+1 >= len(args) {
				return 0, fmt.Errorf("syntax error")
			}
			ms, err := strconv.Atoi(args[i+1])
			if err != nil || ms <= 0 {
				return 0, fmt.Errorf("invalid expire time in SET command")
			}
			ttl = time.Duration(ms) * time.Millisecond
			i++

		default:
			return 0, fmt.Errorf("syntax error")
		}
	}

	return ttl, nil
}

func handleStrlen(w io.Writer, store *Store, args []string) {
    if len(args) != 2 {
        writeArgumentError(w, "strlen")
        return
    }

    result := store.request(command{
        kind:   cmdStrlen,
        values: args,
    })

    switch result.err {
    case wrongTypeError:
        _, _ = io.WriteString(w, "-"+wrongTypeError+"\r\n")
    case "":
        writeInteger(w, result.integer)
    default:
        writeError(w, result.err)
    }
}
