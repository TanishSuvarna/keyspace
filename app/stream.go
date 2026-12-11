package main

import (
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
)

type streamID struct {
	milliseconds uint64 // Time component, compared first when ordering entries.
	sequence     uint64 // Orders entries with the same time component.
}

type streamCursor struct {
	key         string
	after       streamID // XREAD only returns entries with IDs greater than this.
	startAtTail bool     // Resolve $ to the current tail in the store before waiting.
}

type streamRead struct {
	key     string
	entries []streamEntry
}

type streamIDMode int

const (
	explicitID streamIDMode = iota
	generateSequence
	generateFullID
)

func parseStreamID(value string) (streamID, streamIDMode, bool) {
	if value == "*" {
		return streamID{}, generateFullID, true
	}
	milliseconds, sequence, found := strings.Cut(value, "-")
	if !found {
		return streamID{}, explicitID, false
	}
	ms, err := strconv.ParseUint(milliseconds, 10, 64)
	if err != nil {
		return streamID{}, explicitID, false
	}
	if sequence == "*" {
		return streamID{milliseconds: ms}, generateSequence, true
	}
	seq, err := strconv.ParseUint(sequence, 10, 64)
	return streamID{milliseconds: ms, sequence: seq}, explicitID, err == nil
}

func (id streamID) after(other streamID) bool {
	return id.milliseconds > other.milliseconds ||
		(id.milliseconds == other.milliseconds && id.sequence > other.sequence)
}

func (id streamID) String() string {
	return strconv.FormatUint(id.milliseconds, 10) + "-" + strconv.FormatUint(id.sequence, 10)
}

func handleXAdd(w io.Writer, store *Store, args []string) {
	if len(args) < 5 || len(args)%2 == 0 {
		writeArgumentError(w, "xadd")
		return
	}
	id, mode, ok := parseStreamID(args[2])
	if !ok {
		_, _ = io.WriteString(w, "-ERR Invalid stream ID specified as stream command argument\r\n")
		return
	}
	result := store.XAdd(args[1], id, mode, args[3:])
	if result.err != "" {
		_, _ = io.WriteString(w, "-"+result.err+"\r\n")
		return
	}
	writeBulkString(w, result.val)
}

func parseStreamRangeBound(value string, defaultSequence uint64) (streamID, bool) {
	switch value {
	case "-":
		return streamID{}, true
	case "+":
		return streamID{milliseconds: math.MaxUint64, sequence: math.MaxUint64}, true
	}
	if !strings.Contains(value, "-") {
		milliseconds, err := strconv.ParseUint(value, 10, 64)
		return streamID{milliseconds: milliseconds, sequence: defaultSequence}, err == nil
	}
	id, mode, ok := parseStreamID(value)
	return id, ok && mode == explicitID
}

func handleXRange(w io.Writer, store *Store, args []string) {
	if len(args) != 4 {
		writeArgumentError(w, "xrange")
		return
	}
	start, startOK := parseStreamRangeBound(args[2], 0)
	end, endOK := parseStreamRangeBound(args[3], math.MaxUint64)
	if !startOK || !endOK {
		writeError(w, "Invalid stream ID specified as stream command argument")
		return
	}
	result := store.XRange(args[1], start, end)
	if result.err != "" {
		_, _ = io.WriteString(w, "-"+result.err+"\r\n")
		return
	}
	writeStreamEntries(w, result.entries)
}

func handleXRead(w io.Writer, store *Store, args []string) {
	options := args[1:]
	block := len(options) > 0 && strings.EqualFold(options[0], "block")
	var timeout time.Duration
	if block {
		if len(options) < 2 {
			writeArgumentError(w, "xread")
			return
		}
		milliseconds, err := strconv.ParseInt(options[1], 10, 64)
		if err != nil || milliseconds < 0 || milliseconds > int64(math.MaxInt64/time.Millisecond) {
			writeError(w, "invalid XREAD timeout")
			return
		}
		timeout = time.Duration(milliseconds) * time.Millisecond
		options = options[2:]
	}
	if len(options) < 3 || len(options)%2 == 0 {
		writeArgumentError(w, "xread")
		return
	}
	if !strings.EqualFold(options[0], "streams") {
		writeError(w, "syntax error")
		return
	}
	count := (len(options) - 1) / 2
	keys, ids := options[1:1+count], options[1+count:]
	cursors := make([]streamCursor, count)
	for i, key := range keys {
		if block && ids[i] == "$" {
			cursors[i] = streamCursor{key: key, startAtTail: true}
			continue
		}
		after, ok := parseStreamRangeBound(ids[i], 0)
		if !ok || ids[i] == "-" || ids[i] == "+" {
			writeError(w, "Invalid stream ID specified as stream command argument")
			return
		}
		cursors[i] = streamCursor{key: key, after: after}
	}
	var result reply
	if block {
		result = store.BlockingXRead(cursors, timeout)
	} else {
		result = store.XRead(cursors)
	}
	if result.err != "" {
		_, _ = io.WriteString(w, "-"+result.err+"\r\n")
		return
	}
	if len(result.streams) == 0 {
		_, _ = io.WriteString(w, "*-1\r\n")
		return
	}

	var response strings.Builder
	_, _ = fmt.Fprintf(&response, "*%d\r\n", len(result.streams))
	for _, stream := range result.streams {
		response.WriteString("*2\r\n")
		writeBulkString(&response, stream.key)
		writeStreamEntries(&response, stream.entries)
	}
	_, _ = io.WriteString(w, response.String())
}
