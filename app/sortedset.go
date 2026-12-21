package main

import (
	"cmp"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
)

func (s *storeState) executeSortedSet(w io.Writer, args []string) {
	name := strings.ToLower(args[0])
	if len(args) < 2 {
		writeArgumentError(w, name)
		return
	}
	key := args[1]
	kind := s.keyType(key)
	if (kind != "none" && kind != "zset") || len(s.lists[key]) > 0 {
		_, _ = io.WriteString(w, "-"+wrongTypeError+"\r\n")
		return
	}
	members := s.sortedSets[key]
	switch name {
	case "geoadd":
		s.geoAdd(w, key, args[2:])
	case "geopos":
		writeGeoPositions(w, members, args[2:])
	case "geodist":
		writeGeoDistance(w, members, args[2:])
	case "geosearch":
		writeGeoSearch(w, members, args[2:])
	case "zadd":
		if len(args) < 4 || len(args)%2 != 0 {
			writeArgumentError(w, name)
			return
		}
		// Validate every score before changing the set.
		entries := make([]scoredMember, 0, (len(args)-2)/2)
		for i := 2; i < len(args); i += 2 {
			score, err := strconv.ParseFloat(args[i], 64)
			if err != nil || math.IsNaN(score) {
				writeError(w, "value is not a valid float")
				return
			}
			entries = append(entries, scoredMember{args[i+1], score})
		}
		writeInteger(w, s.addScores(key, entries, addOptions{}))
	case "zrank":
		if len(args) != 3 {
			writeArgumentError(w, name)
			return
		}
		if _, exists := members[args[2]]; !exists {
			_, _ = io.WriteString(w, "$-1\r\n")
			return
		}
		writeInteger(w, int64(slices.Index(orderedMembers(members), args[2])))
	case "zrange":
		if len(args) != 4 {
			writeArgumentError(w, name)
			return
		}
		start, startErr := strconv.Atoi(args[2])
		stop, stopErr := strconv.Atoi(args[3])
		if startErr != nil || stopErr != nil {
			writeError(w, "value is not an integer or out of range")
			return
		}
		size := len(members)
		if start < 0 {
			start = max(size+start, 0)
		}
		if stop < 0 {
			stop += size
		}
		stop = min(stop, size-1)
		if stop < start {
			_ = writeArray(w, nil)
			return
		}
		_ = writeArray(w, orderedMembers(members)[start:stop+1])
	case "zcard":
		if len(args) != 2 {
			writeArgumentError(w, name)
			return
		}
		writeInteger(w, int64(len(members)))
	case "zscore":
		if len(args) != 3 {
			writeArgumentError(w, name)
			return
		}
		score, exists := members[args[2]]
		if !exists {
			_, _ = io.WriteString(w, "$-1\r\n")
			return
		}
		switch {
		case math.IsInf(score, 1):
			writeBulkString(w, "inf")
		case math.IsInf(score, -1):
			writeBulkString(w, "-inf")
		default:
			writeBulkString(w, strconv.FormatFloat(score, 'f', -1, 64))
		}
	case "zrem":
		if len(args) < 3 {
			writeArgumentError(w, name)
			return
		}
		var removed int64
		for _, member := range args[2:] {
			if _, exists := members[member]; exists {
				delete(members, member)
				removed++
			}
		}
		if removed > 0 {
			if len(members) == 0 {
				delete(s.sortedSets, key)
			}
			s.markKeyModified(key)
		}
		writeInteger(w, removed)
	}
}

func orderedMembers(members map[string]float64) []string {
	names := make([]string, 0, len(members))
	for name := range members {
		names = append(names, name)
	}
	slices.SortFunc(names, func(a, b string) int {
		if byScore := cmp.Compare(members[a], members[b]); byScore != 0 {
			return byScore
		}
		return strings.Compare(a, b)
	})
	return names
}

type scoredMember struct {
	member string
	score  float64
}

type addOptions struct{ nx, xx, ch bool }

// Apply a fully validated batch in order, including repeated members.
func (s *storeState) addScores(key string, entries []scoredMember, opts addOptions) int64 {
	members := s.sortedSets[key]
	var added, changed int64
	for _, e := range entries {
		old, exists := members[e.member]
		if exists && (opts.nx || old == e.score) || !exists && opts.xx {
			continue
		}
		if members == nil {
			members = make(map[string]float64)
			s.sortedSets[key] = members
		}
		if !exists {
			added++
		}
		members[e.member] = e.score
		changed++
	}
	if changed > 0 {
		s.markKeyModified(key)
	}
	if opts.ch {
		return changed
	}
	return added
}
