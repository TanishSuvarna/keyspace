package main

import (
	"io"
	"math"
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
	case "zadd":
		if len(args) < 4 || len(args)%2 != 0 {
			writeArgumentError(w, name)
			return
		}
		// Validate every score before changing the set.
		scores := make([]float64, 0, (len(args)-2)/2)
		for i := 2; i < len(args); i += 2 {
			score, err := strconv.ParseFloat(args[i], 64)
			if err != nil || math.IsNaN(score) {
				writeError(w, "value is not a valid float")
				return
			}
			scores = append(scores, score)
		}
		if members == nil {
			members = make(map[string]float64)
			s.sortedSets[key] = members
		}
		var added int64
		changed := false
		for i, score := range scores {
			member := args[3+2*i]
			oldScore, exists := members[member]
			if !exists {
				added++
			}
			if !exists || oldScore != score {
				changed = true
				members[member] = score
			}
		}
		if changed {
			s.markKeyModified(key)
		}
		writeInteger(w, added)
	}
}
