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
		if len(args) != 4 {
			writeArgumentError(w, name)
			return
		}
		score, err := strconv.ParseFloat(args[2], 64)
		if err != nil || math.IsNaN(score) {
			writeError(w, "value is not a valid float")
			return
		}
		member := args[3]
		if members == nil {
			members = make(map[string]float64)
			s.sortedSets[key] = members
		}
		oldScore, exists := members[member]
		members[member] = score
		if !exists || oldScore != score {
			s.markKeyModified(key)
		}
		if exists {
			writeInteger(w, 0)
		} else {
			writeInteger(w, 1)
		}
	}
}
