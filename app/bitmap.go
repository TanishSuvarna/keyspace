package main

import (
	"io"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"time"
)

func handleBitmap(w io.Writer, store *Store, args []string) {
	name := strings.ToLower(args[0])
	switch name {
	case "getbit":
		if len(args) != 3 {
			writeArgumentError(w, name)
			return
		}
	case "setbit":
		if len(args) != 4 {
			writeArgumentError(w, name)
			return
		}
    case "bitcount":
        if len(args) != 2 && len(args) != 4 {
            writeArgumentError(w, name)
            return
        }
	case "bitop":
		if len(args) < 4 {
			writeArgumentError(w, name)
			return
		}
	}
	result := store.request(command{kind: cmdBitmap, values: args})
	switch result.err {
	case wrongTypeError:
		_, _ = io.WriteString(w, "-"+wrongTypeError+"\r\n")
	case "":
		if (name == "setbit" || name == "bitop") && store.writeOffset != nil {
			*store.writeOffset = result.replication.offset
		}
		writeInteger(w, result.integer)
	default:
		writeError(w, result.err)
	}
}

// Missing keys read as an empty string. Only a write creates a key.
func (s *storeState) bitmapSource(key string) (entry, bool) {
	if len(s.lists[key]) > 0 || s.streams[key] != nil || s.sortedSets[key] != nil {
		return entry{}, false
	}
	item, _ := s.liveString(key)
	return item, true
}

func (s *storeState) executeBitmap(args []string) reply {
	name := strings.ToLower(args[0])
	if name == "bitop" {
		return s.bitOperation(strings.ToUpper(args[1]), args[2], args[3:])
	}
	key := args[1]
	item, ok := s.bitmapSource(key)
	if !ok {
		return reply{err: wrongTypeError}
	}
    if name == "bitcount" {
        length := int64(len(item.val))
        start, end := int64(0), length-1

        if len(args) == 4 {
            var err error

            start, err = strconv.ParseInt(args[2], 10, 64)
            if err != nil || start < 0 {
                return reply{err: "value is not an integer or out of range"}
            }

            end, err = strconv.ParseInt(args[3], 10, 64)
            if err != nil || end < 0 {
                return reply{err: "value is not an integer or out of range"}
            }
        }

        // Clamp end to the last available byte.
        end = min(end, length-1)

        // Handle missing keys and invalid ranges.
        if length == 0 || start >= length || start > end {
            return reply{integer: 0}
        }

        var count int64

        // Both start and end are inclusive byte indexes.
        for i := start; i <= end; i++ {
            count += int64(bits.OnesCount8(item.val[i]))
        }

        return reply{integer: count}
    }

	// Redis numbers bits from the most significant bit of the first byte.
	offset, err := strconv.ParseUint(args[2], 10, 32)
	if err != nil {
		return reply{err: "bit offset is not an integer or out of range"}
	}
	index := int(offset / 8)
	mask := byte(0x80 >> (offset % 8))
	var previous int64
	if index < len(item.val) && item.val[index]&mask != 0 {
		previous = 1
	}
	if name == "getbit" {
		return reply{integer: previous}
	}
	if args[3] != "0" && args[3] != "1" {
		return reply{err: "bit is not an integer or out of range"}
	}

	// Go strings are immutable. A new byte slice also zero-fills any gap.
	data := make([]byte, max(len(item.val), index+1))
	copy(data, item.val)
	if args[3] == "1" {
		data[index] |= mask
	} else {
		data[index] &^= mask
	}
	item.val = string(data)
	// Preserve the original deadline locally and forward the remaining TTL.
	var options []string
	if !item.expiresAt.IsZero() {
		ms := max(1, time.Until(item.expiresAt).Milliseconds())
		options = []string{"PX", strconv.FormatInt(ms, 10)}
	}
	return reply{integer: previous, err: s.storeString(key, item, options)}
}

func (s *storeState) bitOperation(op, dest string, keys []string) reply {
	if op != "AND" && op != "OR" {
		return reply{err: "syntax error"}
	}
	// Read every source before replacing dest, which can itself be a source.
	sources := make([]string, len(keys))
	longest, shortest := 0, math.MaxInt
	for i, key := range keys {
		item, ok := s.bitmapSource(key)
		if !ok {
			return reply{err: wrongTypeError}
		}
		sources[i] = item.val
		longest = max(longest, len(item.val))
		shortest = min(shortest, len(item.val))
	}
	if longest == 0 {
		return s.clearBitmapDestination(dest)
	}
	data := make([]byte, longest)
	if op == "AND" {
		// Beyond the shortest source at least one operand is zero.
		copy(data, sources[0][:shortest])
		for _, src := range sources[1:] {
			for i := 0; i < shortest; i++ {
				data[i] &= src[i]
			}
		}
	} else {
		// Zero padding cannot change OR, so visit only the available bytes.
		for _, src := range sources {
			for i := 0; i < len(src); i++ {
				data[i] |= src[i]
			}
		}
	}
	return reply{integer: int64(longest), err: s.storeString(dest, entry{val: string(data)}, nil)}
}

// An empty BITOP result removes the destination, even if its old type was a list.
func (s *storeState) clearBitmapDestination(key string) reply {
	if s.keyType(key) == "none" && len(s.lists[key]) == 0 {
		return reply{}
	}
	args := []string{"DEL", key}
	if s.aof != nil {
		if err := s.aof.append(args); err != nil {
			return reply{err: "could not persist DEL to AOF: " + err.Error()}
		}
	}
	delete(s.strings, key)
	delete(s.lists, key)
	delete(s.streams, key)
	delete(s.sortedSets, key)
	s.markKeyModified(key)
	if len(s.replicas) > 0 {
		s.propagate(args)
	}
	return reply{}
}
