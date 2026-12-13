package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

func loadRDB(config persistenceConfig) (map[string]entry, error) {
	filename := filepath.Join(config.dir, config.dbFilename)
	data, err := os.ReadFile(filename)
	if errors.Is(err, os.ErrNotExist) {
		return make(map[string]entry), nil
	}
	if err != nil {
		return nil, err
	}
	entries, err := parseRDB(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", filename, err)
	}
	return entries, nil
}

func parseRDB(r *bytes.Reader) (map[string]entry, error) {
	var header [9]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	if string(header[:]) != "REDIS0011" {
		return nil, fmt.Errorf("unsupported RDB header %q", header)
	}
	entries := make(map[string]entry)
	var expiry time.Time
	for {
		opcode, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		if !expiry.IsZero() && opcode != 0x00 {
			return nil, fmt.Errorf("expected a string record after RDB expiry")
		}
		switch opcode {
		case 0xFA: // AUX metadata holds two encoded strings.
			for range 2 {
				if _, err := readRDBString(r); err != nil {
					return nil, err
				}
			}
		case 0xFE: // SELECTDB
			index, err := readRDBSize(r)
			if err != nil {
				return nil, err
			}
			if index != 0 {
				return nil, fmt.Errorf("unsupported RDB database %d", index)
			}
		case 0xFB: // RESIZEDB describes key and expiry table sizes.
			for range 2 {
				if _, err := readRDBSize(r); err != nil {
					return nil, err
				}
			}
		case 0xFC:
			var milliseconds int64
			if err := binary.Read(r, binary.LittleEndian, &milliseconds); err != nil {
				return nil, err
			}
			expiry = time.UnixMilli(milliseconds)
		case 0xFD:
			var seconds uint32
			if err := binary.Read(r, binary.LittleEndian, &seconds); err != nil {
				return nil, err
			}
			expiry = time.Unix(int64(seconds), 0)
		case 0x00: // String key and string value.
			key, err := readRDBString(r)
			if err != nil {
				return nil, err
			}
			value, err := readRDBString(r)
			if err != nil {
				return nil, err
			}
			entries[key] = entry{val: value, expiresAt: expiry}
			expiry = time.Time{}
		case 0xFF:
			var checksum [8]byte
			if _, err := io.ReadFull(r, checksum[:]); err != nil {
				return nil, err
			}
			return entries, nil
		default:
			return nil, fmt.Errorf("unsupported RDB opcode or value type %#02x", opcode)
		}
	}
}

func readRDBSize(r *bytes.Reader) (uint64, error) {
	size, encoded, err := readRDBLength(r)
	if err == nil && encoded {
		return 0, fmt.Errorf("unexpected string encoding in RDB size")
	}
	return size, err
}

// When encoded is true, value is a string encoding tag instead of a length.
func readRDBLength(r *bytes.Reader) (value uint64, encoded bool, err error) {
	first, err := r.ReadByte()
	if err != nil {
		return 0, false, err
	}
	switch first >> 6 {
	case 0:
		return uint64(first), false, nil
	case 1:
		next, err := r.ReadByte()
		return uint64(first&0x3F)<<8 | uint64(next), false, err
	case 2:
		switch first {
		case 0x80:
			var length uint32
			err := binary.Read(r, binary.BigEndian, &length)
			return uint64(length), false, err
		case 0x81:
			var length uint64
			err := binary.Read(r, binary.BigEndian, &length)
			return length, false, err
		default:
			return 0, false, fmt.Errorf("unsupported RDB length prefix %#02x", first)
		}
	default:
		return uint64(first & 0x3F), true, nil
	}
}

func readRDBString(r *bytes.Reader) (string, error) {
	length, encoded, err := readRDBLength(r)
	if err != nil {
		return "", err
	}
	if !encoded {
		if length > uint64(r.Len()) {
			return "", io.ErrUnexpectedEOF
		}
		data := make([]byte, int(length))
		_, err := io.ReadFull(r, data)
		return string(data), err
	}
	var value int64
	switch length {
	case 0:
		b, readErr := r.ReadByte()
		value, err = int64(int8(b)), readErr
	case 1:
		var n int16
		err = binary.Read(r, binary.LittleEndian, &n)
		value = int64(n)
	case 2:
		var n int32
		err = binary.Read(r, binary.LittleEndian, &n)
		value = int64(n)
	default:
		return "", fmt.Errorf("unsupported RDB string encoding %d", length)
	}
	if err != nil {
		return "", err
	}
	return strconv.FormatInt(value, 10), nil
}
