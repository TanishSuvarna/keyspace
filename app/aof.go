package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type aofLog struct {
	file       *os.File
	syncWrites bool
	err        error
}

func initializeAOF(config persistenceConfig) (*aofLog, error) {
	if !strings.EqualFold(config.aof.appendOnly, "yes") {
		return nil, nil
	}

	dir := filepath.Join(config.dir, config.aof.dirName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create AOF directory: %w", err)
	}

	manifestPath := filepath.Join(dir, config.aof.filename+".manifest")
	manifest, err := os.ReadFile(manifestPath)
	if errors.Is(err, os.ErrNotExist) {
		filename := config.aof.filename + ".1.incr.aof"
		file, openErr := os.OpenFile(filepath.Join(dir, filename), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if openErr != nil {
			return nil, fmt.Errorf("create AOF file: %w", openErr)
		}
		if err := file.Close(); err != nil {
			return nil, fmt.Errorf("close AOF file: %w", err)
		}
		if err := createAOFManifest(manifestPath, filepath.Base(filename)); err != nil {
			return nil, fmt.Errorf("create AOF manifest: %w", err)
		}
		manifest, err = os.ReadFile(manifestPath)
	}
	if err != nil {
		return nil, fmt.Errorf("read AOF manifest: %w", err)
	}
	filename, err := activeAOFFilename(string(manifest))
	if err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(dir, filename), os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		return nil, fmt.Errorf("open AOF file: %w", err)
	}
	return &aofLog{file: file, syncWrites: strings.EqualFold(config.aof.fsync, "always")}, nil
}

func (log *aofLog) replay(store *Store) error {
	reader := bufio.NewReader(log.file)
	for {
		// EOF between commands is normal. EOF inside a command is an error.
		if _, err := reader.Peek(1); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		args, err := parseCommand(reader)
		if err != nil {
			return err
		}
		if len(args) == 2 && strings.EqualFold(args[0], "DEL") {
			store.request(command{kind: cmdClearBitmap, key: args[1]})
			continue
		}
		if len(args) == 0 || !strings.EqualFold(args[0], "SET") {
			return errors.New("unsupported command in AOF")
		}
		var response strings.Builder
		executeCommand(&response, store, args)
		if response.String() != "+OK\r\n" {
			return fmt.Errorf("could not replay SET: %s", strings.TrimSpace(response.String()))
		}
	}
}

func activeAOFFilename(manifest string) (string, error) {
	var filename string
	var latest int64
	for _, line := range strings.Split(manifest, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) < 6 || fields[0] != "file" || fields[2] != "seq" || fields[4] != "type" {
			return "", fmt.Errorf("invalid AOF manifest entry %q", line)
		}
		seq, err := strconv.ParseInt(fields[3], 10, 64)
		if err != nil || seq < 1 || !filepath.IsLocal(fields[1]) || filepath.Base(fields[1]) != fields[1] {
			return "", fmt.Errorf("invalid AOF manifest entry %q", line)
		}
		if fields[5] == "i" && seq > latest {
			filename, latest = fields[1], seq
		}
	}
	if filename == "" {
		return "", errors.New("AOF manifest has no incremental file")
	}
	return filename, nil
}

func (log *aofLog) append(args []string) error {
	if log.err != nil {
		return log.err
	}
	_, log.err = log.file.WriteString(encodeArray(args))
	if log.err == nil && log.syncWrites {
		log.err = log.file.Sync()
	}
	return log.err
}

func createAOFManifest(path, filename string) error {
	manifest, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}

	_, writeErr := fmt.Fprintf(manifest, "file %s seq 1 type i\n", filename)
	if err := errors.Join(writeErr, manifest.Close()); err != nil {
		return errors.Join(err, os.Remove(path))
	}
	return nil
}
