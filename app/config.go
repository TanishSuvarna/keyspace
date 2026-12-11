package main

import (
	"io"
	"path"
	"strings"
)

type rdbConfig struct {
	dir        string // Directory containing the snapshot.
	dbFilename string // Filename within dir.
}

func handleConfig(w io.Writer, store *Store, args []string) {
	if len(args) < 3 {
		writeArgumentError(w, "config")
		return
	}
	if !strings.EqualFold(args[1], "GET") {
		writeError(w, "unsupported CONFIG subcommand")
		return
	}
	config := store.request(command{kind: cmdRDBConfig}).rdbConfig
	var values []string
	for _, setting := range []struct{ name, value string }{
		{"dir", config.dir},
		{"dbfilename", config.dbFilename},
	} {
		for _, pattern := range args[2:] {
			if matches, _ := path.Match(strings.ToLower(pattern), setting.name); matches {
				values = append(values, setting.name, setting.value)
				break
			}
		}
	}
	writeArray(w, values)
}
