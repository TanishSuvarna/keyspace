package main

import (
	"io"
	"path"
	"strings"
)

type persistenceConfig struct {
	dir        string // Base directory for persistence files.
	dbFilename string // Filename within dir.
	aof        aofConfig
}

type aofConfig struct {
	appendOnly string
	dirName    string
	filename   string
	fsync      string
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
	config := store.request(command{kind: cmdPersistenceConfig}).config
	var values []string
	for _, setting := range []struct{ name, value string }{
		{"dir", config.dir},
		{"dbfilename", config.dbFilename},
		{"appendonly", config.aof.appendOnly},
		{"appenddirname", config.aof.dirName},
		{"appendfilename", config.aof.filename},
		{"appendfsync", config.aof.fsync},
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
