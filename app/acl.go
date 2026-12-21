package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"io"
	"strings"
)

const defaultUsername = "default"

func passwordHash(password string) string {
	sum := sha256.Sum256([]byte(password))
	return hex.EncodeToString(sum[:])
}

func matchesPassword(hashes []string, candidate string) bool {
	match := 0
	for _, hash := range hashes {
		match |= subtle.ConstantTimeCompare([]byte(hash), []byte(candidate))
	}
	return match == 1
}

func handleAuth(w io.Writer, store *Store, args []string) {
	if len(args) != 2 && len(args) != 3 {
		writeArgumentError(w, "auth")
		return
	}
	username := defaultUsername
	if len(args) == 3 {
		username = args[1]
	}
	hashes := store.request(command{kind: cmdGetPasswords}).values
	if len(args) == 2 && len(hashes) == 0 {
		writeError(w, "AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?")
		return
	}
	if username != defaultUsername || (len(hashes) > 0 && !matchesPassword(hashes, passwordHash(args[len(args)-1]))) {
		_, _ = io.WriteString(w, "-WRONGPASS invalid username-password pair or user is disabled.\r\n")
		return
	}
	store.username = username
	writeSimpleString(w, "OK")
}

func handleACL(w io.Writer, store *Store, args []string) {
	if len(args) < 2 {
		writeArgumentError(w, "acl")
		return
	}
	switch strings.ToLower(args[1]) {
	case "whoami":
		if len(args) != 2 {
			writeArgumentError(w, "acl|whoami")
			return
		}
		writeBulkString(w, store.username)
	case "getuser":
		if len(args) != 3 {
			writeArgumentError(w, "acl|getuser")
			return
		}
		if args[2] != defaultUsername {
			_, _ = io.WriteString(w, "*-1\r\n")
			return
		}
		hashes := store.request(command{kind: cmdGetPasswords}).values
		flags := []string{"on"}
		if len(hashes) == 0 {
			flags = append(flags, "nopass")
		}
		_, _ = io.WriteString(w, "*4\r\n")
		writeBulkString(w, "flags")
		_ = writeArray(w, flags)
		writeBulkString(w, "passwords")
		_ = writeArray(w, hashes)
	case "setuser":
		if len(args) < 3 {
			writeArgumentError(w, "acl|setuser")
			return
		}
		if args[2] != defaultUsername {
			writeError(w, "only the default user is supported")
			return
		}
		// Validate the whole batch before applying any password changes.
		hashes := make([]string, 0, len(args)-3)
		for _, rule := range args[3:] {
			password, ok := strings.CutPrefix(rule, ">")
			if !ok {
				writeError(w, "unsupported ACL rule")
				return
			}
			hashes = append(hashes, passwordHash(password))
		}
		store.request(command{kind: cmdAddPasswords, values: hashes})
		writeSimpleString(w, "OK")
	default:
		writeError(w, "unknown ACL subcommand")
	}
}
