package main

import (
	"io"
	"strings"
)

type pubSubClient struct {
	channels map[string]struct{}
}

func allowedInSubscribedMode(name string) bool {
	switch name {
	case "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ping", "quit":
		return true
	default:
		return false
	}
}

func subscribedPing(w io.Writer, payload []string) error {
	if len(payload) > 1 {
		writeArgumentError(w, "ping")
		return nil
	}
	message := ""
	if len(payload) == 1 {
		message = payload[0]
	}
	return writeArray(w, []string{"pong", message})
}

func subscribe(w io.Writer, store *Store, client *pubSubClient, channels []string) error {
	if len(channels) == 0 {
		writeArgumentError(w, "subscribe")
		return nil
	}

	for _, channel := range channels {
		store.request(command{kind: cmdSubscribe, key: channel, subscriber: client})

		var response strings.Builder
		response.WriteString("*3\r\n")
		writeBulkString(&response, "subscribe")
		writeBulkString(&response, channel)
		writeInteger(&response, int64(len(client.channels)))
		if _, err := io.WriteString(w, response.String()); err != nil {
			return err
		}
	}
	return nil
}

func handlePublish(w io.Writer, store *Store, args []string) {
	if len(args) != 3 {
		writeArgumentError(w, "publish")
		return
	}
	result := store.request(command{kind: cmdPublish, key: args[1], val: args[2]})
	writeInteger(w, result.integer)
}
