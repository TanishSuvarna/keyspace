package main

import (
	"io"
	"net"
	"strings"
)

type pubSubClient struct {
	channels map[string]struct{}
	conn     net.Conn
	outgoing chan string
	closed   bool // Owned by the store goroutine.
}

const pubSubQueueSize = 64

func (client *pubSubClient) writeMessages() {
	defer client.conn.Close()
	for frame := range client.outgoing {
		if _, err := io.WriteString(client.conn, frame); err != nil {
			return
		}
	}
}

func (s *storeState) enqueuePubSub(client *pubSubClient, frame string) bool {
	if client.closed {
		return false
	}
	select {
	case client.outgoing <- frame:
		return true
	default:
		// Closing the socket also interrupts a writer blocked on a slow client.
		_ = client.conn.Close()
		s.removeSubscriber(client)
		return false
	}
}

func (s *storeState) removeSubscriber(client *pubSubClient) {
	if client.closed {
		return
	}
	client.closed = true
	for channel := range client.channels {
		clients := s.subscribers[channel]
		delete(clients, client)
		if len(clients) == 0 {
			delete(s.subscribers, channel)
		}
	}
	close(client.outgoing)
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

func subscriptionFrame(channel string, count int) string {
	var response strings.Builder
	response.WriteString("*3\r\n")
	writeBulkString(&response, "subscribe")
	writeBulkString(&response, channel)
	writeInteger(&response, int64(count))
	return response.String()
}

func handlePublish(w io.Writer, store *Store, args []string) {
	if len(args) != 3 {
		writeArgumentError(w, "publish")
		return
	}
	result := store.request(command{kind: cmdPublish, key: args[1], val: args[2]})
	writeInteger(w, result.integer)
}
