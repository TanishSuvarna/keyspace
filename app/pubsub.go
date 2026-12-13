package main

import (
	"io"
	"net"
	"slices"
	"strings"
)

type pubSubClient struct {
	channels map[string]struct{}
	conn     net.Conn
	outgoing chan string
	done     chan struct{} // Closed when the socket writer has finished.
	closed   bool // Owned by the store goroutine.
}

const pubSubQueueSize = 64

func (client *pubSubClient) writeMessages() {
	defer close(client.done)
	for frame := range client.outgoing {
		if _, err := io.WriteString(client.conn, frame); err != nil {
			_ = client.conn.Close()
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
		s.unsubscribeChannel(client, channel)
	}
	close(client.outgoing)
}

func (s *storeState) unsubscribeChannel(client *pubSubClient, channel string) {
	delete(client.channels, channel)
	clients := s.subscribers[channel]
	delete(clients, client)
	if len(clients) == 0 {
		delete(s.subscribers, channel)
	}
}

func (s *storeState) unsubscribe(client *pubSubClient, channels []string) reply {
	if client.closed {
		return reply{}
	}
	if len(channels) == 0 {
		for channel := range client.channels {
			channels = append(channels, channel)
		}
		slices.Sort(channels)
	}
	var response strings.Builder
	for _, channel := range channels {
		s.unsubscribeChannel(client, channel)
		writeUnsubscribeFrame(&response, &channel, len(client.channels))
	}
	if !s.enqueuePubSub(client, response.String()) {
		return reply{}
	}
	if len(client.channels) == 0 {
		// Closing the queue lets the writer drain the final reply before stopping.
		s.removeSubscriber(client)
	}
	return reply{ok: true, length: len(client.channels)}
}

func writeUnsubscribeFrame(w io.Writer, channel *string, count int) {
	_, _ = io.WriteString(w, "*3\r\n")
	writeBulkString(w, "unsubscribe")
	if channel == nil {
		_, _ = io.WriteString(w, "$-1\r\n")
	} else {
		writeBulkString(w, *channel)
	}
	writeInteger(w, int64(count))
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
