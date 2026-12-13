package main

import (
	"io"
	"strings"
)

func subscribe(w io.Writer, subscriptions map[string]struct{}, channels []string) error {
	if len(channels) == 0 {
		writeArgumentError(w, "subscribe")
		return nil
	}

	for _, channel := range channels {
		subscriptions[channel] = struct{}{}

		var response strings.Builder
		response.WriteString("*3\r\n")
		writeBulkString(&response, "subscribe")
		writeBulkString(&response, channel)
		writeInteger(&response, int64(len(subscriptions)))
		if _, err := io.WriteString(w, response.String()); err != nil {
			return err
		}
	}
	return nil
}
