package main

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const wrongTypeError = "WRONGTYPE Operation against a key holding the wrong kind of value"

func readLine(reader *bufio.Reader) (string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(line, "\r\n"), nil
}

// parseCommand consumes one RESP or inline command. The buffered reader retains
// any bytes already fetched for later commands on the same connection.
func parseCommand(reader *bufio.Reader) ([]string, error) {
	header, err := readLine(reader)
	if err != nil {
		return nil, err
	}
	if header == "" {
		return nil, fmt.Errorf("empty command header")
	}
	if header[0] != '*' {
		return strings.Fields(header), nil
	}

	argCount, err := strconv.Atoi(header[1:])
	if err != nil || argCount < 0 {
		return nil, fmt.Errorf("invalid array length: %q", header)
	}

	args := make([]string, argCount)
	for i := 0; i < argCount; i++ {
		bulkHeader, err := readLine(reader)
		if err != nil {
			return nil, err
		}
		if len(bulkHeader) < 2 || bulkHeader[0] != '$' {
			return nil, fmt.Errorf("expected bulk string, got %q", bulkHeader)
		}

		byteLen, err := strconv.Atoi(bulkHeader[1:])
		if err != nil || byteLen < 0 {
			return nil, fmt.Errorf("invalid bulk string length: %q", bulkHeader)
		}

		// A TCP read can return only part of a bulk string.
		buf := make([]byte, byteLen)
		if _, err := io.ReadFull(reader, buf); err != nil {
			return nil, err
		}

		crlf := make([]byte, 2)
		if _, err := io.ReadFull(reader, crlf); err != nil {
			return nil, err
		}

		args[i] = string(buf)
	}

	return args, nil
}

func writeSimpleString(w io.Writer, value string) {
	_, _ = io.WriteString(w, "+"+value+"\r\n")
}

func writeBulkString(w io.Writer, value string) {
	_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(value), value)
}

func writeArray(w io.Writer, values []string) error {
	_, err := io.WriteString(w, encodeArray(values))
	return err
}

func encodeArray(values []string) string {
	var response strings.Builder
	_, _ = fmt.Fprintf(&response, "*%d\r\n", len(values))
	for _, value := range values {
		writeBulkString(&response, value)
	}
	return response.String()
}

func writeStreamEntries(w io.Writer, entries []streamEntry) {
	var response strings.Builder
	_, _ = fmt.Fprintf(&response, "*%d\r\n", len(entries))
	for _, entry := range entries {
		response.WriteString("*2\r\n")
		writeBulkString(&response, entry.id.String())
		writeArray(&response, entry.fields)
	}
	_, _ = io.WriteString(w, response.String())
}

func writeInteger(w io.Writer, value int64) {
	_, _ = fmt.Fprintf(w, ":%d\r\n", value)
}

func writeError(w io.Writer, message string) {
	_, _ = fmt.Fprintf(w, "-ERR %s\r\n", message)
}

func writeArgumentError(w io.Writer, name string) {
	writeError(w, fmt.Sprintf("wrong number of arguments for '%s' command", name))
}
