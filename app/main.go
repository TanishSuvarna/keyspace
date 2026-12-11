package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

func main() {
	port := flag.Int("port", 6379, "TCP port to listen on")
	replicaOf := flag.String("replicaof", "", "upstream Redis server as \"host port\"")
	dir := flag.String("dir", ".", "directory containing the RDB snapshot")
	dbFilename := flag.String("dbfilename", "dump.rdb", "RDB snapshot filename")
	flag.Parse()

	upstream, err := parseReplicaAddress(*replicaOf)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	role := "master"
	if upstream != "" {
		role = "slave"
	}
	config := rdbConfig{dir: *dir, dbFilename: *dbFilename}
	initialStrings, err := loadRDB(config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load RDB snapshot: %v\n", err)
		os.Exit(1)
	}

	address := fmt.Sprintf("0.0.0.0:%d", *port)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to listen on %s: %v\n", address, err)
		os.Exit(1)
	}
	defer listener.Close()

	store := NewStore(100*time.Millisecond, role, config, initialStrings)
	if upstream != "" {
		// Upstream replication and accepting local clients run independently.
		go func() {
			if err := replicateFromPrimary(upstream, listener.Addr().(*net.TCPAddr).Port, store); err != nil {
				fmt.Fprintf(os.Stderr, "Replication from %s: %v\n", upstream, err)
			}
		}()
	}

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Error accepting connection:", err)
			continue
		}
		go handleClient(conn, store)
	}
}

func parseReplicaAddress(value string) (string, error) {
	if value == "" {
		return "", nil
	}
	fields := strings.Fields(value)
	if len(fields) != 2 {
		return "", fmt.Errorf("--replicaof requires \"host port\"")
	}
	port, err := strconv.ParseUint(fields[1], 10, 16)
	if err != nil || port == 0 {
		return "", fmt.Errorf("--replicaof requires a port from 1 to 65535")
	}
	return net.JoinHostPort(fields[0], strconv.FormatUint(port, 10)), nil
}
