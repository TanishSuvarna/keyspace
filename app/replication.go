package main

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

type replicationState struct {
	role   string
	id     string
	offset int64
}

type replicaStream struct {
	updates chan string   // Buffered RESP frames from the store to the socket writer.
	stopped chan struct{} // Closed by the store when this replica must stop receiving updates.
}

type replicationReader struct {
	source    io.Reader // Upstream connection beneath the buffered parser.
	bytesRead int64     // Bytes fetched from the source, including unread buffered bytes.
}

func (r *replicationReader) Read(p []byte) (int, error) {
	n, err := r.source.Read(p)
	r.bytesRead += int64(n)
	return n, err
}

// Empty Redis 7.2 snapshot from the CodeCrafters replication fixture.
const emptyRDB = "\x52\x45\x44\x49\x53\x30\x30\x31\x31\xfa\x09\x72\x65\x64\x69\x73" +
	"\x2d\x76\x65\x72\x05\x37\x2e\x32\x2e\x30\xfa\x0a\x72\x65\x64\x69" +
	"\x73\x2d\x62\x69\x74\x73\xc0\x40\xfa\x05\x63\x74\x69\x6d\x65\xc2" +
	"\x6d\x08\xbc\x65\xfa\x08\x75\x73\x65\x64\x2d\x6d\x65\x6d\xc2\xb0" +
	"\xc4\x10\x00\xfa\x08\x61\x6f\x66\x2d\x62\x61\x73\x65\xc0\x00\xff" +
	"\xf0\x6e\x3b\xfe\xc0\xff\x5a\xa2"

func newReplicationState(role string) replicationState {
	state := replicationState{role: role}
	if role == "master" {
		var id [20]byte
		rand.Read(id[:])
		state.id = hex.EncodeToString(id[:])
	}
	return state
}

func replicateFromPrimary(upstream string, listeningPort int, store *Store) error {
	const handshakeTimeout = 5 * time.Second
	conn, err := net.DialTimeout("tcp", upstream, handshakeTimeout)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return err
	}
	return receiveReplication(conn, listeningPort, store)
}

func receiveReplication(conn net.Conn, listeningPort int, store *Store) error {
	// One reader preserves any bytes buffered beyond the end of each phase.
	stream := &replicationReader{source: conn}
	reader := bufio.NewReader(stream)
	if err := sendReplicationHandshake(conn, reader, listeningPort); err != nil {
		return err
	}
	initialOffset, err := receiveReplicationSnapshot(reader)
	if err != nil {
		return err
	}
	// A healthy replication stream may sit idle after the snapshot.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return err
	}
	// Subtract buffered bytes because they have arrived but have not been parsed.
	streamStart := stream.bytesRead - int64(reader.Buffered())
	offset := initialOffset
	for {
		args, err := parseCommand(reader)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read propagated command: %w", err)
		}
		if len(args) == 0 {
			continue
		}
		switch strings.ToUpper(args[0]) {
		case "SET":
			handleSet(io.Discard, store, args)
		case "DEL":
			if len(args) != 2 {
				return fmt.Errorf("invalid replication DEL")
			}
			if r := store.request(command{kind: cmdClearBitmap, key: args[1]}); r.err != "" {
				return fmt.Errorf("replication DEL: %s", r.err)
			}
		case "PING":
			// The primary may send heartbeats on the replication stream.
		case "REPLCONF":
			if len(args) != 3 || !strings.EqualFold(args[1], "GETACK") || args[2] != "*" {
				return fmt.Errorf("unsupported replication REPLCONF request")
			}
			ack := encodeArray([]string{"REPLCONF", "ACK", strconv.FormatInt(offset, 10)})
			if err := writeReplicationFrame(conn, ack); err != nil {
				return fmt.Errorf("send replication ACK: %w", err)
			}
		case "SELECT":
			if len(args) != 2 || args[1] != "0" {
				return fmt.Errorf("only database 0 is supported in replication")
			}
		default:
			return fmt.Errorf("unsupported propagated command %q", args[0])
		}
		// The current GETACK counts toward the next acknowledgement.
		offset = initialOffset + stream.bytesRead - int64(reader.Buffered()) - streamStart
	}
}

func receiveReplicationSnapshot(reader *bufio.Reader) (int64, error) {
	line, err := readLine(reader)
	if err != nil {
		return 0, fmt.Errorf("read PSYNC reply: %w", err)
	}
	fields := strings.Fields(line)
	if len(fields) != 3 || fields[0] != "+FULLRESYNC" {
		return 0, fmt.Errorf("expected FULLRESYNC, got %q", line)
	}
	offset, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid FULLRESYNC offset: %w", err)
	}
	header, err := readLine(reader)
	if err != nil {
		return 0, fmt.Errorf("read RDB length: %w", err)
	}
	length, hasPrefix := strings.CutPrefix(header, "$")
	size, err := strconv.ParseInt(length, 10, 64)
	if !hasPrefix || err != nil || size <= 0 {
		return 0, fmt.Errorf("invalid RDB length header %q", header)
	}
	// This stage assumes an empty dataset. Replication RDB has no trailing CRLF.
	if _, err := io.CopyN(io.Discard, reader, size); err != nil {
		return 0, fmt.Errorf("read RDB snapshot: %w", err)
	}
	return offset, nil
}

func sendReplicationHandshake(conn net.Conn, reader *bufio.Reader, listeningPort int) error {
	steps := []struct {
		args  []string
		reply string
	}{
		{[]string{"PING"}, "+PONG"},
		{[]string{"REPLCONF", "listening-port", strconv.Itoa(listeningPort)}, "+OK"},
		{[]string{"REPLCONF", "capa", "psync2"}, "+OK"},
	}
	for _, step := range steps {
		if err := writeArray(conn, step.args); err != nil {
			return fmt.Errorf("send %v: %w", step.args, err)
		}
		reply, err := readLine(reader)
		if err != nil {
			return fmt.Errorf("read reply to %v: %w", step.args, err)
		}
		if reply != step.reply {
			return fmt.Errorf("expected %s after %v, got %q", step.reply, step.args, reply)
		}
	}
	if err := writeArray(conn, []string{"PSYNC", "?", "-1"}); err != nil {
		return fmt.Errorf("send PSYNC: %w", err)
	}
	return nil
}

// handlePSync returns true once the socket has switched to replication.
func handlePSync(conn net.Conn, reader *bufio.Reader, store *Store, args []string) bool {
	if len(args) != 3 {
		writeArgumentError(conn, "psync")
		return false
	}
	if _, err := strconv.ParseInt(args[2], 10, 64); err != nil {
		writeError(conn, "Invalid PSYNC offset")
		return false
	}
	replica := &replicaStream{updates: make(chan string, 64), stopped: make(chan struct{})}
	state := store.request(command{kind: cmdRegisterReplica, replica: replica}).replication
	if state.role != "master" {
		writeError(conn, "PSYNC requires a primary server")
		return false
	}
	defer store.request(command{kind: cmdRemoveReplica, replica: replica})

	// Register and capture the offset in one store turn. Later writes can queue
	// immediately, while the connection sends the snapshot before any updates.
	// A full sync is the only option until replication history is buffered.
	snapshot := fmt.Sprintf("+FULLRESYNC %s %d\r\n$%d\r\n%s",
		state.id, state.offset, len(emptyRDB), emptyRDB)
	if err := writeReplicationFrame(conn, snapshot); err != nil {
		return true
	}

	disconnected := make(chan struct{})
	go func() {
		defer close(disconnected)
		defer conn.Close()
		for {
			args, err := parseCommand(reader)
			if err != nil {
				return
			}
			if len(args) == 3 && strings.EqualFold(args[0], "REPLCONF") && strings.EqualFold(args[1], "ACK") {
				if offset, err := strconv.ParseInt(args[2], 10, 64); err == nil {
					store.request(command{kind: cmdReplicaAck, replica: replica, offset: offset})
				}
			}
		}
	}()

	for {
		select {
		case <-replica.stopped:
			return true
		case <-disconnected:
			return true
		case frame := <-replica.updates:
			if err := writeReplicationFrame(conn, frame); err != nil {
				return true
			}
		}
	}
}

func writeReplicationFrame(conn net.Conn, frame string) error {
	if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	_, err := io.WriteString(conn, frame)
	return err
}

func (s *storeState) propagateSet(cmd command) {
	if len(s.replicas) == 0 {
		return
	}
	s.propagate(append([]string{"SET", cmd.key, cmd.val}, cmd.values...))
}

func (s *storeState) propagate(args []string) {
	frame := encodeArray(args)
	// The offset measures one logical stream, even when several replicas receive it.
	s.replication.offset += int64(len(frame))
	for replica := range s.replicas {
		select {
		case replica.updates <- frame:
		default:
			// A replica that cannot keep up must resync instead of missing writes.
			s.removeReplica(replica)
		}
	}
}

func (s *storeState) removeReplica(replica *replicaStream) {
	if _, ok := s.replicas[replica]; ok {
		delete(s.replicas, replica)
		close(replica.stopped)
	}
}
