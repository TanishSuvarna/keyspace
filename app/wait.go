package main

import (
	"io"
	"math"
	"slices"
	"strconv"
	"time"
)

func handleWait(w io.Writer, store *Store, args []string) {
	if len(args) != 3 {
		writeArgumentError(w, "wait")
		return
	}
	count, countErr := strconv.Atoi(args[1])
	milliseconds, timeoutErr := strconv.ParseInt(args[2], 10, 64)
	if countErr != nil || count < 0 || timeoutErr != nil || milliseconds < 0 ||
		milliseconds > int64(math.MaxInt64/time.Millisecond) {
		writeError(w, "value is not an integer or out of range")
		return
	}
	timeout := time.Duration(milliseconds) * time.Millisecond
	cmd := command{kind: cmdWait, count: count, offset: store.lastWriteOffset(), block: true}
	writeInteger(w, store.waitForReply(cmd, cmdWaitTimeout, timeout).integer)
}

func (s *Store) lastWriteOffset() int64 {
	if s.writeOffset != nil {
		return *s.writeOffset
	}
	return 0
}

func (s *storeState) acknowledgedReplicas(offset int64) int {
	count := 0
	for _, acknowledged := range s.replicas {
		if acknowledged >= offset {
			count++
		}
	}
	return count
}

func (s *storeState) waitForReplicas(cmd command) {
	count := s.acknowledgedReplicas(cmd.offset)
	if !cmd.block || cmd.offset == 0 || len(s.replicas) == 0 || count >= cmd.count {
		cmd.reply <- reply{integer: int64(count)}
		return
	}
	s.replicaWaiters = append(s.replicaWaiters, cmd)
	// Use the same queues as SET so replicas read earlier writes before GETACK.
	s.propagate([]string{"REPLCONF", "GETACK", "*"})
}

func (s *storeState) recordReplicaAck(replica *replicaStream, offset int64) {
	previous, exists := s.replicas[replica]
	// ACKs can advance a registered replica only as far as the primary has sent.
	if !exists || offset <= previous || offset > s.replication.offset {
		return
	}
	s.replicas[replica] = offset
	s.replicaWaiters = slices.DeleteFunc(s.replicaWaiters, func(waiter command) bool {
		count := s.acknowledgedReplicas(waiter.offset)
		if count < waiter.count {
			return false
		}
		waiter.reply <- reply{integer: int64(count)}
		return true
	})
}

func (s *storeState) expireReplicaWait(result chan reply) {
	index := slices.IndexFunc(s.replicaWaiters, func(waiter command) bool {
		return waiter.reply == result
	})
	if index >= 0 {
		count := s.acknowledgedReplicas(s.replicaWaiters[index].offset)
		s.replicaWaiters = slices.Delete(s.replicaWaiters, index, index+1)
		result <- reply{integer: int64(count)}
	}
}
