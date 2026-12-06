package main

import (
	"io"
	"strconv"
	"strings"
)

type streamID struct {
	milliseconds uint64
	sequence     uint64
}

type streamIDMode int

const (
	explicitID streamIDMode = iota
	generateSequence
	generateFullID
)

func parseStreamID(value string) (streamID, streamIDMode, bool) {
	if value == "*" {
		return streamID{}, generateFullID, true
	}
	milliseconds, sequence, found := strings.Cut(value, "-")
	if !found {
		return streamID{}, explicitID, false
	}
	ms, err := strconv.ParseUint(milliseconds, 10, 64)
	if err != nil {
		return streamID{}, explicitID, false
	}
	if sequence == "*" {
		return streamID{milliseconds: ms}, generateSequence, true
	}
	seq, err := strconv.ParseUint(sequence, 10, 64)
	return streamID{milliseconds: ms, sequence: seq}, explicitID, err == nil
}

func (id streamID) after(other streamID) bool {
	return id.milliseconds > other.milliseconds ||
		(id.milliseconds == other.milliseconds && id.sequence > other.sequence)
}

func (id streamID) String() string {
	return strconv.FormatUint(id.milliseconds, 10) + "-" + strconv.FormatUint(id.sequence, 10)
}

func handleXAdd(w io.Writer, store *Store, args []string) {
	if len(args) < 5 || len(args)%2 == 0 {
		writeArgumentError(w, "xadd")
		return
	}
	id, mode, ok := parseStreamID(args[2])
	if !ok {
		_, _ = io.WriteString(w, "-ERR Invalid stream ID specified as stream command argument\r\n")
		return
	}
	result := store.XAdd(args[1], id, mode, args[3:])
	if result.err != "" {
		_, _ = io.WriteString(w, "-"+result.err+"\r\n")
		return
	}
	writeBulkString(w, result.val)
}
