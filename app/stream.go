package main

import (
	"io"
	"math"
	"strconv"
	"strings"
)

const streamWrongType = "WRONGTYPE Operation against a key holding the wrong kind of value"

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

func parseStreamRangeBound(value string, defaultSequence uint64) (streamID, bool) {
	switch value {
	case "-":
		return streamID{}, true
	case "+":
		return streamID{milliseconds: math.MaxUint64, sequence: math.MaxUint64}, true
	}
	if !strings.Contains(value, "-") {
		milliseconds, err := strconv.ParseUint(value, 10, 64)
		return streamID{milliseconds: milliseconds, sequence: defaultSequence}, err == nil
	}
	id, mode, ok := parseStreamID(value)
	return id, ok && mode == explicitID
}

func handleXRange(w io.Writer, store *Store, args []string) {
	if len(args) != 4 {
		writeArgumentError(w, "xrange")
		return
	}
	start, startOK := parseStreamRangeBound(args[2], 0)
	end, endOK := parseStreamRangeBound(args[3], math.MaxUint64)
	if !startOK || !endOK {
		writeError(w, "Invalid stream ID specified as stream command argument")
		return
	}
	result := store.XRange(args[1], start, end)
	if result.err != "" {
		_, _ = io.WriteString(w, "-"+result.err+"\r\n")
		return
	}
	writeStreamEntries(w, result.entries)
}

func handleXRead(w io.Writer, store *Store, args []string) {
	if len(args) != 4 {
		writeArgumentError(w, "xread")
		return
	}
	if !strings.EqualFold(args[1], "streams") {
		writeError(w, "syntax error")
		return
	}
	key := args[2]
	cursor := args[3]
	after, ok := parseStreamRangeBound(cursor, 0)
	if !ok || cursor == "-" || cursor == "+" {
		writeError(w, "Invalid stream ID specified as stream command argument")
		return
	}
	result := store.XRead(key, after)
	if result.err != "" {
		_, _ = io.WriteString(w, "-"+result.err+"\r\n")
		return
	}
	if len(result.entries) == 0 {
		_, _ = io.WriteString(w, "*-1\r\n")
		return
	}

	var response strings.Builder
	response.WriteString("*1\r\n*2\r\n")
	writeBulkString(&response, key)
	writeStreamEntries(&response, result.entries)
	_, _ = io.WriteString(w, response.String())
}
