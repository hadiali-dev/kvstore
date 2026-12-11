package main

import (
	"errors"
	"os"
	"sync"
	"time"
)

// ---- settings: every limit is a choice we made on purpose ----
const (
	listenAddr  = ":6380"
	logPath     = "data.log"
	maxLine     = 4096             // one command per line; "SET k " eats 6 bytes, so max value is 4089
	maxKeys     = 1000             // total keys the store will hold
	maxConns    = 3                // simultaneous clients; small for testing, raise it later
	idleTimeout = 30 * time.Second // silent clients get disconnected
)

// ---- errors callers can recognise with errors.Is ----
var ErrStoreFull = errors.New("store full")

// Command is one parsed line from a client (or from the log).
type Command struct {
	Name  string // "SET", "GET" or "DEL", already uppercased
	Key   string
	Value string // only used by SET
}

// Store is the in-memory map plus the append-only log that makes it durable.
//
//	mu   protects data AND file: the map and the log must change in the same order
//	data the live state (rebuilt from the log on startup)
//	file the log, opened once at startup, owned by the Store
type Store struct {
	mu   sync.RWMutex
	data map[string]string
	file *os.File
}