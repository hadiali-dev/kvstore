package main

import (
	"bufio"
	"io"
	"os"
)

// OpenStore rebuilds the store from the log, repairs the log, and opens it for appending.
func OpenStore(path string) (*Store, error) {
	s := &Store{data: make(map[string]string)}

	validBytes, err := s.replay(path)
	if err != nil {
		return nil, err
	}

	// Cut off a half-written last line (crash mid-write), so new writes
	// start from a clean end instead of gluing onto garbage.
	if err := os.Truncate(path, validBytes); err != nil {
		return nil, err
	}

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}
	s.file = f
	return s, nil
}

// replay reads the log and applies every complete line to the map.
// It returns how many bytes of the file are complete lines.
// No lock needed: nothing else can reach the store until OpenStore returns.
func (s *Store) replay(path string) (int64, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDONLY, 0644)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	reader := bufio.NewReader(f)
	var validBytes int64

	for {
		line, err := reader.ReadString('\n')
		if err == io.EOF {
			break // anything left in `line` has no '\n': a torn write, discard it
		}
		if err != nil {
			return 0, err
		}
		validBytes += int64(len(line)) // count before trimming

		cmd, ok := parse(line)
		if !ok {
			continue
		}
		switch cmd.Name {
		case "SET":
			s.setLocked(cmd.Key, cmd.Value)
		case "DEL":
			delete(s.data, cmd.Key)
		}
	}
	return validBytes, nil
}

func (s *Store) Close() error {
	return s.file.Close()
}

// setLocked changes the map only. The caller must hold s.mu,
// or be running before any client can connect (replay).
func (s *Store) setLocked(key, value string) {
	s.data[key] = value
}

func (s *Store) get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

// save: check the limit, write the log, then update the map, all under ONE lock.
// Overwriting an existing key is always allowed, even when the store is full.
func (s *Store) save(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.data[key]; !exists && len(s.data) >= maxKeys {
		return ErrStoreFull
	}
	if _, err := s.file.WriteString("SET " + key + " " + value + "\n"); err != nil {
		return err
	}
	s.setLocked(key, value)
	return nil
}

// del reports whether the key existed. A missing key is a normal answer, not an error,
// and writes nothing to the log.
func (s *Store) del(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.data[key]; !ok {
		return false, nil
	}
	if _, err := s.file.WriteString("DEL " + key + "\n"); err != nil {
		return false, err // log failed: leave the map alone
	}
	delete(s.data, key)
	return true, nil
}