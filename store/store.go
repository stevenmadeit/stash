package store

import (
	"fmt"
	"os"
	"sync"
)

type Store struct {
	mu         sync.RWMutex
	values     map[string]string
	wal        *os.File
	syncWrites bool
	walErr     error
}

func New() *Store {
	return &Store{values: make(map[string]string)}
}

// Open replays the write-ahead log before returning a usable store.
func Open(path string, syncWrites bool) (*Store, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}

	s := New()
	s.wal = file
	s.syncWrites = syncWrites
	if err := s.replay(); err != nil {
		_ = file.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Set(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.appendRecord(opSet, key, value); err != nil {
		return err
	}
	s.values[key] = value
	return nil
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.values[key]
	return value, ok
}

func (s *Store) Delete(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.values[key]
	if err := s.appendRecord(opDelete, key, ""); err != nil {
		return false, err
	}
	delete(s.values, key)
	return ok, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wal == nil {
		return nil
	}
	err := s.wal.Close()
	s.wal = nil
	if err != nil {
		return fmt.Errorf("close WAL: %w", err)
	}
	return nil
}
