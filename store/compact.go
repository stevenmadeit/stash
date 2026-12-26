package store

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
)

func (s *Store) Compact() (int64, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.compactLocked()
}

func (s *Store) compactLocked() (int64, int64, error) {
	if !s.walEnabled || s.wal == nil {
		return 0, 0, fmt.Errorf("WAL is not open")
	}
	if s.walErr != nil {
		return 0, 0, fmt.Errorf("WAL is unusable after an earlier write failure: %w", s.walErr)
	}
	info, err := s.wal.Stat()
	if err != nil {
		return 0, 0, fmt.Errorf("stat WAL before compaction: %w", err)
	}
	before := info.Size()
	tempPath := s.wal.Name() + ".compact.tmp"
	temp, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return before, 0, fmt.Errorf("open temporary WAL: %w", err)
	}
	tempOpen := true
	defer func() {
		if tempOpen {
			_ = temp.Close()
		}
	}()

	keys := make([]string, 0, len(s.values))
	for key, item := range s.values {
		if !s.expired(item) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		item := s.values[key]
		record, err := encodeRecord(opSet, key, item.value, item.expiresAt)
		if err != nil {
			return before, 0, fmt.Errorf("encode compacted record: %w", err)
		}
		if err := writeFull(temp, record); err != nil {
			return before, 0, fmt.Errorf("write temporary WAL: %w", err)
		}
	}
	if err := temp.Sync(); err != nil {
		return before, 0, fmt.Errorf("sync temporary WAL: %w", err)
	}
	tempInfo, err := temp.Stat()
	if err != nil {
		return before, 0, fmt.Errorf("stat temporary WAL: %w", err)
	}
	after := tempInfo.Size()
	if err := temp.Close(); err != nil {
		tempOpen = false
		return before, 0, fmt.Errorf("close temporary WAL: %w", err)
	}
	tempOpen = false

	old := s.wal
	oldPath := old.Name()
	if err := old.Close(); err != nil {
		s.wal = nil
		reopenErr := s.reopenWAL()
		if reopenErr != nil {
			s.walErr = errors.Join(err, reopenErr)
			return before, 0, fmt.Errorf("close old WAL for replacement: %w", s.walErr)
		}
		return before, 0, fmt.Errorf("close old WAL for replacement: %w", err)
	}
	s.wal = nil
	if err := os.Rename(tempPath, oldPath); err != nil {
		reopenErr := s.reopenWAL()
		if reopenErr != nil {
			s.walErr = errors.Join(err, reopenErr)
			return before, 0, fmt.Errorf("replace WAL: %w", s.walErr)
		}
		return before, 0, fmt.Errorf("replace WAL: %w", err)
	}
	if err := s.reopenWAL(); err != nil {
		s.walErr = err
		return before, after, fmt.Errorf("reopen compacted WAL: %w", err)
	}
	s.walErr = nil
	s.scheduleNextCompaction(before)
	return before, after, nil
}

func (s *Store) reopenWAL() error {
	file, err := os.OpenFile(s.walPath(), os.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("open WAL after compaction: %w", err)
	}
	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		_ = file.Close()
		return fmt.Errorf("seek WAL after compaction: %w", err)
	}
	s.wal = file
	return nil
}

func (s *Store) walPath() string {
	if s.wal != nil {
		return s.wal.Name()
	}
	return s.path
}

func (s *Store) scheduleNextCompaction(size int64) {
	delta := s.compactThreshold
	if size > delta {
		delta = size
	}
	if delta <= 0 || size > math.MaxInt64-delta {
		s.compactNextAt = math.MaxInt64
		return
	}
	s.compactNextAt = size + delta
}
