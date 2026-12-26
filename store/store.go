package store

import (
	"fmt"
	"log"
	"os"
	"sync"
	"time"
)

type entry struct {
	value     string
	expiresAt time.Time
}

type Store struct {
	mu               sync.RWMutex
	values           map[string]entry
	wal              *os.File
	path             string
	walEnabled       bool
	syncWrites       bool
	walErr           error
	now              func() time.Time
	compactThreshold int64
	compactNextAt    int64
}

func New() *Store {
	return NewWithClock(time.Now)
}

func NewWithClock(now func() time.Time) *Store {
	if now == nil {
		panic("store clock cannot be nil")
	}
	return &Store{values: make(map[string]entry), now: now}
}

// Open replays the write-ahead log before returning a usable store.
func Open(path string, syncWrites bool) (*Store, error) {
	return OpenWithClock(path, syncWrites, time.Now)
}

func OpenWithClock(path string, syncWrites bool, now func() time.Time) (*Store, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}

	s := NewWithClock(now)
	s.wal = file
	s.path = path
	s.walEnabled = true
	s.syncWrites = syncWrites
	if err := s.replay(); err != nil {
		_ = file.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Set(key, value string) error {
	return s.SetWithExpiry(key, value, time.Time{})
}

func (s *Store) SetWithExpiry(key, value string, expiresAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.setLocked(key, value, expiresAt)
}

func (s *Store) SetWithTTL(key, value string, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.setLocked(key, value, s.now().Add(ttl))
}

func (s *Store) setLocked(key, value string, expiresAt time.Time) error {
	if err := s.appendRecord(opSet, key, value, expiresAt); err != nil {
		return err
	}
	s.values[key] = entry{value: value, expiresAt: expiresAt}
	s.maybeCompactLocked()
	return nil
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	item, ok := s.values[key]
	if !ok || s.expired(item) {
		return "", false
	}
	return item.value, true
}

func (s *Store) Expire(key string, expiresAt time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expireLocked(key, expiresAt)
}

func (s *Store) ExpireAfter(key string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expireLocked(key, s.now().Add(ttl))
}

func (s *Store) expireLocked(key string, expiresAt time.Time) (bool, error) {
	item, ok := s.values[key]
	if !ok || s.expired(item) {
		return false, nil
	}
	if err := s.appendRecord(opSet, key, item.value, expiresAt); err != nil {
		return false, err
	}
	item.expiresAt = expiresAt
	s.values[key] = item
	s.maybeCompactLocked()
	return true, nil
}

func (s *Store) TTL(key string) (time.Duration, bool, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	item, ok := s.values[key]
	if !ok || s.expired(item) {
		return 0, false, false
	}
	if item.expiresAt.IsZero() {
		return 0, true, false
	}
	return item.expiresAt.Sub(s.now()), true, true
}

func (s *Store) expired(item entry) bool {
	return !item.expiresAt.IsZero() && !s.now().Before(item.expiresAt)
}

func (s *Store) PurgeExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for key, item := range s.values {
		if s.expired(item) {
			delete(s.values, key)
			removed++
		}
	}
	return removed
}

func (s *Store) SetCompactionThreshold(bytes int64) error {
	if bytes < 0 {
		return fmt.Errorf("compaction threshold cannot be negative")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.compactThreshold = bytes
	s.compactNextAt = bytes
	s.maybeCompactLocked()
	return nil
}

func (s *Store) maybeCompactLocked() {
	if s.compactThreshold <= 0 || s.wal == nil {
		return
	}
	info, err := s.wal.Stat()
	if err != nil {
		log.Printf("check WAL size for automatic compaction: %v", err)
		return
	}
	if info.Size() >= s.compactThreshold && info.Size() >= s.compactNextAt {
		before := info.Size()
		if _, _, err := s.compactLocked(); err != nil {
			log.Printf("automatic WAL compaction failed: %v", err)
		}
		s.scheduleNextCompaction(before)
	}
}

func (s *Store) StartExpiryCleaner(interval time.Duration) (func(), error) {
	if interval <= 0 {
		return nil, fmt.Errorf("expiry cleanup interval must be positive")
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				s.PurgeExpired()
			case <-stop:
				return
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}, nil
}

func (s *Store) Delete(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.values[key]
	ok = ok && !s.expired(item)
	if err := s.appendRecord(opDelete, key, "", time.Time{}); err != nil {
		return false, err
	}
	delete(s.values, key)
	s.maybeCompactLocked()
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
