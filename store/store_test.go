package store

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSetGetAndDelete(t *testing.T) {
	s := New()

	if err := s.Set("greeting", "hello world"); err != nil {
		t.Fatal(err)
	}
	if got, ok := s.Get("greeting"); !ok || got != "hello world" {
		t.Fatalf("Get() = %q, %t; want %q, true", got, ok, "hello world")
	}
	if deleted, err := s.Delete("greeting"); err != nil || !deleted {
		t.Fatalf("Delete() = %t, %v for an existing key", deleted, err)
	}
	if _, ok := s.Get("greeting"); ok {
		t.Fatal("Get() found a deleted key")
	}
	if deleted, err := s.Delete("missing"); err != nil || deleted {
		t.Fatalf("Delete() = %t, %v for a missing key", deleted, err)
	}
}

func TestWALRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stash.wal")
	s, err := Open(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set("greeting", "hello WAL with spaces"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	recovered, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if got, ok := recovered.Get("greeting"); !ok || got != "hello WAL with spaces" {
		t.Fatalf("recovered Get() = %q, %t; want %q, true", got, ok, "hello WAL with spaces")
	}
}

func TestLegacyWALRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.wal")
	record := encodeLegacyRecord(opSet, "old", "value from old log")
	if err := os.WriteFile(path, record, 0600); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got, ok := s.Get("old"); !ok || got != "value from old log" {
		t.Fatalf("legacy Get() = %q, %t; want %q, true", got, ok, "value from old log")
	}
}

func TestExpiryAndOverwriteWithTTL(t *testing.T) {
	now := time.Date(2026, time.December, 24, 12, 0, 0, 0, time.UTC)
	s := NewWithClock(func() time.Time { return now })

	if err := s.SetWithTTL("key", "first", 5*time.Second); err != nil {
		t.Fatal(err)
	}
	now = now.Add(3 * time.Second)
	if err := s.SetWithTTL("key", "replacement", 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if got, ok := s.Get("key"); !ok || got != "replacement" {
		t.Fatalf("Get() after overwrite = %q, %t", got, ok)
	}
	if ttl, exists, hasExpiry := s.TTL("key"); !exists || !hasExpiry || ttl != 10*time.Second {
		t.Fatalf("TTL() = %v, %t, %t; want 10s, true, true", ttl, exists, hasExpiry)
	}

	now = now.Add(10 * time.Second)
	if _, ok := s.Get("key"); ok {
		t.Fatal("Get() returned an expired key")
	}
	if ttl, exists, _ := s.TTL("key"); exists || ttl != 0 {
		t.Fatalf("TTL() for expired key = %v, %t; want 0, false", ttl, exists)
	}
	if removed := s.PurgeExpired(); removed != 1 {
		t.Fatalf("PurgeExpired() = %d; want 1", removed)
	}
}

func TestExpirySurvivesRestartWithoutResettingCountdown(t *testing.T) {
	path := filepath.Join(t.TempDir(), "expiry.wal")
	now := time.Date(2026, time.December, 24, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	s, err := OpenWithClock(path, false, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetWithTTL("short-lived", "value", 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	now = now.Add(4 * time.Second)
	recovered, err := OpenWithClock(path, false, clock)
	if err != nil {
		t.Fatal(err)
	}
	if ttl, exists, hasExpiry := recovered.TTL("short-lived"); !exists || !hasExpiry || ttl != 6*time.Second {
		t.Fatalf("recovered TTL() = %v, %t, %t; want 6s, true, true", ttl, exists, hasExpiry)
	}
	now = now.Add(7 * time.Second)
	if _, ok := recovered.Get("short-lived"); ok {
		t.Fatal("Get() returned a key after its original expiry")
	}
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCompactionKeepsLiveDataAndDropsDeletedAndExpiredKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "compact.wal")
	now := time.Date(2026, time.December, 25, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	s, err := OpenWithClock(path, false, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetWithTTL("keep", "value that survives", time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("deleted", "discard me"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Delete("deleted"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetWithTTL("expired", "also discard me", time.Second); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)

	before, after, err := s.Compact()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("WAL size before compaction: %d bytes; after: %d bytes", before, after)
	if after >= before {
		t.Fatalf("compaction size = %d bytes; want smaller than %d", after, before)
	}
	if got, ok := s.Get("keep"); !ok || got != "value that survives" {
		t.Fatalf("live key after compaction = %q, %t", got, ok)
	}
	for _, key := range []string{"deleted", "expired"} {
		if _, ok := s.Get(key); ok {
			t.Errorf("%q remains after compaction", key)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenWithClock(path, false, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if got, ok := recovered.Get("keep"); !ok || got != "value that survives" {
		t.Fatalf("live key after restart = %q, %t", got, ok)
	}
	if ttl, exists, hasExpiry := recovered.TTL("keep"); !exists || !hasExpiry || ttl != time.Hour-time.Second*2 {
		t.Fatalf("TTL after restart = %v, %t, %t", ttl, exists, hasExpiry)
	}
	if _, ok := recovered.Get("deleted"); ok {
		t.Fatal("deleted key returned after restart")
	}
	if _, ok := recovered.Get("expired"); ok {
		t.Fatal("expired key returned after restart")
	}
}

func TestCompactionIgnoresLeftoverTemporaryFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stash.wal")
	s, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set("key", "value"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".compact.tmp", []byte("crash debris"), 0600); err != nil {
		t.Fatal(err)
	}

	recovered, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := recovered.Get("key"); !ok || got != "value" {
		t.Fatalf("startup with leftover temp file returned %q, %t", got, ok)
	}
	if _, _, err := recovered.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + ".compact.tmp"); !os.IsNotExist(err) {
		t.Fatalf("temporary file still exists after successful compaction: %v", err)
	}
}

func TestFailedCompactionLeavesOldWALIntact(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stash.wal")
	s, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set("safe", "still here"); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path+".compact.tmp", 0700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Compact(); err == nil {
		t.Fatal("Compact() succeeded when temporary path was a directory")
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() {
		t.Fatalf("old WAL size changed after failed compaction: %d -> %d", before.Size(), after.Size())
	}
	if got, ok := s.Get("safe"); !ok || got != "still here" {
		t.Fatalf("live value after failed compaction = %q, %t", got, ok)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if got, ok := recovered.Get("safe"); !ok || got != "still here" {
		t.Fatalf("old WAL recovery after failure = %q, %t", got, ok)
	}
}

func TestConcurrentWritesSurviveCompaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent.wal")
	s, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	const workers = 12
	start := make(chan struct{})
	errs := make(chan error, workers+1)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			key := fmt.Sprintf("key-%d", i)
			for j := 0; j < 80; j++ {
				if err := s.Set(key, fmt.Sprintf("value-%d", j)); err != nil {
					errs <- err
					return
				}
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 8; i++ {
			if _, _, err := s.Compact(); err != nil {
				errs <- err
				return
			}
		}
	}()
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	want := make(map[string]string, workers)
	for i := 0; i < workers; i++ {
		key := fmt.Sprintf("key-%d", i)
		want[key], _ = s.Get(key)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	for key, value := range want {
		if got, ok := recovered.Get(key); !ok || got != value {
			t.Errorf("recovered %q = %q, %t; want %q", key, got, ok, value)
		}
	}
}

func TestAutomaticCompactionDoesNotRepeatForLargeLiveData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "automatic.wal")
	s, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SetCompactionThreshold(1); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("large", strings.Repeat("x", 4096)); err != nil {
		t.Fatal(err)
	}
	compactedSize, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set("small", "value"); err != nil {
		t.Fatal(err)
	}
	appendedSize, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if appendedSize.Size() <= compactedSize.Size() {
		t.Fatalf("WAL did not append after compaction: %d -> %d", compactedSize.Size(), appendedSize.Size())
	}
}

func TestDeletedKeyStaysDeletedAfterRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stash.wal")
	s, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set("gone", "value"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Delete("gone"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	recovered, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if value, ok := recovered.Get("gone"); ok {
		t.Fatalf("deleted key recovered as %q", value)
	}
}

func encodeLegacyRecord(op byte, key, value string) []byte {
	payloadLen := 1 + 4 + len(key) + 4 + len(value)
	record := make([]byte, 4+payloadLen+4)
	binary.BigEndian.PutUint32(record[:4], uint32(payloadLen))
	payload := record[4 : 4+payloadLen]
	payload[0] = op
	binary.BigEndian.PutUint32(payload[1:5], uint32(len(key)))
	copy(payload[5:], key)
	valueLenAt := 5 + len(key)
	binary.BigEndian.PutUint32(payload[valueLenAt:valueLenAt+4], uint32(len(value)))
	copy(payload[valueLenAt+4:], value)
	binary.BigEndian.PutUint32(record[4+payloadLen:], crc32.ChecksumIEEE(payload))
	return record
}

func TestTruncatedLastRecordIsDiscardedAndLogCanContinue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stash.wal")
	s, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set("kept", "complete"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	partial, err := encodeRecord(opSet, "torn", "must be ignored")
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(partial[:len(partial)-3]); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	recovered, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := recovered.Get("torn"); ok {
		t.Fatal("recovered an incomplete last record")
	}
	if got, ok := recovered.Get("kept"); !ok || got != "complete" {
		t.Fatalf("complete record recovered as %q, %t", got, ok)
	}
	recoveredInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if recoveredInfo.Size() != info.Size() {
		t.Fatalf("WAL size after truncation = %d; want %d", recoveredInfo.Size(), info.Size())
	}
	if err := recovered.Set("after-recovery", "works"); err != nil {
		t.Fatal(err)
	}
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, ok := reopened.Get("after-recovery"); !ok || got != "works" {
		t.Fatalf("append after truncation recovered as %q, %t", got, ok)
	}
	finalInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if finalInfo.Size() <= info.Size() {
		t.Fatalf("WAL size after recovery = %d; expected later valid record", finalInfo.Size())
	}
}

func TestWALWriteFailureDoesNotMutateStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stash.wal")
	s, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("not-written", "value"); err == nil {
		t.Fatal("Set() succeeded after WAL was closed")
	}
	if _, ok := s.Get("not-written"); ok {
		t.Fatal("Set() changed the map after WAL write failure")
	}
	s.wal = nil
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := New()
	var wg sync.WaitGroup

	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("key-%d", i%8)
			for j := 0; j < 100; j++ {
				_ = s.Set(key, fmt.Sprintf("value-%d", j))
				s.Get(key)
				if j%2 == 0 {
					_, _ = s.Delete(key)
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestConcurrentWALReplayMatchesLiveState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stash.wal")
	s, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("key-%d", i%4)
			for j := 0; j < 20; j++ {
				if err := s.Set(key, fmt.Sprintf("value-%d-%d", i, j)); err != nil {
					t.Errorf("Set() error: %v", err)
					return
				}
				if j%3 == 0 {
					if _, err := s.Delete(key); err != nil {
						t.Errorf("Delete() error: %v", err)
						return
					}
				}
			}
		}(i)
	}
	wg.Wait()

	live := make(map[string]string)
	present := make(map[string]bool)
	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("key-%d", i)
		live[key], present[key] = s.Get(key)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	recovered, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	for key, want := range live {
		got, ok := recovered.Get(key)
		if got != want || ok != present[key] {
			t.Errorf("recovered Get(%q) = %q, %t; want %q, %t", key, got, ok, want, present[key])
		}
	}
}
