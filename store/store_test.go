package store

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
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
