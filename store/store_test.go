package store

import (
	"fmt"
	"sync"
	"testing"
)

func TestSetGetAndDelete(t *testing.T) {
	s := New()

	s.Set("greeting", "hello world")
	if got, ok := s.Get("greeting"); !ok || got != "hello world" {
		t.Fatalf("Get() = %q, %t; want %q, true", got, ok, "hello world")
	}
	if !s.Delete("greeting") {
		t.Fatal("Delete() = false for an existing key")
	}
	if _, ok := s.Get("greeting"); ok {
		t.Fatal("Get() found a deleted key")
	}
	if s.Delete("missing") {
		t.Fatal("Delete() = true for a missing key")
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
				s.Set(key, fmt.Sprintf("value-%d", j))
				s.Get(key)
				if j%2 == 0 {
					s.Delete(key)
				}
			}
		}(i)
	}
	wg.Wait()
}
