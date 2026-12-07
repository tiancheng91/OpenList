package pathlock

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPathConflicts(t *testing.T) {
	var s Set
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	release, err := s.Lock(ctx, "/album/a", "/dest/a")
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.Lock(ctx, "/album/b", "/dest/ab")
	if err != nil {
		t.Fatal("unrelated upload blocked", err)
	}
	other()
	for _, p := range []string{"/album/a", "/album", "/dest/a/child"} {
		wait, stop := context.WithTimeout(ctx, 10*time.Millisecond)
		acquired, err := s.Lock(wait, p)
		stop()
		if acquired != nil {
			acquired()
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("overlap %q: %v", p, err)
		}
	}
	release()
	again, err := s.Lock(ctx, "/album", "/dest/a/child")
	if err != nil {
		t.Fatal(err)
	}
	again()
}
