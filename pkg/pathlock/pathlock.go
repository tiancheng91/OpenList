// Package pathlock coordinates concurrent operations on overlapping filesystem paths.
package pathlock

import (
	"context"
	"sync"

	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
)

// Set grants an operation all its absolute, canonical paths together.
// A directory and its descendants conflict. Sibling paths can run concurrently.
type Set struct {
	mu     sync.Mutex
	active map[chan struct{}][]string
}

func (s *Set) conflict(paths []string) chan struct{} {
	for done, held := range s.active {
		for _, a := range held {
			for _, b := range paths {
				if utils.IsSubPath(a, b) || utils.IsSubPath(b, a) {
					return done
				}
			}
		}
	}
	return nil
}

func (s *Set) Lock(ctx context.Context, paths ...string) (func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		wait := s.conflict(paths)
		if wait == nil {
			if s.active == nil {
				s.active = make(map[chan struct{}][]string)
			}
			done := make(chan struct{})
			s.active[done] = paths
			s.mu.Unlock()
			return func() {
				s.mu.Lock()
				delete(s.active, done)
				close(done)
				s.mu.Unlock()
			}, nil
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait:
		}
	}
}
