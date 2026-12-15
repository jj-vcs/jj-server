// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package builds

import (
	"context"
	"sync"
)

// Limiter enforces the two bazel-build concurrency rules from Section 5.4:
// one active build per calling actor (extra calls wait), and at most
// Capacity concurrent builders, which equals the WorkerPool/builders capacity.
type Limiter struct {
	global chan struct{}

	mu        sync.Mutex
	callers   map[string]*callerSlot
	queued    int
	maxActive int
}

type callerSlot struct {
	ch   chan struct{}
	refs int
}

// NewLimiter returns a Limiter with the given global capacity.
func NewLimiter(capacity int) *Limiter {
	if capacity < 1 {
		capacity = 1
	}
	return &Limiter{global: make(chan struct{}, capacity), callers: map[string]*callerSlot{}}
}

// Capacity returns the global builder cap.
func (l *Limiter) Capacity() int { return cap(l.global) }

// Active returns the number of builders that hold a global slot.
func (l *Limiter) Active() int { return len(l.global) }

// Free returns the number of global slots available now.
func (l *Limiter) Free() int { return cap(l.global) - len(l.global) }

// Stats returns queued callers and the peak number of active builders.
func (l *Limiter) Stats() (queued, maxActive int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.queued, l.maxActive
}

// Acquire blocks until the caller has no other build in flight and a global
// slot is free. The per-caller lock is taken first, so a caller's queued calls
// never hold global slots that other callers could use.
func (l *Limiter) Acquire(ctx context.Context, callerKey string) (release func(), err error) {
	l.mu.Lock()
	slot := l.callers[callerKey]
	if slot == nil {
		slot = &callerSlot{ch: make(chan struct{}, 1)}
		l.callers[callerKey] = slot
	}
	slot.refs++
	l.queued++
	l.mu.Unlock()

	dropRef := func() {
		l.mu.Lock()
		slot.refs--
		if slot.refs == 0 {
			delete(l.callers, callerKey)
		}
		l.mu.Unlock()
	}
	dequeue := func() {
		l.mu.Lock()
		l.queued--
		l.mu.Unlock()
	}

	select {
	case slot.ch <- struct{}{}:
	case <-ctx.Done():
		dequeue()
		dropRef()
		return nil, ctx.Err()
	}
	select {
	case l.global <- struct{}{}:
	case <-ctx.Done():
		<-slot.ch
		dequeue()
		dropRef()
		return nil, ctx.Err()
	}
	l.mu.Lock()
	l.queued--
	if a := len(l.global); a > l.maxActive {
		l.maxActive = a
	}
	l.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			<-l.global
			<-slot.ch
			dropRef()
		})
	}, nil
}

// TryAcquireGlobal takes up to n global slots without blocking and returns
// how many it took plus a function that returns them. The pre-warm wave uses
// it so it never pushes the pool past capacity.
func (l *Limiter) TryAcquireGlobal(n int) (int, func()) {
	got := 0
	for got < n {
		select {
		case l.global <- struct{}{}:
			got++
			continue
		default:
		}
		break
	}
	l.mu.Lock()
	if a := len(l.global); a > l.maxActive {
		l.maxActive = a
	}
	l.mu.Unlock()
	var once sync.Once
	return got, func() {
		once.Do(func() {
			for range got {
				<-l.global
			}
		})
	}
}
