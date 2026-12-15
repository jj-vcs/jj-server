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
	"log/slog"
	"sync"

	"jjserver.io/jjserver/build/bazel-build/pkg/sandbox"
)

// TagManager tracks the active warm tag per project and deletes superseded
// tags only after their last builder ends (Section 5.4, tag lifetime).
//
// Substrate lets a caller delete a tag while clones of it still exist, so the
// manager checks two things before DeleteTag: no in-process pin (a Test or
// Build on this replica that resolved the tag but has not created its actor
// yet), and no live actor anywhere in the atespace whose source tag is the
// tag (ListActors, which also covers builders created by the other replica).
type TagManager struct {
	client   sandbox.Backend
	atespace string
	logger   *slog.Logger

	mu      sync.Mutex
	current map[string]string // project -> tag
	tagBase map[string]string // tag -> full base commit id
	retired map[string]bool   // tag -> pending delete
	pins    map[string]int    // tag -> in-flight resolutions
	gcMu    sync.Mutex
	deleted []string
}

// NewTagManager returns a TagManager for builders in atespace.
func NewTagManager(client sandbox.Backend, atespace string, logger *slog.Logger) *TagManager {
	return &TagManager{
		client:   client,
		atespace: atespace,
		logger:   logger,
		current:  map[string]string{},
		tagBase:  map[string]string{},
		retired:  map[string]bool{},
		pins:     map[string]int{},
	}
}

// Current returns the active tag for project, if this replica knows one.
func (m *TagManager) Current(project string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current[project]
}

// BaseCommitForTag returns the full warm base commit ID recorded for tag, if known.
func (m *TagManager) BaseCommitForTag(tag string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tagBase[tag]
}

// SetCurrent makes tag the active tag for project and retires the previous one.
func (m *TagManager) SetCurrent(project, tag string) {
	m.SetCurrentWithBase(project, tag, "")
}

// SetCurrentWithBase makes tag active for project, records its base commit ID (when non-empty),
// and retires any superseded tag.
func (m *TagManager) SetCurrentWithBase(project, tag, baseCommit string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prev := m.current[project]
	m.current[project] = tag
	if baseCommit != "" {
		m.tagBase[tag] = baseCommit
	}
	delete(m.retired, tag)
	if prev != "" && prev != tag && !m.isCurrentLocked(prev) {
		m.retired[prev] = true
	}
}

// Learn records a tag resolved from JjRepository status without retiring anything.
func (m *TagManager) Learn(project, tag string) {
	m.LearnWithBase(project, tag, "")
}

// LearnWithBase records a tag and optional base commit resolved from JjRepository status.
func (m *TagManager) LearnWithBase(project, tag, baseCommit string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current[project] == "" {
		m.current[project] = tag
	}
	if baseCommit != "" {
		m.tagBase[tag] = baseCommit
	}
}

// Sync updates the active cached tag observed from authoritative JjRepository status.
func (m *TagManager) Sync(project, tag string) {
	if tag == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.current[project] = tag
	delete(m.retired, tag)
}

// Forget drops a cached tag that Substrate reported missing.
func (m *TagManager) Forget(project, tag string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current[project] == tag {
		delete(m.current, project)
	}
}

func (m *TagManager) isCurrentLocked(tag string) bool {
	for _, t := range m.current {
		if t == tag {
			return true
		}
	}
	return false
}

// Pin marks tag in use until the returned function runs.
func (m *TagManager) Pin(tag string) func() {
	m.mu.Lock()
	m.pins[tag]++
	m.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			m.mu.Lock()
			m.pins[tag]--
			if m.pins[tag] <= 0 {
				delete(m.pins, tag)
			}
			m.mu.Unlock()
		})
	}
}

// Retired returns the tags waiting for their last builder to end.
func (m *TagManager) Retired() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.retired))
	for t := range m.retired {
		out = append(out, t)
	}
	return out
}

// Deleted returns the tags this manager deleted, in order.
func (m *TagManager) Deleted() []string {
	m.gcMu.Lock()
	defer m.gcMu.Unlock()
	return append([]string(nil), m.deleted...)
}

// GC deletes retired tags that have no pin and no live clone.
func (m *TagManager) GC(ctx context.Context) {
	m.gcMu.Lock()
	defer m.gcMu.Unlock()
	candidates := m.Retired()
	if len(candidates) == 0 {
		return
	}
	live, err := m.client.ActorsBySourceTag(ctx, m.atespace)
	if err != nil {
		m.logger.Warn("tag GC: list actors failed; keeping retired tags", "err", err)
		return
	}
	for _, tag := range candidates {
		m.mu.Lock()
		blocked := m.pins[tag] > 0 || m.isCurrentLocked(tag) || !m.retired[tag]
		m.mu.Unlock()
		if blocked || live[tag] > 0 {
			continue
		}
		err := m.client.DeleteTag(ctx, sandbox.Ref{Atespace: m.atespace, Name: tag})
		if err != nil && !isNotFound(err) {
			m.logger.Warn("tag GC: delete failed", "tag", tag, "err", err)
			continue
		}
		m.mu.Lock()
		delete(m.retired, tag)
		m.mu.Unlock()
		m.deleted = append(m.deleted, tag)
		m.logger.Info("tag GC: deleted superseded warm tag", "tag", tag)
	}
}
