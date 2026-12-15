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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	buildv1 "jjserver.io/jjserver/proto/gen/go/jjserver/build/v1"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

// TestResultRecord is one `VERIFY.TEST_RESULT` context to write to jj-meta.
type TestResultRecord struct {
	ProjectID string
	CommitID  string
	BuildID   string
	ActorSub  string
	ActorUID  string
	Response  *buildv1.TestResponse
}

// MetaRecorder writes `VERIFY.TEST_RESULT` contexts to jj-meta in the
// background. A Test never waits on jj-meta: when jj-meta is not deployed yet
// or is unavailable, the recorder retries with backoff and then drops the
// record and counts it, so builds keep working without jj-meta.
type MetaRecorder struct {
	client   jjserverv1.ProvenanceClient
	logger   *slog.Logger
	queue    chan TestResultRecord
	attempts int
	backoff  time.Duration

	recorded atomic.Int64
	dropped  atomic.Int64
	retried  atomic.Int64
	wg       sync.WaitGroup
	inflight sync.WaitGroup
}

// NewMetaRecorder starts `workers` goroutines that drain a queue of `depth`.
// A nil client disables recording (every record counts as dropped).
func NewMetaRecorder(client jjserverv1.ProvenanceClient, logger *slog.Logger, depth, workers, attempts int, backoff time.Duration) *MetaRecorder {
	m := &MetaRecorder{client: client, logger: logger, queue: make(chan TestResultRecord, depth), attempts: attempts, backoff: backoff}
	for range workers {
		m.wg.Add(1)
		go m.run()
	}
	return m
}

// Enqueue queues rec without blocking.
func (m *MetaRecorder) Enqueue(rec TestResultRecord) {
	if m.client == nil {
		m.dropped.Add(1)
		return
	}
	m.inflight.Add(1)
	select {
	case m.queue <- rec:
	default:
		m.inflight.Done()
		m.dropped.Add(1)
		m.logger.Warn("jj-meta queue full; dropping VERIFY.TEST_RESULT", "commit_id", rec.CommitID)
	}
}

// Flush waits until every queued record is written or dropped.
func (m *MetaRecorder) Flush() { m.inflight.Wait() }

// Close stops the workers after the queue drains.
func (m *MetaRecorder) Close() {
	close(m.queue)
	m.wg.Wait()
}

// Counts returns recorded, retried, and dropped totals.
func (m *MetaRecorder) Counts() (recorded, retried, dropped int64) {
	return m.recorded.Load(), m.retried.Load(), m.dropped.Load()
}

func (m *MetaRecorder) run() {
	defer m.wg.Done()
	for rec := range m.queue {
		m.write(rec)
		m.inflight.Done()
	}
}

// retryable lists codes that mean jj-meta is missing or briefly down.
func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.Unimplemented, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted, codes.Internal, codes.Unknown:
		return true
	}
	return false
}

func (m *MetaRecorder) write(rec TestResultRecord) {
	req := BuildTestResultContext(rec)
	delay := m.backoff
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := m.client.RecordEntityContext(ctx, req)
		cancel()
		if err == nil {
			m.recorded.Add(1)
			return
		}
		if !retryable(err) || attempt >= m.attempts {
			m.dropped.Add(1)
			m.logger.Warn("jj-meta: VERIFY.TEST_RESULT not recorded", "commit_id", rec.CommitID, "attempts", attempt, "err", err)
			return
		}
		m.retried.Add(1)
		time.Sleep(delay)
		if delay < 30*time.Second {
			delay *= 2
		}
	}
}

// BuildTestResultContext converts a Test result to a RecordEntityContext request.
func BuildTestResultContext(rec TestResultRecord) *jjserverv1.RecordEntityContextRequest {
	type target struct {
		Target     string `json:"target"`
		Status     string `json:"status"`
		Passed     bool   `json:"passed"`
		DurationMs int64  `json:"duration_ms"`
	}
	resp := rec.Response
	payload := struct {
		Passed          bool     `json:"passed"`
		InvocationID    string   `json:"invocation_id"`
		PortalURL       string   `json:"portal_url"`
		DurationMs      int64    `json:"duration_ms"`
		WarmTag         string   `json:"warm_tag"`
		BuildID         string   `json:"build_id"`
		TotalActions    int64    `json:"total_actions"`
		RemoteCacheHits int64    `json:"remote_cache_hits"`
		RemoteExecs     int64    `json:"remote_executions"`
		Targets         []target `json:"targets"`
	}{
		Passed:          resp.GetPassed(),
		InvocationID:    resp.GetInvocationId(),
		PortalURL:       resp.GetPortalUrl(),
		DurationMs:      resp.GetDurationMs(),
		WarmTag:         resp.GetWarmTagUsed(),
		BuildID:         rec.BuildID,
		TotalActions:    resp.GetStats().GetTotalActions(),
		RemoteCacheHits: resp.GetStats().GetRemoteCacheHits(),
		RemoteExecs:     resp.GetStats().GetRemoteExecutions(),
		Targets:         []target{},
	}
	for _, t := range resp.GetTargetResults() {
		payload.Targets = append(payload.Targets, target{Target: t.GetTarget(), Status: t.GetStatus().String(), Passed: t.GetPassed(), DurationMs: t.GetDurationMs()})
	}
	js, _ := json.Marshal(payload)
	sum := sha256.Sum256(js)
	return &jjserverv1.RecordEntityContextRequest{
		EntityKind: jjserverv1.EntityKind_ENTITY_KIND_COMMIT,
		Context: &jjserverv1.EntityContext{
			EntityUri:   "projects/" + rec.ProjectID + "/commits/" + rec.CommitID,
			ContextId:   "verify-test-" + rec.BuildID,
			ContextType: jjserverv1.ContextType_CONTEXT_TYPE_VERIFY_TEST_RESULT,
			Json:        string(js),
			Fingerprint: hex.EncodeToString(sum[:]),
			ProjectId:   rec.ProjectID,
			ActorSub:    rec.ActorSub,
			ActorUid:    rec.ActorUID,
		},
	}
}
