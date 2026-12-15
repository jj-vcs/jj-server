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

package bench

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	opstorepb "jjserver.io/jjserver/proto/gen/go/commit_store/op_store"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

// CommitRef identifies one persisted commit to verify via jj-server BackendService/ReadCommit.
type CommitRef struct {
	RepoID   string
	CommitID string
}

// JJServerClients holds a persistent multiplexed gRPC connection to jj-server.
type JJServerClients struct {
	Conn       *grpc.ClientConn
	Backend    backendpb.BackendServiceClient
	OpStore    opstorepb.OpStoreServiceClient
	StoreExt   jjserverv1.StoreExtClient
	Workspaces jjserverv1.WorkspacesClient
}

// DefaultJJServerTokenTTL is the lifetime of minted jj-server ServiceAccount JWTs.
const DefaultJJServerTokenTTL = time.Hour

// DefaultJJServerTokenRefreshBefore refreshes minted jj-server JWTs 5 minutes before expiry
// so long-running multi-wave W1 -> W2 -> W3 runs never hit expired credentials.
const DefaultJJServerTokenRefreshBefore = 5 * time.Minute

// DefaultTokenFileReloadInterval controls how frequently file-backed projected tokens are re-read.
const DefaultTokenFileReloadInterval = 30 * time.Second

// TokenSource provides thread-safe, auto-refreshing bearer tokens for jj-server gRPC RPCs.
type TokenSource struct {
	mu            sync.Mutex
	mint          func(ctx context.Context) (string, time.Time, error)
	refreshBefore time.Duration
	now           func() time.Time
	cached        string
	expiresAt     time.Time
}

// NewStaticTokenSource returns a TokenSource serving a fixed bearer token without refresh.
func NewStaticTokenSource(token string) *TokenSource {
	tok := strings.TrimSpace(token)
	return &TokenSource{
		cached: tok,
		now:    time.Now,
	}
}

// NewFileTokenSource returns a TokenSource that periodically re-reads a projected SA token file.
func NewFileTokenSource(path string, reloadEvery time.Duration) *TokenSource {
	p := strings.TrimSpace(path)
	if reloadEvery <= 0 {
		reloadEvery = DefaultTokenFileReloadInterval
	}
	return NewTokenSourceFunc(func(context.Context) (string, time.Time, error) {
		raw, err := os.ReadFile(p)
		if err != nil {
			return "", time.Time{}, fmt.Errorf("reading token file %q: %w", p, err)
		}
		return strings.TrimSpace(string(raw)), time.Now().Add(reloadEvery), nil
	}, 0)
}

// NewK8sServiceAccountTokenSource mints jj-server ServiceAccount tokens via TokenRequest and
// automatically refreshes them refreshBefore prior to expiry.
func NewK8sServiceAccountTokenSource(k8s *K8sClient, namespace, saName, audience string, ttl, refreshBefore time.Duration) *TokenSource {
	if ttl <= 0 {
		ttl = DefaultJJServerTokenTTL
	}
	if refreshBefore <= 0 {
		refreshBefore = DefaultJJServerTokenRefreshBefore
	}
	if refreshBefore >= ttl {
		refreshBefore = ttl / 2
	}
	ttlSec := int64(ttl.Seconds())
	if ttlSec < 600 {
		ttlSec = 600
	}
	return NewTokenSourceFunc(func(ctx context.Context) (string, time.Time, error) {
		if k8s == nil {
			return "", time.Time{}, errors.New("nil K8sClient for service account token refresh")
		}
		mintedAt := time.Now()
		tok, err := k8s.CreateServiceAccountToken(ctx, namespace, saName, audience, ttlSec)
		if err != nil {
			return "", time.Time{}, err
		}
		return strings.TrimSpace(tok), mintedAt.Add(time.Duration(ttlSec) * time.Second), nil
	}, refreshBefore)
}

// NewTokenSourceFunc constructs a TokenSource backed by a custom mint function.
func NewTokenSourceFunc(mint func(ctx context.Context) (string, time.Time, error), refreshBefore time.Duration) *TokenSource {
	return &TokenSource{
		mint:          mint,
		refreshBefore: refreshBefore,
		now:           time.Now,
	}
}

// Token returns a valid bearer token, transparently refreshing under lock before expiry.
func (ts *TokenSource) Token(ctx context.Context) (string, error) {
	if ts == nil {
		return "", nil
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.mint == nil {
		return ts.cached, nil
	}
	now := ts.now()
	if ts.cached != "" && (ts.expiresAt.IsZero() || now.Add(ts.refreshBefore).Before(ts.expiresAt)) {
		return ts.cached, nil
	}
	tok, exp, err := ts.mint(ctx)
	if err != nil {
		return "", err
	}
	ts.cached = strings.TrimSpace(tok)
	ts.expiresAt = exp
	return ts.cached, nil
}

func (ts *TokenSource) attachMetadata(ctx context.Context) (context.Context, error) {
	if ts == nil {
		return ctx, nil
	}
	tok, err := ts.Token(ctx)
	if err != nil {
		return ctx, err
	}
	if tok == "" {
		return ctx, nil
	}
	var md metadata.MD
	if existing, ok := metadata.FromOutgoingContext(ctx); ok {
		md = existing.Copy()
	} else {
		md = metadata.New(nil)
	}
	md.Set("authorization", "Bearer "+tok)
	return metadata.NewOutgoingContext(ctx, md), nil
}

// UnaryClientInterceptor attaches a fresh bearer token to every outgoing unary gRPC call.
func (ts *TokenSource) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		authCtx, err := ts.attachMetadata(ctx)
		if err != nil {
			return fmt.Errorf("refreshing jj-server auth token for %s: %w", method, err)
		}
		return invoker(authCtx, method, req, reply, cc, opts...)
	}
}

// StreamClientInterceptor attaches a fresh bearer token to every outgoing streaming gRPC call.
func (ts *TokenSource) StreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		authCtx, err := ts.attachMetadata(ctx)
		if err != nil {
			return nil, fmt.Errorf("refreshing jj-server auth token for %s: %w", method, err)
		}
		return streamer(authCtx, desc, cc, method, opts...)
	}
}

// DialJJServer dials a plaintext h2c jj-server gRPC endpoint.
func DialJJServer(addr string, extraOpts ...grpc.DialOption) (*JJServerClients, error) {
	trimmed := strings.TrimSpace(addr)
	trimmed = strings.TrimPrefix(trimmed, "http://")
	trimmed = strings.TrimPrefix(trimmed, "https://")
	if trimmed == "" {
		return nil, errors.New("jj-server gRPC address must not be empty")
	}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(64<<20),
			grpc.MaxCallSendMsgSize(64<<20),
		),
	}
	opts = append(opts, extraOpts...)
	conn, err := grpc.NewClient(trimmed, opts...)
	if err != nil {
		return nil, fmt.Errorf("dialing jj-server %s: %w", trimmed, err)
	}
	return &JJServerClients{
		Conn:       conn,
		Backend:    backendpb.NewBackendServiceClient(conn),
		OpStore:    opstorepb.NewOpStoreServiceClient(conn),
		StoreExt:   jjserverv1.NewStoreExtClient(conn),
		Workspaces: jjserverv1.NewWorkspacesClient(conn),
	}, nil
}

// DialJJServerWithTokenSource dials jj-server with auto-refreshing bearer authentication
// attached to every unary and streaming gRPC RPC.
func DialJJServerWithTokenSource(addr string, ts *TokenSource) (*JJServerClients, error) {
	if ts == nil {
		return DialJJServer(addr)
	}
	return DialJJServer(
		addr,
		grpc.WithChainUnaryInterceptor(ts.UnaryClientInterceptor()),
		grpc.WithChainStreamInterceptor(ts.StreamClientInterceptor()),
	)
}

// Close closes the gRPC ClientConn.
func (c *JJServerClients) Close() error {
	if c == nil || c.Conn == nil {
		return nil
	}
	return c.Conn.Close()
}

func withBearerAuth(ctx context.Context, token string) context.Context {
	tok := strings.TrimSpace(token)
	if tok == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
}

// VerifyCommitsPersisted verifies every CommitRef via BackendService/ReadCommit using a bounded worker pool.
func VerifyCommitsPersisted(ctx context.Context, backend backendpb.BackendServiceClient, token string, refs []CommitRef, parallelism int) (int, error) {
	if len(refs) == 0 {
		return 0, nil
	}
	if backend == nil {
		return 0, errors.New("nil BackendServiceClient")
	}
	if parallelism <= 0 {
		parallelism = 32
	}
	if parallelism > len(refs) {
		parallelism = len(refs)
	}

	authCtx := withBearerAuth(ctx, token)
	ch := make(chan CommitRef, len(refs))
	for _, r := range refs {
		ch <- r
	}
	close(ch)

	var (
		persisted atomic.Int64
		errMu     sync.Mutex
		firstErr  error
		wg        sync.WaitGroup
	)
	for i := 0; i < parallelism; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ref := range ch {
				rawBytes, err := hex.DecodeString(strings.TrimSpace(ref.CommitID))
				if err != nil || len(rawBytes) == 0 {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("invalid commit hex %q: %v", ref.CommitID, err)
					}
					errMu.Unlock()
					continue
				}
				_, callErr := backend.ReadCommit(authCtx, &backendpb.ReadCommitRequest{
					RepoId:   ref.RepoID,
					CommitId: rawBytes,
				})
				if callErr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("ReadCommit(%s, %s): %v", ref.RepoID, shortHex(ref.CommitID), callErr)
					}
					errMu.Unlock()
					continue
				}
				persisted.Add(1)
			}
		}()
	}
	wg.Wait()
	return int(persisted.Load()), firstErr
}

// VerifyMergeCommitParents reads mergeCommitHex from jj-server and verifies its exact N parent OIDs.
func VerifyMergeCommitParents(ctx context.Context, backend backendpb.BackendServiceClient, token, repoID, mergeCommitHex string, expectedParents []string) ([]string, error) {
	if backend == nil {
		return nil, errors.New("nil BackendServiceClient")
	}
	raw, err := hex.DecodeString(strings.TrimSpace(mergeCommitHex))
	if err != nil || len(raw) == 0 {
		return nil, fmt.Errorf("invalid merge commit hex %q: %w", mergeCommitHex, err)
	}
	resp, err := backend.ReadCommit(withBearerAuth(ctx, token), &backendpb.ReadCommitRequest{
		RepoId:   repoID,
		CommitId: raw,
	})
	if err != nil {
		return nil, fmt.Errorf("ReadCommit(%s, %s): %w", repoID, shortHex(mergeCommitHex), err)
	}
	commit := resp.GetCommit()
	if commit == nil {
		return nil, fmt.Errorf("ReadCommit(%s, %s) returned nil commit", repoID, shortHex(mergeCommitHex))
	}
	actual := make([]string, 0, len(commit.GetParentCommitIds()))
	for _, p := range commit.GetParentCommitIds() {
		actual = append(actual, hex.EncodeToString(p))
	}
	if len(actual) != len(expectedParents) {
		return actual, fmt.Errorf("merge commit %s has %d parents, expected %d", shortHex(mergeCommitHex), len(actual), len(expectedParents))
	}
	sortedActual := slices.Clone(actual)
	sortedExpected := make([]string, len(expectedParents))
	for i, p := range expectedParents {
		sortedExpected[i] = strings.ToLower(strings.TrimSpace(p))
	}
	slices.Sort(sortedActual)
	slices.Sort(sortedExpected)
	if !slices.Equal(sortedActual, sortedExpected) {
		return actual, fmt.Errorf("merge commit %s parent OID set mismatch", shortHex(mergeCommitHex))
	}
	return actual, nil
}

// RunMultiHeadReconcile exercises lock-free multi-writer StoreExt.ReconcileOpHeads and
// strictly enforces pre_reconcile_max_heads > 1 and post_reconcile_max_heads == 1.
func RunMultiHeadReconcile(
	ctx context.Context,
	clients *JJServerClients,
	token, projectID, sharedRepoPrefix, baseCommitHex string,
	writers, rounds int,
) ReconcileResult {
	if writers < 2 {
		writers = 2
	}
	if writers > 64 {
		// Cap per-round simultaneous op-head writers to avoid starving short test rounds while
		// still creating genuine high-fanout multi-head divergence (>> 1 head).
		writers = 64
	}
	if rounds <= 0 {
		rounds = 3
	}
	res := ReconcileResult{
		SharedRepoID: sharedRepoPrefix,
		Writers:      writers,
		Rounds:       rounds,
	}
	if clients == nil || clients.Backend == nil || clients.OpStore == nil || clients.StoreExt == nil {
		res.Error = "jj-server gRPC clients unavailable for ReconcileOpHeads"
		return res
	}
	baseBytes, err := hex.DecodeString(strings.TrimSpace(baseCommitHex))
	if err != nil || len(baseBytes) == 0 {
		res.Error = fmt.Sprintf("invalid base commit hex %q: %v", baseCommitHex, err)
		return res
	}

	authCtx := withBearerAuth(ctx, token)
	rootOpID := make([]byte, 16)
	var (
		latencies []float64
		firstErr  string
		maxPre    int
		maxPost   int
		allSingle = true
		succeeded int
	)

	for round := 1; round <= rounds; round++ {
		repoID := fmt.Sprintf("%s-r%d", sharedRepoPrefix, round)
		if _, err := clients.StoreExt.EnsureRepository(authCtx, &jjserverv1.EnsureRepositoryRequest{
			ProjectId: projectID,
			RepoId:    repoID,
		}); err != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("EnsureRepository(%s): %v", repoID, err)
			}
			continue
		}
		baseResp, err := clients.Backend.ReadCommit(authCtx, &backendpb.ReadCommitRequest{
			RepoId:   repoID,
			CommitId: baseBytes,
		})
		if err != nil || baseResp.GetCommit() == nil || len(baseResp.GetCommit().GetRootTreeId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReadCommit(base=%s) round %d: %v", shortHex(baseCommitHex), round, err)
			}
			continue
		}
		baseTrees := baseResp.GetCommit().GetRootTreeId()
		nowMs := time.Now().UTC().UnixMilli()

		baseView, err := clients.OpStore.WriteView(authCtx, &opstorepb.WriteViewRequest{
			RepoId: repoID,
			View:   &opstorepb.View{HeadIds: [][]byte{baseBytes}},
		})
		if err != nil || len(baseView.GetViewId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("WriteView(base) round %d: %v", round, err)
			}
			continue
		}
		baseOp, err := clients.OpStore.WriteOperation(authCtx, &opstorepb.WriteOperationRequest{
			RepoId: repoID,
			Operation: &opstorepb.Operation{
				ViewId:  baseView.GetViewId(),
				Parents: [][]byte{rootOpID},
				Metadata: &opstorepb.OperationMetadata{
					StartTimeMillis: nowMs,
					EndTimeMillis:   nowMs,
					Description:     fmt.Sprintf("bench reconcile base r%d", round),
					Hostname:        "max-parallel-bench",
					Username:        "bench-reconcile",
				},
			},
		})
		if err != nil || len(baseOp.GetOperationId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("WriteOperation(base) round %d: %v", round, err)
			}
			continue
		}
		baseOpID := baseOp.GetOperationId()
		if _, err := clients.OpStore.UpdateOpHeads(authCtx, &opstorepb.UpdateOpHeadsRequest{
			RepoId:       repoID,
			OldOpHeadIds: [][]byte{rootOpID},
			NewOpHeadId:  baseOpID,
		}); err != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("UpdateOpHeads(base) round %d: %v", round, err)
			}
			continue
		}

		// Concurrently write sibling commits/views/operations branching from baseOpID
		// and register their divergent op-heads without removing siblings.
		type sib struct {
			opID []byte
		}
		sibs := make([]sib, 0, writers)
		var (
			sibMu   sync.Mutex
			sibWG   sync.WaitGroup
			prepErr string
		)
		for w := 0; w < writers; w++ {
			sibWG.Add(1)
			go func(idx int) {
				defer sibWG.Done()
				changeID := make([]byte, 16)
				binary.BigEndian.PutUint64(changeID[0:8], uint64(round))
				binary.BigEndian.PutUint64(changeID[8:16], uint64(idx+1))
				ts := &backendpb.Timestamp{MillisSinceEpoch: nowMs + int64(idx), TzOffset: 0}
				sig := &backendpb.Signature{
					Name:      "bench-reconcile",
					Email:     fmt.Sprintf("bench-w%02d@jj-server.local", idx),
					Timestamp: ts,
				}
				cResp, cErr := clients.Backend.WriteCommit(authCtx, &backendpb.WriteCommitRequest{
					RepoId: repoID,
					Commit: &backendpb.Commit{
						ChangeId:        changeID,
						ParentCommitIds: [][]byte{baseBytes},
						RootTreeId:      baseTrees,
						Description:     fmt.Sprintf("bench reconcile r%d w%02d", round, idx),
						Author:          sig,
						Committer:       sig,
					},
				})
				if cErr != nil || len(cResp.GetCommitId()) == 0 {
					sibMu.Lock()
					if prepErr == "" {
						prepErr = fmt.Sprintf("WriteCommit r%d w%02d: %v", round, idx, cErr)
					}
					sibMu.Unlock()
					return
				}
				vResp, vErr := clients.OpStore.WriteView(authCtx, &opstorepb.WriteViewRequest{
					RepoId: repoID,
					View: &opstorepb.View{
						HeadIds:     [][]byte{cResp.GetCommitId()},
						WcCommitIds: map[string][]byte{fmt.Sprintf("rec-r%d-w%02d", round, idx): cResp.GetCommitId()},
					},
				})
				if vErr != nil || len(vResp.GetViewId()) == 0 {
					sibMu.Lock()
					if prepErr == "" {
						prepErr = fmt.Sprintf("WriteView r%d w%02d: %v", round, idx, vErr)
					}
					sibMu.Unlock()
					return
				}
				oResp, oErr := clients.OpStore.WriteOperation(authCtx, &opstorepb.WriteOperationRequest{
					RepoId: repoID,
					Operation: &opstorepb.Operation{
						ViewId:  vResp.GetViewId(),
						Parents: [][]byte{baseOpID},
						Metadata: &opstorepb.OperationMetadata{
							StartTimeMillis: nowMs + int64(idx),
							EndTimeMillis:   nowMs + int64(idx),
							Description:     fmt.Sprintf("bench reconcile op r%d w%02d", round, idx),
							Hostname:        "max-parallel-bench",
							Username:        "bench-reconcile",
						},
					},
				})
				if oErr != nil || len(oResp.GetOperationId()) == 0 {
					sibMu.Lock()
					if prepErr == "" {
						prepErr = fmt.Sprintf("WriteOperation r%d w%02d: %v", round, idx, oErr)
					}
					sibMu.Unlock()
					return
				}
				// Each writer claims baseOpID -> sibOpID; the server keeps all concurrent heads
				// (lock-free CAS op-head set) producing > 1 simultaneous heads.
				if _, uErr := clients.OpStore.UpdateOpHeads(authCtx, &opstorepb.UpdateOpHeadsRequest{
					RepoId:       repoID,
					OldOpHeadIds: [][]byte{baseOpID},
					NewOpHeadId:  oResp.GetOperationId(),
				}); uErr != nil {
					sibMu.Lock()
					if prepErr == "" {
						prepErr = fmt.Sprintf("UpdateOpHeads r%d w%02d: %v", round, idx, uErr)
					}
					sibMu.Unlock()
					return
				}
				sibMu.Lock()
				sibs = append(sibs, sib{opID: oResp.GetOperationId()})
				sibMu.Unlock()
			}(w)
		}
		sibWG.Wait()
		if prepErr != "" && firstErr == "" {
			firstErr = prepErr
		}
		if len(sibs) < 2 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("round %d created only %d sibling op-heads (need >= 2)", round, len(sibs))
			}
			continue
		}

		preHeadsResp, err := clients.OpStore.GetOpHeads(authCtx, &opstorepb.GetOpHeadsRequest{RepoId: repoID})
		if err != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("GetOpHeads(pre) round %d: %v", round, err)
			}
			continue
		}
		preCount := len(preHeadsResp.GetOpHeadIds())
		if preCount > maxPre {
			maxPre = preCount
		}

		tRec := time.Now()
		recResp, err := clients.StoreExt.ReconcileOpHeads(authCtx, &jjserverv1.ReconcileOpHeadsRequest{
			RepoId: repoID,
		})
		recMs := Round2(float64(time.Since(tRec).Microseconds()) / 1000.0)
		if err != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReconcileOpHeads round %d: %v", round, err)
			}
			continue
		}
		if !recResp.GetReconciled() {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReconcileOpHeads round %d took single-head fast path (reconciled=false, pre=%d)", round, preCount)
			}
			continue
		}
		latencies = append(latencies, recMs)
		res.MergedHeads += int(recResp.GetMergedHeadCount())

		postHeadsResp, err := clients.OpStore.GetOpHeads(authCtx, &opstorepb.GetOpHeadsRequest{RepoId: repoID})
		if err != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("GetOpHeads(post) round %d: %v", round, err)
			}
			continue
		}
		postCount := len(postHeadsResp.GetOpHeadIds())
		if postCount > maxPost {
			maxPost = postCount
		}
		if postCount != 1 {
			allSingle = false
			if firstErr == "" {
				firstErr = fmt.Sprintf("round %d post-reconcile heads=%d (want 1)", round, postCount)
			}
			continue
		}
		succeeded++
	}

	res.PreReconcileMaxHeads = maxPre
	res.PostReconcileMaxHeads = maxPost
	res.LatencyMs = ComputeStats(latencies)
	res.Error = firstErr
	// Strict gate: MUST have observed multi-head divergence (pre > 1) and collapsed to 1 head.
	res.Passed = succeeded == rounds && maxPre > 1 && maxPost == 1 && allSingle && firstErr == ""
	if !res.Passed && res.Error == "" {
		res.Error = fmt.Sprintf("ReconcileOpHeads gate failed (succeeded=%d/%d pre_max=%d post_max=%d)", succeeded, rounds, maxPre, maxPost)
	}
	return res
}

// PodStatzSnapshot holds one jj-server pod's /statz JSON fields.
type PodStatzSnapshot struct {
	Pod                  string  `json:"_pod,omitempty"`
	TotalCommits         int64   `json:"total_commits"`
	LogicalCommitsTotal  int64   `json:"logical_commits_total"`
	DBCommitRowsTotal    int64   `json:"db_commit_rows_total"`
	ActiveWorkspaces     int64   `json:"active_workspaces"`
	RPCP50Ms             float64 `json:"rpc_p50_ms"`
	RPCP95Ms             float64 `json:"rpc_p95_ms"`
	AllRPCP50Ms          float64 `json:"all_rpc_p50_ms"`
	AllRPCP95Ms          float64 `json:"all_rpc_p95_ms"`
	TreeReadsTotal       int64   `json:"tree_reads_total"`
	BlobReadsTotal       int64   `json:"blob_reads_total"`
	BlobBytesServedTotal int64   `json:"blob_bytes_served_total"`
}

// ScrapeAllJJServerStatz scrapes GET /statz across every running jj-server pod.
// In-cluster it hits each pod IP :50052 directly; outside cluster it uses a single service admin URL or port-forward.
func ScrapeAllJJServerStatz(ctx context.Context, k8s *K8sClient, systemNS, projectID, fallbackAdminURL, kubectlBin, kubeContext string) ([]PodStatzSnapshot, error) {
	if k8s == nil {
		if strings.TrimSpace(fallbackAdminURL) == "" {
			return nil, errors.New("no k8s client or fallbackAdminURL for /statz")
		}
		snap, err := fetchStatzURL(ctx, http.DefaultClient, fallbackAdminURL, projectID)
		if err != nil {
			return nil, err
		}
		snap.Pod = "admin-url"
		return []PodStatzSnapshot{snap}, nil
	}

	pods, err := k8s.ListPods(ctx, systemNS, "app=jj-server", "status.phase=Running")
	if err != nil {
		return nil, fmt.Errorf("listing jj-server pods in %s: %w", systemNS, err)
	}
	if len(pods) == 0 {
		return nil, fmt.Errorf("no running jj-server pods in %s", systemNS)
	}

	client := &http.Client{Timeout: 10 * time.Second}
	snaps := make([]PodStatzSnapshot, 0, len(pods))
	for _, p := range pods {
		if k8s.UsingREST() && p.PodIP != "" {
			base := fmt.Sprintf("http://%s:50052", p.PodIP)
			snap, err := fetchStatzURL(ctx, client, base, projectID)
			if err != nil {
				return nil, fmt.Errorf("scraping /statz on pod %s (%s): %w", p.Name, p.PodIP, err)
			}
			snap.Pod = p.Name
			snaps = append(snaps, snap)
			continue
		}
		// Out-of-cluster fallback: ephemeral port-forward to pod :50052.
		pf, err := startPortForward(firstNonEmpty(kubectlBin, "kubectl"), kubeContext, systemNS, "pod/"+p.Name, 50052)
		if err != nil {
			return nil, err
		}
		addrCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		addr, addrErr := pf.Addr(addrCtx)
		cancel()
		if addrErr != nil {
			pf.Close()
			return nil, fmt.Errorf("port-forward statz pod %s: %w", p.Name, addrErr)
		}
		snap, fetchErr := fetchStatzURL(ctx, client, "http://"+addr, projectID)
		pf.Close()
		if fetchErr != nil {
			return nil, fmt.Errorf("scraping /statz on pod %s: %w", p.Name, fetchErr)
		}
		snap.Pod = p.Name
		snaps = append(snaps, snap)
	}
	return snaps, nil
}

func fetchStatzURL(ctx context.Context, client *http.Client, baseURL, projectID string) (PodStatzSnapshot, error) {
	u := strings.TrimRight(baseURL, "/") + "/statz"
	if strings.TrimSpace(projectID) != "" {
		u += "?project_id=" + url.QueryEscape(projectID)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return PodStatzSnapshot{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return PodStatzSnapshot{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return PodStatzSnapshot{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return PodStatzSnapshot{}, fmt.Errorf("GET %s HTTP %d: %s", u, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var snap PodStatzSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return PodStatzSnapshot{}, fmt.Errorf("decoding /statz: %w", err)
	}
	return snap, nil
}

// ComputeStatzSummary aggregates pre- and post-wave per-pod /statz snapshots.
func ComputeStatzSummary(before, after []PodStatzSnapshot) StatzSummary {
	sum := StatzSummary{PodCount: len(after)}
	if len(after) == 0 {
		return sum
	}
	beforeByPod := make(map[string]PodStatzSnapshot, len(before))
	for _, b := range before {
		beforeByPod[b.Pod] = b
	}
	var (
		sumActionP50 float64
		maxActionP95 float64
		sumAllP50    float64
		maxAllP95    float64
		actionCount  int
		allCount     int
	)
	for _, a := range after {
		b := beforeByPod[a.Pod]
		if d := a.LogicalCommitsTotal - b.LogicalCommitsTotal; d > 0 {
			sum.LogicalCommitsDelta += d
		}
		if d := a.DBCommitRowsTotal - b.DBCommitRowsTotal; d > 0 {
			sum.DBCommitRowsDelta += d
		}
		if d := a.TreeReadsTotal - b.TreeReadsTotal; d > 0 {
			sum.TreeReadsDelta += d
		}
		if d := a.BlobReadsTotal - b.BlobReadsTotal; d > 0 {
			sum.BlobReadsDelta += d
		}
		if d := a.BlobBytesServedTotal - b.BlobBytesServedTotal; d > 0 {
			sum.BlobBytesServedDelta += d
		}
		if a.ActiveWorkspaces > sum.ActiveWorkspaces {
			sum.ActiveWorkspaces = a.ActiveWorkspaces
		}
		sum.ActionRPCP50MsPerPod = append(sum.ActionRPCP50MsPerPod, Round2(a.RPCP50Ms))
		sum.ActionRPCP95MsPerPod = append(sum.ActionRPCP95MsPerPod, Round2(a.RPCP95Ms))
		if a.RPCP50Ms > 0 {
			sumActionP50 += a.RPCP50Ms
			actionCount++
		}
		if a.RPCP95Ms > maxActionP95 {
			maxActionP95 = a.RPCP95Ms
		}
		if a.AllRPCP50Ms > 0 {
			sumAllP50 += a.AllRPCP50Ms
			allCount++
		}
		if a.AllRPCP95Ms > maxAllP95 {
			maxAllP95 = a.AllRPCP95Ms
		}
	}
	if actionCount > 0 {
		sum.ActionRPCP50MsAvg = Round2(sumActionP50 / float64(actionCount))
	}
	sum.ActionRPCP95MsMax = Round2(maxActionP95)
	if allCount > 0 {
		sum.AllRPCP50MsAvg = Round2(sumAllP50 / float64(allCount))
	}
	sum.AllRPCP95MsMax = Round2(maxAllP95)
	return sum
}

// GitSyncConfig configures async 1:1 Git SHA-1 sync via tools/git-sync + git-server verification.
type GitSyncConfig struct {
	GitSyncBin     string
	PGDSN          string
	MinIOEndpoint  string
	MinIOBucket    string
	MinIOAccessKey string
	MinIOSecretKey string
	GitServerURL   string
	HTTPClient     *http.Client
}

// GitSyncClient invokes tools/git-sync and verifies 1:1 SHA-1 parity + git fsck on git-server.
type GitSyncClient struct {
	cfg GitSyncConfig
}

// DefaultGitServerVerifyTimeout matches git-server's DefaultVerifyTimeout (15m) so
// GET /admin/repos/{repo}/verify (git rev-list --count + git fsck --connectivity-only
// across 1.51M+ Linux commits, ~65-90s) never times out prematurely.
const DefaultGitServerVerifyTimeout = 15 * time.Minute

// NewGitSyncClient builds a GitSyncClient.
func NewGitSyncClient(cfg GitSyncConfig) *GitSyncClient {
	if strings.TrimSpace(cfg.GitSyncBin) == "" {
		cfg.GitSyncBin = "git-sync"
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: DefaultGitServerVerifyTimeout}
	}
	return &GitSyncClient{cfg: cfg}
}

// SyncAndVerify runs real tools/git-sync for (project, repo, commits/branch) and independently
// verifies every target ref via GET /admin/repos/{gitRepo}/verify on git-server.
func (g *GitSyncClient) SyncAndVerify(ctx context.Context, projectID, repoID, gitRepo, branch string, commits []string) GitSyncResult {
	res := GitSyncResult{
		ProjectID: projectID,
		RepoID:    repoID,
		GitRepo:   gitRepo,
	}
	if strings.TrimSpace(g.cfg.GitServerURL) == "" {
		res.Error = "git-server URL must not be empty"
		return res
	}
	if strings.TrimSpace(g.cfg.PGDSN) == "" {
		res.Error = "pg-dsn must not be empty for real git-sync"
		return res
	}

	args := []string{
		"--pg-dsn", g.cfg.PGDSN,
		"--minio-endpoint", g.cfg.MinIOEndpoint,
		"--minio-bucket", g.cfg.MinIOBucket,
		"--minio-access-key", g.cfg.MinIOAccessKey,
		"--minio-secret-key", g.cfg.MinIOSecretKey,
		"--project", projectID,
		"--repo", repoID,
		"--git-server-url", strings.TrimRight(g.cfg.GitServerURL, "/"),
		"--git-repo", gitRepo,
	}
	if strings.TrimSpace(branch) != "" {
		args = append(args, "--branch", branch)
	}
	cleanCommits := make([]string, 0, len(commits))
	for _, c := range commits {
		if trimmed := strings.TrimSpace(c); trimmed != "" {
			cleanCommits = append(cleanCommits, trimmed)
			args = append(args, "--commit", trimmed)
		}
	}

	t0 := time.Now()
	cmd := exec.CommandContext(ctx, g.cfg.GitSyncBin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	elapsed := time.Since(t0).Seconds()
	if runErr != nil {
		res.SyncWallSec = Round2(elapsed)
		res.Error = fmt.Sprintf("git-sync failed (%v): %s", runErr, strings.TrimSpace(stderr.String()))
		return res
	}

	var parsed struct {
		ProjectID         string        `json:"project_id"`
		RepoID            string        `json:"repo_id"`
		CommitsSynced     int64         `json:"commits_synced"`
		ObjectsSynced     int64         `json:"objects_synced"`
		BytesSynced       int64         `json:"bytes_synced"`
		SyncWallSec       float64       `json:"sync_wall_s"`
		SyncCommitsPerSec float64       `json:"sync_commits_per_sec"`
		VerifiedRefs      []VerifiedRef `json:"verified_refs"`
		SHA1Parity        bool          `json:"sha1_parity"`
		FsckOK            bool          `json:"fsck_ok"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &parsed); err != nil {
		res.SyncWallSec = Round2(elapsed)
		res.Error = fmt.Sprintf("parsing git-sync JSON output: %v (raw=%q)", err, shortTail(stdout.String(), 300))
		return res
	}
	res.CommitsSynced = parsed.CommitsSynced
	res.ObjectsSynced = parsed.ObjectsSynced
	res.BytesSynced = parsed.BytesSynced
	if parsed.SyncWallSec > 0 {
		res.SyncWallSec = Round2(parsed.SyncWallSec)
	} else {
		res.SyncWallSec = Round2(elapsed)
	}
	if parsed.SyncCommitsPerSec > 0 {
		res.SyncCommitsPerSec = Round2(parsed.SyncCommitsPerSec)
	} else {
		res.SyncCommitsPerSec = ComputeRate64(res.CommitsSynced, res.SyncWallSec)
	}
	res.VerifiedRefs = parsed.VerifiedRefs
	res.SHA1Parity = parsed.SHA1Parity
	res.FsckOK = parsed.FsckOK

	// Independent verification against git-server /admin/repos/{repo}/verify.
	// Matches tools/git-sync resolveTargetRefs:
	//   - branch != "" -> NormalizeRef(branch) for commits[0], refs/jj/commits/<sha1> for commits[1:]
	//   - branch == "" && len(commits) == 1 -> refs/heads/main
	//   - branch == "" && len(commits) > 1 -> refs/jj/commits/<sha1> for all commits
	if len(cleanCommits) > 0 {
		expectedSHA := strings.ToLower(cleanCommits[0])
		targetRef := strings.TrimSpace(branch)
		switch {
		case targetRef != "":
			if !strings.HasPrefix(targetRef, "refs/") {
				targetRef = "refs/heads/" + targetRef
			}
		case len(cleanCommits) == 1:
			targetRef = "refs/heads/main"
		default:
			targetRef = "refs/jj/commits/" + expectedSHA
		}
		vRef, vErr := g.VerifyRef(ctx, gitRepo, targetRef, expectedSHA)
		if vErr != nil {
			res.SHA1Parity = false
			res.FsckOK = false
			res.Error = fmt.Sprintf("git-server verify(%s, %s): %v", targetRef, shortHex(expectedSHA), vErr)
			return res
		}
		res.VerifiedRefs = appendUniqueVerifiedRef(res.VerifiedRefs, vRef)
		if !vRef.SHA1Match {
			res.SHA1Parity = false
		}
		if !vRef.FsckOK {
			res.FsckOK = false
		}
	}

	res.Passed = res.SHA1Parity && res.FsckOK && res.Error == ""
	if !res.Passed && res.Error == "" {
		res.Error = fmt.Sprintf("git-sync verification failed (sha1_parity=%v fsck_ok=%v)", res.SHA1Parity, res.FsckOK)
	}
	return res
}

// VerifyRef queries GET /admin/repos/{gitRepo}/verify?ref=<ref>&expected_sha=<sha> on git-server.
func (g *GitSyncClient) VerifyRef(ctx context.Context, gitRepo, ref, expectedSHA string) (VerifiedRef, error) {
	u := fmt.Sprintf("%s/admin/repos/%s/verify?ref=%s&expected_sha=%s",
		strings.TrimRight(g.cfg.GitServerURL, "/"),
		url.PathEscape(gitRepo),
		url.QueryEscape(ref),
		url.QueryEscape(expectedSHA),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return VerifiedRef{}, err
	}
	resp, err := g.cfg.HTTPClient.Do(req)
	if err != nil {
		return VerifiedRef{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return VerifiedRef{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return VerifiedRef{}, fmt.Errorf("git-server verify HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var payload struct {
		OK           bool     `json:"ok"`
		SHA1         string   `json:"sha1"`
		ExpectedSHA1 string   `json:"expected_sha1"`
		SHA1Match    bool     `json:"sha1_match"`
		FsckOK       bool     `json:"fsck_ok"`
		FsckSkipped  bool     `json:"fsck_skipped"`
		CommitCount  int64    `json:"commit_count"`
		ParentCount  int      `json:"parent_count"`
		Parents      []string `json:"parents"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return VerifiedRef{}, fmt.Errorf("decoding git-server verify JSON: %w", err)
	}
	v := VerifiedRef{
		Ref:          ref,
		ExpectedSHA1: firstNonEmpty(payload.ExpectedSHA1, expectedSHA),
		ActualSHA1:   payload.SHA1,
		SHA1Match:    payload.SHA1Match && strings.EqualFold(payload.SHA1, expectedSHA),
		FsckOK:       payload.FsckOK && !payload.FsckSkipped,
		CommitCount:  payload.CommitCount,
		ParentCount:  payload.ParentCount,
		Parents:      payload.Parents,
	}
	if !payload.OK || !v.SHA1Match || !v.FsckOK || payload.FsckSkipped {
		return v, fmt.Errorf("git-server verify failed (ok=%v sha1=%s expected=%s fsck_ok=%v fsck_skipped=%v)", payload.OK, payload.SHA1, expectedSHA, payload.FsckOK, payload.FsckSkipped)
	}
	return v, nil
}

// HasObjects queries POST /admin/repos/{gitRepo}/has-objects on git-server.
func (g *GitSyncClient) HasObjects(ctx context.Context, gitRepo string, oids []string) ([]string, []string, error) {
	u := fmt.Sprintf("%s/admin/repos/%s/has-objects",
		strings.TrimRight(g.cfg.GitServerURL, "/"),
		url.PathEscape(gitRepo),
	)
	body, err := json.Marshal(map[string]any{"oids": oids})
	if err != nil {
		return nil, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, nil, fmt.Errorf("HTTP %d from %s: %s", resp.StatusCode, u, strings.TrimSpace(string(raw)))
	}
	var doc struct {
		OK      bool     `json:"ok"`
		Present []string `json:"present"`
		Missing []string `json:"missing"`
		Error   string   `json:"error"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, nil, fmt.Errorf("decoding has-objects response: %w", err)
	}
	if !doc.OK {
		return nil, nil, fmt.Errorf("has-objects failed: %s", doc.Error)
	}
	return doc.Present, doc.Missing, nil
}

// ResetRepo calls POST /admin/repos/{gitRepo}/reset on git-server.
func (g *GitSyncClient) ResetRepo(ctx context.Context, gitRepo string) error {
	u := fmt.Sprintf("%s/admin/repos/%s/reset", strings.TrimRight(g.cfg.GitServerURL, "/"), url.PathEscape(gitRepo))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, nil)
	if err != nil {
		return err
	}
	resp, err := g.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return fmt.Errorf("POST %s HTTP %d: %s", u, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func appendUniqueVerifiedRef(list []VerifiedRef, item VerifiedRef) []VerifiedRef {
	for i, existing := range list {
		if existing.Ref == item.Ref {
			list[i] = item
			return list
		}
	}
	return append(list, item)
}

// ExtractDelimitedJSON parses the JSON document enclosed between beginMarker and endMarker.
func ExtractDelimitedJSON(output, beginMarker, endMarker string, dst any) error {
	start := strings.Index(output, beginMarker)
	if start < 0 {
		return fmt.Errorf("missing marker %q in output", beginMarker)
	}
	rest := output[start+len(beginMarker):]
	end := strings.Index(rest, endMarker)
	if end < 0 {
		return fmt.Errorf("missing marker %q in output", endMarker)
	}
	raw := strings.TrimSpace(rest[:end])
	if err := json.Unmarshal([]byte(raw), dst); err != nil {
		return fmt.Errorf("unmarshaling delimited JSON: %w", err)
	}
	return nil
}

// VerifyEntrypointLog checks that entrypoint.sh logged the jj client (`client_mode=jj bin=/usr/local/bin/jj-client`).
func VerifyEntrypointLog(output string) bool {
	return strings.Contains(output, ExpectedEntrypointClientMode) && strings.Contains(output, ExpectedEntrypointClientBin)
}

func shortHex(s string) string {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) > 12 {
		return trimmed[:12]
	}
	return trimmed
}

func shortTail(s string, maxChars int) string {
	trimmed := strings.TrimSpace(s)
	if maxChars <= 0 || len(trimmed) <= maxChars {
		return trimmed
	}
	return trimmed[len(trimmed)-maxChars:]
}

// WaitTCPReady waits until addr accepts TCP connections.
func WaitTCPReady(ctx context.Context, addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		d := net.Dialer{Timeout: 500 * time.Millisecond}
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return fmt.Errorf("timed out waiting for TCP %s", addr)
}
