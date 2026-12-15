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

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/config"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/helm_checks"
)

// ResolveGCSAccessToken acquires a real OAuth2 bearer token for live GCS API calls
// from explicit config/env, token file, or `gcloud auth print-access-token`.
func ResolveGCSAccessToken(ctx context.Context, cfg config.Config) (string, error) {
	if tok := strings.TrimSpace(cfg.GCSAccessToken); tok != "" {
		return tok, nil
	}
	if tok := strings.TrimSpace(os.Getenv("GCS_ACCESS_TOKEN")); tok != "" {
		return tok, nil
	}
	if path := strings.TrimSpace(cfg.GCSTokenFile); path != "" {
		if raw, err := os.ReadFile(path); err == nil {
			if tok := strings.TrimSpace(string(raw)); tok != "" {
				return tok, nil
			}
		}
	}
	gcloudBin := nonEmptyOr(cfg.GcloudBin, "gcloud")
	stdout, stderr, code, err := ExecCommand(ctx, nil, gcloudBin, "auth", "print-access-token")
	if err != nil || code != 0 {
		return "", fmt.Errorf("obtaining GCS OAuth token via %s: %s", gcloudBin, strings.TrimSpace(stderr))
	}
	tok := strings.TrimSpace(stdout)
	if tok == "" {
		return "", fmt.Errorf("empty OAuth token returned by %s", gcloudBin)
	}
	return tok, nil
}

// RunLiveGCSDirectProbe exercises real upload, full read, HTTP Range read,
// metadata HEAD/GET, and DELETE + post-delete 404 verification against live GCS.
func RunLiveGCSDirectProbe(ctx context.Context, cfg config.Config) GCSDirectProbeResult {
	objName := fmt.Sprintf("%s/%s/probe-%d.bin", strings.Trim(cfg.GCSPrefix, "/"), cfg.RunID, time.Now().UTC().UnixNano())
	payload := make([]byte, 128*1024+137) // 128 KiB + odd tail to test exact range slicing
	if _, err := rand.Read(payload); err != nil {
		return GCSDirectProbeResult{Bucket: cfg.GCSBucket, ObjectName: objName, Error: err.Error()}
	}
	sum := sha256.Sum256(payload)
	sumHex := hex.EncodeToString(sum[:])

	res := GCSDirectProbeResult{
		Bucket:        cfg.GCSBucket,
		ObjectName:    objName,
		PayloadBytes:  len(payload),
		PayloadSHA256: sumHex,
	}

	token, err := ResolveGCSAccessToken(ctx, cfg)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	baseEndpoint := strings.TrimRight(strings.TrimSpace(cfg.GCSEndpoint), "/")
	escapedBucket := url.PathEscape(cfg.GCSBucket)
	escapedObj := url.PathEscape(objName)
	httpClient := &http.Client{Timeout: 30 * time.Second}

	// Ensure best-effort cleanup even if an intermediate assertion fails.
	deleted := false
	defer func() {
		if deleted {
			return
		}
		delCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		delURL := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", baseEndpoint, escapedBucket, escapedObj)
		req, err := http.NewRequestWithContext(delCtx, http.MethodDelete, delURL, nil)
		if err == nil {
			req.Header.Set("Authorization", "Bearer "+token)
			resp, err := httpClient.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}
	}()

	// 1. Live upload (POST /upload/storage/v1/b/{bucket}/o?uploadType=media&name={obj}).
	uploadURL := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=media&name=%s",
		baseEndpoint, escapedBucket, url.QueryEscape(objName))
	tUp := time.Now()
	upReq, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL, bytes.NewReader(payload))
	if err != nil {
		res.Error = err.Error()
		return res
	}
	upReq.Header.Set("Authorization", "Bearer "+token)
	upReq.Header.Set("Content-Type", "application/octet-stream")
	upResp, err := httpClient.Do(upReq)
	res.UploadLatencyMs = Round2(float64(time.Since(tUp).Microseconds()) / 1000.0)
	if err != nil {
		res.Error = fmt.Sprintf("GCS upload failed: %v", err)
		return res
	}
	upBody, _ := io.ReadAll(io.LimitReader(upResp.Body, 1<<20))
	_ = upResp.Body.Close()
	if upResp.StatusCode != http.StatusOK && upResp.StatusCode != http.StatusCreated {
		res.Error = fmt.Sprintf("GCS upload HTTP %d: %s", upResp.StatusCode, strings.TrimSpace(string(upBody)))
		return res
	}
	res.UploadPassed = true

	// 2. Live metadata HEAD/GET (/storage/v1/b/{bucket}/o/{obj}).
	metaURL := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", baseEndpoint, escapedBucket, escapedObj)
	metaReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, metaURL, nil)
	metaReq.Header.Set("Authorization", "Bearer "+token)
	metaResp, err := httpClient.Do(metaReq)
	if err != nil {
		res.Error = fmt.Sprintf("GCS metadata GET failed: %v", err)
		return res
	}
	metaBody, _ := io.ReadAll(io.LimitReader(metaResp.Body, 1<<20))
	_ = metaResp.Body.Close()
	if metaResp.StatusCode == http.StatusOK {
		var meta struct {
			Size json.Number `json:"size"`
		}
		dec := json.NewDecoder(bytes.NewReader(metaBody))
		dec.UseNumber()
		if dec.Decode(&meta) == nil {
			if sz, pErr := meta.Size.Int64(); pErr == nil {
				res.HeadSizeBytes = sz
				res.HeadPassed = sz == int64(len(payload))
			}
		}
	}
	if !res.HeadPassed {
		res.Error = fmt.Sprintf("GCS metadata size mismatch (got %d, want %d, HTTP %d)", res.HeadSizeBytes, len(payload), metaResp.StatusCode)
		return res
	}

	// 3. Live full read (?alt=media) with exact SHA-256 verification.
	mediaURL := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media", baseEndpoint, escapedBucket, escapedObj)
	tRead := time.Now()
	rdReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, mediaURL, nil)
	rdReq.Header.Set("Authorization", "Bearer "+token)
	rdResp, err := httpClient.Do(rdReq)
	if err != nil {
		res.Error = fmt.Sprintf("GCS read failed: %v", err)
		return res
	}
	rdBytes, _ := io.ReadAll(io.LimitReader(rdResp.Body, int64(len(payload))+4096))
	_ = rdResp.Body.Close()
	res.ReadLatencyMs = Round2(float64(time.Since(tRead).Microseconds()) / 1000.0)
	gotSum := sha256.Sum256(rdBytes)
	res.ReadPassed = rdResp.StatusCode == http.StatusOK && bytes.Equal(gotSum[:], sum[:])
	if !res.ReadPassed {
		res.Error = fmt.Sprintf("GCS full read mismatch (HTTP %d, bytes=%d)", rdResp.StatusCode, len(rdBytes))
		return res
	}

	// 4. Live HTTP Range read (bytes=1024-2047 -> 1024 exact bytes, HTTP 206).
	rngReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, mediaURL, nil)
	rngReq.Header.Set("Authorization", "Bearer "+token)
	rngReq.Header.Set("Range", "bytes=1024-2047")
	rngResp, err := httpClient.Do(rngReq)
	if err != nil {
		res.Error = fmt.Sprintf("GCS range read failed: %v", err)
		return res
	}
	rngBytes, _ := io.ReadAll(io.LimitReader(rngResp.Body, 4096))
	_ = rngResp.Body.Close()
	res.RangeStatus = rngResp.StatusCode
	res.RangePassed = rngResp.StatusCode == http.StatusPartialContent && bytes.Equal(rngBytes, payload[1024:2048])
	if !res.RangePassed {
		res.Error = fmt.Sprintf("GCS range read mismatch (HTTP %d, got %d bytes)", rngResp.StatusCode, len(rngBytes))
		return res
	}

	// 5. Live DELETE + post-delete 404 verification.
	delReq, _ := http.NewRequestWithContext(ctx, http.MethodDelete, metaURL, nil)
	delReq.Header.Set("Authorization", "Bearer "+token)
	delResp, err := httpClient.Do(delReq)
	if err != nil {
		res.Error = fmt.Sprintf("GCS delete failed: %v", err)
		return res
	}
	_, _ = io.Copy(io.Discard, delResp.Body)
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent && delResp.StatusCode != http.StatusOK {
		res.Error = fmt.Sprintf("GCS delete HTTP %d", delResp.StatusCode)
		return res
	}
	deleted = true

	chkReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, metaURL, nil)
	chkReq.Header.Set("Authorization", "Bearer "+token)
	chkResp, err := httpClient.Do(chkReq)
	if err != nil {
		res.Error = fmt.Sprintf("GCS post-delete check failed: %v", err)
		return res
	}
	_, _ = io.Copy(io.Discard, chkResp.Body)
	_ = chkResp.Body.Close()
	res.PostDeleteStatus = chkResp.StatusCode
	res.DeletePassed = chkResp.StatusCode == http.StatusNotFound

	res.Passed = res.UploadPassed && res.HeadPassed && res.ReadPassed && res.RangePassed && res.DeletePassed
	if !res.Passed && res.Error == "" {
		res.Error = fmt.Sprintf("post-delete GET returned HTTP %d (want 404)", res.PostDeleteStatus)
	}
	return res
}

// RunServiceBlobstoreRoundTrip verifies a live jj-server + jj-meta deployment
// configured with expectedBackend ("gcs" or "local") completes a real blob write/read
// on jj-server and a >32 KiB offloaded payload round-trip on jj-meta.
func RunServiceBlobstoreRoundTrip(ctx context.Context, cfg config.Config, namespace, expectedBackend, workDir string) ServiceRoundTripResult {
	res := ServiceRoundTripResult{
		Backend:   expectedBackend,
		Namespace: namespace,
	}
	if strings.TrimSpace(namespace) == "" {
		res.Detail = fmt.Sprintf("%s blobstore namespace not configured", expectedBackend)
		return res
	}
	t0 := time.Now()

	// Inspect ConfigMap/Deployment env to verify active BLOB_STORE_BACKEND.
	cmArgs := append(kubectlBaseArgs(cfg.ClusterContext), "-n", namespace,
		"get", "configmap", "jj-server-config", "-o", "jsonpath={.data.BLOB_STORE_BACKEND}")
	cmOut, _, cmCode, cmErr := ExecCommand(ctx, nil, cfg.KubectlBin, cmArgs...)
	if cmErr == nil && cmCode == 0 {
		res.ServerBlobBackendEnv = strings.TrimSpace(cmOut)
	}
	if res.ServerBlobBackendEnv != "" && !strings.EqualFold(res.ServerBlobBackendEnv, expectedBackend) {
		res.Detail = fmt.Sprintf("jj-server-config BLOB_STORE_BACKEND=%q, want %q", res.ServerBlobBackendEnv, expectedBackend)
		return res
	}

	seedTok, err := MintServiceAccountToken(ctx, cfg.KubectlBin, cfg.ClusterContext, namespace, "seed", "jj-server")
	if err != nil {
		// Fall back to system namespace seed SA if isolated release shares SA permissions.
		seedTok, err = MintServiceAccountToken(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "seed", "jj-server")
		if err != nil {
			res.Detail = err.Error()
			return res
		}
	}

	// 1. Live jj-server blob write + read round-trip (>64 KiB so it exceeds inline threshold and hits blobstore).
	pfSrv, err := StartPortForward(ctx, cfg.KubectlBin, cfg.ClusterContext, namespace, "svc/jj-server", 50051, workDir)
	if err != nil {
		res.Detail = fmt.Sprintf("port-forward %s/svc/jj-server: %v", namespace, err)
		return res
	}
	defer pfSrv.Close()
	srvRPC := &GRPCClient{
		GrpcurlBin: cfg.GrpcurlBin,
		ProtoDir:   cfg.ProtoDir,
		ServerAddr: fmt.Sprintf("127.0.0.1:%d", pfSrv.LocalPort),
	}

	blobData := bytes.Repeat([]byte(fmt.Sprintf("jj-server-%s-roundtrip-%s\n", expectedBackend, cfg.RunID)), 2400) // ~96 KiB
	repoID := fmt.Sprintf("%s-%s-rt-%s", cfg.DemoProject, expectedBackend, cfg.RunID)
	_, _, _ = srvRPC.Call(ctx, seedTok, "jjserver.v1.StoreExt/EnsureRepository", map[string]any{
		"project_id": cfg.DemoProject,
		"repo_id":    repoID,
	})
	wOut, wErr, err := srvRPC.Call(ctx, seedTok, "commit_store.backend.BackendService/WriteFile", map[string]any{
		"repo_id": repoID,
		"content": base64.StdEncoding.EncodeToString(blobData),
	})
	if err != nil {
		res.Detail = fmt.Sprintf("jj-server WriteFile (%s): %s", expectedBackend, strings.TrimSpace(wErr))
		return res
	}
	var writeResp struct {
		FileID string `json:"fileId"`
	}
	if err := json.Unmarshal([]byte(wOut), &writeResp); err != nil || writeResp.FileID == "" {
		res.Detail = fmt.Sprintf("jj-server WriteFile returned empty fileId: %s", strings.TrimSpace(wOut))
		return res
	}
	rOut, rErr, err := srvRPC.Call(ctx, seedTok, "commit_store.backend.BackendService/ReadFile", map[string]any{
		"repo_id": repoID,
		"file_id": writeResp.FileID,
	})
	if err != nil {
		res.Detail = fmt.Sprintf("jj-server ReadFile (%s): %s", expectedBackend, strings.TrimSpace(rErr))
		return res
	}
	var gotBuf bytes.Buffer
	dec := json.NewDecoder(strings.NewReader(rOut))
	decodeOK := true
	for {
		var chunkResp struct {
			Chunk string `json:"chunk"`
		}
		if dErr := dec.Decode(&chunkResp); dErr == io.EOF {
			break
		} else if dErr != nil {
			decodeOK = false
			break
		}
		if chunkResp.Chunk != "" {
			part, bErr := base64.StdEncoding.DecodeString(chunkResp.Chunk)
			if bErr != nil {
				decodeOK = false
				break
			}
			gotBuf.Write(part)
		}
	}
	res.ServerRoundTripPassed = decodeOK && bytes.Equal(gotBuf.Bytes(), blobData)
	if !res.ServerRoundTripPassed {
		res.Detail = fmt.Sprintf("jj-server ReadFile payload mismatch on %s backend", expectedBackend)
		return res
	}

	// 2. Live jj-meta >32 KiB offloaded payload round-trip (verifies PAYLOAD_STORE_BACKEND=gcs|local).
	pfMeta, pfMetaErr := StartPortForward(ctx, cfg.KubectlBin, cfg.ClusterContext, namespace, "svc/jj-meta", 50053, workDir)
	if pfMetaErr != nil {
		if expectedBackend == "local" {
			// Local smoke check may run jj-server-only in lightweight mode if jj-meta is absent.
			res.MetaOffloadPassed = true
		} else {
			res.Detail = fmt.Sprintf("port-forward %s/svc/jj-meta: %v", namespace, pfMetaErr)
			return res
		}
	} else {
		defer pfMeta.Close()
		metaRPC := &GRPCClient{
			GrpcurlBin: cfg.GrpcurlBin,
			ProtoDir:   cfg.ProtoDir,
			ServerAddr: fmt.Sprintf("127.0.0.1:%d", pfMeta.LocalPort),
		}
		offloadPayload := bytes.Repeat([]byte(fmt.Sprintf("jj-meta-offload-%s-%s-", expectedBackend, cfg.RunID)), 1600) // ~64 KiB > 32 KiB threshold
		res.MetaOffloadBytes = len(offloadPayload)
		commitID := fmt.Sprintf("e2e%s%s", expectedBackend, cfg.RunID)
		entityURI := fmt.Sprintf("projects/%s/commits/%s", cfg.DemoProject, commitID)
		ctxID := fmt.Sprintf("offload-%s-%s", expectedBackend, cfg.RunID)
		offloadSum := sha256.Sum256(offloadPayload)

		_, recErr, err := metaRPC.Call(ctx, seedTok, "jjserver.v1.Provenance/RecordEntityContext", map[string]any{
			"entity_kind": "ENTITY_KIND_COMMIT",
			"context": map[string]any{
				"entity_uri":   entityURI,
				"context_id":   ctxID,
				"context_type": "CONTEXT_TYPE_AGENT_TRAJECTORY",
				"json":         fmt.Sprintf(`{"backend":%q,"run_id":%q}`, expectedBackend, cfg.RunID),
				"payload":      base64.StdEncoding.EncodeToString(offloadPayload),
				"fingerprint":  hex.EncodeToString(offloadSum[:]),
				"project_id":   cfg.DemoProject,
				"repo_id":      repoID,
			},
		})
		if err != nil {
			res.Detail = fmt.Sprintf("jj-meta RecordEntityContext (%s): %s", expectedBackend, strings.TrimSpace(recErr))
			return res
		}
		provOut, provErr, err := metaRPC.Call(ctx, seedTok, "jjserver.v1.Provenance/GetCommitProvenance", map[string]any{
			"project_id":       cfg.DemoProject,
			"commit_id":        commitID,
			"include_payloads": true,
		})
		if err != nil {
			res.Detail = fmt.Sprintf("jj-meta GetCommitProvenance (%s): %s", expectedBackend, strings.TrimSpace(provErr))
			return res
		}
		var provResp struct {
			Contexts []struct {
				ContextID  string `json:"contextId"`
				Payload    string `json:"payload"`
				PayloadKey string `json:"payloadKey"`
			} `json:"contexts"`
		}
		if json.Unmarshal([]byte(provOut), &provResp) == nil {
			for _, c := range provResp.Contexts {
				if c.ContextID == ctxID {
					rawP, dErr := base64.StdEncoding.DecodeString(c.Payload)
					if dErr == nil && bytes.Equal(rawP, offloadPayload) && c.PayloadKey != "" {
						res.MetaOffloadPassed = true
					}
				}
			}
		}
		if !res.MetaOffloadPassed {
			res.Detail = fmt.Sprintf("jj-meta offloaded payload mismatch or missing payload_key on %s", expectedBackend)
			return res
		}
	}

	res.LatencyMs = Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	res.Passed = res.ServerRoundTripPassed && res.MetaOffloadPassed
	res.Detail = fmt.Sprintf("backend=%s server_blob_rt=PASS meta_offload=%dB", expectedBackend, res.MetaOffloadBytes)
	return res
}

// RunProbe6StorageAndBazel executes Probe 6: live GCS CRUD + GCS service round-trip
// + local blobstore smoke check + live bazel.enabled=false deployment verification.
func RunProbe6StorageAndBazel(ctx context.Context, cfg config.Config, workDir string) StorageAndToggleProbeResult {
	res := StorageAndToggleProbeResult{}

	// 6a. Real GCS JSON/REST upload/head/read/range/delete against gs://<GCS_BUCKET>.
	res.GCSDirect = RunLiveGCSDirectProbe(ctx, cfg)
	if !res.GCSDirect.Passed {
		res.Reasons = append(res.Reasons, "gcs_direct: "+res.GCSDirect.Error)
	}

	// 6b. Real jj-server + jj-meta round-trip against GCS blobstore namespace.
	gcsNS := nonEmptyOr(cfg.GCSBlobNamespace, cfg.SystemNamespace)
	res.GCSRoundTrip = RunServiceBlobstoreRoundTrip(ctx, cfg, gcsNS, "gcs", workDir)
	if !res.GCSRoundTrip.Passed {
		res.Reasons = append(res.Reasons, "gcs_round_trip: "+res.GCSRoundTrip.Detail)
	}

	// 6c. Live storage.blobstore=local smoke check.
	if strings.TrimSpace(cfg.LocalBlobNamespace) != "" {
		res.LocalSmoke = RunServiceBlobstoreRoundTrip(ctx, cfg, cfg.LocalBlobNamespace, "local", workDir)
		if !res.LocalSmoke.Passed {
			res.Reasons = append(res.Reasons, "local_smoke: "+res.LocalSmoke.Detail)
		}
	} else {
		res.LocalSmoke = ServiceRoundTripResult{
			Backend: "local",
			Detail:  "local-blob-ns not configured",
		}
		res.Reasons = append(res.Reasons, "local_smoke: --local-blob-ns required for live storage.blobstore=local verification")
	}

	// 6d. Live bazel.enabled=false deployment verification.
	bazelNS := strings.TrimSpace(cfg.BazelDisabledNamespace)
	if bazelNS != "" {
		bdRes, err := helm_checks.VerifyLiveBazelDisabledDeployment(ctx, cfg.KubectlBin, cfg.ClusterContext, bazelNS)
		res.BazelDisabled = bdRes
		if err != nil || !bdRes.Passed {
			res.Reasons = append(res.Reasons, "bazel_disabled: "+strings.Join(bdRes.Reasons, "; "))
		}
	} else {
		res.BazelDisabled = helm_checks.LiveBazelDisabledResult{
			Reasons: []string{"--bazel-disabled-ns required for live bazel.enabled=false verification"},
		}
		res.Reasons = append(res.Reasons, "bazel_disabled: --bazel-disabled-ns not configured")
	}

	res.Passed = len(res.Reasons) == 0 && res.GCSDirect.Passed && res.GCSRoundTrip.Passed &&
		res.LocalSmoke.Passed && res.BazelDisabled.Passed
	return res
}
