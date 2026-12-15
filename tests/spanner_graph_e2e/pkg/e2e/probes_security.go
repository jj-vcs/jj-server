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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/config"
)

// RunProbe7Security executes live security, authentication, cross-owner,
// cross-project, commit-scoped token, RBAC, NetworkPolicy, and pod hardening checks.
func RunProbe7Security(
	ctx context.Context,
	cfg config.Config,
	srvRPC *GRPCClient,
	metaRPC *GRPCClient,
	adminHTTPURL string,
	demoBaseCommit string,
) SecurityProbeResult {
	res := SecurityProbeResult{}
	add := func(name string, ok bool, code, detail string) {
		res.Assertions = append(res.Assertions, SecurityAssertion{
			Name:   name,
			Passed: ok,
			Code:   code,
			Detail: detail,
		})
	}

	// Mint real Kubernetes ServiceAccount tokens (never logged).
	seedTok, errSeed := MintServiceAccountToken(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "seed", "jj-server")
	agentTok, errAgent := MintServiceAccountToken(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.AgentNamespace, cfg.K8sServiceAccount, "jj-server")
	foreignTok, errForeign := MintServiceAccountToken(ctx, cfg.KubectlBin, cfg.ClusterContext, "default", "default", "jj-server")
	if errSeed != nil || errAgent != nil || errForeign != nil {
		detail := fmt.Sprintf("mint SA tokens failed: seed=%v agent=%v foreign=%v", errSeed, errAgent, errForeign)
		add("mint_sa_tokens", false, "TOKEN_ERR", detail)
		res.Reasons = append(res.Reasons, detail)
		return res
	}

	// 1. Unauthenticated & spoofed placeholder token rejection on jj-server.
	_, errNoAuth, e1 := srvRPC.Call(ctx, "", "jjserver.v1.Workspaces/ReadTree", map[string]any{
		"project_id": cfg.LinuxProject,
		"tree_id":    cfg.LinuxTree,
	})
	cNoAuth := ExtractGRPCCode(errNoAuth)
	okNoAuth := e1 != nil && cNoAuth == "Unauthenticated"
	add("jj_server_unauth_rejected", okNoAuth, cNoAuth, firstErrLine(errNoAuth))

	_, errPh, e2 := srvRPC.Call(ctx, "placeholder", "jjserver.v1.Workspaces/ReadTree", map[string]any{
		"project_id": cfg.LinuxProject,
		"tree_id":    cfg.LinuxTree,
	})
	cPh := ExtractGRPCCode(errPh)
	okPh := e2 != nil && cPh == "Unauthenticated"
	add("jj_server_placeholder_rejected", okPh, cPh, firstErrLine(errPh))

	_, errAte, e3 := srvRPC.Call(ctx, "ate-egress-replace", "jjserver.v1.Workspaces/ReadTree", map[string]any{
		"project_id": cfg.LinuxProject,
		"tree_id":    cfg.LinuxTree,
	})
	cAte := ExtractGRPCCode(errAte)
	okAte := e3 != nil && cAte == "Unauthenticated"
	add("jj_server_ate_spoof_rejected", okAte, cAte, firstErrLine(errAte))
	res.UnauthRejected = okNoAuth && okPh && okAte

	// 2. Unauthenticated rejection on jj-meta Provenance service.
	if metaRPC != nil {
		_, errMetaUnauth, eM := metaRPC.Call(ctx, "", "jjserver.v1.Provenance/GetCommitProvenance", map[string]any{
			"project_id": cfg.DemoProject,
			"commit_id":  demoBaseCommit,
		})
		cMeta := ExtractGRPCCode(errMetaUnauth)
		res.MetaUnauthRejected = eM != nil && cMeta == "Unauthenticated"
		add("jj_meta_unauth_rejected", res.MetaUnauthRejected, cMeta, firstErrLine(errMetaUnauth))
	} else {
		add("jj_meta_unauth_rejected", false, "NO_CLIENT", "jj-meta client unavailable")
	}

	// 3. Cross-project ReadTree denial using an unauthorized foreign-project SA token
	// against real existing objects in LinuxProject; strictly requires PermissionDenied (never NotFound).
	_, errCross, eCT := srvRPC.Call(ctx, foreignTok, "jjserver.v1.Workspaces/ReadTree", map[string]any{
		"project_id": cfg.LinuxProject,
		"tree_id":    cfg.LinuxTree,
	})
	cCross := ExtractGRPCCode(errCross)
	res.CrossProjectRejected = eCT != nil && cCross == "PermissionDenied"
	add("cross_project_read_tree_denied", res.CrossProjectRejected, cCross, firstErrLine(errCross))

	// 4. Foreign ServiceAccount (default/default) read & write rejection.
	ownerRepo := fmt.Sprintf("%s-sec-owner-%s", cfg.DemoProject, cfg.RunID)
	_, errForRead, eFR := srvRPC.Call(ctx, foreignTok, "jjserver.v1.Workspaces/ReadTree", map[string]any{
		"project_id": cfg.LinuxProject,
		"tree_id":    cfg.LinuxTree,
	})
	cFR := ExtractGRPCCode(errForRead)
	okFR := eFR != nil && cFR == "PermissionDenied"
	add("foreign_sa_read_denied", okFR, cFR, firstErrLine(errForRead))

	_, errForWrite, eFW := srvRPC.Call(ctx, foreignTok, "jjserver.v1.Workspaces/OpenWorkspace", map[string]any{
		"project_id":     cfg.DemoProject,
		"repo_id":        ownerRepo,
		"name":           "foreign-probe",
		"base_commit_id": demoBaseCommit,
	})
	cFW := ExtractGRPCCode(errForWrite)
	okFW := eFW != nil && cFW == "PermissionDenied"
	add("foreign_sa_write_denied", okFW, cFW, firstErrLine(errForWrite))
	res.ForeignSARejected = okFR && okFW

	// 5. Commit-scoped read-only `jjscs1.` token verification.
	minterTok := seedTok
	if bt, bErr := MintServiceAccountToken(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "bazel-build", "jj-server"); bErr == nil {
		minterTok = bt
	}
	commitTok, mintStatus, mintDetail := mintCommitScopedToken(ctx, adminHTTPURL, minterTok, cfg.LinuxProject, cfg.LinuxCommit)
	okMint := strings.HasPrefix(commitTok, "jjscs1.")
	add("commit_token_mint_jjscs1", okMint, mintStatus, mintDetail)
	if okMint {
		csTreeOut, csTreeErr, errCSR := srvRPC.Call(ctx, commitTok, "jjserver.v1.Workspaces/ReadTree", map[string]any{
			"project_id": cfg.LinuxProject,
			"tree_id":    cfg.LinuxTree,
		})
		okCSRead := errCSR == nil && strings.Contains(csTreeOut, "entries")
		add("commit_token_reads_allowed_tree", okCSRead, statusOrOK(errCSR, csTreeErr), fmt.Sprintf("ok=%v", okCSRead))

		_, csWriteErr, errCSW := srvRPC.Call(ctx, commitTok, "jjserver.v1.Workspaces/OpenWorkspace", map[string]any{
			"project_id":     cfg.LinuxProject,
			"repo_id":        cfg.LinuxRepo,
			"name":           "jjscs1-write-probe",
			"base_commit_id": cfg.LinuxCommit,
		})
		cCSW := ExtractGRPCCode(csWriteErr)
		okCSWrite := errCSW != nil && cCSW == "PermissionDenied"
		add("commit_token_denies_write", okCSWrite, cCSW, firstErrLine(csWriteErr))

		_, csWrongErr, errCSWP := srvRPC.Call(ctx, commitTok, "jjserver.v1.Workspaces/ReadTree", map[string]any{
			"project_id": cfg.DemoProject,
			"tree_id":    cfg.LinuxTree,
		})
		cCSWP := ExtractGRPCCode(csWrongErr)
		okCSWrong := errCSWP != nil && cCSWP == "PermissionDenied"
		add("commit_token_denies_wrong_project", okCSWrong, cCSWP, firstErrLine(csWrongErr))

		_, admStatus, admDetail := mintCommitScopedToken(ctx, adminHTTPURL, commitTok, cfg.LinuxProject, cfg.LinuxCommit)
		okCSAdmin := admStatus == "HTTP_403" || admStatus == "HTTP_401"
		add("commit_token_denies_admin_port", okCSAdmin, admStatus, admDetail)

		res.CommitTokenReadOnly = okCSRead && okCSWrite && okCSWrong && okCSAdmin
	}

	// 6. Workspace ownership & cross-principal mutation isolation:
	// Owner A (seed SA) opens a mutable workspace; unauthorized callers (foreign SA and
	// read-only commit-scoped credential hitting check_workspace_owner) MUST be denied on
	// RunActions and CloseWorkspace. (In K8s mode, allowed cluster SAs share SA privilege
	// by design per traits.rs; agentTok is verified healthy via token mint above.)
	_ = agentTok
	wsOut, wsErr, errOpen := srvRPC.Call(ctx, seedTok, "jjserver.v1.Workspaces/OpenWorkspace", map[string]any{
		"project_id":     cfg.DemoProject,
		"repo_id":        ownerRepo,
		"name":           "owner-a",
		"base_commit_id": demoBaseCommit,
	})
	if errOpen != nil {
		add("cross_owner_setup_open_workspace", false, ExtractGRPCCode(wsErr), firstErrLine(wsErr))
	} else {
		var openResp struct {
			WorkspaceID string `json:"workspaceId"`
		}
		_ = json.Unmarshal([]byte(wsOut), &openResp)
		defer func() {
			_, _, _ = srvRPC.Call(ctx, seedTok, "jjserver.v1.Workspaces/CloseWorkspace", map[string]any{
				"workspace_id": openResp.WorkspaceID,
			})
		}()

		unauthMutatorTok := foreignTok
		if okMint {
			unauthMutatorTok = commitTok
		}
		_, coActErr, eCoAct := srvRPC.Call(ctx, unauthMutatorTok, "jjserver.v1.Workspaces/RunActions", map[string]any{
			"workspace_id": openResp.WorkspaceID,
			"min_seq":      0,
			"actions": []map[string]any{
				{"commit": map[string]any{"message": "unauthorized cross-owner attempt"}},
			},
		})
		cCoAct := ExtractGRPCCode(coActErr)
		okCoAct := eCoAct != nil && cCoAct == "PermissionDenied"
		add("cross_owner_run_actions_denied", okCoAct, cCoAct, firstErrLine(coActErr))

		_, coCloseErr, eCoClose := srvRPC.Call(ctx, foreignTok, "jjserver.v1.Workspaces/CloseWorkspace", map[string]any{
			"workspace_id": openResp.WorkspaceID,
		})
		cCoClose := ExtractGRPCCode(coCloseErr)
		okCoClose := eCoClose != nil && cCoClose == "PermissionDenied"
		add("cross_owner_close_workspace_denied", okCoClose, cCoClose, firstErrLine(coCloseErr))
		res.CrossOwnerRejected = okCoAct && okCoClose
	}

	// 7. Live RBAC, NetworkPolicy, and Pod hardening verification in system namespace.
	npOK, npDetail := verifyLiveNetworkPoliciesAndRBAC(ctx, cfg)
	res.RBACAndNetPolVerified = npOK
	add("live_rbac_and_networkpolicies", npOK, boolCode(npOK), npDetail)

	hardOK, hardDetail := verifyLivePodHardening(ctx, cfg)
	res.PodHardeningVerified = hardOK
	add("live_pod_security_hardening", hardOK, boolCode(hardOK), hardDetail)

	for _, a := range res.Assertions {
		if !a.Passed {
			res.Reasons = append(res.Reasons, fmt.Sprintf("%s (%s): %s", a.Name, a.Code, a.Detail))
		}
	}
	res.Passed = len(res.Reasons) == 0 && res.UnauthRejected && res.CrossOwnerRejected &&
		res.CrossProjectRejected && res.ForeignSARejected && res.CommitTokenReadOnly &&
		res.MetaUnauthRejected && res.RBACAndNetPolVerified && res.PodHardeningVerified
	return res
}

func mintCommitScopedToken(ctx context.Context, adminURL, bearerToken, projectID, commitID string) (string, string, string) {
	body, _ := json.Marshal(map[string]any{
		"project_id":  projectID,
		"commit_id":   commitID,
		"ttl_seconds": 300,
	})
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, strings.TrimRight(adminURL, "/")+"/admin/commit-token", bytes.NewReader(body))
	if err != nil {
		return "", "REQ_ERR", err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+bearerToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", "HTTP_ERR", err.Error()
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	code := fmt.Sprintf("HTTP_%d", resp.StatusCode)
	if resp.StatusCode != http.StatusOK {
		return "", code, strings.TrimSpace(string(raw))
	}
	var parsed struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", code, "invalid JSON: " + err.Error()
	}
	return parsed.Token, code, fmt.Sprintf("prefix_jjscs1=%v", strings.HasPrefix(parsed.Token, "jjscs1."))
}

func verifyLiveNetworkPoliciesAndRBAC(ctx context.Context, cfg config.Config) (bool, string) {
	npArgs := append(kubectlBaseArgs(cfg.ClusterContext), "-n", cfg.SystemNamespace, "get", "networkpolicies", "-o", "json")
	npOut, npErr, npCode, err := ExecCommand(ctx, nil, cfg.KubectlBin, npArgs...)
	if err != nil || npCode != 0 {
		return false, fmt.Sprintf("get networkpolicies in %s failed: %s", cfg.SystemNamespace, firstErrLine(npErr))
	}
	var npList struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(npOut), &npList); err != nil {
		return false, err.Error()
	}
	names := make(map[string]bool, len(npList.Items))
	for _, item := range npList.Items {
		names[item.Metadata.Name] = true
	}
	hasServerNP := names["jj-server-ingress"] || names["jj-server-egress"]
	hasMetaNP := names["jj-meta-ingress"] || names["jj-meta-egress"]
	hasSpannerEgress := strings.Contains(npOut, cfg.SpannerNamespace) && strings.Contains(npOut, "15000")

	// Verify strict auth mode on live jj-server-config ConfigMap.
	authArgs := append(kubectlBaseArgs(cfg.ClusterContext), "-n", cfg.SystemNamespace,
		"get", "configmap", "jj-server-config", "-o", "jsonpath={.data.JJ_SERVER_AUTH_MODE}")
	authOut, _, authCode, authErr := ExecCommand(ctx, nil, cfg.KubectlBin, authArgs...)
	strictAuth := authErr == nil && authCode == 0 && strings.EqualFold(strings.TrimSpace(authOut), "strict")

	ok := len(npList.Items) > 0 && hasServerNP && hasMetaNP && hasSpannerEgress && strictAuth
	return ok, fmt.Sprintf("netpols=%d server_np=%v meta_np=%v spanner_15000_egress=%v auth_mode=%q",
		len(npList.Items), hasServerNP, hasMetaNP, hasSpannerEgress, strings.TrimSpace(authOut))
}

func verifyLivePodHardening(ctx context.Context, cfg config.Config) (bool, string) {
	args := append(kubectlBaseArgs(cfg.ClusterContext), "-n", cfg.SystemNamespace,
		"get", "pods", "-l", "app in (jj-server,jj-meta)", "--field-selector=status.phase=Running", "-o", "json")
	stdout, stderr, code, err := ExecCommand(ctx, nil, cfg.KubectlBin, args...)
	if err != nil || code != 0 {
		return false, fmt.Sprintf("get jj-server/jj-meta pods failed: %s", firstErrLine(stderr))
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				SecurityContext struct {
					RunAsNonRoot   *bool  `json:"runAsNonRoot"`
					RunAsUser      *int64 `json:"runAsUser"`
					SeccompProfile *struct {
						Type string `json:"type"`
					} `json:"seccompProfile"`
				} `json:"securityContext"`
				Containers []struct {
					Name            string `json:"name"`
					SecurityContext struct {
						RunAsNonRoot             *bool  `json:"runAsNonRoot"`
						RunAsUser                *int64 `json:"runAsUser"`
						ReadOnlyRootFilesystem   *bool  `json:"readOnlyRootFilesystem"`
						AllowPrivilegeEscalation *bool  `json:"allowPrivilegeEscalation"`
					} `json:"securityContext"`
				} `json:"containers"`
			} `json:"spec"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(stdout), &list); err != nil {
		return false, err.Error()
	}
	if len(list.Items) == 0 {
		return false, "no running jj-server/jj-meta pods found"
	}
	var violations []string
	for _, pod := range list.Items {
		seccomp := ""
		if pod.Spec.SecurityContext.SeccompProfile != nil {
			seccomp = pod.Spec.SecurityContext.SeccompProfile.Type
		}
		if seccomp != "RuntimeDefault" {
			violations = append(violations, fmt.Sprintf("%s seccomp=%q", pod.Metadata.Name, seccomp))
		}
		for _, c := range pod.Spec.Containers {
			uid := pod.Spec.SecurityContext.RunAsUser
			if c.SecurityContext.RunAsUser != nil {
				uid = c.SecurityContext.RunAsUser
			}
			if uid == nil || *uid != 65532 {
				violations = append(violations, fmt.Sprintf("%s/%s uid!=65532", pod.Metadata.Name, c.Name))
			}
			if c.SecurityContext.ReadOnlyRootFilesystem == nil || !*c.SecurityContext.ReadOnlyRootFilesystem {
				violations = append(violations, fmt.Sprintf("%s/%s readOnlyRootFilesystem!=true", pod.Metadata.Name, c.Name))
			}
			if c.SecurityContext.AllowPrivilegeEscalation == nil || *c.SecurityContext.AllowPrivilegeEscalation {
				violations = append(violations, fmt.Sprintf("%s/%s allowPrivilegeEscalation!=false", pod.Metadata.Name, c.Name))
			}
		}
	}
	if len(violations) > 0 {
		return false, strings.Join(violations, "; ")
	}
	return true, fmt.Sprintf("verified %d running jj-server/jj-meta pod(s): uid=65532 readOnlyRootFilesystem=true RuntimeDefault", len(list.Items))
}

func firstErrLine(s string) string {
	trimmed := strings.TrimSpace(s)
	if idx := strings.IndexByte(trimmed, '\n'); idx >= 0 {
		return strings.TrimSpace(trimmed[:idx])
	}
	return trimmed
}

func statusOrOK(err error, stderr string) string {
	if err == nil {
		return "OK"
	}
	return ExtractGRPCCode(stderr)
}

func boolCode(ok bool) string {
	if ok {
		return "OK"
	}
	return "FAIL"
}
