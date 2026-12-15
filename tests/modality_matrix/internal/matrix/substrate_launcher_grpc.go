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

package matrix

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	substratev1 "jjserver.io/jjserver/tests/modality_matrix/internal/wireproto/substrate/v1"
)

// ensureControlPlane builds the shared gRPC Control client and atenet-router
// HTTP client once per cell (ControlPlaneGRPC). Tests may pre-set l.ctl and
// l.agentHTTP to skip the kubectl bootstrap.
func (l *SubstrateLauncher) ensureControlPlane(ctx context.Context) error {
	if l.cfg.ControlPlaneClient != ControlPlaneGRPC || l.ctl != nil {
		return nil
	}
	t0 := time.Now()
	cp, err := setupControlPlane(ctx, kubectlRunner{bin: l.cfg.KubectlBin, kubeContext: l.cfg.KubeContext}, l.cfg.AgentAtespace)
	if err != nil {
		return fmt.Errorf("setting up substrate gRPC control plane: %w", err)
	}
	l.mu.Lock()
	l.cp = cp
	l.ctl = cp.ctl
	if strings.TrimSpace(l.cfg.DemoAgentdBaseURL) == "" {
		l.agentHTTP = cp.agentHTTP
	}
	l.controlPlaneSetupMs = Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	l.mu.Unlock()
	return nil
}

// ControlPlaneClient reports which client the launcher used ("grpc" or
// "kubectl-ate"), so reports state the method behind the timings.
func (l *SubstrateLauncher) ControlPlaneClient() string { return l.cfg.ControlPlaneClient }

// ControlPlaneSetupMs is the one-time gRPC/router setup time in Prepare
// (0 for kubectl-ate). It is not part of any per-actor metric.
func (l *SubstrateLauncher) ControlPlaneSetupMs() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.controlPlaneSetupMs
}

// ImagePrepullMs is the PrepullActors wave create→all RUNNING time (0 when
// PrepullActors is 0). Reported separately so moved image-pull time stays visible.
func (l *SubstrateLauncher) ImagePrepullMs() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.imagePrepullMs
}

// ImagePrepullActors is the number of prepull actors that reached RUNNING.
func (l *SubstrateLauncher) ImagePrepullActors() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.imagePrepullActors
}

// ImagePrepullNodes lists the distinct nodes the prepull actors ran on (from
// ActorStatus.assigned_node; empty on the kubectl-ate path).
func (l *SubstrateLauncher) ImagePrepullNodes() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.imagePrepullNodes)
}

func (l *SubstrateLauncher) httpClient() *http.Client {
	if l.agentHTTP != nil {
		return l.agentHTTP
	}
	return http.DefaultClient
}

func (l *SubstrateLauncher) actorRef(name string) *substratev1.ObjectRef {
	return &substratev1.ObjectRef{Atespace: l.cfg.AgentAtespace, Name: name}
}

func (l *SubstrateLauncher) createActor(ctx context.Context, name string) error {
	if l.ctl != nil {
		_, err := l.ctl.CreateActor(ctx, &substratev1.CreateActorRequest{Actor: &substratev1.Actor{
			Metadata:      &substratev1.ResourceMetadata{Atespace: l.cfg.AgentAtespace, Name: name},
			ActorTemplate: l.actorRef(l.cfg.TemplateName),
		}})
		if err != nil {
			return fmt.Errorf("substrate CreateActor %s: %v", name, err)
		}
		return nil
	}
	_, stderr, code, err := ExecCommand(ctx, "", nil, l.cfg.KubectlAteBin,
		l.kateArgs("create", "actor", name, "--template="+l.cfg.TemplateName, "-a", l.cfg.AgentAtespace, "-o", "json")...)
	if err != nil || code != 0 {
		return fmt.Errorf("kubectl-ate create actor %s: %s", name, strings.TrimSpace(stderr))
	}
	return nil
}

// resumeActor resumes the actor. It reports running=true only when the
// server's ResumeActor response already carries ACTOR_STATE_RUNNING (gRPC
// path); otherwise the caller polls with waitActorRunning.
func (l *SubstrateLauncher) resumeActor(ctx context.Context, name string) (bool, error) {
	if l.ctl != nil {
		resp, err := l.ctl.ResumeActor(ctx, &substratev1.ResumeActorRequest{Actor: l.actorRef(name)})
		if err != nil {
			return false, fmt.Errorf("substrate ResumeActor %s: %v", name, err)
		}
		switch st := resp.GetActor().GetStatus().GetState(); st {
		case substratev1.ActorState_ACTOR_STATE_RUNNING:
			return true, nil
		case substratev1.ActorState_ACTOR_STATE_CRASHED, substratev1.ActorState_ACTOR_STATE_DELETING:
			return false, fmt.Errorf("actor %s/%s entered %s", l.cfg.AgentAtespace, name, st)
		}
		return false, nil
	}
	_, stderr, code, err := ExecCommand(ctx, "", nil, l.cfg.KubectlAteBin,
		l.kateArgs("resume", "actor", name, "-a", l.cfg.AgentAtespace, "-o", "json")...)
	if err != nil || code != 0 {
		return false, fmt.Errorf("kubectl-ate resume actor %s: %s", name, strings.TrimSpace(stderr))
	}
	return false, nil
}

func (l *SubstrateLauncher) deleteActor(ctx context.Context, name string) error {
	if l.ctl != nil {
		_, err := l.ctl.DeleteActor(ctx, &substratev1.DeleteActorRequest{Actor: l.actorRef(name)})
		if err != nil && status.Code(err) != codes.NotFound {
			return fmt.Errorf("substrate DeleteActor %s: %v", name, err)
		}
		return nil
	}
	_, stderr, code, err := ExecCommand(ctx, "", nil, l.cfg.KubectlAteBin,
		l.kateArgs("delete", "actor", name, "-a", l.cfg.AgentAtespace)...)
	if err != nil || code != 0 {
		return fmt.Errorf("kubectl-ate delete actor %s: %s", name, strings.TrimSpace(stderr))
	}
	return nil
}

func (l *SubstrateLauncher) reconcileActorTemplateGRPC(ctx context.Context, doc map[string]any) error {
	tpl, err := actorTemplateFromDoc(doc)
	if err != nil {
		return err
	}
	// Delete any stale template with different image/limits before recreating
	// (same behavior as the kubectl-ate path).
	if _, err := l.ctl.DeleteActorTemplate(ctx, &substratev1.DeleteActorTemplateRequest{
		ActorTemplate: l.actorRef(l.cfg.TemplateName),
	}); err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("deleting ActorTemplate %s/%s: %v", l.cfg.AgentAtespace, l.cfg.TemplateName, err)
	}
	if _, err := l.ctl.CreateActorTemplate(ctx, &substratev1.CreateActorTemplateRequest{ActorTemplate: tpl}); err != nil {
		return fmt.Errorf("creating ActorTemplate %s/%s: %v", l.cfg.AgentAtespace, l.cfg.TemplateName, err)
	}
	return nil
}

func (l *SubstrateLauncher) applyEgressPolicyGRPC(ctx context.Context, actorName string, ruleDocs []map[string]any) (bool, string, error) {
	rules, err := egressRulesFromDoc(ruleDocs)
	if err != nil {
		return false, "", err
	}
	ref := l.actorRef(actorName)
	action := "create"
	got, err := l.ctl.CreateActorEgressPolicy(ctx, &substratev1.CreateActorEgressPolicyRequest{
		Actor: ref,
		EgressPolicy: &substratev1.EgressPolicy{
			Metadata: &substratev1.ResourceMetadata{Atespace: l.cfg.AgentAtespace, Name: "default"},
			Rules:    rules,
		},
	})
	if status.Code(err) == codes.AlreadyExists {
		action = "update"
		existing, getErr := l.ctl.GetActorEgressPolicy(ctx, &substratev1.GetActorEgressPolicyRequest{Actor: ref, Name: "default"})
		if getErr != nil {
			err = fmt.Errorf("fetching existing EgressPolicy: %v", getErr)
		} else {
			got, err = l.ctl.UpdateActorEgressPolicy(ctx, &substratev1.UpdateActorEgressPolicyRequest{
				Actor: ref,
				EgressPolicy: &substratev1.EgressPolicy{
					Metadata: &substratev1.ResourceMetadata{
						Atespace: l.cfg.AgentAtespace,
						Name:     "default",
						Uid:      existing.GetMetadata().GetUid(),
						Version:  existing.GetMetadata().GetVersion(),
					},
					Rules: rules,
				},
			})
		}
	}
	if err != nil {
		return false, err.Error(), fmt.Errorf("applying EgressPolicy for %s: %v", actorName, err)
	}
	verified := false
	for _, r := range got.GetRules() {
		for _, h := range r.GetHttp().GetHostnames() {
			if strings.HasPrefix(h, "jj-server.") {
				verified = true
			}
		}
	}
	return verified, fmt.Sprintf("EgressPolicy %s/%s active (action=%s, client=grpc)", l.cfg.AgentAtespace, actorName, action), nil
}

func (l *SubstrateLauncher) waitActorRunningGRPC(ctx context.Context, actorName string) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var lastState substratev1.ActorState
	for {
		actor, err := l.ctl.GetActor(ctx, &substratev1.GetActorRequest{Actor: l.actorRef(actorName)})
		if err == nil {
			lastState = actor.GetStatus().GetState()
			switch lastState {
			case substratev1.ActorState_ACTOR_STATE_RUNNING:
				return nil
			case substratev1.ActorState_ACTOR_STATE_CRASHED, substratev1.ActorState_ACTOR_STATE_DELETING:
				return fmt.Errorf("actor %s/%s entered %s", l.cfg.AgentAtespace, actorName, lastState)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for actor %s/%s RUNNING (last state=%q): %w", l.cfg.AgentAtespace, actorName, lastState.String(), ctx.Err())
		case <-ticker.C:
		}
	}
}

// openActorRouter waits until demo-agentd in the actor answers /healthz and reports
// an IDLE /status through the shared atenet-router tunnel (same readiness rule
// as the kubectl-ate proxy path, without a per-actor process).
func (l *SubstrateLauncher) openActorRouter(ctx context.Context, actorName string) (string, string, func(), error) {
	baseURL := actorDemoAgentdURL(actorName, l.cfg.DemoAgentdPort)
	client := l.agentHTTP
	waitCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var lastErr error
	for {
		if checkHTTPReadyWith(waitCtx, client, baseURL+"/healthz", "") {
			st, err := fetchDemoAgentdStatusWith(waitCtx, client, baseURL, "")
			if err == nil {
				if !strings.EqualFold(strings.TrimSpace(st.State), "IDLE") || (st.TaskID != "" && st.TaskID != actorName) {
					return "", "", nil, fmt.Errorf("actor %s via atenet-router returned unexpected /status state=%q task_id=%q (expected IDLE)",
						actorName, st.State, st.TaskID)
				}
				return baseURL, "", func() {}, nil
			}
			lastErr = err
		}
		select {
		case <-waitCtx.Done():
			return "", "", nil, fmt.Errorf("timed out waiting for demo-agentd /healthz on actor %s via atenet-router (last error: %v): %w", actorName, lastErr, waitCtx.Err())
		case <-ticker.C:
		}
	}
}

// prepullImage launches cfg.PrepullActors warmup actors at once, waits until
// all are RUNNING (atelet pulls the image on each node it lands on), records
// image_prepull_ms and the nodes reached, then deletes them. Placement is up
// to Substrate, so the node list is reported rather than assumed.
func (l *SubstrateLauncher) prepullImage(ctx context.Context) error {
	n := l.cfg.PrepullActors
	if n <= 0 {
		return nil
	}
	base := l.cfg.TemplateName
	if len(base) > 54 {
		base = strings.TrimRight(base[:54], "-")
	}
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("%s-pp%02d", base, i)
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for _, name := range names {
			wg.Add(1)
			go func(name string) {
				defer wg.Done()
				_ = l.deleteActor(cleanCtx, name)
			}(name)
		}
		wg.Wait()
	}()

	t0 := time.Now()
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func(i int, name string) {
			defer wg.Done()
			if err := l.createActor(ctx, name); err != nil {
				errs[i] = err
				return
			}
			if _, _, err := l.applyEgressPolicy(ctx, name); err != nil {
				errs[i] = err
				return
			}
			running, err := l.resumeActor(ctx, name)
			if err != nil {
				errs[i] = err
				return
			}
			if !running {
				errs[i] = l.waitActorRunning(ctx, name)
			}
		}(i, name)
	}
	wg.Wait()
	elapsed := Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	for i, err := range errs {
		if err != nil {
			return fmt.Errorf("image prepull actor %s: %w", names[i], err)
		}
	}
	var nodes []string
	if l.ctl != nil {
		for _, name := range names {
			if a, err := l.ctl.GetActor(ctx, &substratev1.GetActorRequest{Actor: l.actorRef(name)}); err == nil {
				if node := a.GetStatus().GetAssignedNode(); node != "" && !slices.Contains(nodes, node) {
					nodes = append(nodes, node)
				}
			}
		}
		slices.Sort(nodes)
	}
	l.mu.Lock()
	l.imagePrepullMs = elapsed
	l.imagePrepullActors = n
	l.imagePrepullNodes = nodes
	l.mu.Unlock()
	return nil
}
