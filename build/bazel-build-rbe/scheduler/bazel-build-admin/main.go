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

// Command bazel-build-admin manages bazel-build scheduler drains, verifies worker fleet
// readiness over BuildQueueState (:8984), and probes mTLS client-cert rejection
// on bazel-build-storage (:8981) in jj-server-build.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"jjserver.io/jjserver/build/bazel-build-rbe/scheduler/bazel-build-admin/internal/proto/buildqueuestate"
	"jjserver.io/jjserver/build/bazel-build-rbe/scheduler/bazel-build-admin/internal/proto/remoteexecution"
)

const (
	defaultSchedulerAddr = "bazel-build-scheduler.jj-server-build.svc.cluster.local:8984"
	defaultStorageAddr   = "bazel-build-storage-0.bazel-build-storage.jj-server-build.svc.cluster.local:8981"
	defaultStorageSNI    = "bazel-build-storage-0.bazel-build-storage.jj-server-build.svc.cluster.local"
	defaultCACertPath    = "/certs/ca.crt"
	defaultInstanceName  = "jj-server"
	defaultRunnerImage   = "docker://us-central1-docker.pkg.dev/my-gcp-project/jj-server/bazel-build-runner@sha256:76b8fd31c6cc3de3a409b1abc7188409f76931c0b9889bf90c28dd6e869f759c"
	defaultWorkersPage   = 100
)

type labelMapFlag map[string]string

func (m *labelMapFlag) String() string {
	if m == nil || len(*m) == 0 {
		return ""
	}
	parts := make([]string, 0, len(*m))
	for k, v := range *m {
		parts = append(parts, fmt.Sprintf("%s=%s", k, v))
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func (m *labelMapFlag) Set(s string) error {
	eq := strings.IndexByte(s, '=')
	if eq <= 0 {
		return fmt.Errorf("expected key=value label, got %q", s)
	}
	if *m == nil {
		*m = make(map[string]string)
	}
	(*m)[s[:eq]] = s[eq+1:]
	return nil
}

func main() {
	if err := runCLI(context.Background(), os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "bazel-build-admin: %v\n", err)
		os.Exit(1)
	}
}

func runCLI(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("subcommand required: verify-fleet | drain | undrain | verify-mtls-reject | list-queues | list-workers")
	}
	switch args[0] {
	case "verify-fleet":
		return runVerifyFleet(ctx, args[1:], stdout, stderr)
	case "drain":
		return runDrainOrUndrain(ctx, true, args[1:], stdout, stderr)
	case "undrain":
		return runDrainOrUndrain(ctx, false, args[1:], stdout, stderr)
	case "verify-mtls-reject":
		return runVerifyMTLSReject(ctx, args[1:], stdout, stderr)
	case "list-queues":
		return runListQueues(ctx, args[1:], stdout, stderr)
	case "list-workers":
		return runListWorkers(ctx, args[1:], stdout, stderr)
	default:
		return fmt.Errorf("unknown subcommand %q (expected verify-fleet, drain, undrain, verify-mtls-reject, list-queues, or list-workers)", args[0])
	}
}

func dialScheduler(addr string) (*grpc.ClientConn, buildqueuestate.BuildQueueStateClient, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, fmt.Errorf("dial scheduler %q: %w", addr, err)
	}
	return conn, buildqueuestate.NewBuildQueueStateClient(conn), nil
}

func buildWorkerPattern(node, pod string, extra labelMapFlag, allowAll bool) (map[string]string, error) {
	pattern := make(map[string]string)
	for k, v := range extra {
		pattern[k] = v
	}
	if node != "" {
		pattern["node"] = node
	}
	if pod != "" {
		pattern["pod"] = pod
	}
	if len(pattern) == 0 && !allowAll {
		return nil, errors.New("refusing empty worker ID pattern without --all-workers (specify --node, --pod, or --label key=value)")
	}
	return pattern, nil
}

func workerMatchesPattern(workerID, pattern map[string]string) bool {
	for k, v := range pattern {
		if workerID[k] != v {
			return false
		}
	}
	return true
}

func matchingSizeClassQueues(
	queues []*buildqueuestate.PlatformQueueState,
	instancePrefix string,
	sizeClassFilter int,
) []*buildqueuestate.SizeClassQueueName {
	var out []*buildqueuestate.SizeClassQueueName
	for _, pq := range queues {
		if pq.GetName() == nil {
			continue
		}
		if instancePrefix != "" && pq.GetName().GetInstanceNamePrefix() != instancePrefix {
			continue
		}
		for _, scq := range pq.GetSizeClassQueues() {
			if sizeClassFilter >= 0 && int(scq.GetSizeClass()) != sizeClassFilter {
				continue
			}
			out = append(out, &buildqueuestate.SizeClassQueueName{
				PlatformQueueName: pq.GetName(),
				SizeClass:         scq.GetSizeClass(),
			})
		}
	}
	return out
}

func listAllWorkersInSizeClass(
	ctx context.Context,
	client buildqueuestate.BuildQueueStateClient,
	scqName *buildqueuestate.SizeClassQueueName,
	pageSize uint32,
) ([]*buildqueuestate.WorkerState, error) {
	if pageSize == 0 {
		pageSize = defaultWorkersPage
	}
	var (
		all        []*buildqueuestate.WorkerState
		startAfter *buildqueuestate.ListWorkersRequest_StartAfter
	)
	for {
		resp, err := client.ListWorkers(ctx, &buildqueuestate.ListWorkersRequest{
			Filter: &buildqueuestate.ListWorkersRequest_Filter{
				Type: &buildqueuestate.ListWorkersRequest_Filter_All{
					All: scqName,
				},
			},
			PageSize:   pageSize,
			StartAfter: startAfter,
		})
		if err != nil {
			return nil, err
		}
		batch := resp.GetWorkers()
		all = append(all, batch...)
		if len(batch) == 0 {
			break
		}
		if pi := resp.GetPaginationInfo(); pi != nil {
			if pi.GetStartIndex()+uint32(len(batch)) >= pi.GetTotalEntries() {
				break
			}
		} else if uint32(len(batch)) < pageSize {
			break
		}
		lastID := batch[len(batch)-1].GetId()
		copiedID := make(map[string]string, len(lastID))
		for k, v := range lastID {
			copiedID[k] = v
		}
		startAfter = &buildqueuestate.ListWorkersRequest_StartAfter{
			WorkerId: copiedID,
		}
	}
	return all, nil
}

func runDrainOrUndrain(ctx context.Context, addDrain bool, args []string, stdout, stderr io.Writer) error {
	actionName := "undrain"
	if addDrain {
		actionName = "drain"
	}
	fs := flag.NewFlagSet(actionName, flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		schedulerAddr  = fs.String("scheduler", defaultSchedulerAddr, "BuildQueueState gRPC address")
		instancePrefix = fs.String("instance-name-prefix", defaultInstanceName, "Platform queue instanceNamePrefix filter")
		node           = fs.String("node", "", "Worker node label to drain/undrain")
		pod            = fs.String("pod", "", "Worker pod label to drain/undrain")
		sizeClass      = fs.Int("size-class", -1, "Optional size class filter (-1 for all size classes)")
		allWorkers     = fs.Bool("all-workers", false, "Allow empty worker ID pattern matching all workers")
		waitIdle       = fs.Bool("wait", true, "Wait until all matching workers are drained and have no currentOperation")
		timeout        = fs.Duration("timeout", 300*time.Second, "Overall RPC and drain-wait timeout")
		pollInterval   = fs.Duration("poll-interval", 2*time.Second, "Poll interval while waiting for running operations to finish")
		pageSize       = fs.Uint("page-size", defaultWorkersPage, "Page size for ListWorkers pagination")
		labels         labelMapFlag
	)
	fs.Var(&labels, "label", "Additional worker ID key=value filter (repeatable)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	pattern, err := buildWorkerPattern(*node, *pod, labels, *allWorkers)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	conn, client, err := dialScheduler(*schedulerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	pqResp, err := client.ListPlatformQueues(ctx, &emptypb.Empty{})
	if err != nil {
		return fmt.Errorf("ListPlatformQueues: %w", err)
	}
	targets := matchingSizeClassQueues(pqResp.GetPlatformQueues(), *instancePrefix, *sizeClass)
	if len(targets) == 0 {
		return fmt.Errorf("no size class queues matched instanceNamePrefix=%q sizeClass=%d", *instancePrefix, *sizeClass)
	}

	for _, scqName := range targets {
		req := &buildqueuestate.AddOrRemoveDrainRequest{
			SizeClassQueueName: scqName,
			WorkerIdPattern:    pattern,
		}
		if addDrain {
			if _, err := client.AddDrain(ctx, req); err != nil {
				return fmt.Errorf("AddDrain(sizeClass=%d): %w", scqName.GetSizeClass(), err)
			}
		} else {
			if _, err := client.RemoveDrain(ctx, req); err != nil {
				return fmt.Errorf("RemoveDrain(sizeClass=%d): %w", scqName.GetSizeClass(), err)
			}
		}
	}

	matchedIdle := 0
	if addDrain && *waitIdle {
		ticker := time.NewTicker(*pollInterval)
		defer ticker.Stop()

		for {
			busyWorkers := 0
			unmarkedWorkers := 0
			matchedTotal := 0
			for _, scqName := range targets {
				workers, err := listAllWorkersInSizeClass(ctx, client, scqName, uint32(*pageSize))
				if err != nil {
					return fmt.Errorf("ListWorkers(sizeClass=%d): %w", scqName.GetSizeClass(), err)
				}
				for _, w := range workers {
					if !workerMatchesPattern(w.GetId(), pattern) {
						continue
					}
					matchedTotal++
					if !w.GetDrained() {
						unmarkedWorkers++
					}
					if w.GetCurrentOperation() != nil {
						busyWorkers++
					}
				}
			}
			if busyWorkers == 0 && unmarkedWorkers == 0 {
				matchedIdle = matchedTotal
				break
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("timed out waiting for workers matching %v to become idle (%d busy, %d not yet marked drained): %w",
					pattern, busyWorkers, unmarkedWorkers, ctx.Err())
			case <-ticker.C:
			}
		}
	}

	summary := map[string]any{
		"action":             actionName,
		"scheduler":          *schedulerAddr,
		"worker_id_pattern":  pattern,
		"queues_updated":     len(targets),
		"matched_idle_count": matchedIdle,
	}
	return json.NewEncoder(stdout).Encode(summary)
}

type fleetReport struct {
	Status             string            `json:"status"`
	InstanceNamePrefix string            `json:"instance_name_prefix"`
	PlatformProperties map[string]string `json:"platform_properties"`
	SmallSizeClass     uint32            `json:"small_size_class"`
	SmallWorkers       int               `json:"small_workers"`
	SmallUndrained     int               `json:"small_undrained"`
	LargeSizeClass     uint32            `json:"large_size_class"`
	LargeWorkers       int               `json:"large_workers"`
	LargeUndrained     int               `json:"large_undrained"`
}

func platformPropsMap(p *remoteexecution.Platform) map[string]string {
	out := make(map[string]string, len(p.GetProperties()))
	for _, prop := range p.GetProperties() {
		out[prop.GetName()] = prop.GetValue()
	}
	return out
}

func checkFleetOnce(
	ctx context.Context,
	client buildqueuestate.BuildQueueStateClient,
	instancePrefix string,
	expectedRunnerImage string,
	smallSC, largeSC uint32,
	expectedSmall, expectedLarge int,
	allowExtra bool,
	pageSize uint32,
) (*fleetReport, error) {
	pqResp, err := client.ListPlatformQueues(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, fmt.Errorf("ListPlatformQueues: %w", err)
	}

	var matchedPQ *buildqueuestate.PlatformQueueState
	for _, pq := range pqResp.GetPlatformQueues() {
		if pq.GetName().GetInstanceNamePrefix() != instancePrefix {
			continue
		}
		props := platformPropsMap(pq.GetName().GetPlatform())
		if props["OSFamily"] != "linux" {
			continue
		}
		if expectedRunnerImage != "" && props["container-image"] != expectedRunnerImage {
			continue
		}
		matchedPQ = pq
		break
	}
	if matchedPQ == nil {
		return nil, fmt.Errorf("platform queue %q (OSFamily=linux, container-image=%q) not found in %d registered queues",
			instancePrefix, expectedRunnerImage, len(pqResp.GetPlatformQueues()))
	}

	scMap := make(map[uint32]*buildqueuestate.SizeClassQueueState)
	for _, scq := range matchedPQ.GetSizeClassQueues() {
		scMap[scq.GetSizeClass()] = scq
	}
	if _, ok := scMap[smallSC]; !ok {
		return nil, fmt.Errorf("size class %d missing from platform queue %q", smallSC, instancePrefix)
	}
	if _, ok := scMap[largeSC]; !ok {
		return nil, fmt.Errorf("size class %d missing from platform queue %q", largeSC, instancePrefix)
	}

	smallWorkers, err := listAllWorkersInSizeClass(ctx, client, &buildqueuestate.SizeClassQueueName{
		PlatformQueueName: matchedPQ.GetName(),
		SizeClass:         smallSC,
	}, pageSize)
	if err != nil {
		return nil, fmt.Errorf("ListWorkers(sizeClass=%d): %w", smallSC, err)
	}
	largeWorkers, err := listAllWorkersInSizeClass(ctx, client, &buildqueuestate.SizeClassQueueName{
		PlatformQueueName: matchedPQ.GetName(),
		SizeClass:         largeSC,
	}, pageSize)
	if err != nil {
		return nil, fmt.Errorf("ListWorkers(sizeClass=%d): %w", largeSC, err)
	}

	smallUndrained := 0
	for _, w := range smallWorkers {
		if !w.GetDrained() {
			smallUndrained++
		}
	}
	largeUndrained := 0
	for _, w := range largeWorkers {
		if !w.GetDrained() {
			largeUndrained++
		}
	}

	report := &fleetReport{
		Status:             "ok",
		InstanceNamePrefix: instancePrefix,
		PlatformProperties: platformPropsMap(matchedPQ.GetName().GetPlatform()),
		SmallSizeClass:     smallSC,
		SmallWorkers:       len(smallWorkers),
		SmallUndrained:     smallUndrained,
		LargeSizeClass:     largeSC,
		LargeWorkers:       len(largeWorkers),
		LargeUndrained:     largeUndrained,
	}

	if allowExtra {
		if smallUndrained < expectedSmall {
			return report, fmt.Errorf("sizeClass=%d undrained workers=%d (total=%d), expected >= %d",
				smallSC, smallUndrained, len(smallWorkers), expectedSmall)
		}
		if largeUndrained < expectedLarge {
			return report, fmt.Errorf("sizeClass=%d undrained workers=%d (total=%d), expected >= %d",
				largeSC, largeUndrained, len(largeWorkers), expectedLarge)
		}
	} else {
		if smallUndrained != expectedSmall {
			return report, fmt.Errorf("sizeClass=%d undrained workers=%d (total=%d), expected == %d",
				smallSC, smallUndrained, len(smallWorkers), expectedSmall)
		}
		if largeUndrained != expectedLarge {
			return report, fmt.Errorf("sizeClass=%d undrained workers=%d (total=%d), expected == %d",
				largeSC, largeUndrained, len(largeWorkers), expectedLarge)
		}
	}
	return report, nil
}

func runVerifyFleet(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("verify-fleet", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		schedulerAddr  = fs.String("scheduler", defaultSchedulerAddr, "BuildQueueState gRPC address")
		instancePrefix = fs.String("instance-name-prefix", defaultInstanceName, "Expected platform queue instanceNamePrefix")
		runnerImage    = fs.String("runner-image", defaultRunnerImage, "Expected container-image platform property (empty to skip)")
		expectedSmall  = fs.Int("expected-small", 240, "Expected undrained small worker count")
		expectedLarge  = fs.Int("expected-large", 8, "Expected undrained large worker count")
		smallSC        = fs.Uint("small-size-class", 1, "Small worker size class")
		largeSC        = fs.Uint("large-size-class", 8, "Large worker size class")
		allowExtra     = fs.Bool("allow-extra", false, "Accept >= expected worker counts instead of exact equality")
		timeout        = fs.Duration("timeout", 180*time.Second, "Maximum time to wait for expected workers to synchronize")
		pollInterval   = fs.Duration("poll-interval", 2*time.Second, "Poll interval while waiting for workers")
		rpcTimeout     = fs.Duration("rpc-timeout", 15*time.Second, "Per-attempt RPC timeout")
		pageSize       = fs.Uint("page-size", defaultWorkersPage, "Page size for ListWorkers pagination")
	)
	// Support aliases for ergonomics across scripts and job manifests.
	fs.StringVar(runnerImage, "expected-runner-image", defaultRunnerImage, "Alias for --runner-image")
	fs.DurationVar(timeout, "wait-timeout", 180*time.Second, "Alias for --timeout")

	if err := fs.Parse(args); err != nil {
		return err
	}

	conn, client, err := dialScheduler(*schedulerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	deadline := time.Now().Add(*timeout)
	for {
		attemptTimeout := *rpcTimeout
		if *timeout > 0 && *timeout < attemptTimeout {
			attemptTimeout = *timeout
		}
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		report, checkErr := checkFleetOnce(
			attemptCtx,
			client,
			*instancePrefix,
			*runnerImage,
			uint32(*smallSC),
			uint32(*largeSC),
			*expectedSmall,
			*expectedLarge,
			*allowExtra,
			uint32(*pageSize),
		)
		cancel()
		if checkErr == nil {
			return json.NewEncoder(stdout).Encode(report)
		}
		if *timeout <= 0 || time.Now().After(deadline) {
			return checkErr
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%v: %w", checkErr, ctx.Err())
		case <-time.After(*pollInterval):
		}
	}
}

func runVerifyMTLSReject(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("verify-mtls-reject", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		storageAddr = fs.String("storage", defaultStorageAddr, "mTLS gRPC endpoint (e.g. bazel-build-storage:8981 or bazel-build-scheduler:8983)")
		serverName  = fs.String("server-name", defaultStorageSNI, "TLS SNI server name")
		caCertPath  = fs.String("ca-cert", defaultCACertPath, "Path to CA certificate PEM file")
		timeout     = fs.Duration("timeout", 30*time.Second, "RPC timeout")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}

	caPEM, err := os.ReadFile(*caCertPath)
	if err != nil {
		return fmt.Errorf("read CA certificate %q: %w", *caCertPath, err)
	}
	rootPool := x509.NewCertPool()
	if !rootPool.AppendCertsFromPEM(caPEM) {
		return fmt.Errorf("failed to parse any PEM certificates from %q", *caCertPath)
	}

	tlsCfg := &tls.Config{
		RootCAs:    rootPool,
		ServerName: *serverName,
		MinVersion: tls.VersionTLS12,
		// Intentionally omit Certificates so no client certificate is presented.
	}

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	conn, err := grpc.NewClient(*storageAddr, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	if err != nil {
		return fmt.Errorf("dial %q: %w", *storageAddr, err)
	}
	defer conn.Close()

	healthClient := grpc_health_v1.NewHealthClient(conn)
	_, rpcErr := healthClient.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if rpcErr == nil {
		return fmt.Errorf("SECURITY FAILURE: unauthenticated Health/Check to %q succeeded without a client certificate", *storageAddr)
	}
	if got := status.Code(rpcErr); got != codes.Unauthenticated {
		return fmt.Errorf("expected gRPC code %v from %q without client cert, got %v: %w", codes.Unauthenticated, *storageAddr, got, rpcErr)
	}

	result := map[string]any{
		"status":      "ok",
		"storage":     *storageAddr,
		"server_name": *serverName,
		"grpc_code":   codes.Unauthenticated.String(),
		"message":     status.Convert(rpcErr).Message(),
	}
	return json.NewEncoder(stdout).Encode(result)
}

func runListQueues(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("list-queues", flag.ContinueOnError)
	fs.SetOutput(stderr)
	schedulerAddr := fs.String("scheduler", defaultSchedulerAddr, "BuildQueueState gRPC address")
	timeout := fs.Duration("timeout", 30*time.Second, "RPC timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	conn, client, err := dialScheduler(*schedulerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	resp, err := client.ListPlatformQueues(ctx, &emptypb.Empty{})
	if err != nil {
		return fmt.Errorf("ListPlatformQueues: %w", err)
	}
	return json.NewEncoder(stdout).Encode(resp.GetPlatformQueues())
}

func runListWorkers(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("list-workers", flag.ContinueOnError)
	fs.SetOutput(stderr)
	schedulerAddr := fs.String("scheduler", defaultSchedulerAddr, "BuildQueueState gRPC address")
	instancePrefix := fs.String("instance-name-prefix", defaultInstanceName, "Platform queue instanceNamePrefix filter")
	sizeClass := fs.Int("size-class", -1, "Optional size class filter (-1 for all)")
	timeout := fs.Duration("timeout", 30*time.Second, "RPC timeout")
	pageSize := fs.Uint("page-size", defaultWorkersPage, "Page size for ListWorkers pagination")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	conn, client, err := dialScheduler(*schedulerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	pqResp, err := client.ListPlatformQueues(ctx, &emptypb.Empty{})
	if err != nil {
		return fmt.Errorf("ListPlatformQueues: %w", err)
	}
	targets := matchingSizeClassQueues(pqResp.GetPlatformQueues(), *instancePrefix, *sizeClass)
	type queueWorkers struct {
		InstanceNamePrefix string                         `json:"instance_name_prefix"`
		SizeClass          uint32                         `json:"size_class"`
		Workers            []*buildqueuestate.WorkerState `json:"workers"`
	}
	var out []queueWorkers
	for _, scq := range targets {
		workers, err := listAllWorkersInSizeClass(ctx, client, scq, uint32(*pageSize))
		if err != nil {
			return fmt.Errorf("ListWorkers(sizeClass=%d): %w", scq.GetSizeClass(), err)
		}
		out = append(out, queueWorkers{
			InstanceNamePrefix: scq.GetPlatformQueueName().GetInstanceNamePrefix(),
			SizeClass:          scq.GetSizeClass(),
			Workers:            workers,
		})
	}
	return json.NewEncoder(stdout).Encode(out)
}
