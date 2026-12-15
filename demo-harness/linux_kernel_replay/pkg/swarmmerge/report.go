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

package swarmmerge

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/ingest"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/stats"
)

const (
	// SummaryJSONFilename is the persisted JSON artifact name under <out-dir>/<backend>/.
	SummaryJSONFilename = "swarm_multiway_merge_summary.json"
	// PlanJSONFilename is the persisted replay plan name under <out-dir>/<backend>/.
	PlanJSONFilename = "swarm_plan.json"
	// ReportMarkdownFilename is the default Markdown report filename.
	ReportMarkdownFilename = "SWARM_MERGE_REPORT.md"

	maxDifferingRowsInReport = 50
	// sidesNotReported is the only conflicts_by_sides key, because jj-server status lists bare paths.
	sidesNotReported = "not_reported_by_jj_server_status"
)

// ConflictRecord is one conflicted file as the driver measured it before resolution.
type ConflictRecord struct {
	Path         string `json:"path"`
	Kind         string `json:"kind"`
	MarkerBlocks int    `json:"marker_blocks"`
	RenamedTo    string `json:"renamed_to,omitempty"`
}

// UnitResolution holds what a driver measured around the agent step of one lane or node.
type UnitResolution struct {
	ConflictedOID           string            `json:"conflicted_oid,omitempty"`
	DirectVFSMountVerified  bool              `json:"direct_vfs_mount_verified"`
	ConflictMarkersObserved bool              `json:"conflict_markers_observed"`
	ConflictsCreated        int               `json:"conflicts_created"`
	ConflictsResolved       int               `json:"conflicts_resolved"`
	UnresolvedConflicts     int               `json:"unresolved_conflicts"`
	MarkerLinesLeft         int               `json:"marker_lines_left"`
	JJConflictLeaks         int               `json:"jjconflict_leaks"`
	ConflictFlag            string            `json:"conflict_flag,omitempty"`
	AccountingChecked       bool              `json:"accounting_checked"`
	AccountingMismatch      bool              `json:"accounting_mismatch"`
	AgentWorkspace          string            `json:"agent_workspace,omitempty"`
	AgentModel              string            `json:"agent_model,omitempty"`
	AgentSessions           int               `json:"agent_sessions"`
	AgentWallSeconds        float64           `json:"agent_wall_seconds"`
	AgentTurns              int               `json:"agent_turns,omitempty"`
	AgentInputTokens        int64             `json:"agent_input_tokens,omitempty"`
	AgentOutputTokens       int64             `json:"agent_output_tokens,omitempty"`
	ProvisionWallSeconds    float64           `json:"provision_wall_seconds,omitempty"`
	ExecWallSeconds         float64           `json:"exec_wall_seconds,omitempty"`
	TeardownWallSeconds     float64           `json:"teardown_wall_seconds,omitempty"`
	AgentErrors             []string          `json:"agent_errors,omitempty"`
	AgentConversationIDs    []string          `json:"agent_conversation_ids,omitempty"`
	ExchangeUnexpectedFiles int               `json:"exchange_unexpected_files"`
	ExchangeRejectedFiles   int               `json:"exchange_rejected_files"`
	ResolvedByDeletion      []string          `json:"resolved_by_deletion,omitempty"`
	ConflictVerifyMode      string            `json:"conflict_verify_mode"`
	VerifyChecked           int               `json:"verify_checked"`
	VerifyFailedFiles       []string          `json:"verify_failed_files,omitempty"`
	VerifyErrors            []string          `json:"verify_errors,omitempty"`
	VerifyDiagnostics       map[string]string `json:"verify_diagnostics,omitempty"`
	CleanupErrors           []string          `json:"cleanup_errors,omitempty"`
	Conflicts               []ConflictRecord  `json:"conflicts,omitempty"`
	// agentSettings is copied into the summary once, because every unit of a run reports the same values.
	agentSettings AgentSettings
}

// CategoryRunResult is the outcome of one category lane.
type CategoryRunResult struct {
	Category               string   `json:"category"`
	ActorOrSessionID       string   `json:"actor_or_session_id"`
	RepoID                 string   `json:"repo_id"`
	Pulls                  int      `json:"pulls"`
	MergesDone             int      `json:"merges_done"`
	MergeErrors            []string `json:"merge_errors,omitempty"`
	MergesOnConflictedLane int      `json:"merges_on_conflicted_lane"`
	PullsAddingConflicts   int      `json:"pulls_adding_conflicts"`
	ConflictsAdded         int      `json:"conflicts_added"`
	ConflictsCleared       int      `json:"conflicts_cleared"`
	TipCommitOID           string   `json:"tip_commit_oid"`
	RebaseApplied          bool     `json:"rebase_applied"`
	RebaseTargetCategory   string   `json:"rebase_target_category,omitempty"`
	RebaseTargetOID        string   `json:"rebase_target_oid,omitempty"`
	RebaseConflictsCarried int      `json:"rebase_conflicts_carried"`
	RebaseConflictsAdded   int      `json:"rebase_conflicts_added"`
	UnitResolution
	MergeLatencyMs stats.Summary `json:"merge_latency_ms"`
	WallSeconds    float64       `json:"wall_seconds"`
	Passed         bool          `json:"passed"`
	Error          string        `json:"error,omitempty"`
}

// MergeNodeResult is the outcome of one K-ary merge node of the tournament.
type MergeNodeResult struct {
	NodeID            string   `json:"node_id"`
	Round             int      `json:"round"`
	ActorOrSessionID  string   `json:"actor_or_session_id"`
	RepoID            string   `json:"repo_id"`
	Arity             int      `json:"arity"`
	Categories        []string `json:"categories"`
	InputCommits      []string `json:"input_commits"`
	ResolvedCommitOID string   `json:"resolved_commit_oid,omitempty"`
	UnitResolution
	LatencyMs   float64 `json:"latency_ms"`
	WallSeconds float64 `json:"wall_seconds"`
	Passed      bool    `json:"passed"`
	Error       string  `json:"error,omitempty"`
}

// TournamentRoundResult aggregates all parallel merge nodes executed in one round.
type TournamentRoundResult struct {
	Round int               `json:"round"`
	Nodes []MergeNodeResult `json:"nodes"`
}

// ReconcileStats records real multi-head StoreExt.ReconcileOpHeads verification on
// a dedicated shared reconcile repository alongside single-head sanity checks on
// unit repositories. Ran is false when the run had no jj-server data client.
type ReconcileStats struct {
	Ran                        bool          `json:"ran"`
	SharedRepoID               string        `json:"shared_repo_id,omitempty"`
	ReposTotal                 int           `json:"repos_total"`
	ReposReconciled            int           `json:"repos_reconciled"`
	UnitReposSingleHeadChecked int           `json:"unit_repos_single_head_checked"`
	ReconciledRounds           int           `json:"reconciled_rounds"`
	PreReconcileMaxHeads       int           `json:"pre_reconcile_max_heads"`
	MergedHeadTotal            uint32        `json:"merged_head_total"`
	MaxPostReconcileHeads      int           `json:"max_post_reconcile_heads"`
	LatencyMs                  stats.Summary `json:"latency_ms"`
	Passed                     bool          `json:"passed"`
	Errors                     []string      `json:"errors,omitempty"`
}

// ComparisonMetadata records the runtime configuration knobs needed to confirm
// like-for-like parity across agy and jetski benchmark runs.
type ComparisonMetadata struct {
	AgentMode            string `json:"agent_mode"`
	AgentModel           string `json:"agent_model"`
	WorkspaceMode        string `json:"workspace_mode"`
	ConflictVerify       string `json:"conflict_verify"`
	FilesPerSession      int    `json:"files_per_session"`
	SessionParallelism   int    `json:"session_parallelism"`
	AgentTimeoutSec      int    `json:"agent_timeout_sec"`
	VFSMemCacheBytes     int64  `json:"vfs_mem_cache_bytes"`
	VFSTTLSec            int    `json:"vfs_ttl_sec"`
	MaxPullsPerLane      int    `json:"max_pulls_per_lane"`
	ClosureUploadSkipped bool   `json:"closure_upload_skipped"`
	RequireTruthParity   bool   `json:"require_truth_parity"`
}

// MetaLineageStats records jj-meta Provenance RESOLVED_CONFLICT and MERGED_INTO writes.
type MetaLineageStats struct {
	ResolvedConflictContexts int      `json:"resolved_conflict_contexts"`
	MergedIntoAssociations   int      `json:"merged_into_associations"`
	Errors                   []string `json:"errors,omitempty"`
}

// ClosureUploadSummary records the tree and blob upload that precedes the lanes.
type ClosureUploadSummary struct {
	Skipped    bool   `json:"skipped"`
	SkipReason string `json:"skip_reason,omitempty"`
	OIDs       int    `json:"oids"`
	ingest.ClosureUploadStats
	Error string `json:"error,omitempty"`
}

// TruthKindCount counts verifiable and identical files of one conflict kind.
type TruthKindCount struct {
	Verifiable int `json:"verifiable"`
	Identical  int `json:"identical"`
}

// TruthDiff names one verifiable file whose replayed content differs from the end of the window.
type TruthDiff struct {
	Path       string `json:"path"`
	Kind       string `json:"kind"`
	ReplayBlob string `json:"replay_blob"`
	TruthBlob  string `json:"truth_blob"`
}

// TruthReport compares the files that were conflicted during the replay with the
// tree at the end of the window, for the files where that comparison is sound.
type TruthReport struct {
	Compared        bool                      `json:"compared"`
	CheckedFiles    int                       `json:"checked_files"`
	VerifiableFiles int                       `json:"verifiable_files"`
	IdenticalFiles  int                       `json:"identical_files"`
	ByKind          map[string]TruthKindCount `json:"by_kind"`
	Differing       []TruthDiff               `json:"differing"`
	Error           string                    `json:"error,omitempty"`
}

// SwarmSummary is the JSON persisted to <out-dir>/<backend>/swarm_multiway_merge_summary.json
// and rendered into SWARM_MERGE_REPORT.md.
type SwarmSummary struct {
	SchemaVersion        string  `json:"schema_version"`
	RunID                string  `json:"run_id"`
	Backend              string  `json:"backend"`
	AgentMode            string  `json:"agent_mode"`
	ConflictVerify       string  `json:"conflict_verify"`
	ProjectID            string  `json:"project_id"`
	RepoID               string  `json:"repo_id"`
	RepoDir              string  `json:"repo_dir"`
	StartedAt            string  `json:"started_at"`
	FinishedAt           string  `json:"finished_at"`
	WallSeconds          float64 `json:"wall_seconds"`
	E2EExecWallSeconds   float64 `json:"e2e_exec_wall_seconds"`
	ProvisionWallSeconds float64 `json:"provision_wall_seconds"`
	TeardownWallSeconds  float64 `json:"teardown_wall_seconds"`
	TotalWallSeconds     float64 `json:"total_wall_seconds"`

	SinceRef             string `json:"since_ref"`
	EndRef               string `json:"end_ref"`
	SinceOID             string `json:"since_oid"`
	EndOID               string `json:"end_oid"`
	PullsTotal           int    `json:"pulls_total"`
	PullsIncluded        int    `json:"pulls_included"`
	PullsExcluded        int    `json:"pulls_excluded"`
	PullsDroppedByCap    int    `json:"pulls_dropped_by_lane_cap"`
	CommitsIncluded      int    `json:"commits_included"`
	CommitsExcluded      int    `json:"commits_excluded"`
	DirectCommitsSkipped int    `json:"direct_commits_skipped"`
	PullsLinusConflicted int    `json:"pulls_linus_conflicted"`
	OctopusPulls         int    `json:"octopus_pulls"`
	ClosureDepthBoundHit bool   `json:"closure_depth_bound_hit"`

	CategoriesRequested  int    `json:"categories_requested"`
	CategoriesActive     int    `json:"categories_active"`
	CategoriesCompleted  int    `json:"categories_completed"`
	UnitsTotal           int    `json:"units_total"`
	MergeArityConfigured int    `json:"merge_arity_configured"`
	MaxMergeArity        int    `json:"max_merge_arity"`
	RebaseTurbulencePct  int    `json:"rebase_turbulence_pct"`
	FinalMergeCommitOID  string `json:"final_merge_commit_oid"`

	MergesTotal             int                `json:"merges_total"`
	MergesOnConflictedLane  int                `json:"merges_on_conflicted_lane"`
	ConflictsCreated        int                `json:"conflicts_created"`
	ConflictedFilesDistinct int                `json:"conflicted_files_distinct"`
	ConflictsResolved       int                `json:"conflicts_resolved"`
	ResolvedByDeletion      int                `json:"resolved_by_deletion"`
	UnexpectedDeletions     int                `json:"unexpected_deletions"`
	UnresolvedConflicts     int                `json:"unresolved_conflicts"`
	JJConflictLeaks         int                `json:"jjconflict_leaks"`
	MarkerLinesLeft         int                `json:"marker_lines_left"`
	AccountingCheckedUnits  int                `json:"accounting_checked_units"`
	AccountingMismatches    int                `json:"accounting_mismatches"`
	RebaseConflictsCarried  int                `json:"rebase_conflicts_carried"`
	RebaseConflictsAdded    int                `json:"rebase_conflicts_added"`
	ConflictsByKind         map[string]int     `json:"conflicts_by_kind"`
	ConflictsBySides        map[string]int     `json:"conflicts_by_sides"`
	AgentModel              string             `json:"agent_model,omitempty"`
	AgentSessions           int                `json:"agent_sessions"`
	AgentWallSeconds        float64            `json:"agent_wall_seconds"`
	AgentTurns              int                `json:"agent_turns,omitempty"`
	AgentInputTokens        int64              `json:"agent_input_tokens,omitempty"`
	AgentOutputTokens       int64              `json:"agent_output_tokens,omitempty"`
	AgentErrorsTotal        int                `json:"agent_errors_total"`
	AgentSettings           AgentSettings      `json:"agent_settings"`
	ExchangeUnexpectedFiles int                `json:"exchange_unexpected_files"`
	ExchangeRejectedFiles   int                `json:"exchange_rejected_files"`
	CleanupErrorsTotal      int                `json:"cleanup_errors_total"`
	VerifyChecked           int                `json:"verify_checked"`
	VerifyFailedFiles       int                `json:"verify_failed_files"`
	VerifyErrors            []string           `json:"verify_errors,omitempty"`
	RequireTruthParity      bool               `json:"require_truth_parity"`
	Comparison              ComparisonMetadata `json:"comparison_metadata"`

	ClosureUpload    ClosureUploadSummary    `json:"closure_upload"`
	Truth            TruthReport             `json:"truth"`
	CategoryResults  []CategoryRunResult     `json:"category_results"`
	TournamentRounds []TournamentRoundResult `json:"tournament_rounds"`
	MergeLatencyMs   stats.Summary           `json:"merge_latency_ms"`
	ReconcileOpHeads ReconcileStats          `json:"reconcile_op_heads"`
	MetaLineage      MetaLineageStats        `json:"meta_lineage"`
	TransportMode    string                  `json:"transport_mode,omitempty"`
	BrokerHealthy    bool                    `json:"broker_healthy,omitempty"`
	Passed           bool                    `json:"passed"`
	Error            string                  `json:"error,omitempty"`
}

// writeJSONAtomic refuses CitC paths and replaces <outDir>/<name> in one rename.
func writeJSONAtomic(outDir, name string, v any) (string, error) {
	if err := config.ValidateNonCitCPath(outDir); err != nil {
		return "", fmt.Errorf("validating output dir: %w", err)
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", fmt.Errorf("creating output dir %q: %v", outDir, err)
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshaling %s: %v", name, err)
	}
	targetPath := filepath.Join(outDir, name)
	tmpPath := targetPath + ".tmp"
	if err := os.WriteFile(tmpPath, append(raw, '\n'), 0o644); err != nil {
		return "", fmt.Errorf("writing %q: %v", tmpPath, err)
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return "", fmt.Errorf("renaming %q: %v", targetPath, err)
	}
	return targetPath, nil
}

// WriteSummaryJSON writes <outDir>/swarm_multiway_merge_summary.json outside CitC.
func WriteSummaryJSON(outDir string, summary *SwarmSummary) (string, error) {
	if summary == nil {
		return "", fmt.Errorf("summary must not be nil")
	}
	return writeJSONAtomic(outDir, SummaryJSONFilename, summary)
}

// WritePlanJSON writes <outDir>/swarm_plan.json outside CitC.
func WritePlanJSON(outDir string, plan *SwarmPlan) (string, error) {
	if plan == nil {
		return "", fmt.Errorf("plan must not be nil")
	}
	return writeJSONAtomic(outDir, PlanJSONFilename, plan)
}

// WriteReportMarkdown writes SWARM_MERGE_REPORT.md to path.
func WriteReportMarkdown(path string, summary *SwarmSummary) error {
	if summary == nil {
		return fmt.Errorf("summary must not be nil")
	}
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("report path must not be empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("creating report parent dir for %q: %v", path, err)
	}
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, []byte(RenderMarkdown(summary)), 0o644); err != nil {
		return fmt.Errorf("writing temporary report %q: %v", tmpPath, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("renaming report %q: %v", path, err)
	}
	return nil
}

// reportUnit is one lane or node as the report lists it.
type reportUnit struct {
	id  string
	res UnitResolution
}

func (s *SwarmSummary) reportUnits() []reportUnit {
	var units []reportUnit
	for _, lane := range s.CategoryResults {
		units = append(units, reportUnit{id: "lane " + lane.Category, res: lane.UnitResolution})
	}
	for _, round := range s.TournamentRounds {
		for _, node := range round.Nodes {
			units = append(units, reportUnit{id: "node " + node.NodeID, res: node.UnitResolution})
		}
	}
	return units
}

// RenderMarkdown renders SWARM_MERGE_REPORT.md with single-line GFM tables and no CitC paths.
func RenderMarkdown(s *SwarmSummary) string {
	var b strings.Builder
	units := s.reportUnits()
	b.WriteString("# JJ Server swarm merge-window replay report\n\n")
	fmt.Fprintf(&b, "- **Status:** %s\n", passFailLabel(s.Passed))
	if s.Error != "" {
		fmt.Fprintf(&b, "- **Failure:** %s\n", sanitizeCell(s.Error))
	}
	fmt.Fprintf(&b, "- **Run ID:** `%s`\n", sanitizeCell(s.RunID))
	fmt.Fprintf(&b, "- **Backend, agent mode, transport:** `%s`, `%s`, `%s`\n", sanitizeCell(s.Backend), sanitizeCell(s.AgentMode), sanitizeCell(s.TransportMode))
	fmt.Fprintf(&b, "- **Project and repository:** `%s`, `%s`\n", sanitizeCell(s.ProjectID), sanitizeCell(s.RepoID))
	fmt.Fprintf(&b, "- **Source repository:** `%s`\n", sanitizeReportPath(s.RepoDir))
	fmt.Fprintf(&b, "- **Window:** `%s` (`%s`) to `%s` (`%s`)\n", sanitizeCell(s.SinceRef), shortCommitOID(s.SinceOID), sanitizeCell(s.EndRef), shortCommitOID(s.EndOID))
	fmt.Fprintf(&b, "- **Final merge commit:** `%s`\n", shortCommitOID(s.FinalMergeCommitOID))
	fmt.Fprintf(&b, "- **Pulls replayed:** %d / %d (%d dropped by cap)\n", s.PullsIncluded, s.PullsTotal, s.PullsDroppedByCap)
	if s.Truth.VerifiableFiles == 0 {
		fmt.Fprintf(&b, "- **Truth parity (verifiable / checked):** %d / %d (WARNING: verifiable_files=0; truth parity unverified)\n",
			s.Truth.VerifiableFiles, s.Truth.CheckedFiles)
	} else {
		fmt.Fprintf(&b, "- **Truth parity (verifiable / checked):** %d / %d (%d identical)\n",
			s.Truth.VerifiableFiles, s.Truth.CheckedFiles, s.Truth.IdenticalFiles)
	}
	fmt.Fprintf(&b, "- **Wall time (full harness, comparable to historical wall_seconds):** %.2f s\n", s.WallSeconds)
	fmt.Fprintf(&b, "- **E2E execution wall time (exec-only, excludes provision/staging/teardown):** %.2f s\n", s.E2EExecWallSeconds)
	fmt.Fprintf(&b, "- **Provision wall time:** %.2f s\n", s.ProvisionWallSeconds)
	fmt.Fprintf(&b, "- **Teardown wall time:** %.2f s\n", s.TeardownWallSeconds)
	switch {
	case s.ClosureUpload.Skipped:
		fmt.Fprintf(&b, "- **Closure upload wall time:** 0.00 s (skipped: %s; excludes prior upload time)\n\n", sanitizeCell(s.ClosureUpload.SkipReason))
	case s.ClosureUpload.Error != "":
		fmt.Fprintf(&b, "- **Closure upload wall time:** %.2f s (failed: %s)\n\n", s.ClosureUpload.WallSeconds, sanitizeCell(s.ClosureUpload.Error))
	default:
		fmt.Fprintf(&b, "- **Closure upload wall time:** %.2f s\n\n", s.ClosureUpload.WallSeconds)
	}

	cm := effectiveComparisonMetadata(s)
	b.WriteString("## Comparison Parity Metadata\n\n")
	b.WriteString("| Parameter | Value |\n")
	b.WriteString("| :--- | :--- |\n")
	fmt.Fprintf(&b, "| Agent mode | `%s` |\n", orNA(cm.AgentMode))
	fmt.Fprintf(&b, "| Model | `%s` |\n", orNA(cm.AgentModel))
	fmt.Fprintf(&b, "| Workspace mode | `%s` |\n", orNA(cm.WorkspaceMode))
	fmt.Fprintf(&b, "| Verify mode | `%s` |\n", orNA(cm.ConflictVerify))
	fmt.Fprintf(&b, "| Files per session | %d |\n", cm.FilesPerSession)
	fmt.Fprintf(&b, "| Session parallelism | %d |\n", cm.SessionParallelism)
	fmt.Fprintf(&b, "| Agent timeout (s) | %d |\n", cm.AgentTimeoutSec)
	fmt.Fprintf(&b, "| VFS mem cache (bytes) | %d |\n", cm.VFSMemCacheBytes)
	fmt.Fprintf(&b, "| VFS TTL (s) | %d |\n", cm.VFSTTLSec)
	fmt.Fprintf(&b, "| Pull cap (`--swarm-max-pulls-per-lane`) | %d |\n", cm.MaxPullsPerLane)
	fmt.Fprintf(&b, "| Closure upload skipped | %t |\n", cm.ClosureUploadSkipped)
	fmt.Fprintf(&b, "| Require truth parity | %t |\n\n", cm.RequireTruthParity)

	b.WriteString("## Gates\n\n")
	b.WriteString("| Metric | Observed | Required | Status |\n")
	b.WriteString("| :--- | ---: | ---: | :---: |\n")
	fmt.Fprintf(&b, "| Lanes completed | %d of %d | all, at least %d | %s |\n", s.CategoriesCompleted, s.CategoriesActive, MinActiveLanes,
		passFailLabel(s.CategoriesActive >= MinActiveLanes && s.CategoriesCompleted == s.CategoriesActive))
	fmt.Fprintf(&b, "| Final merge commit | `%s` | present | %s |\n", shortCommitOID(s.FinalMergeCommitOID), passFailLabel(s.FinalMergeCommitOID != ""))
	fmt.Fprintf(&b, "| Conflicted files created (sum over lanes and nodes) | %d | more than 0 | %s |\n", s.ConflictsCreated, passFailLabel(s.ConflictsCreated > 0))
	fmt.Fprintf(&b, "| Conflicted files left | %d | 0 | %s |\n", s.UnresolvedConflicts, passFailLabel(s.UnresolvedConflicts == 0))
	fmt.Fprintf(&b, "| `.jjconflict-*` entries | %d | 0 | %s |\n", s.JJConflictLeaks, passFailLabel(s.JJConflictLeaks == 0))
	fmt.Fprintf(&b, "| Conflict marker lines left | %d | 0 | %s |\n", s.MarkerLinesLeft, passFailLabel(s.MarkerLinesLeft == 0))
	fmt.Fprintf(&b, "| Agent errors | %d | 0 | %s |\n", s.AgentErrorsTotal, passFailLabel(s.AgentErrorsTotal == 0))
	if verifyCheckGates(s.ConflictVerify) {
		fmt.Fprintf(&b, "| Compile/syntax verify (`%s`) | %d failed files, %d checker errors (%d checked) | 0 failed, 0 errors | %s |\n",
			sanitizeCell(s.ConflictVerify), s.VerifyFailedFiles, len(s.VerifyErrors), s.VerifyChecked,
			passFailLabel(s.VerifyFailedFiles == 0 && len(s.VerifyErrors) == 0))
	}
	deleteModifyCount := s.ConflictsByKind[ConflictDeleteModify]
	deletionOK := s.UnexpectedDeletions == 0 && s.ResolvedByDeletion <= deleteModifyCount
	fmt.Fprintf(&b, "| Non-delete-modify conflicts deleted | %d unexpected (%d deleted vs %d delete-modify) | 0 unexpected | %s |\n",
		s.UnexpectedDeletions, s.ResolvedByDeletion, deleteModifyCount, passFailLabel(deletionOK))
	fmt.Fprintf(&b, "| Exchange unexpected / rejected files | %d / %d | 0 / 0 | %s |\n",
		s.ExchangeUnexpectedFiles, s.ExchangeRejectedFiles, passFailLabel(s.ExchangeUnexpectedFiles == 0 && s.ExchangeRejectedFiles == 0))
	fmt.Fprintf(&b, "| Cleanup errors | %d | 0 | %s |\n", s.CleanupErrorsTotal, passFailLabel(s.CleanupErrorsTotal == 0))
	expectedUnits := s.UnitsTotal
	if expectedUnits == 0 {
		expectedUnits = len(units)
	}
	accountingOK := expectedUnits > 0 && s.AccountingCheckedUnits == expectedUnits && s.AccountingMismatches == 0
	fmt.Fprintf(&b, "| Conflict flag disagrees with conflict list | %d mismatches in %d of %d units checked | all units checked, 0 mismatches | %s |\n",
		s.AccountingMismatches, s.AccountingCheckedUnits, expectedUnits, passFailLabel(accountingOK))
	if s.ReconcileOpHeads.Ran {
		fmt.Fprintf(&b, "| `StoreExt.ReconcileOpHeads` | %d rounds, pre max %d heads, %d merged, post max %d head, %d/%d unit repos checked | pre > 1, rounds > 0, post 1 head, 0 errors | %s |\n",
			s.ReconcileOpHeads.ReconciledRounds, s.ReconcileOpHeads.PreReconcileMaxHeads, s.ReconcileOpHeads.MergedHeadTotal,
			s.ReconcileOpHeads.MaxPostReconcileHeads, s.ReconcileOpHeads.UnitReposSingleHeadChecked, s.ReconcileOpHeads.ReposTotal,
			passFailLabel(s.ReconcileOpHeads.Passed))
	} else {
		b.WriteString("| `StoreExt.ReconcileOpHeads` | not run | not required without a jj-server data client | not run |\n")
	}
	if s.RequireTruthParity {
		truthOK := s.Truth.Compared && s.Truth.VerifiableFiles > 0 && s.Truth.IdenticalFiles == s.Truth.VerifiableFiles
		fmt.Fprintf(&b, "| Truth parity (`--require-truth-parity`) | %d identical / %d verifiable (%d checked) | verifiable > 0 and all identical | %s |\n",
			s.Truth.IdenticalFiles, s.Truth.VerifiableFiles, s.Truth.CheckedFiles, passFailLabel(truthOK))
	}
	b.WriteByte('\n')

	b.WriteString("## Merge window\n\n")
	b.WriteString("| Fact from git | Count |\n")
	b.WriteString("| :--- | ---: |\n")
	fmt.Fprintf(&b, "| Pull merges on the first-parent chain | %d |\n", s.PullsTotal)
	fmt.Fprintf(&b, "| Pulls replayed | %d |\n", s.PullsIncluded)
	fmt.Fprintf(&b, "| Pulls excluded because a tip contains window mainline | %d |\n", s.PullsExcluded)
	fmt.Fprintf(&b, "| Pulls dropped by `--swarm-max-pulls-per-lane` | %d |\n", s.PullsDroppedByCap)
	fmt.Fprintf(&b, "| Commits brought by replayed pulls | %d |\n", s.CommitsIncluded)
	fmt.Fprintf(&b, "| Commits brought by excluded pulls | %d |\n", s.CommitsExcluded)
	fmt.Fprintf(&b, "| Direct mainline commits not replayed | %d |\n", s.DirectCommitsSkipped)
	fmt.Fprintf(&b, "| Replayed pulls where the original merge conflicted | %d |\n", s.PullsLinusConflicted)
	fmt.Fprintf(&b, "| Replayed octopus pulls | %d |\n", s.OctopusPulls)
	b.WriteByte('\n')

	b.WriteString("## Lanes\n\n")
	b.WriteString("| Lane | Merges | On a conflicted lane | Conflicts added / cleared by merges | Conflicted files at lane end | Left | Rebase: carried / added | Agent sessions | Tip | Status |\n")
	b.WriteString("| :--- | ---: | ---: | ---: | ---: | ---: | :--- | ---: | :--- | :---: |\n")
	for _, lane := range s.CategoryResults {
		rebase := "none"
		if lane.RebaseTargetCategory != "" {
			rebase = fmt.Sprintf("%d / %d (onto %s, applied=%t)", lane.RebaseConflictsCarried, lane.RebaseConflictsAdded, sanitizeCell(lane.RebaseTargetCategory), lane.RebaseApplied)
		}
		fmt.Fprintf(&b, "| `%s` | %d of %d | %d | %d / %d | %d | %d | %s | %d | `%s` | %s |\n",
			sanitizeCell(lane.Category), lane.MergesDone, lane.Pulls, lane.MergesOnConflictedLane, lane.ConflictsAdded, lane.ConflictsCleared,
			lane.ConflictsCreated, lane.UnresolvedConflicts, rebase, lane.AgentSessions, shortCommitOID(lane.TipCommitOID), passFailLabel(lane.Passed))
	}
	b.WriteByte('\n')

	b.WriteString("## Tournament\n\n")
	b.WriteString("| Round | Node | Arity | Conflicted files | Left | Markers seen | `.jjconflict-*` | Agent sessions | Resolved commit | Status |\n")
	b.WriteString("| ---: | :--- | ---: | ---: | ---: | :---: | ---: | ---: | :--- | :---: |\n")
	for _, round := range s.TournamentRounds {
		for _, node := range round.Nodes {
			fmt.Fprintf(&b, "| %d | `%s` | %d | %d | %d | %t | %d | %d | `%s` | %s |\n",
				round.Round, sanitizeCell(node.NodeID), node.Arity, node.ConflictsCreated, node.UnresolvedConflicts, node.ConflictMarkersObserved,
				node.JJConflictLeaks, node.AgentSessions, shortCommitOID(node.ResolvedCommitOID), passFailLabel(node.Passed))
		}
	}
	b.WriteByte('\n')

	b.WriteString("## Conflicts\n\n")
	fmt.Fprintf(&b, "Lanes did %d merges, %d of them on a lane that already carried conflicts. A mid-flight rebase kept %d files conflicted and made %d more files conflicted.\n\n",
		s.MergesTotal, s.MergesOnConflictedLane, s.RebaseConflictsCarried, s.RebaseConflictsAdded)
	fmt.Fprintf(&b, "`conflicts_created` (%d) is the sum of the conflicted files that each lane end and each merge node presented for resolution. These are %d distinct paths.\n\n",
		s.ConflictsCreated, s.ConflictedFilesDistinct)
	b.WriteString("A file counts as `delete-modify` when the unit found the file under a new name in its own tree, because `jj` has no rename detection. `jj-server` status lists only paths, so a deleted side without a rename counts as `textual` or `table`. The number of sides per conflict is not reported by `jj-server` status.\n\n")
	b.WriteString("| Kind | Conflicted files |\n")
	b.WriteString("| :--- | ---: |\n")
	for _, kind := range []string{ConflictTextual, ConflictDeleteModify, ConflictTable} {
		fmt.Fprintf(&b, "| `%s` | %d |\n", kind, s.ConflictsByKind[kind])
	}
	b.WriteByte('\n')
	b.WriteString("| Agent step outcome | Count |\n")
	b.WriteString("| :--- | ---: |\n")
	fmt.Fprintf(&b, "| Conflicted files that no longer exist after the agent step (resolved by deletion) | %d |\n", s.ResolvedByDeletion)
	fmt.Fprintf(&b, "| Exchange entries that no prompt asked for (not copied into the tree) | %d |\n", s.ExchangeUnexpectedFiles)
	fmt.Fprintf(&b, "| Exchange paths rejected at copy-back (the unit fails) | %d |\n", s.ExchangeRejectedFiles)
	b.WriteByte('\n')
	deletions := 0
	for _, u := range units {
		for _, p := range u.res.ResolvedByDeletion {
			fmt.Fprintf(&b, "- Resolved by deletion in %s: `%s`\n", sanitizeCell(u.id), sanitizeCell(p))
			deletions++
		}
	}
	if deletions > 0 {
		b.WriteByte('\n')
	}

	b.WriteString("## Comparison with the end of the window\n\n")
	if s.RequireTruthParity {
		b.WriteString("The comparison covers only verifiable files. A file is verifiable when every first-parent commit of the window that touched the file is a replayed pull. `--require-truth-parity` is enabled, so the run gates on `verifiable_files > 0` and `identical_files == verifiable_files`. Resolver rule compliance (no outside sources) is not measured.\n\n")
	} else {
		b.WriteString("The comparison covers only verifiable files. A file is verifiable when every first-parent commit of the window that touched the file is a replayed pull. For other files the end of the window holds changes that the replay never merged, so a difference proves nothing. Pass `--require-truth-parity` to gate on upstream truth parity. Resolver rule compliance (no outside sources) is not measured.\n\n")
	}
	switch {
	case s.Truth.Error != "":
		fmt.Fprintf(&b, "The comparison failed: %s\n\n", sanitizeCell(s.Truth.Error))
	case !s.Truth.Compared:
		b.WriteString("The comparison did not run because the run produced no final merge commit.\n\n")
	default:
		fmt.Fprintf(&b, "Verifiable files: **%d / %d** (`verifiable_files / checked_files`), with **%d** identical.\n\n",
			s.Truth.VerifiableFiles, s.Truth.CheckedFiles, s.Truth.IdenticalFiles)
		if s.Truth.VerifiableFiles == 0 {
			b.WriteString("> WARNING: `verifiable_files == 0` (none of the checked files are verifiable against the upstream window end, for example due to `--swarm-max-pulls-per-lane` capping or direct mainline commits).\n\n")
		}
		b.WriteString("| Kind | Verifiable | Identical |\n")
		b.WriteString("| :--- | ---: | ---: |\n")
		for _, kind := range slices.Sorted(maps.Keys(s.Truth.ByKind)) {
			fmt.Fprintf(&b, "| `%s` | %d | %d |\n", sanitizeCell(kind), s.Truth.ByKind[kind].Verifiable, s.Truth.ByKind[kind].Identical)
		}
		b.WriteByte('\n')
		if len(s.Truth.Differing) > 0 {
			b.WriteString("| Verifiable file that differs | Kind |\n")
			b.WriteString("| :--- | :--- |\n")
			for i, d := range s.Truth.Differing {
				if i == maxDifferingRowsInReport {
					fmt.Fprintf(&b, "| %d more in the summary JSON | |\n", len(s.Truth.Differing)-i)
					break
				}
				fmt.Fprintf(&b, "| `%s` | `%s` |\n", sanitizeCell(d.Path), sanitizeCell(d.Kind))
			}
			b.WriteByte('\n')
		}
	}

	if s.ConflictVerify == config.ConflictVerifyStructural {
		b.WriteString("## Marker recheck of resolved files\n\n")
		fmt.Fprintf(&b, "`--conflict-verify=structural` read %d resolved files again and found marker lines in %d. The gates above count marker lines and the conflict list on their own.\n\n",
			s.VerifyChecked, s.VerifyFailedFiles)
	} else {
		b.WriteString("## Compile checks\n\n")
		fmt.Fprintf(&b, "`--conflict-verify=%s` ran on %d resolved files and %d failed (%d checker errors). A file counts only when the checker started. Compile/syntax verification gates unit and summary pass/fail.\n\n",
			sanitizeCell(s.ConflictVerify), s.VerifyChecked, s.VerifyFailedFiles, len(s.VerifyErrors))
	}
	for _, e := range s.VerifyErrors {
		fmt.Fprintf(&b, "- Check error: %s\n", sanitizeCell(e))
	}
	if len(s.VerifyErrors) > 0 {
		b.WriteByte('\n')
	}
	wroteDiagHeader := false
	for _, u := range units {
		if len(u.res.VerifyDiagnostics) == 0 {
			continue
		}
		if !wroteDiagHeader {
			b.WriteString("### Verification diagnostics\n\n")
			wroteDiagHeader = true
		}
		for _, rel := range slices.Sorted(maps.Keys(u.res.VerifyDiagnostics)) {
			diag := sanitizeDiagnosticBlock(u.res.VerifyDiagnostics[rel])
			fmt.Fprintf(&b, "- `%s` — `%s`:\n\n```text\n%s\n```\n\n", sanitizeCell(u.id), sanitizeCell(rel), diag)
		}
	}

	b.WriteString("## Client-side timing and agent sessions\n\n")
	b.WriteString("| Metric | Value |\n")
	b.WriteString("| :--- | ---: |\n")
	fmt.Fprintf(&b, "| `jj-lite new` client wall time p50 / p95 / p99 (ms) | %s |\n", formatStatsP50P95P99(s.MergeLatencyMs))
	fmt.Fprintf(&b, "| Agent sessions / agent wall seconds | %d / %.2f |\n", s.AgentSessions, s.AgentWallSeconds)
	if s.AgentTurns > 0 || s.AgentInputTokens > 0 || s.AgentOutputTokens > 0 {
		fmt.Fprintf(&b, "| Agent turns / input tokens / output tokens | %d / %d / %d |\n", s.AgentTurns, s.AgentInputTokens, s.AgentOutputTokens)
	}
	fmt.Fprintf(&b, "| Wall time (full harness) / E2E exec / provision / teardown (s) | %.2f / %.2f / %.2f / %.2f |\n",
		s.WallSeconds, s.E2EExecWallSeconds, s.ProvisionWallSeconds, s.TeardownWallSeconds)
	fmt.Fprintf(&b, "| Agent backend / workspace / files per session / session parallelism / timeout seconds / model | %s / %s / %d / %d / %.0f / %s |\n",
		orNA(s.AgentSettings.Backend), orNA(cm.WorkspaceMode), s.AgentSettings.FilesPerSession, s.AgentSettings.SessionParallelism, s.AgentSettings.TimeoutSec, orNA(cm.AgentModel))
	b.WriteByte('\n')

	b.WriteString("## Server-side facts\n\n")
	b.WriteString("| Metric | Value |\n")
	b.WriteString("| :--- | ---: |\n")
	switch {
	case s.ClosureUpload.Skipped:
		fmt.Fprintf(&b, "| Closure upload | skipped (%s; excludes prior upload time) |\n", sanitizeCell(s.ClosureUpload.SkipReason))
	case s.ClosureUpload.Error != "":
		fmt.Fprintf(&b, "| Closure upload | failed: %s |\n", sanitizeCell(s.ClosureUpload.Error))
	default:
		fmt.Fprintf(&b, "| Closure upload, commits / trees / blobs | %d / %d / %d |\n", s.ClosureUpload.Commits, s.ClosureUpload.Trees, s.ClosureUpload.Blobs+s.ClosureUpload.ChunkedBlobs)
		fmt.Fprintf(&b, "| Closure upload, payload bytes / wall seconds | %d / %.2f |\n", s.ClosureUpload.PayloadBytes, s.ClosureUpload.WallSeconds)
		fmt.Fprintf(&b, "| Closure dedup store discarded because the server did not hold the probed tree | %t |\n", s.ClosureUpload.DedupStoreDiscarded)
	}
	fmt.Fprintf(&b, "| Commits in the closure list | %d |\n", s.ClosureUpload.OIDs)
	fmt.Fprintf(&b, "| Closure recursion bound hit (list may be incomplete) | %t |\n", s.ClosureDepthBoundHit)
	if s.ReconcileOpHeads.Ran {
		fmt.Fprintf(&b, "| `StoreExt.ReconcileOpHeads` shared repo / rounds / pre max heads / merged heads | `%s` / %d / %d / %d |\n",
			orNA(s.ReconcileOpHeads.SharedRepoID), s.ReconcileOpHeads.ReconciledRounds,
			s.ReconcileOpHeads.PreReconcileMaxHeads, s.ReconcileOpHeads.MergedHeadTotal)
		fmt.Fprintf(&b, "| Unit repositories single-head sanity checked | %d of %d |\n",
			s.ReconcileOpHeads.UnitReposSingleHeadChecked, s.ReconcileOpHeads.ReposTotal)
		fmt.Fprintf(&b, "| `StoreExt.ReconcileOpHeads` latency p50 / p95 (ms) | %s |\n", formatStatsP50P95(s.ReconcileOpHeads.LatencyMs))
	}
	fmt.Fprintf(&b, "| `jj-meta` `RESOLVED_CONFLICT` contexts | %d |\n", s.MetaLineage.ResolvedConflictContexts)
	fmt.Fprintf(&b, "| `jj-meta` `MERGED_INTO` associations | %d |\n", s.MetaLineage.MergedIntoAssociations)
	b.WriteByte('\n')

	b.WriteString("## Per-unit conflict flag and errors\n\n")
	b.WriteString("The conflict flag is the `(conflict)` mark that `jj-server` prints on the working-copy line of `jj-lite status`. `unavailable` means that the driver did not find that line.\n\n")
	b.WriteString("| Unit | Conflict flag after resolution | Checked against the conflict list | Agent workspace | Agent errors | Cleanup errors |\n")
	b.WriteString("| :--- | :--- | :---: | :--- | ---: | ---: |\n")
	for _, u := range units {
		fmt.Fprintf(&b, "| `%s` | %s | %t | %s | %d | %d |\n", sanitizeCell(u.id), orNA(u.res.ConflictFlag), u.res.AccountingChecked, orNA(u.res.AgentWorkspace), len(u.res.AgentErrors), len(u.res.CleanupErrors))
	}
	b.WriteByte('\n')
	var notes []string
	for _, u := range units {
		for _, e := range u.res.AgentErrors {
			notes = append(notes, fmt.Sprintf("Agent error in %s: %s", u.id, e))
		}
		for _, e := range u.res.CleanupErrors {
			notes = append(notes, fmt.Sprintf("Cleanup error in %s: %s", u.id, e))
		}
	}
	for _, e := range s.ReconcileOpHeads.Errors {
		notes = append(notes, "Reconcile error: "+e)
	}
	for _, e := range s.MetaLineage.Errors {
		notes = append(notes, "jj-meta lineage error: "+e)
	}
	for _, n := range notes {
		fmt.Fprintf(&b, "- %s\n", sanitizeCell(n))
	}
	return b.String()
}

func effectiveComparisonMetadata(s *SwarmSummary) ComparisonMetadata {
	cm := s.Comparison
	if strings.TrimSpace(cm.AgentMode) == "" {
		cm.AgentMode = s.AgentMode
	}
	if strings.TrimSpace(cm.AgentModel) == "" {
		if strings.TrimSpace(s.AgentModel) != "" {
			cm.AgentModel = s.AgentModel
		} else {
			cm.AgentModel = s.AgentSettings.Model
		}
	}
	if strings.TrimSpace(cm.WorkspaceMode) == "" {
		if strings.TrimSpace(s.AgentSettings.Workspace) != "" {
			cm.WorkspaceMode = s.AgentSettings.Workspace
		} else {
			cm.WorkspaceMode = config.ResolveSwarmAgentWorkspace(config.AgentWorkspaceAuto, cm.AgentMode)
		}
	}
	if strings.TrimSpace(cm.ConflictVerify) == "" {
		cm.ConflictVerify = s.ConflictVerify
	}
	if cm.FilesPerSession == 0 {
		cm.FilesPerSession = s.AgentSettings.FilesPerSession
	}
	if cm.SessionParallelism == 0 {
		cm.SessionParallelism = s.AgentSettings.SessionParallelism
	}
	if cm.AgentTimeoutSec == 0 && s.AgentSettings.TimeoutSec > 0 {
		cm.AgentTimeoutSec = int(s.AgentSettings.TimeoutSec)
	}
	if !cm.ClosureUploadSkipped && s.ClosureUpload.Skipped {
		cm.ClosureUploadSkipped = true
	}
	if !cm.RequireTruthParity && s.RequireTruthParity {
		cm.RequireTruthParity = true
	}
	return cm
}

var reDiagAbsPath = regexp.MustCompile(`(?:/[^\s:'"<>|]+)+`)

func citcWorkspaceRoot(p string) string {
	cur := filepath.Clean(p)
	for {
		if _, err := os.Stat(filepath.Join(cur, ".citc")); err == nil {
			return cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return ""
		}
		cur = parent
	}
}

// sanitizeDiagnosticBlock indents each line so compiler diagnostics (for example clang
// caret lines starting with '|') cannot break GFM table checks, and redacts .citc workspace prefixes.
func sanitizeDiagnosticBlock(raw string) string {
	cleaned := strings.ReplaceAll(raw, "\r\n", "\n")
	cleaned = strings.ReplaceAll(cleaned, "\r", "\n")
	cleaned = reDiagAbsPath.ReplaceAllStringFunc(cleaned, func(match string) string {
		if root := citcWorkspaceRoot(match); root != "" {
			return "<redacted-citc>" + strings.TrimPrefix(match, root)
		}
		return match
	})
	cleaned = strings.ReplaceAll(cleaned, "```", "'''")
	cleaned = strings.TrimSpace(cleaned)
	if cleaned == "" {
		return "  (no diagnostic output)"
	}
	lines := strings.Split(cleaned, "\n")
	for i, line := range lines {
		lines[i] = "  " + line
	}
	return strings.Join(lines, "\n")
}

func orNA(s string) string {
	if strings.TrimSpace(s) == "" {
		return "n/a"
	}
	return sanitizeCell(s)
}

func sanitizeReportPath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "n/a"
	}
	clean := filepath.ToSlash(filepath.Clean(trimmed))
	if config.IsInsideCitC(clean) {
		return sanitizeCell(filepath.Base(clean))
	}
	return sanitizeCell(clean)
}

func sanitizeCell(s string) string {
	cleaned := strings.ReplaceAll(s, "\r", " ")
	cleaned = strings.ReplaceAll(cleaned, "\n", " ")
	cleaned = strings.ReplaceAll(cleaned, "|", "\\|")
	return strings.TrimSpace(cleaned)
}

func shortCommitOID(oid string) string {
	trimmed := strings.TrimSpace(oid)
	if trimmed == "" {
		return "n/a"
	}
	if len(trimmed) > 12 {
		return trimmed[:12]
	}
	return trimmed
}

func passFailLabel(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func formatStatsP50P95(st stats.Summary) string {
	if st.Count == 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.2f / %.2f", st.P50, st.P95)
}

func formatStatsP50P95P99(st stats.Summary) string {
	if st.Count == 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.2f / %.2f / %.2f", st.P50, st.P95, st.P99)
}
