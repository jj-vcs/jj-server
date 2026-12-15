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

// Package spanner_cli executes live GoogleSQL, ISO GQL, and DDL inspection
// commands against a live Spanner Omni cluster via `kubectl exec` into the
// Spanner Omni server pod (/google/spanner/bin/spanner) and parses tabular and
// JSON output deterministically using only the Go standard library.
package spanner_cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Client runs real Spanner Omni CLI commands via kubectl exec against live pods.
type Client struct {
	KubectlBin         string
	KubeContext        string
	Namespace          string
	Pod                string
	SpannerBin         string
	Database           string
	DeploymentEndpoint string
	Timeout            time.Duration
}

// QueryResult holds parsed rows and timing from a live SQL or ISO GQL execution.
type QueryResult struct {
	Query        string              `json:"query"`
	Columns      []string            `json:"columns"`
	Rows         [][]string          `json:"rows"`
	RowsAffected int64               `json:"rows_affected,omitempty"`
	LatencyMs    float64             `json:"latency_ms"`
	QueryStats   map[string]any      `json:"query_stats,omitempty"`
	RawOutput    string              `json:"raw_output,omitempty"`
	RowMaps      []map[string]string `json:"-"`
}

// DDLResult holds parsed DDL statements returned by `spanner databases ddl describe`.
type DDLResult struct {
	Database   string   `json:"database"`
	Statements []string `json:"statements"`
	LatencyMs  float64  `json:"latency_ms"`
	RawOutput  string   `json:"raw_output,omitempty"`
}

// PodStatus summarizes one live Spanner Omni server pod.
type PodStatus struct {
	Name       string `json:"name"`
	Phase      string `json:"phase"`
	Ready      bool   `json:"ready"`
	ReadyCount string `json:"ready_count"`
	NodeName   string `json:"node_name,omitempty"`
}

// ReadinessResult summarizes Spanner Omni pod and bootstrap readiness in spanner-ns.
type ReadinessResult struct {
	Namespace        string      `json:"namespace"`
	ExpectedPods     int         `json:"expected_pods"`
	RunningReadyPods int         `json:"running_ready_pods"`
	Pods             []PodStatus `json:"pods"`
	BootstrapStatus  string      `json:"bootstrap_status,omitempty"`
	Passed           bool        `json:"passed"`
	Detail           string      `json:"detail,omitempty"`
}

var (
	reANSI            = regexp.MustCompile(`\x1b\[[0-9;?]*[A-Za-z]`)
	reDMLModified     = regexp.MustCompile(`(?i)^Statement modified\s+(\d+)\s+rows?\.?$`)
	reBorderLine      = regexp.MustCompile(`^\+[-+]+\+$`)
	reMultiSpace      = regexp.MustCompile(`\s{2,}`)
	reGraphStart      = regexp.MustCompile(`(?is)^(@\{[^}]*\}\s*)?GRAPH\s+`)
	reTableName       = regexp.MustCompile(`(?i)\bCREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?` + "`?" + `([A-Za-z_][A-Za-z0-9_]*)` + "`?")
	rePropertyGraph   = regexp.MustCompile(`(?i)\bCREATE\s+(?:OR\s+REPLACE\s+)?PROPERTY\s+GRAPH\s+(?:IF\s+NOT\s+EXISTS\s+)?` + "`?" + `([A-Za-z_][A-Za-z0-9_]*)` + "`?")
	reLoaderNoise     = regexp.MustCompile(`(?i)^Waiting for Server to respond\.*$`)
	reWarningLine     = regexp.MustCompile(`(?i)^(?:WARNING:|WARN\b)`)
	reSingleLineBreak = regexp.MustCompile(`\r\n`)
)

// NewClient constructs a live Spanner Omni CLI client with sane defaults.
func NewClient(c Client) *Client {
	if strings.TrimSpace(c.KubectlBin) == "" {
		c.KubectlBin = "kubectl"
	}
	if strings.TrimSpace(c.Namespace) == "" {
		c.Namespace = "spanner-ns"
	}
	if strings.TrimSpace(c.Pod) == "" {
		c.Pod = "spanner-a-rt-0"
	}
	if strings.TrimSpace(c.SpannerBin) == "" {
		c.SpannerBin = "/google/spanner/bin/spanner"
	}
	if strings.TrimSpace(c.Database) == "" {
		c.Database = "jjserver"
	}
	if strings.TrimSpace(c.DeploymentEndpoint) == "" {
		c.DeploymentEndpoint = "dns:///localhost:15000"
	}
	if c.Timeout <= 0 {
		c.Timeout = 60 * time.Second
	}
	return &c
}

// ResolvePod verifies c.Pod exists or resolves the first Running Spanner Omni
// server pod matching label app.kubernetes.io/component=spanner.
func (c *Client) ResolvePod(ctx context.Context) (string, error) {
	if strings.TrimSpace(c.Pod) != "" {
		var checkArgs []string
		if strings.TrimSpace(c.KubeContext) != "" {
			checkArgs = append(checkArgs, "--context", strings.TrimSpace(c.KubeContext))
		}
		checkArgs = append(checkArgs, "-n", c.Namespace, "get", "pod", c.Pod, "-o", "jsonpath={.status.phase}")
		out, _, code, err := runCmd(ctx, c.KubectlBin, checkArgs...)
		if err == nil && code == 0 && strings.TrimSpace(out) == "Running" {
			return c.Pod, nil
		}
	}
	var listArgs []string
	if strings.TrimSpace(c.KubeContext) != "" {
		listArgs = append(listArgs, "--context", strings.TrimSpace(c.KubeContext))
	}
	listArgs = append(listArgs, "-n", c.Namespace, "get", "pods",
		"-l", "app.kubernetes.io/component=spanner",
		"--field-selector=status.phase=Running",
		"-o", "jsonpath={.items[0].metadata.name}")
	out, stderr, code, err := runCmd(ctx, c.KubectlBin, listArgs...)
	if err != nil || code != 0 || strings.TrimSpace(out) == "" {
		return c.Pod, fmt.Errorf("resolving running Spanner Omni pod in %s: %s", c.Namespace, strings.TrimSpace(stderr))
	}
	c.Pod = strings.TrimSpace(out)
	return c.Pod, nil
}

// BuildExecArgs constructs the exact kubectl exec argv for a Spanner Omni CLI command.
func (c *Client) BuildExecArgs(spannerArgs ...string) []string {
	var args []string
	if strings.TrimSpace(c.KubeContext) != "" {
		args = append(args, "--context", strings.TrimSpace(c.KubeContext))
	}
	args = append(args, "exec", "-n", c.Namespace, c.Pod, "--", c.SpannerBin)
	args = append(args, spannerArgs...)
	return args
}

// BuildExecuteSQLArgs constructs the exact `spanner databases execute-sql` arguments
// verified against live Spanner Omni 2026.r5.2.
func (c *Client) BuildExecuteSQLArgs(sqlQuery string) []string {
	args := []string{
		"--suppress-license-warning",
		"databases", "execute-sql", c.Database,
		"--sql=" + sqlQuery,
	}
	if strings.TrimSpace(c.DeploymentEndpoint) != "" {
		args = append(args, "--deployment-endpoint="+strings.TrimSpace(c.DeploymentEndpoint))
	}
	if c.Timeout > 0 {
		args = append(args, "--timeout="+c.Timeout.String())
	}
	return args
}

// BuildDescribeDDLArgs constructs the exact `spanner databases ddl describe` arguments
// verified against live Spanner Omni 2026.r5.2.
func (c *Client) BuildDescribeDDLArgs() []string {
	args := []string{"--suppress-license-warning", "databases", "ddl", "describe", c.Database}
	if strings.TrimSpace(c.DeploymentEndpoint) != "" {
		args = append(args, "--deployment-endpoint="+strings.TrimSpace(c.DeploymentEndpoint))
	}
	if c.Timeout > 0 {
		args = append(args, "--timeout="+c.Timeout.String())
	}
	return args
}

// ExecuteSQL executes a real GoogleSQL or ISO GQL query against live Spanner Omni.
func (c *Client) ExecuteSQL(ctx context.Context, sqlQuery string) (QueryResult, error) {
	trimmed := strings.TrimSpace(sqlQuery)
	if trimmed == "" {
		return QueryResult{}, fmt.Errorf("sql query must not be empty")
	}
	runCtx, cancel := context.WithTimeout(ctx, c.Timeout+15*time.Second)
	defer cancel()

	t0 := time.Now()
	argv := c.BuildExecArgs(c.BuildExecuteSQLArgs(trimmed)...)
	stdout, stderr, exitCode, err := runCmd(runCtx, c.KubectlBin, argv...)
	latencyMs := round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	if err != nil || exitCode != 0 {
		detail := strings.TrimSpace(stderr)
		if detail == "" {
			detail = strings.TrimSpace(stdout)
		}
		return QueryResult{
			Query:     trimmed,
			LatencyMs: latencyMs,
			RawOutput: stdout,
		}, fmt.Errorf("spanner execute-sql failed (exit %d): %s", exitCode, detail)
	}

	res, parseErr := ParseQueryOutput(stdout)
	res.Query = trimmed
	res.LatencyMs = latencyMs
	res.RawOutput = stdout
	if parseErr != nil {
		return res, fmt.Errorf("parsing spanner execute-sql output: %w", parseErr)
	}
	return res, nil
}

// ExecuteGQL validates that gql is an ISO GQL GRAPH query and executes it live.
func (c *Client) ExecuteGQL(ctx context.Context, gql string) (QueryResult, error) {
	trimmed := strings.TrimSpace(gql)
	if !reGraphStart.MatchString(trimmed) {
		return QueryResult{}, fmt.Errorf("expected ISO GQL statement starting with GRAPH, got %q", truncate(trimmed, 80))
	}
	return c.ExecuteSQL(ctx, trimmed)
}

// DescribeDDL runs `spanner databases ddl describe` against live Spanner Omni.
func (c *Client) DescribeDDL(ctx context.Context) (DDLResult, error) {
	runCtx, cancel := context.WithTimeout(ctx, c.Timeout+15*time.Second)
	defer cancel()

	t0 := time.Now()
	argv := c.BuildExecArgs(c.BuildDescribeDDLArgs()...)
	stdout, stderr, exitCode, err := runCmd(runCtx, c.KubectlBin, argv...)
	latencyMs := round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	if err != nil || exitCode != 0 {
		detail := strings.TrimSpace(stderr)
		if detail == "" {
			detail = strings.TrimSpace(stdout)
		}
		return DDLResult{
			Database:  c.Database,
			LatencyMs: latencyMs,
			RawOutput: stdout,
		}, fmt.Errorf("spanner ddl describe failed (exit %d): %s", exitCode, detail)
	}
	stmts := ParseDDLDescribeOutput(stdout)
	return DDLResult{
		Database:   c.Database,
		Statements: stmts,
		LatencyMs:  latencyMs,
		RawOutput:  stdout,
	}, nil
}

// CheckPodReadiness verifies live Spanner Omni server pods and bootstrap job in c.Namespace.
func (c *Client) CheckPodReadiness(ctx context.Context, expectedPods int) (ReadinessResult, error) {
	if expectedPods < 1 {
		expectedPods = 3
	}
	res := ReadinessResult{
		Namespace:    c.Namespace,
		ExpectedPods: expectedPods,
	}
	var args []string
	if strings.TrimSpace(c.KubeContext) != "" {
		args = append(args, "--context", strings.TrimSpace(c.KubeContext))
	}
	args = append(args, "-n", c.Namespace, "get", "pods", "-o", "json")
	stdout, stderr, exitCode, err := runCmd(ctx, c.KubectlBin, args...)
	if err != nil || exitCode != 0 {
		res.Detail = fmt.Sprintf("listing pods in %s failed (exit %d): %s", c.Namespace, exitCode, strings.TrimSpace(stderr))
		return res, fmt.Errorf("%s", res.Detail)
	}

	var podList struct {
		Items []struct {
			Metadata struct {
				Name   string            `json:"name"`
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
			Spec struct {
				NodeName string `json:"nodeName"`
			} `json:"spec"`
			Status struct {
				Phase      string `json:"phase"`
				Conditions []struct {
					Type   string `json:"type"`
					Status string `json:"status"`
				} `json:"conditions"`
				ContainerStatuses []struct {
					Ready bool `json:"ready"`
				} `json:"containerStatuses"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(stdout), &podList); err != nil {
		res.Detail = fmt.Sprintf("decoding pod list JSON: %v", err)
		return res, err
	}

	for _, item := range podList.Items {
		name := item.Metadata.Name
		comp := item.Metadata.Labels["app.kubernetes.io/component"]
		if strings.Contains(name, "bootstrap") || comp == "bootstrap" {
			res.BootstrapStatus = item.Status.Phase
			continue
		}
		isServerPod := comp == "spanner" || strings.HasPrefix(name, "spanner-")
		if !isServerPod || strings.Contains(name, "rollout") || strings.Contains(name, "install") {
			continue
		}
		totalC := len(item.Status.ContainerStatuses)
		readyC := 0
		for _, cs := range item.Status.ContainerStatuses {
			if cs.Ready {
				readyC++
			}
		}
		condReady := false
		for _, cond := range item.Status.Conditions {
			if cond.Type == "Ready" && cond.Status == "True" {
				condReady = true
				break
			}
		}
		podReady := item.Status.Phase == "Running" && condReady && (totalC == 0 || readyC == totalC)
		if podReady {
			res.RunningReadyPods++
		}
		res.Pods = append(res.Pods, PodStatus{
			Name:       name,
			Phase:      item.Status.Phase,
			Ready:      podReady,
			ReadyCount: fmt.Sprintf("%d/%d", readyC, totalC),
			NodeName:   item.Spec.NodeName,
		})
	}

	res.Passed = res.RunningReadyPods >= expectedPods
	if res.Passed {
		res.Detail = fmt.Sprintf("%d/%d Spanner Omni pods Ready in %s", res.RunningReadyPods, expectedPods, c.Namespace)
	} else {
		res.Detail = fmt.Sprintf("only %d/%d Spanner Omni pods Ready in %s", res.RunningReadyPods, expectedPods, c.Namespace)
	}
	return res, nil
}

// HasTable reports whether a CREATE TABLE statement for tableName appears in DDLResult.
func (d DDLResult) HasTable(tableName string) bool {
	for _, stmt := range d.Statements {
		if m := reTableName.FindStringSubmatch(stmt); len(m) == 2 && strings.EqualFold(m[1], tableName) {
			return true
		}
	}
	return false
}

// HasPropertyGraph reports whether a CREATE [OR REPLACE] PROPERTY GRAPH statement
// for graphName appears in DDLResult.
func (d DDLResult) HasPropertyGraph(graphName string) bool {
	return d.PropertyGraphDDL(graphName) != ""
}

// PropertyGraphDDL returns the CREATE PROPERTY GRAPH DDL statement for graphName, if present.
func (d DDLResult) PropertyGraphDDL(graphName string) string {
	for _, stmt := range d.Statements {
		if m := rePropertyGraph.FindStringSubmatch(stmt); len(m) == 2 && strings.EqualFold(m[1], graphName) {
			return stmt
		}
	}
	return ""
}

// ColumnIndex returns the 0-based column index matching name (case-insensitive), or -1.
func (q QueryResult) ColumnIndex(name string) int {
	for i, col := range q.Columns {
		if strings.EqualFold(strings.TrimSpace(col), strings.TrimSpace(name)) {
			return i
		}
	}
	return -1
}

// ColumnValues returns all cell values for the named column (case-insensitive).
func (q QueryResult) ColumnValues(name string) []string {
	idx := q.ColumnIndex(name)
	if idx < 0 {
		return nil
	}
	out := make([]string, 0, len(q.Rows))
	for _, row := range q.Rows {
		if idx < len(row) {
			out = append(out, row[idx])
		}
	}
	return out
}

// RowsAsMaps returns each row keyed by its column header name.
func (q QueryResult) RowsAsMaps() []map[string]string {
	if len(q.RowMaps) == len(q.Rows) && len(q.Rows) > 0 {
		return q.RowMaps
	}
	out := make([]map[string]string, 0, len(q.Rows))
	for _, row := range q.Rows {
		m := make(map[string]string, len(q.Columns))
		for i, col := range q.Columns {
			if i < len(row) {
				m[col] = row[i]
			} else {
				m[col] = ""
			}
		}
		out = append(out, m)
	}
	return out
}

// EscapeSQLStringLiteral escapes a string for safe embedding in a single-quoted
// GoogleSQL / ISO GQL literal.
func EscapeSQLStringLiteral(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			b.WriteString(`\\`)
		case '\'':
			b.WriteString(`\'`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteByte(s[i])
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// SanitizeTerminalOutput removes carriage-return loader overwrites (`\r\033[K...`),
// ANSI escape codes, loader messages, and license warnings emitted by Spanner CLI.
func SanitizeTerminalOutput(raw string) string {
	normalized := reSingleLineBreak.ReplaceAllString(raw, "\n")
	rawLines := strings.Split(normalized, "\n")
	cleaned := make([]string, 0, len(rawLines))
	for _, line := range rawLines {
		// Handle `\r\033[KWaiting for Server to respond...\r\033[K<real line>`
		if strings.ContainsRune(line, '\r') {
			parts := strings.Split(line, "\r")
			chosen := ""
			for i := len(parts) - 1; i >= 0; i-- {
				cand := reANSI.ReplaceAllString(parts[i], "")
				if strings.TrimSpace(cand) != "" {
					chosen = cand
					break
				}
			}
			line = chosen
		} else {
			line = reANSI.ReplaceAllString(line, "")
		}
		trimmed := strings.TrimSpace(line)
		if reLoaderNoise.MatchString(trimmed) || reWarningLine.MatchString(trimmed) {
			continue
		}
		cleaned = append(cleaned, line)
	}
	// Trim leading and trailing blank lines while preserving horizontal column
	// alignment spaces on the header line and data rows.
	start := 0
	for start < len(cleaned) && strings.TrimSpace(cleaned[start]) == "" {
		start++
	}
	end := len(cleaned)
	for end > start && strings.TrimSpace(cleaned[end-1]) == "" {
		end--
	}
	return strings.Join(cleaned[start:end], "\n")
}

// ParseDDLDescribeOutput splits `spanner databases ddl describe` stdout into
// individual DDL statements.
func ParseDDLDescribeOutput(raw string) []string {
	cleaned := SanitizeTerminalOutput(raw)
	if cleaned == "" || strings.EqualFold(cleaned, "Listed 0 items.") {
		return nil
	}
	var stmts []string
	var cur strings.Builder
	inSingle := false
	inDouble := false
	inBacktick := false
	escaped := false

	flush := func() {
		s := strings.TrimSpace(cur.String())
		if s != "" {
			stmts = append(stmts, s)
		}
		cur.Reset()
	}

	for i := 0; i < len(cleaned); i++ {
		ch := cleaned[i]
		if escaped {
			cur.WriteByte(ch)
			escaped = false
			continue
		}
		if (inSingle || inDouble) && ch == '\\' {
			cur.WriteByte(ch)
			escaped = true
			continue
		}
		switch {
		case !inDouble && !inBacktick && ch == '\'':
			inSingle = !inSingle
			cur.WriteByte(ch)
		case !inSingle && !inBacktick && ch == '"':
			inDouble = !inDouble
			cur.WriteByte(ch)
		case !inSingle && !inDouble && ch == '`':
			inBacktick = !inBacktick
			cur.WriteByte(ch)
		case !inSingle && !inDouble && !inBacktick && ch == ';':
			flush()
		default:
			cur.WriteByte(ch)
		}
	}
	flush()
	return stmts
}

// ParseQueryOutput parses stdout from `/google/spanner/bin/spanner databases execute-sql`
// across JSON, bordered ASCII table, TSV, DML summary, and borderless CLITable formats.
func ParseQueryOutput(raw string) (QueryResult, error) {
	cleaned := SanitizeTerminalOutput(raw)
	if cleaned == "" {
		return QueryResult{}, nil
	}

	// Separate optional trailing "Query stats:" / "Query plan:" sections emitted in PROFILE/WITH_STATS mode.
	mainBody, queryStats := splitTrailingDebugSections(cleaned)
	mainBody = trimBlankLines(mainBody)
	if strings.TrimSpace(mainBody) == "" {
		return QueryResult{QueryStats: queryStats}, nil
	}

	trimmedMain := strings.TrimSpace(mainBody)
	// 1. DML summary ("Statement modified N row(s)").
	if m := reDMLModified.FindStringSubmatch(trimmedMain); len(m) == 2 {
		n, _ := strconv.ParseInt(m[1], 10, 64)
		return QueryResult{
			RowsAffected: n,
			QueryStats:   queryStats,
		}, nil
	}

	// 2. JSON array of objects, JSON object with columns/rows, or single JSON object.
	if strings.HasPrefix(trimmedMain, "[") || strings.HasPrefix(trimmedMain, "{") {
		if res, ok, err := parseJSONQueryOutput(trimmedMain); ok {
			if err != nil {
				return QueryResult{}, err
			}
			res.QueryStats = queryStats
			res.RowMaps = res.RowsAsMaps()
			return res, nil
		}
	}

	lines := nonEmptyLines(mainBody)
	if len(lines) == 0 {
		return QueryResult{QueryStats: queryStats}, nil
	}

	// 3. Bordered ASCII table (`+---+---+` and `| col1 | col2 |`).
	if isBorderedTable(lines) {
		res, err := parseBorderedTable(lines)
		res.QueryStats = queryStats
		res.RowMaps = res.RowsAsMaps()
		return res, err
	}

	// 4. Tab-separated table.
	if strings.Contains(lines[0], "\t") {
		res := parseTSVTable(lines)
		res.QueryStats = queryStats
		res.RowMaps = res.RowsAsMaps()
		return res, nil
	}

	// 5. Borderless aligned CLITable (default Spanner Omni displayutil.CLITable output).
	res, err := parseAlignedCLITable(lines)
	res.QueryStats = queryStats
	res.RowMaps = res.RowsAsMaps()
	return res, err
}

func splitTrailingDebugSections(body string) (string, map[string]any) {
	var stats map[string]any
	cutIdx := len(body)
	if idx := strings.Index(body, "\nQuery stats:"); idx >= 0 && idx < cutIdx {
		cutIdx = idx
		tail := strings.TrimSpace(body[idx+len("\nQuery stats:"):])
		if planIdx := strings.Index(tail, "\nQuery plan:"); planIdx >= 0 {
			tail = strings.TrimSpace(tail[:planIdx])
		}
		var parsed map[string]any
		if json.Unmarshal([]byte(tail), &parsed) == nil {
			stats = parsed
		}
	}
	if idx := strings.Index(body, "\nQuery plan:"); idx >= 0 && idx < cutIdx {
		cutIdx = idx
	}
	return body[:cutIdx], stats
}

func parseJSONQueryOutput(body string) (QueryResult, bool, error) {
	trimmed := strings.TrimSpace(body)
	if strings.HasPrefix(trimmed, "[") {
		var objRows []map[string]any
		if err := json.Unmarshal([]byte(trimmed), &objRows); err != nil {
			return QueryResult{}, true, fmt.Errorf("decoding JSON array rows: %w", err)
		}
		if len(objRows) == 0 {
			return QueryResult{}, true, nil
		}
		colSet := make(map[string]bool)
		for _, row := range objRows {
			for k := range row {
				colSet[k] = true
			}
		}
		cols := make([]string, 0, len(colSet))
		for k := range colSet {
			cols = append(cols, k)
		}
		slices.Sort(cols)
		rows := make([][]string, 0, len(objRows))
		for _, row := range objRows {
			vals := make([]string, len(cols))
			for i, col := range cols {
				vals[i] = stringifyJSONValue(row[col])
			}
			rows = append(rows, vals)
		}
		return QueryResult{Columns: cols, Rows: rows}, true, nil
	}

	if strings.HasPrefix(trimmed, "{") {
		var envelope struct {
			Columns []string `json:"columns"`
			Rows    [][]any  `json:"rows"`
		}
		if err := json.Unmarshal([]byte(trimmed), &envelope); err == nil && len(envelope.Columns) > 0 {
			rows := make([][]string, 0, len(envelope.Rows))
			for _, rawRow := range envelope.Rows {
				vals := make([]string, len(envelope.Columns))
				for i := range envelope.Columns {
					if i < len(rawRow) {
						vals[i] = stringifyJSONValue(rawRow[i])
					}
				}
				rows = append(rows, vals)
			}
			return QueryResult{Columns: envelope.Columns, Rows: rows}, true, nil
		}

		// Single row object fallback.
		var single map[string]any
		if err := json.Unmarshal([]byte(trimmed), &single); err != nil {
			return QueryResult{}, false, nil
		}
		cols := make([]string, 0, len(single))
		for k := range single {
			cols = append(cols, k)
		}
		slices.Sort(cols)
		vals := make([]string, len(cols))
		for i, col := range cols {
			vals[i] = stringifyJSONValue(single[col])
		}
		return QueryResult{Columns: cols, Rows: [][]string{vals}}, true, nil
	}
	return QueryResult{}, false, nil
}

func stringifyJSONValue(v any) string {
	if v == nil {
		return "NULL"
	}
	switch x := v.(type) {
	case string:
		return x
	case float64:
		if x == math.Trunc(x) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return fmt.Sprintf("%v", x)
		}
		return string(b)
	}
}

func trimBlankLines(s string) string {
	lines := strings.Split(s, "\n")
	start := 0
	for start < len(lines) && strings.TrimSpace(lines[start]) == "" {
		start++
	}
	end := len(lines)
	for end > start && strings.TrimSpace(lines[end-1]) == "" {
		end--
	}
	return strings.Join(lines[start:end], "\n")
}

func nonEmptyLines(s string) []string {
	raw := strings.Split(s, "\n")
	out := make([]string, 0, len(raw))
	for _, line := range raw {
		if strings.TrimSpace(line) != "" {
			out = append(out, line)
		}
	}
	return out
}

func isBorderedTable(lines []string) bool {
	if len(lines) < 2 {
		return false
	}
	first := strings.TrimSpace(lines[0])
	return reBorderLine.MatchString(first) || (strings.HasPrefix(first, "|") && strings.HasSuffix(first, "|"))
}

func parseBorderedTable(lines []string) (QueryResult, error) {
	var dataRows [][]string
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if reBorderLine.MatchString(trimmed) {
			continue
		}
		if !strings.HasPrefix(trimmed, "|") || !strings.HasSuffix(trimmed, "|") {
			// Skip footer like "3 rows in set (0.01 sec)"
			continue
		}
		inner := trimmed[1 : len(trimmed)-1]
		rawCells := strings.Split(inner, "|")
		cells := make([]string, len(rawCells))
		for i, cell := range rawCells {
			cells[i] = strings.TrimSpace(cell)
		}
		dataRows = append(dataRows, cells)
	}
	if len(dataRows) == 0 {
		return QueryResult{}, fmt.Errorf("bordered table contained no header row")
	}
	return QueryResult{
		Columns: dataRows[0],
		Rows:    dataRows[1:],
	}, nil
}

func parseTSVTable(lines []string) QueryResult {
	header := splitAndTrim(lines[0], "\t")
	var rows [][]string
	for _, line := range lines[1:] {
		rows = append(rows, splitAndTrim(line, "\t"))
	}
	return QueryResult{Columns: header, Rows: rows}
}

func splitAndTrim(line, sep string) []string {
	parts := strings.Split(line, sep)
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

// parseAlignedCLITable parses borderless column-aligned output rendered by
// Spanner Omni's displayutil.CLITable (left/right padded by two spaces, no
// borders or header divider line).
func parseAlignedCLITable(lines []string) (QueryResult, error) {
	if len(lines) == 0 {
		return QueryResult{}, nil
	}
	headerLine := lines[0]
	colStarts, cols := locateAlignedColumns(headerLine)
	if len(cols) == 0 {
		return QueryResult{}, fmt.Errorf("could not parse header columns from %q", headerLine)
	}

	// Single-column table: each subsequent line is one trimmed value.
	if len(cols) == 1 {
		rows := make([][]string, 0, len(lines)-1)
		for _, line := range lines[1:] {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || isTableFooterLine(trimmed) {
				continue
			}
			rows = append(rows, []string{trimmed})
		}
		return QueryResult{Columns: cols, Rows: rows}, nil
	}

	// Multi-column table: first check whether splitting on >= 2 spaces matches
	// exact column count on every row; otherwise slice by fixed header byte offsets.
	rows := make([][]string, 0, len(lines)-1)
	for _, line := range lines[1:] {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || isTableFooterLine(trimmed) {
			continue
		}
		if parts := reMultiSpace.Split(trimmed, -1); len(parts) == len(cols) {
			for i := range parts {
				parts[i] = strings.TrimSpace(parts[i])
			}
			rows = append(rows, parts)
			continue
		}
		row := sliceByColumnStarts(line, colStarts)
		rows = append(rows, row)
	}
	return QueryResult{Columns: cols, Rows: rows}, nil
}

func locateAlignedColumns(headerLine string) ([]int, []string) {
	var starts []int
	var names []string
	n := len(headerLine)
	i := 0
	for i < n {
		for i < n && headerLine[i] == ' ' {
			i++
		}
		if i >= n {
			break
		}
		start := i
		for i < n {
			if headerLine[i] == ' ' && (i+1 >= n || headerLine[i+1] == ' ') {
				break
			}
			i++
		}
		starts = append(starts, start)
		names = append(names, strings.TrimSpace(headerLine[start:i]))
	}
	return starts, names
}

func sliceByColumnStarts(line string, starts []int) []string {
	out := make([]string, len(starts))
	for idx, start := range starts {
		if start >= len(line) {
			out[idx] = ""
			continue
		}
		end := len(line)
		if idx+1 < len(starts) && starts[idx+1] < end {
			end = starts[idx+1]
		}
		if end < start {
			end = start
		}
		out[idx] = strings.TrimSpace(line[start:end])
	}
	return out
}

func isTableFooterLine(trimmed string) bool {
	lower := strings.ToLower(trimmed)
	return strings.Contains(lower, "rows in set") || strings.Contains(lower, "row in set")
}

func runCmd(ctx context.Context, name string, args ...string) (string, string, int, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
		}
	}
	return stdout.String(), stderr.String(), exitCode, err
}

func round2(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*100) / 100
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}
