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

package spanner_cli

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestBuildCLIArgs(t *testing.T) {
	c := NewClient(Client{
		KubeContext:        "gke_my-gcp-project_us-central1-a_jj-server",
		Namespace:          "spanner-ns",
		Pod:                "spanner-a-rt-0",
		Database:           "jjserver",
		DeploymentEndpoint: "dns:///localhost:15000",
		Timeout:            45 * time.Second,
	})

	sqlArgs := c.BuildExecArgs(c.BuildExecuteSQLArgs("GRAPH JjServerMetadataGraph MATCH (p:Project) RETURN p.project_id")...)
	wantPrefix := []string{
		"--context", "gke_my-gcp-project_us-central1-a_jj-server",
		"exec", "-n", "spanner-ns", "spanner-a-rt-0", "--",
		"/google/spanner/bin/spanner", "--suppress-license-warning",
		"databases", "execute-sql", "jjserver",
	}
	if len(sqlArgs) < len(wantPrefix) || !slices.Equal(sqlArgs[:len(wantPrefix)], wantPrefix) {
		t.Fatalf("BuildExecArgs(execute-sql) = %#v, want prefix %#v", sqlArgs, wantPrefix)
	}

	ddlArgs := c.BuildDescribeDDLArgs()
	if !slices.Contains(ddlArgs, "ddl") || !slices.Contains(ddlArgs, "describe") || !slices.Contains(ddlArgs, "--suppress-license-warning") {
		t.Fatalf("unexpected BuildDescribeDDLArgs: %#v", ddlArgs)
	}
}

func TestParseQueryOutputAlignedCLITableWithLoaderNoise(t *testing.T) {
	// Exact format emitted by Spanner Omni 2026.r5.2 `spanner databases execute-sql`:
	// `\r\033[KWaiting for Server to respond...\r\033[K` followed by 2-space padded aligned columns.
	raw := "\r\x1b[KWaiting for Server to respond...\r\x1b[K  commit_id                                   change_id                         \n" +
		"  aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa    11111111111111111111111111111111  \n" +
		"  bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb    22222222222222222222222222222222  \n" +
		"\nQuery stats: \n{\n  \"rows_returned\": \"2\"\n}\n"

	res, err := ParseQueryOutput(raw)
	if err != nil {
		t.Fatalf("ParseQueryOutput failed: %v", err)
	}
	if !slices.Equal(res.Columns, []string{"commit_id", "change_id"}) {
		t.Fatalf("Columns = %#v, want [commit_id change_id]", res.Columns)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("len(Rows) = %d, want 2 (%#v)", len(res.Rows), res.Rows)
	}
	if got := res.ColumnValues("commit_id"); !slices.Equal(got, []string{
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
	}) {
		t.Errorf("commit_id values = %#v", got)
	}
	if res.QueryStats["rows_returned"] != "2" {
		t.Errorf("QueryStats = %#v, want rows_returned=2", res.QueryStats)
	}
}

func TestParseQueryOutputSingleColumnAndEmptyCells(t *testing.T) {
	single := "\r\x1b[K  project_id  \n  demo-workload  \n  linux-vfs-gate  \n"
	res, err := ParseQueryOutput(single)
	if err != nil {
		t.Fatalf("single column parse failed: %v", err)
	}
	if !slices.Equal(res.Columns, []string{"project_id"}) {
		t.Fatalf("Columns = %#v", res.Columns)
	}
	if got := res.ColumnValues("project_id"); !slices.Equal(got, []string{"demo-workload", "linux-vfs-gate"}) {
		t.Fatalf("project_id values = %#v", got)
	}

	// Fixed-width aligned table with an empty middle column.
	sparse := "  entity_uri                          context_id      context_type  \n" +
		"  projects/demo/commits/abc123                        AGENT.PROMPT  \n"
	res2, err := ParseQueryOutput(sparse)
	if err != nil {
		t.Fatalf("sparse parse failed: %v", err)
	}
	if len(res2.Rows) != 1 {
		t.Fatalf("len(Rows) = %d, want 1", len(res2.Rows))
	}
	maps := res2.RowsAsMaps()
	if maps[0]["entity_uri"] != "projects/demo/commits/abc123" || maps[0]["context_id"] != "" || maps[0]["context_type"] != "AGENT.PROMPT" {
		t.Errorf("unexpected sparse row map: %#v", maps[0])
	}
}

func TestParseQueryOutputBorderedJSONTSVDMLEmpty(t *testing.T) {
	t.Run("bordered_ascii", func(t *testing.T) {
		raw := "+------------+------+\n" +
			"| object_id  | kind |\n" +
			"+------------+------+\n" +
			"| deadbeef01 | blob |\n" +
			"| cafebabe02 | tree |\n" +
			"+------------+------+\n" +
			"2 rows in set (0.01 sec)\n"
		res, err := ParseQueryOutput(raw)
		if err != nil {
			t.Fatalf("bordered parse failed: %v", err)
		}
		if len(res.Rows) != 2 || res.RowsAsMaps()[1]["kind"] != "tree" {
			t.Fatalf("unexpected bordered result: %#v", res)
		}
	})

	t.Run("json_array", func(t *testing.T) {
		raw := `[{"target_uri":"tasks/t1","hop_count":1},{"target_uri":"actors/a1","hop_count":2}]`
		res, err := ParseQueryOutput(raw)
		if err != nil {
			t.Fatalf("json array parse failed: %v", err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("len(Rows) = %d, want 2", len(res.Rows))
		}
		if !slices.Contains(res.ColumnValues("target_uri"), "actors/a1") {
			t.Errorf("missing actors/a1 in %#v", res.ColumnValues("target_uri"))
		}
	})

	t.Run("json_columns_rows", func(t *testing.T) {
		raw := `{"columns":["op_id"],"rows":[["01ab"],["02cd"]]}`
		res, err := ParseQueryOutput(raw)
		if err != nil {
			t.Fatalf("json envelope parse failed: %v", err)
		}
		if !slices.Equal(res.ColumnValues("op_id"), []string{"01ab", "02cd"}) {
			t.Errorf("op_id = %#v", res.ColumnValues("op_id"))
		}
	})

	t.Run("tsv", func(t *testing.T) {
		raw := "context_id\tcontext_type\nctx-1\tAGENT.PROMPT\n"
		res, err := ParseQueryOutput(raw)
		if err != nil {
			t.Fatalf("tsv parse failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0][0] != "ctx-1" {
			t.Errorf("unexpected tsv: %#v", res)
		}
	})

	t.Run("dml", func(t *testing.T) {
		res, err := ParseQueryOutput("WARNING: license check\nStatement modified 7 rows\n")
		if err != nil {
			t.Fatalf("dml parse failed: %v", err)
		}
		if res.RowsAffected != 7 {
			t.Errorf("RowsAffected = %d, want 7", res.RowsAffected)
		}
	})

	t.Run("empty", func(t *testing.T) {
		res, err := ParseQueryOutput("\r\x1b[KWaiting for Server to respond...\r\x1b[K\n")
		if err != nil {
			t.Fatalf("empty parse failed: %v", err)
		}
		if len(res.Rows) != 0 || len(res.Columns) != 0 {
			t.Errorf("expected empty QueryResult, got %#v", res)
		}
	})
}

func TestParseDDLDescribeOutput(t *testing.T) {
	raw := "\r\x1b[K" +
		"CREATE TABLE CcProjects (\n  project_id STRING(MAX) NOT NULL,\n  note STRING(MAX) DEFAULT ('semi;colon')\n) PRIMARY KEY (project_id);\n\n" +
		"CREATE TABLE MetaEntities (\n  entity_uri STRING(MAX) NOT NULL\n) PRIMARY KEY (entity_uri);\n\n" +
		"CREATE OR REPLACE PROPERTY GRAPH JjServerMetadataGraph\n  NODE TABLES (CcProjects LABEL Project);\n\n" +
		"CREATE PROPERTY GRAPH MetaProvenanceGraph\n  NODE TABLES (MetaEntities LABEL Entity);\n"

	ddl := DDLResult{Statements: ParseDDLDescribeOutput(raw)}
	if len(ddl.Statements) != 4 {
		t.Fatalf("len(Statements) = %d, want 4 (%#v)", len(ddl.Statements), ddl.Statements)
	}
	if !ddl.HasTable("CcProjects") || !ddl.HasTable("MetaEntities") || ddl.HasTable("MissingTable") {
		t.Errorf("HasTable mismatch on %#v", ddl.Statements)
	}
	if !ddl.HasPropertyGraph("JjServerMetadataGraph") || !ddl.HasPropertyGraph("MetaProvenanceGraph") {
		t.Errorf("HasPropertyGraph failed")
	}
}

func TestEscapeSQLStringLiteral(t *testing.T) {
	got := EscapeSQLStringLiteral(`a'b\c` + "\n")
	want := `'a\'b\\c\n'`
	if got != want {
		t.Errorf("EscapeSQLStringLiteral = %s, want %s", got, want)
	}
	if !strings.HasPrefix(got, "'") || !strings.HasSuffix(got, "'") {
		t.Errorf("missing surrounding quotes: %s", got)
	}
}
