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

package main

import (
	"testing"

	"jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/broker"
)

func TestParseStartupConfigEnvVars(t *testing.T) {
	env := map[string]string{
		"BROKER_LISTEN_ADDR":             ":9095",
		"ORCHESTRATOR_MODE":              "substrate",
		"ACTOR_JWT_ISSUER":               "https://idp.ate-system.svc",
		"ACTOR_JWT_AUDIENCE":             "jj-server-subagents",
		"ACTOR_JWT_CA_CERT_PATH":         "/run/servicedns-ca/trust-bundle.pem",
		"SUBSTRATE_ENDPOINT":             "api.ate-system.svc.cluster.local:443",
		"SUBSTRATE_AGENT_ROUTER_URL":     "https://atenet-router.ate-system.svc",
		"SUBSTRATE_DEMO_AGENTD_PORT":     "8090",
		"SUBSTRATE_AGENT_ATESPACE":       "jj-server-agents",
		"SUBSTRATE_AGENT_TEMPLATE":       "demo-agent-agy",
		"BROKER_SERVICE_HOST":            "demo-subagent-broker.jj-server-system.svc.cluster.local",
		"BROKER_SERVICE_PORT":            "8095",
		"JJ_SERVER_HOST":                 "jj-server.jj-server-system.svc.cluster.local",
		"JJ_SERVER_PORT":                 "50051",
		"JJ_META_HOST":                   "jj-meta.jj-server-system.svc.cluster.local",
		"JJ_META_PORT":                   "50053",
		"DIRECT_GEMINI_HOST":             "gemini-proxy.internal",
		"DIRECT_GEMINI_PORT":             "8443",
		"BROKER_MAX_DEPTH":               "2",
		"BROKER_MAX_CHILDREN_PER_PARENT": "12",
		"BROKER_MAX_GLOBAL_ACTIVE":       "40",
		"BROKER_TEMPLATE_MEMORY_MB":      "2048",
		"BROKER_CHILD_TTL_SECONDS":       "900",
		"LLM_ROUTE":                      "direct-gemini",
		"GEMINI_API_KEY_CREDENTIAL_URI":  "secret://jj-server-agents/gemini-api-key",
	}

	cfg, err := parseStartupConfig(nil, func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("parseStartupConfig() unexpected error: %v", err)
	}
	if cfg.listenAddr != ":9095" {
		t.Errorf("listenAddr = %q, want %q", cfg.listenAddr, ":9095")
	}
	if cfg.maxDepth != broker.HardMaxDepth {
		t.Errorf("maxDepth = %d, want %d", cfg.maxDepth, broker.HardMaxDepth)
	}
	if cfg.maxChildrenPerParent != 12 || cfg.maxGlobalActive != 40 || cfg.templateMemoryMB != 2048 || cfg.childTTLSeconds != 900 {
		t.Errorf("limits = (%d, %d, %d, %d), want (12, 40, 2048, 900)", cfg.maxChildrenPerParent, cfg.maxGlobalActive, cfg.templateMemoryMB, cfg.childTTLSeconds)
	}
	if cfg.llmRoute != broker.LLMRouteDirectGemini {
		t.Errorf("llmRoute = %q, want %q", cfg.llmRoute, broker.LLMRouteDirectGemini)
	}
	if cfg.geminiAPIKeyCredentialURI != "secret://jj-server-agents/gemini-api-key" {
		t.Errorf("geminiAPIKeyCredentialURI = %q, want secret URI", cfg.geminiAPIKeyCredentialURI)
	}
	if cfg.defaultModel != "gemini-4-hydrogen" {
		t.Errorf("defaultModel = %q, want %q", cfg.defaultModel, "gemini-4-hydrogen")
	}
	if cfg.directGeminiHost != "gemini-proxy.internal" || cfg.directGeminiPort != 8443 {
		t.Errorf("directGemini = (%q, %d), want (%q, %d)", cfg.directGeminiHost, cfg.directGeminiPort, "gemini-proxy.internal", 8443)
	}
}

func TestParseStartupConfigZeroDepthAndInvalidValues(t *testing.T) {
	cfg, err := parseStartupConfig(nil, func(k string) string {
		if k == "BROKER_MAX_DEPTH" {
			return "0"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("parseStartupConfig(BROKER_MAX_DEPTH=0) unexpected error: %v", err)
	}
	if cfg.maxDepth != 0 {
		t.Errorf("parseStartupConfig(BROKER_MAX_DEPTH=0).maxDepth = %d, want 0", cfg.maxDepth)
	}
	if broker.DefaultTemplateMemoryMB != 1536 {
		t.Errorf("broker.DefaultTemplateMemoryMB = %d, want 1536", broker.DefaultTemplateMemoryMB)
	}
	if cfg.templateMemoryMB != broker.DefaultTemplateMemoryMB {
		t.Errorf("default templateMemoryMB = %d, want %d", cfg.templateMemoryMB, broker.DefaultTemplateMemoryMB)
	}
	if cfg.directGeminiHost != broker.DefaultDirectGeminiHost || cfg.directGeminiPort != broker.DefaultDirectGeminiPort {
		t.Errorf("default directGemini = (%q, %d), want (%q, %d)", cfg.directGeminiHost, cfg.directGeminiPort, broker.DefaultDirectGeminiHost, broker.DefaultDirectGeminiPort)
	}
	if cfg.llmRoute != broker.LLMRouteDirectGemini {
		t.Errorf("default llmRoute = %q, want %q", cfg.llmRoute, broker.LLMRouteDirectGemini)
	}
	if cfg.defaultModel != "gemini-4-hydrogen" {
		t.Errorf("default defaultModel = %q, want %q", cfg.defaultModel, "gemini-4-hydrogen")
	}
	if cfg.allowedSAs != "jj-server-system/seed" {
		t.Errorf("default allowedSAs = %q, want %q", cfg.allowedSAs, "jj-server-system/seed")
	}
	if cfg.brokerServiceHost != "demo-subagent-broker.jj-server-system.svc.cluster.local" {
		t.Errorf("default brokerServiceHost = %q, want %q", cfg.brokerServiceHost, "demo-subagent-broker.jj-server-system.svc.cluster.local")
	}
	if cfg.agentTemplate != "demo-agent-agy" {
		t.Errorf("default agentTemplate = %q, want %q", cfg.agentTemplate, "demo-agent-agy")
	}
	if cfg.agentdPort != 8090 {
		t.Errorf("default agentdPort = %d, want 8090", cfg.agentdPort)
	}

	invalidCases := []struct {
		name string
		key  string
		val  string
	}{
		{name: "max_depth_negative", key: "BROKER_MAX_DEPTH", val: "-1"},
		{name: "max_depth_above_hard_cap", key: "BROKER_MAX_DEPTH", val: "3"},
		{name: "max_depth_far_above_cap", key: "BROKER_MAX_DEPTH", val: "9"},
		{name: "template_memory_zero", key: "BROKER_TEMPLATE_MEMORY_MB", val: "0"},
		{name: "template_memory_negative", key: "BROKER_TEMPLATE_MEMORY_MB", val: "-512"},
		{name: "direct_gemini_port_zero", key: "DIRECT_GEMINI_PORT", val: "0"},
		{name: "direct_gemini_port_overflow", key: "DIRECT_GEMINI_PORT", val: "70000"},
		{name: "direct_gemini_port_non_int", key: "DIRECT_GEMINI_PORT", val: "abc"},
		{name: "removed_gateway_llm_route", key: "LLM_ROUTE", val: "gateway"},
		{name: "invalid_llm_route", key: "LLM_ROUTE", val: "bogus"},
		{name: "disallowed_exact_pro_default_model", key: "DEFAULT_MODEL", val: "pro"},
		{name: "disallowed_pro_default_model", key: "DEFAULT_MODEL", val: "gemini-2.5-pro"},
		{name: "disallowed_pro_agy_model", key: "AGY_MODEL", val: "PRO-preview"},
		{name: "raw_aiza_credential_uri", key: "GEMINI_API_KEY_CREDENTIAL_URI", val: "AIzaSyForbiddenKey123"},
		{name: "malformed_plain_credential_uri", key: "GEMINI_API_KEY_CREDENTIAL_URI", val: "not-a-uri"},
		{name: "invalid_orchestrator_mode", key: "ORCHESTRATOR_MODE", val: "nomad"},
		{name: "demo_agentd_port_zero", key: "SUBSTRATE_DEMO_AGENTD_PORT", val: "0"},
		{name: "demo_agentd_port_overflow", key: "SUBSTRATE_DEMO_AGENTD_PORT", val: "70000"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseStartupConfig(nil, func(k string) string {
				if k == tc.key {
					return tc.val
				}
				return ""
			}); err == nil {
				t.Errorf("parseStartupConfig(%s=%q) = nil error, want error", tc.key, tc.val)
			}
		})
	}
}
