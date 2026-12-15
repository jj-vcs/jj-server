# `jj-server-infra` Helm chart

Helm v3 chart for cluster-level platform manifests under `infra/`.

## Component and mode toggles

| Value | Default | Description |
| :--- | :--- | :--- |
| `orchestrator.mode` | `substrate` | `substrate` (WorkerPools and `ate-system` NetworkPolicies) or `k8s` (pure Kubernetes: omits WorkerPools and all `ate-system`/`ate.dev` references). |
| `pools.enabled` | `true` | Render JJ Server namespaces (`jj-server-agents`, `jj-server-build`, `jj-server-system`) and Substrate `WorkerPool` objects (`agents`, `builders` in `substrate` mode only). |
| `pools.agents.replicas` | `14` | `WorkerPool/agents` replica count (`50` for 1k-actor scale). |
| `netpol.enabled` | `true` | Render baseline `jj-server-system` and `jj-server-build` `NetworkPolicy` manifests. |

## Usage

```bash
# Default (Agent Substrate WorkerPools + NetworkPolicies):
helm template jj-server-infra deploy/charts/jj-server-infra

# Pure Kubernetes (zero WorkerPool / ate-system / ate.dev resources):
helm template jj-server-infra deploy/charts/jj-server-infra --set orchestrator.mode=k8s

# Component-only rendering (used by infra/{pools,netpol}/deploy_*.sh):
helm template jj-server-pools deploy/charts/jj-server-infra --set pools.enabled=true --set netpol.enabled=false
helm template jj-server-netpol deploy/charts/jj-server-infra --set pools.enabled=false --set netpol.enabled=true
```
