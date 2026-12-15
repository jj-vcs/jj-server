# Spanner Omni on GKE (`deploy/spanner-omni/`)

This directory configures a 3-node single-zone Spanner Omni cluster on GKE for
JJ Server Spanner Graph (`storage.datastore=spanner-graph`) and Spanner
PostgreSQL (`storage.datastore=spanner-postgres`) deployments.

## Topology and Sizing

`values-gke-3node.yaml` deploys the official Spanner Omni OCI Helm chart with
these settings:

Setting          | Value
:--------------- | :----
OCI chart        | `oci://us-docker.pkg.dev/spanner-omni/charts/spanner-omni` (`--version 2.0.0`)
Server image     | `us-docker.pkg.dev/spanner-omni/images/spanner-omni-server:2026.r5.2`
Platform         | `global.platform: gke`, `global.insecureMode: true`
Zone and servers | `us-central1-a` (`shortName: a`), `replicasPerZone: 3`, `rootServersPerZone: 3`
Compute per pod  | `4` CPU, `16Gi` RAM
Storage per pod  | `100Gi` `premium-rwo` (data) and `20Gi` `standard-rwo` (logs)
Service exposure | `ClusterIP` on port `15000` (gRPC) and `15012`, Spanner Omni UI disabled (`console.enabled: false`)
Monitoring       | `monitoring.enabled: false`
Upgrade hook     | `skipPrepareUpgrade: false` (never override to `true`)

Chart version `2.0.0` defaults `appVersion` to `2026.r4-lts.3`, so
`values-gke-3node.yaml` pins `image.tag: "2026.r5.2"` explicitly to enable ISO
GQL and Spanner Graph property graphs.

## Install and Create the `jjserver` Database

Preview the installation commands offline first:

```bash
./deploy/spanner-omni/install.sh --dry-run
```

Run the live installation with standard Helm v3.14+ (OCI chart pull and
`helm upgrade --install` support):

```bash
SPANNER_OMNI_ALLOW_LIVE=1 ./deploy/spanner-omni/install.sh
```

Note that template-only Helm v3 builds omit `helm upgrade` and OCI pulls. On
machines with only a template-only Helm binary, run `helm upgrade --install`
from a workstation or an in-cluster Helm runner job using standard Helm v3.14+.

Fresh installs with `replicasPerZone: 3` and `rootServersPerZone: 3` create
StatefulSet `spanner-a-rt` (`spanner-a-rt-0`, `spanner-a-rt-1`,
`spanner-a-rt-2`) and `spanner-bootstrap-job` in namespace `spanner-ns`. Select
pods by label `-l app.kubernetes.io/component=spanner`.

## Connect JJ Server

The cluster-internal plaintext gRPC endpoint and database URI are:

-   Endpoint: `http://spanner.spanner-ns.svc.cluster.local:15000`
-   Database URI: `instances/default/databases/jjserver`
-   `jj-server` property graph: `JjServerMetadataGraph`
-   `jj-meta` property graph: `MetaProvenanceGraph`

Deploy JJ Server against Spanner Graph:

```bash
helm template jj-server deploy/charts/jj-server --include-crds \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set storage.datastore=spanner-graph \
  --set storage.spanner.endpoint=http://spanner.spanner-ns.svc.cluster.local:15000 \
  --set storage.spanner.database=instances/default/databases/jjserver \
  | kubectl apply -f -
```

## Spanner CLI Commands (`2026.r5.2`)

Run DDL and ISO GQL queries inside `spanner-a-rt-0` with
`/google/spanner/bin/spanner`:

```bash
# Create the GoogleSQL database
kubectl -n spanner-ns exec spanner-a-rt-0 -- \
  /google/spanner/bin/spanner --suppress-license-warning \
  databases create jjserver --database-dialect=GOOGLE_STANDARD_SQL

# Apply a multi-statement SDL schema file
kubectl -n spanner-ns exec spanner-a-rt-0 -- \
  /google/spanner/bin/spanner --suppress-license-warning \
  databases ddl update jjserver --ddl-file=/tmp/schema.sdl

# Inspect current DDL (tables, interleaved tables, and property graphs)
kubectl -n spanner-ns exec spanner-a-rt-0 -- \
  /google/spanner/bin/spanner --suppress-license-warning \
  databases ddl describe jjserver

# Run an ISO GQL query against JjServerMetadataGraph
kubectl -n spanner-ns exec spanner-a-rt-0 -- \
  /google/spanner/bin/spanner --suppress-license-warning \
  databases execute-sql jjserver \
  --sql="GRAPH JjServerMetadataGraph MATCH (c:Commit)-[:PARENT]->(p:Commit) RETURN c.project_id, TO_HEX(c.commit_id), TO_HEX(p.commit_id) LIMIT 5"
```

The `2026.r5.2` server requires multiplexed Spanner sessions
(`Session.multiplexed = true`) on `google.spanner.v1.Spanner/CreateSession`.
