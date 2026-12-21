# Try jj-server on Google Cloud

## Summary

One command sets up a complete jj-server deployment in your own Google Cloud project, and one removes it:

```bash
deploy/gcp/tofu/up.sh --project YOUR_PROJECT --yes
deploy/gcp/tofu/down.sh --project YOUR_PROJECT
```

The server, jj-server, runs on a Compute Engine VM with no public IP. Repository metadata (commits, trees, operations, views) lives in [Cloud Spanner](https://cloud.google.com/spanner) and file contents live in [Cloud Storage](https://cloud.google.com/storage). You reach the server through an Identity-Aware Proxy (IAP) tunnel with a bearer token, using a jj client you build from this repository.

With `--platform gke` on the first run, the server runs on a private [GKE Autopilot](https://cloud.google.com/kubernetes-engine/docs/concepts/autopilot-overview) cluster instead, as two pods behind an internal Service, and you reach it with `kubectl port-forward` ([On GKE Autopilot](#on-gke-autopilot)). Everything else (Spanner, Cloud Storage, the token, the client, the smoke test) is the same.

With `--clients N`, `up.sh` also creates N client VMs in the server's network, on either platform, for running jj clients inside it ([Client VMs](#client-vms)).

This page covers the setup, a smoke test that checks it end to end, hands-on scenarios, and what the setup can and cannot do today. You pay for the resources while they exist ([Costs](#costs)).

## Before You Start

* A Google Cloud project with billing enabled, and an account that can create resources and grant IAM roles in it, such as a project Owner.
* A free quota of 2 vCPUs in the region (default `europe-west3`; choose another with `--region` on the first run). With `--platform gke`, allow 8: Autopilot sizes the nodes itself, and in test runs it put the pods on one 8-vCPU node, which counts against the region's CPU quota (you pay only for what the pods request). Each client VM (`--clients`) needs 2 more.
* On your machine:
  * the [gcloud CLI](https://cloud.google.com/sdk/docs/install), signed in twice: `gcloud auth login` for gcloud, and `gcloud auth application-default login` for OpenTofu;
  * [OpenTofu](https://opentofu.org/docs/intro/install/) 1.6 or later, or Terraform 1.5 or later;
  * a Rust toolchain from [rustup](https://rustup.rs) (this repository's [rust-toolchain.toml](../../../rust-toolchain.toml) selects the version) and a C compiler (`sudo apt-get install build-essential` on Debian and Ubuntu);
  * bash 4.4 or later (macOS ships 3.2: `brew install bash`), `git` and `openssl`;
  * for `--platform gke` only: `kubectl` and `gke-gcloud-auth-plugin` (`gcloud components install kubectl gke-gcloud-auth-plugin`; with gcloud from Google's apt or yum repository, the packages `kubectl` and `google-cloud-cli-gke-gcloud-auth-plugin`).

With [Nix](https://nixos.org/download/), one command gives a shell with all of the tools above:

```bash
nix develop ./deploy/gcp/tofu
```

Run every command on this page from the repository root.

## Build the jj Client

The client is jj with the `jj server` commands added, plus jj-server-daemon, a local cache that jj starts on its own when it sits next to jj. No prebuilt binaries are published, so build them; the first build takes several minutes.

```bash
cargo build --release -p cli -p jj-server-daemon
export PATH="$PWD/target/release:$PATH"
```

`jj` now refers to this build in the current terminal. Your own jj settings (`user.name`, `user.email`) apply to it.

## Set Up the Server

```bash
deploy/gcp/tofu/up.sh --project YOUR_PROJECT --yes
```

The first run takes 10 to 15 minutes, most of it building the server image (7 to 11 minutes in test runs). `up.sh` does six things. Running it again changes only what differs, reuses an image built earlier, and restarts the VM if its server is not running:

1. Enables the Service Usage, Resource Manager and Compute Engine APIs, and creates a versioned bucket `gs://YOUR_PROJECT-jj-gcp-tofu-state` for the OpenTofu state, in the setup's region. Later runs read the region from this bucket, so they need only `--project` (and `--prefix`, if you set one).
2. Applies the OpenTofu code (table below). The VM goes in the first zone of the region that is up, unless `--zone` names one.
3. Creates the Spanner tables from [server/sql/spanner_schema.sql](../../../server/sql/spanner_schema.sql).
4. Generates the bearer token with `openssl rand -hex 32` and stores it in Secret Manager, readable by the server and by everyone who has run `up.sh` for this setup. The token never enters OpenTofu state.
5. Builds the server image from this checkout with Cloud Build ([build-image.sh](build-image.sh)), unless an image is deployed or built already, or `--image` names one. `--image` takes only images in the setup's own repository (`REGION-docker.pkg.dev/YOUR_PROJECT/jj-gcp`), the only one the server may pull from. `--rebuild` builds again; the repository keeps the 3 newest images.
6. Creates the VM with that image and waits until its startup script reports that the server is running.

| File | Contents |
| --- | --- |
| [apis.tf](apis.tf) | Google APIs the setup uses |
| [network.tf](network.tf) | VPC, subnet with Private Google Access (and the pod and service ranges on GKE), IAP-only firewall rule (`--platform vm`) |
| [spanner.tf](spanner.tf) | Spanner instance and database |
| [storage.tf](storage.tf) | Blob bucket, build bucket, image repository |
| [accounts.tf](accounts.tf) | Server and build service accounts, token secret, every IAM grant |
| [vm.tf](vm.tf) | The VM and its [startup script](startup.sh.tftpl) (`--platform vm`) |
| [clients.tf](clients.tf) | Optional client VMs, their service account, firewall rules and Cloud NAT, their [startup script](client-startup.sh.tftpl), and on GKE the internal load balancers' reserved addresses (`--clients`) |
| [gke.tf](gke.tf) | The Autopilot cluster, its node account, and the server's Workload Identity grant (`--platform gke`) |
| [k8s.yaml.tmpl](k8s.yaml.tmpl) | The Kubernetes objects `up.sh` applies on GKE, with the client VMs' internal load balancers at the end |

All names start with `--prefix` (default `jj-gcp`), so several setups can share a project. A setup keeps the platform it was created with; for the other one, use another prefix. The commands on this page use the default names, such as `jj-gcp-server` (the VM) and `jj-gcp-auth-token`; `up.sh` prints the ones for your setup. `up.sh --help` lists the other options.

### On GKE Autopilot

```bash
deploy/gcp/tofu/up.sh --project YOUR_PROJECT --prefix jj-gke --platform gke --yes
```

The first run took about 22 minutes in test runs: 5 for the cluster, 7 to 11 for the image build, and a few more while Autopilot adds nodes for the first pods. Later runs need only `--project` and `--prefix`. Steps 1, 2, 4 and 5 are the same as on a VM; instead of steps 3 and 6, `up.sh`:

* applies the Kubernetes objects in [k8s.yaml.tmpl](k8s.yaml.tmpl) with kubectl, using its own kubeconfig under `deploy/gcp/tofu/.terraform/`, so your `~/.kube/config` stays as it is;
* runs a Job that applies the schema built into the image (the server with `MIGRATE_ONLY=true`) and waits for it before it changes the server. If the migration fails, `up.sh` prints the Job's logs and stops, and the running server stays as it was. Each image migrates once;
* deploys the server as two pods behind the ClusterIP Service `jj-server`, with a PodDisruptionBudget so that GKE moves them one at a time when it packs or upgrades its nodes, and waits until they are ready;
* has [Managed Service for Prometheus](https://cloud.google.com/stackdriver/docs/managed-prometheus) collect each pod's `/metrics` every 30 seconds, through the `PodMonitoring` object `jj-server` ([See the Metrics](#see-the-metrics));
* deploys Grafana with the jj-server dashboard, one pod behind the ClusterIP Service `grafana`, and waits until it is ready ([See the Dashboard](#see-the-dashboard));
* deploys an OpenTelemetry Collector, one pod behind the ClusterIP Service `otel-collector`, which writes the server's spans to Cloud Trace, and waits until it is ready ([See the Traces](#see-the-traces));
* with client VMs (`--clients`), also creates the Services `jj-server-internal` and `otel-collector-internal`, internal load balancers for them to the server and to the OpenTelemetry Collector, and waits until they have their addresses ([Client VMs](#client-vms)).

The pods reach Spanner and Cloud Storage as the server's service account through [Workload Identity](https://cloud.google.com/kubernetes-engine/docs/concepts/workload-identity), with no service account keys. They read the token from Secret Manager through GKE's [Secret Manager add-on](https://cloud.google.com/secret-manager/docs/secret-manager-managed-csi-component), so it is never stored in a Kubernetes Secret or in the OpenTofu state. The cluster has private nodes and a public control plane endpoint that needs Google credentials and Kubernetes permissions.

### Client VMs

```bash
deploy/gcp/tofu/up.sh --project YOUR_PROJECT --prefix demo3 --clients 2 --yes
```

`--clients N` adds N Ubuntu 24.04 VMs in the server's VPC, `demo3-client-a`, `demo3-client-b` and so on, to run jj clients and FUSE mounts inside the VPC instead of through the tunnel or a port-forward. They work on both platforms, and they are ordinary Compute Engine VMs on GKE too, outside the cluster. Later runs keep the number found in the OpenTofu state, and `--clients 0` deletes them. After a run that failed before it created every client, pass `--clients N` again: a plain run keeps only the clients in the state. A setup created or updated without the option gets no client resources. An existing setup gets its clients on a later run, `up.sh --project YOUR_PROJECT --prefix demo3 --clients 2`, which adds them and leaves the server, and on GKE the cluster, as they are. Each client gets:

* **Machine:** `e2-standard-2` with a 30 GB `pd-balanced` disk, no public IP, in the server's zone (on GKE, the region's first zone, or `--zone`) and VPC, in a subnet of its own (`demo3-client-subnet`, 10.20.1.0/24). To change them, set `TF_VAR_client_machine_type` or `TF_VAR_client_disk_size_gb` on every `up.sh` run.
* **Access:** SSH through IAP with OS Login. `up.sh` prints the `gcloud compute ssh ... --tunnel-through-iap` command of each client. A user needs, in the project, the IAP-secured Tunnel User and Compute OS Admin Login roles (the latter gives sudo), and the Service Account User role on the `demo3-client` service account.
* **Network:** a firewall rule lets IAP reach port 22 on the clients. Cloud NAT gives the client subnet, and only that subnet, outbound internet access for package installs; the server VM or the GKE nodes keep having none. Nothing accepts connections from the internet. How the clients reach port 8080 depends on the platform:
  * **On a VM:** at the server's internal DNS name (`demo3-server.ZONE.c.YOUR_PROJECT.internal`). A firewall rule lets the client service account reach the server's port 8080 and nothing else on the server.
  * **On GKE:** the `jj-server` Service is a ClusterIP, which only the cluster reaches, so `up.sh` adds a second Service, `jj-server-internal`, of type LoadBalancer with `networking.gke.io/load-balancer-type: "Internal"`. GKE builds an [internal passthrough Network Load Balancer](https://cloud.google.com/kubernetes-engine/docs/how-to/internal-load-balancing) for it on an internal address that OpenTofu reserves in the cluster's subnet (`demo3-server-internal`), on port 8080, sent on to the pods. `loadBalancerSourceRanges` admits the client subnet only, and GKE creates the VPC firewall rules for that and for the load balancer's health checks itself, so OpenTofu adds none. The load balancer has no external address. `up.sh` prints the address; `kubectl port-forward` keeps working as before. `--clients 0` deletes the Service, and with it the load balancer, before OpenTofu releases the address; without `--yes` it asks first, since the clients lose the server from then on. A second Service, `otel-collector-internal`, does the same on port 4318 for the OpenTelemetry Collector, on a second reserved address (`PREFIX-otel-internal`), and the clients' `/etc/jj-demo/trace`, which turns tracing on in a shell, names it ([See the Traces](#see-the-traces)).
* **Service account:** `demo3-client`, which may read the token secret and write logs, and nothing else. On GKE, anyone on a client VM can also send spans to the OpenTelemetry Collector, which takes them without authentication and writes them to the project's Cloud Trace ([why](#see-the-traces)).
* **Startup script** ([client-startup.sh.tftpl](client-startup.sh.tftpl)), run on every boot: writes `/etc/jj-demo/env` with `JJ_SERVER_URL` (the variable jj-server-thin reads): on a VM, the server's internal DNS name, which stays the same when a new image replaces the server VM; on GKE, the load balancer's reserved address, which stays the same across new images and pod restarts; adds `jj-demo-token`, which prints the bearer token; and creates `/opt/jj-demo/bin`, which login shells have on `PATH` along with `SERVER` and `JJ_SERVER_URL`. On GKE it also writes `/etc/jj-demo/trace`, which a shell sources to turn tracing on ([See the Traces](#see-the-traces)). On the first boot it installs fuse3, curl, jq and tmux if the image lacks them, and asciinema if it is available (it is optional, so an apt failure there is only logged); later boots skip both. Ubuntu already lets every user mount with FUSE. The env file appears about a minute after boot. The token is never written to disk.

The startup script installs no jj binaries. Copy binaries built for x86-64 Linux (glibc 2.39 or older) yourself:

```bash
gcloud compute scp --tunnel-through-iap --zone=ZONE --project=YOUR_PROJECT \
  target/release/jj target/release/jj-server-daemon demo3-client-a:/tmp/
gcloud compute ssh demo3-client-a --tunnel-through-iap --zone=ZONE --project=YOUR_PROJECT \
  --command='sudo install -m 0755 /tmp/jj /tmp/jj-server-daemon /opt/jj-demo/bin/'
```

Then, on the client:

```bash
export JJ_SERVER_CLIENT_AUTH_TOKEN="$(jj-demo-token)"
export JJ_SERVER_CLIENT_AUTH_ORIGINS="$SERVER"   # send the token only to this server
jj server clone --server "$SERVER" hello-repo ~/ws
```

While recording a terminal (asciinema), keep the token off the screen: running `jj-demo-token` on its own, or `env`, prints it into the recording.

`up.sh --stop` stops the client VMs along with the server (on GKE, along with scaling it to 0 pods); their disks, and the binaries on them, stay. On GKE the internal load balancers stay too. `down.sh` deletes them all; on GKE it deletes the `jj-server-internal` and `otel-collector-internal` Services first, which deletes the load balancers, and then the rest. If the cluster cannot be reached, `down.sh` warns and goes on; if a forwarding rule then keeps the address in use, delete that rule by hand and run `down.sh` again.

## Connect

Open the tunnel in one terminal and leave it running (`up.sh` prints this command with your zone):

```bash
gcloud compute start-iap-tunnel jj-gcp-server 8080 --local-host-port=127.0.0.1:8080 \
  --zone=europe-west3-a --project=YOUR_PROJECT
```

In a second terminal, give the client the server address and token:

```bash
export SERVER=http://127.0.0.1:8080
export JJ_SERVER_CLIENT_AUTH_TOKEN="$(gcloud secrets versions access latest --secret=jj-gcp-auth-token --project=YOUR_PROJECT)"
export JJ_SERVER_CLIENT_AUTH_ORIGINS="$SERVER"   # send the token only to this server
export JJ_SERVER_USE_DAEMON=0
```

On GKE, instead of the tunnel, point kubectl at the cluster once, then forward the port in the first terminal and leave it running (`up.sh` prints both commands):

```bash
gcloud container clusters get-credentials jj-gke --region=europe-west3 --project=YOUR_PROJECT
kubectl --context=gke_YOUR_PROJECT_europe-west3_jj-gke --namespace=jj-gke port-forward service/jj-server 8080:8080
```

Use the token secret of that prefix, `jj-gke-auth-token`. You need the Kubernetes Engine Developer role (or one with port-forward rights) in the project. That role is broader than what a teammate needs on a VM: it also allows running commands in the pods (`kubectl exec`), and so reading the token and acting as the server's service account. For a teammate who only connects, the Kubernetes Engine Cluster Viewer role (to fetch the cluster's credentials) and a Role in the setup's namespace that allows `get` on services, `get`, `list` and `watch` on pods, and `create` on `pods/portforward` are enough.

`JJ_SERVER_USE_DAEMON=0` connects jj directly to the server; [Share a Local Cache](#share-a-local-cache-between-two-clients) turns the cache on.

To let a teammate read the token, run `up.sh` once more with `--token-reader user:THEIR_EMAIL` (repeatable); earlier readers keep their access. To open the tunnel they also need, in the project, the IAP-secured Tunnel User role and permission to view the VM (such as Compute Viewer).

To replace the token, add a new version and restart the VM, which reads the token when it boots:

```bash
openssl rand -hex 32 | gcloud secrets versions add jj-gcp-auth-token --project=YOUR_PROJECT --data-file=-
gcloud compute instances reset jj-gcp-server --zone=ZONE --project=YOUR_PROJECT
```

On GKE, the pods read the token when they start, so restart them instead of the VM:

```bash
kubectl --context=gke_YOUR_PROJECT_europe-west3_jj-gke --namespace=jj-gke rollout restart deployment/jj-server
```

## Check That It Works: the Smoke Test

```bash
cargo xtask smoke --server "$SERVER" --jj-bin target/release/jj
```

The smoke test creates a new repository on the server and runs six steps against it, printing one line per step and `Smoke verification PASSED` at the end (about 30 seconds through the tunnel in a test run):

1. Creates the repository and a workspace.
2. Commits a first version of a small project.
3. Commits a second version that adds a 4.5 MiB file, which is streamed to Cloud Storage.
4. Clones the repository into a second workspace and checks the files on disk.
5. Checks out the first version, then the second, and resolves an operation by a short id prefix.
6. Exports the repository to Git, imports it again, and checks that commit ids and trees match exactly.

It leaves the repository on the server. Without `--jj-bin`, it builds a debug `jj` first.

## Try It

These scenarios assume the two terminals from [Connect](#connect).

### Share a Repository Between Two Workspaces

```bash
jj server init --server "$SERVER" --create --repo-id hello-repo ~/jj-server-demo/ws1
cd ~/jj-server-demo/ws1
echo 'hello jj-server' > README.txt
jj describe -m "add greeting"
jj new
jj server clone --server "$SERVER" hello-repo ~/jj-server-demo/ws2
cd ~/jj-server-demo/ws2
jj log
jj server workspace list
```

The second workspace sees the first one's commit without any copy or push. Each workspace is a normal jj working copy: `jj status`, `jj diff`, `jj rebase`, `jj op log` and `jj undo` behave as usual. A commit made in either workspace appears in the other on its next jj command.

### Import a Git Repository and Export It Back

```bash
git clone https://github.com/jj-vcs/jj.git ~/jj-server-demo/jj-source
jj server import-git --git-dir ~/jj-server-demo/jj-source --server "$SERVER" --repo-id jj-main --create
jj server clone --server "$SERVER" jj-main ~/jj-server-demo/jj-ws
jj -R ~/jj-server-demo/jj-ws log -r 'main | main-'
```

Every local branch becomes a bookmark, commit ids stay the Git SHA-1s, and change ids are derived from them, so importing the same repository twice gives the same ids. Symlinks are kept, and submodules are kept as Git submodule entries. For jj's own repository (about 12,400 commits) the import took 33 minutes with the client on a VM in the same region as the server, in a separate test. Expect it to take longer through the tunnel: the importer uploads one object per request.

To get a Git repository back:

```bash
jj server export-git --server "$SERVER" --repo-id jj-main --git-dir ~/jj-server-demo/jj-export --bare
git -C ~/jj-server-demo/jj-export log --oneline -3 main
```

The export reads one object per request as well: for the same repository it took about 1.5 hours in the same test.

### Share a Local Cache Between Two Clients

jj-server-daemon keeps the immutable objects it has fetched (commits, trees, files) in memory and on disk, and passes every write straight to the server. Two clients on one machine share it:

```bash
export JJ_SERVER_USE_DAEMON=1
jj server daemon start --upstream "$SERVER"
jj server clone --server "$SERVER" jj-main ~/jj-server-demo/client-a      # objects come from the server
jj server daemon status                                      # mostly misses
jj server clone --server "$SERVER" jj-main ~/jj-server-demo/client-b      # objects come from the cache
jj server daemon status                                      # hits for the second clone
jj server daemon stop
export JJ_SERVER_USE_DAEMON=0
```

For jj's repository, the first clone took about 60 seconds through the tunnel and the second about 5 seconds. The daemon listens on a Unix socket under `$XDG_RUNTIME_DIR`; if that path is longer than about 100 characters the daemon cannot start and jj connects to the server directly.

### See Where the Data Lives

```bash
gcloud spanner databases execute-sql jj-server --instance=jj-gcp --project=YOUR_PROJECT \
  --sql='SELECT COUNT(*) AS files, SUM(ContentSize) AS bytes FROM Blobs'
gcloud storage ls gs://YOUR_PROJECT-jj-gcp-blobs/blobs/ | head
```

Spanner has one row per distinct file content, with its size and location; the bytes are objects in the bucket, named `blobs/<first 2 hex>/<next 2 hex>/<Git blob id>`. The only file content kept in Spanner is the empty file.

### See the Metrics

On GKE, each server pod serves [its metrics](../../../docs/observability.md) on port 50052, and Managed Service for Prometheus stores the `jj_server_*` series in Cloud Monitoring. Query them in the console under Monitoring, Metrics Explorer, with PromQL, for example `sum(rate(jj_server_commits_total[5m]))`. The series appear a minute or two after the pods start. Each pod counts from zero, so sum over pods.

To read one pod's JSON views:

```bash
kubectl --context=gke_YOUR_PROJECT_europe-west3_jj-gke --namespace=jj-gke port-forward \
  "$(kubectl --context=gke_YOUR_PROJECT_europe-west3_jj-gke --namespace=jj-gke get pods -l app=jj-server -o name | head -1)" 50052:50052
curl -s http://127.0.0.1:50052/statz
```

The port-forward goes to a pod, since the `jj-server` Service does not expose port 50052. It needs the same rights as the one in [Connect](#connect).

The VM setup starts the server without a metrics port.

### See the Dashboard

On GKE, `up.sh` also runs Grafana with the dashboard [deploy/grafana/jj-server.json](../../grafana/jj-server.json): requests per second, latency percentiles, panics, requests, latency and errors by RPC method, calls in flight, authentication rejections, workspace phases, store calls and their latency by backend and method, commits, active workspaces, transaction retries, op heads reconciliation, and the blob store. Grafana has no public address. Point kubectl at the cluster once (`up.sh` already did that for whoever ran it), forward a local port to Grafana and leave that command running, and sign in as `admin` with the password `up.sh` generated in Secret Manager:

```bash
gcloud container clusters get-credentials jj-gke --region=europe-west3 --project=YOUR_PROJECT
kubectl --context=gke_YOUR_PROJECT_europe-west3_jj-gke --namespace=jj-gke port-forward service/grafana 3000:3000
gcloud secrets versions access latest --secret=jj-gke-grafana-admin --project=YOUR_PROJECT
```

Then open http://127.0.0.1:3000 and the dashboard jj-server. If another program uses port 3000 on your machine, forward another local port instead, such as `3300:3000`, and open that one. The dashboard's Namespace list starts on this setup and offers every setup in the project that reports metrics. Panels fill a minute or two after the first requests; run [the smoke test](#check-that-it-works-the-smoke-test) to see them move. The blob store panels stay empty or at 0 with the default flags ([docs/observability.md](../../../docs/observability.md#metrics-that-stay-at-zero)).

A teammate who did not run `up.sh` needs two grants from whoever did. To read the password, run `up.sh` once more with `--token-reader user:THEIR_EMAIL`; this also lets them read the bearer token ([Connect](#connect)). To forward the port, they need the Kubernetes Engine Cluster Viewer role in the project and port-forward rights in the setup's namespace, the same as for connecting a client to the server on GKE ([Connect](#connect) lists them). Then they run the three commands above.

How it fits together:

* Grafana keeps no state. The data source and the dashboard come from ConfigMaps on every start, so changes made in its UI are lost when the pod restarts; change the JSON file and run `up.sh` instead, and Grafana picks it up within about two minutes. A change to the data source in [k8s.yaml.tmpl](k8s.yaml.tmpl) restarts Grafana's pod.
* Grafana has no Google credential. Its pod runs Google's [Prometheus frontend proxy](https://cloud.google.com/stackdriver/docs/managed-prometheus/query-api-ui) next to it, which forwards each query to Managed Service for Prometheus as the account `PREFIX-grafana` through Workload Identity. That account may read every metric in the project (`roles/monitoring.viewer`), and the proxy listens on the pod's loopback only. Whoever may read the admin password (the token readers) and port-forward to Grafana can query all of them, and can add data sources. Google recommends its data source syncer instead for new setups; it would need a Grafana service account token, a job that refreshes Grafana's Google token every few minutes, and a disk for Grafana's database.
* The nodes cannot reach Docker Hub, so they pull Grafana through the remote Artifact Registry repository `PREFIX-docker-hub`, which caches it.
* The admin password is in Secret Manager, which GKE's Secret Manager add-on mounts into the pod, like the bearer token. Anonymous access and sign-up are off, and no Service outside the cluster exposes Grafana.

### See the Traces

On GKE, the server pods send their spans over OTLP/HTTP (`OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318`) to an [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/) in the cluster, which writes them to [Cloud Trace](https://cloud.google.com/trace/docs). Open the [trace list](https://console.cloud.google.com/traces/list) of the project (`up.sh` prints the link); a trace that starts in a jj client that sends its trace context continues through the server's request spans. The server starts no trace of its own (`OTEL_TRACES_SAMPLER=parentbased_always_off`): a request without a sampled trace context, such as a health check, leaves no span. A server built without span export ignores both variables.

On GKE, the client VMs are set up for builds of jj, jj-daemon and jjfsd that export spans; this repository's `jj` and `jj-server-daemon` export none. Tracing is off there by default. To turn it on in a shell:

```bash
. /etc/jj-demo/trace
```

This affects only what is started from that shell afterwards, so restart a jj-daemon and jjfsd that are already running from it too; without their spans, a trace has gaps. It sets `OTEL_EXPORTER_OTLP_ENDPOINT` to the collector's internal load balancer, and `OTEL_TRACES_SAMPLER=parentbased_always_off`, so that jj-daemon and jjfsd only continue a jj command's trace; the jj build must ignore that variable and start a trace for each command. Each traced jj command sends its span before it exits and waits up to half a second for the collector to take it, so leave tracing off when you time commands. `unset OTEL_EXPORTER_OTLP_ENDPOINT` turns it off again for what the shell starts from then on. A client that booted before this file was added gets it at its next boot.

The collector takes spans without authentication, by choice. Anyone on a client VM can write spans to the project's Cloud Trace, under any service name and trace id, with no rate limit, so don't take the traces as proof of who did what. The setup is for demos and tests: the collector's load balancer admits the client subnet only, its account may only write traces, and a token on each client would add a secret to hand out without keeping its users from writing false spans.

To send spans from your machine, for example from a jj client, jj-daemon or jjfsd that export them, forward a local port to the collector and point them at it:

```sh
kubectl --context=gke_YOUR_PROJECT_europe-west3_jj-gke --namespace=jj-gke port-forward service/otel-collector 4318:4318
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
```

How it fits together:

* The collector has no Google credential. It writes as the account `PREFIX-otel` through Workload Identity, which may only write traces (`roles/cloudtrace.agent`).
* It keeps nothing: spans it has not written when its pod stops are lost. It accepts traces only, over OTLP/HTTP; each component decides which spans it exports, and the collector forwards what it gets.
* It takes spans without authentication from anything in the cluster, or through a port-forward to it. With client VMs, it takes them from those too, through its internal load balancer; nothing else exposes it.
* It pulls its image (`otel/opentelemetry-collector-contrib`, which has the Cloud Trace exporter) through `PREFIX-docker-hub`, like Grafana. A change to its configuration in [k8s.yaml.tmpl](k8s.yaml.tmpl) restarts its pod.

## What Works Today, and Its Limits

The setup runs jj-server as it is on `main`; the [project status](../../../README.md#project-status) applies.

Works:

* **Shared repositories:** any number of workspaces, on any machines that can open the tunnel, work on one repository with ordinary jj commands, with no `.git` or `.jj` history on disk.
* **Concurrent writers:** two clients that commit at the same time both succeed; the server keeps both operation heads and merges them. `cargo test -p cli --test test_two_writer_race` shows this on a local server.
* **Git in and out:** import keeps Git commit ids, branches, symlinks and submodule entries; export recreates the Git repository.
* **Local cache:** jj-server-daemon serves repeated reads from memory and disk.

Limits:

* **No virtual file system yet:** every workspace is a full checkout. On-demand checkouts are the work of the companion project [jj-vfs](https://github.com/jj-vcs/jj-vfs).
* **One token for everyone:** anyone with the bearer token can read and write every repository on the server.
* **Plaintext gRPC behind IAP or kubectl:** the IAP tunnel and `kubectl port-forward` encrypt traffic; this deployment does not turn on the server's own TLS (`--tls-cert`), so keep port 8080 closed to the internet (the firewall rule does on a VM; on GKE the Services have no external address). Client VMs (`--clients`) talk to the server over the VPC without the tunnel, so their requests, bearer token included, cross the VPC as plaintext HTTP/2.
* **Slow bulk transfer:** import and export send one object per request, and a second import uploads everything again.
* **Git tags are not imported.**
* **One region, files up to 512 MiB each.**
* **No upgrade path:** the wire protocol and schema can change between versions without a migration; start a new setup for a new version.

## Costs

These parts bill while they exist: the Spanner instance (100 processing units, by the hour) and the backups Spanner keeps of its database, the VM (`e2-standard-2`, by the hour while running) and its 20 GB disk, stored objects, and Cloud Build minutes for each image build. With `--clients N`, each client VM (`e2-standard-2`, by the hour while running) and its 30 GB disk bill too, and so does Cloud NAT (by the hour for each VM that uses it, and by the GB it carries). On GKE, the clients' two internal load balancers (to the server and to the OpenTelemetry Collector) each add a forwarding rule, billed by the hour, and a charge for the data they process. On GKE, the cluster's management fee (a monthly free tier covers one cluster per billing account) and the pods' requested CPU, memory and disk replace the VM. Managed Service for Prometheus bills per sample it ingests, one per series every 30 seconds. An idle pod has about 700 series, most of them RPC status counters at 0; one under load has up to about 2,500, as latency histograms appear for the RPC methods and store calls in use. With two pods that is some 120 to 430 million samples a month, and none while `--stop` keeps the server at 0 pods. Grafana's pod bills for its requested CPU and memory (0.15 vCPU and 576 MiB) while it runs, and so does the OpenTelemetry Collector's (0.1 vCPU and 256 MiB); `--stop` scales both to 0 too. Cloud Trace bills per span it ingests beyond a monthly free allotment; the server traces only requests that arrive in a sampled trace, such as a jj command's, including those that then fail authentication. Check current prices for your region with the [Google Cloud pricing calculator](https://cloud.google.com/products/calculator).

* **Stop the VM:** `deploy/gcp/tofu/up.sh --project YOUR_PROJECT --stop`, and start it again with `up.sh`. The client VMs stop and start with it. Spanner and the disks keep billing. On GKE, `--stop` scales the server, Grafana and the OpenTelemetry Collector to 0 pods and stops the client VMs; the cluster and the clients' internal load balancers stay, and they and Spanner keep billing.
* **Stop all costs:** `deploy/gcp/tofu/down.sh --project YOUR_PROJECT`. It deletes the Spanner database (with the backups Spanner takes of it daily) and the blob bucket with their data, after you type the prefix to confirm. It also works after an `up.sh` run that failed partway. The enabled APIs and the state bucket stay; `down.sh` prints how to delete the bucket, which holds only the OpenTofu state.

While the setup exists, the database has drop protection (gcloud, the console and OpenTofu all refuse to delete it), the Spanner instance cannot be deleted while it has backups, the blob bucket cannot be deleted with objects in it, and deleted objects stay recoverable for 7 days. `down.sh` turns these off before it deletes, so nothing stays billed afterwards.

## Relation to cargo xtask up gce

`cargo xtask up gce` ([docs/google-cloud.md](../../../docs/google-cloud.md)) deploys the same server shape as `--platform vm`: Container-Optimized OS, Spanner, Cloud Storage, token in Secret Manager, IAP tunnel. The two stay side by side:

| | `up.sh` (OpenTofu) | `cargo xtask up gce` |
| --- | --- | --- |
| **Needs** | gcloud, OpenTofu | gcloud, Rust toolchain |
| **Re-running** | Applies only the differences, reuses a built image, restarts a VM whose server is not running | Checks each resource before creating it |
| **Network** | Its own VPC | The project's `default` VPC |
| **Image build** | Its own build account and bucket, `e2-highcpu-8` | The project's default Cloud Build account, which needs manual grants |
| **Extras** | None | Second region (`--peer-region`), public IP (`--gce-public-ip`), opens the tunnel, records state for `cargo xtask smoke` and `cargo xtask down` |
| **Targets** | Compute Engine, or GKE Autopilot with `--platform gke` | Compute Engine, Cloud Run and GKE |

xtask stays the developer tool for every target, including the multi-region and public-IP setups this directory does not cover. This directory is the shortest path to a working server in your own project.
