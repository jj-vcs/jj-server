# Running jj-server on Kubernetes

## Summary

The Helm chart in [deploy/helm/jj-server](../deploy/helm/jj-server/) runs one jj-server replica on a Kubernetes cluster. Metadata (SQLite) and file contents live on a PersistentVolumeClaim, clients authenticate with a bearer token that the chart generates into a Secret, and a ClusterIP Service serves gRPC on port 8080. The pod meets the `restricted` Pod Security Standard.

The steps below start it on a local [kind](https://kind.sigs.k8s.io/) cluster, open a client next to it, and then cover settings, Podman, and other clusters. You need Docker or Podman, kind, [kubectl](https://kubernetes.io/docs/tasks/tools/), and [Helm](https://helm.sh/docs/intro/install/) 3 or later.

## Start the Server

Run these commands from a checkout of this repository:

```bash
docker build --target server -t localhost/jj-server:local .
kind create cluster && kind load docker-image localhost/jj-server:local
helm install jj-server deploy/helm/jj-server --wait
```

The first command compiles the server inside a container, which takes several minutes. With the release name `jj-server`, the chart creates the `jj-server` Deployment and Service, the `jj-server-data` PersistentVolumeClaim, and the `jj-server-auth` Secret. `helm upgrade` keeps the generated token. After rebuilding and loading a new `localhost/jj-server:local` image, run `kubectl rollout restart deployment/jj-server` to pick it up; because the `:local` tag does not change, `helm upgrade` alone leaves the old pod running.

## Connect a Client

The client image holds the jj client with the `jj server` commands. Build it, load it, and open a shell in a client pod that reaches the server by its service name:

```bash
docker build --target cli -t localhost/jj-server-cli:local .
kind load docker-image localhost/jj-server-cli:local

export JJ_SERVER_CLIENT_AUTH_TOKEN="$(kubectl get secret jj-server-auth -o jsonpath='{.data.tokens}' | base64 --decode | head -n 1)"
kubectl run jj --rm -it --restart=Never --image=localhost/jj-server-cli:local \
  --env=SERVER=http://jj-server:8080 --env="JJ_SERVER_CLIENT_AUTH_TOKEN=$JJ_SERVER_CLIENT_AUTH_TOKEN" \
  --env=JJ_SERVER_CLIENT_AUTH_ORIGINS=http://jj-server:8080 \
  --command -- bash
```

`JJ_SERVER_CLIENT_AUTH_ORIGINS` names the servers the client may send the token to. The service has no TLS and is not on the client's own machine, so without it the client refuses to send the token.

`SERVER` and the token are set in that shell, so [Your First Remote Repository](../README.md#your-first-remote-repository) works as written, except that the client image sets `JJ_SERVER_USE_DAEMON=0` so short-lived pods connect directly to jj-server. Pass `--env=JJ_SERVER_USE_DAEMON=1` to `kubectl run` (or export `JJ_SERVER_USE_DAEMON=1` inside the pod) to use the bundled jj-server-daemon. Every client pod you start this way sees the same repositories; give a second one another name, such as `kubectl run jj2 ...`.

To use a jj on your own machine instead, build it with the `cargo build` and `export PATH` lines from [With Rust](../README.md#with-rust) (skip `cargo xtask up`, which starts a separate local server on port 8080); on the host, jj routes through the local caching daemon, jj-server-daemon, by default. Then export the token and forward the service to a free local port. The forward stops when the pod is replaced, so rerun it after a restart or upgrade:

```bash
export JJ_SERVER_CLIENT_AUTH_TOKEN="$(kubectl get secret jj-server-auth -o jsonpath='{.data.tokens}' | base64 --decode | head -n 1)"
kubectl port-forward --address 127.0.0.1 service/jj-server 18080:8080 >/dev/null &
export SERVER=http://127.0.0.1:18080
export JJ_SERVER_CLIENT_AUTH_ORIGINS="$SERVER"   # send the token only to this server
```

The client pod above carries the token in its pod spec, where anyone who can read pods in the namespace can see it. On a shared cluster, give each client a dedicated single-token Secret created without a trailing newline, for example `kubectl create secret generic jj-client-token --from-literal=token=...`, and set `JJ_SERVER_CLIENT_AUTH_TOKEN` in a client pod manifest with `env[].valueFrom.secretKeyRef`, beside `JJ_SERVER_CLIENT_AUTH_ORIGINS` with the server's URL. Do not point client pods at the server's multi-token Secret: `secretKeyRef` injects the key verbatim, including any trailing newline and every line in the Secret, and exposes every client's token to that pod.

## Settings

Pass these with `--set` to `helm install`, and repeat them on every `helm upgrade` (or add `--reuse-values`), because `helm upgrade` resets any value you leave out:

| Value | Default | Meaning |
| :--- | :--- | :--- |
| `image.repository`, `image.tag` | `localhost/jj-server`, `local` | Server image. |
| `auth.existingSecret` | empty | Use your own Secret, whose `tokens` key lists the accepted tokens, one per line, instead of a generated one. |
| `persistence.size` | `1Gi` | Size of the volume for the database and file contents. |
| `persistence.storageClass` | empty | StorageClass for the volume. Empty uses the cluster default. |

[values.yaml](../deploy/helm/jj-server/values.yaml) lists the rest, including resource requests and limits. The StorageClass is fixed once the volume exists, and the size can only grow on a class that allows volume expansion. Pick block storage: SQLite in WAL mode does not support network filesystems such as NFS.

To bring your own tokens, create a Secret with one token per line in `tokens.txt`, and point the release at it:

```bash
kubectl create secret generic jj-server-tokens --from-file=tokens=./tokens.txt
helm upgrade --install jj-server deploy/helm/jj-server --wait --reuse-values --set auth.existingSecret=jj-server-tokens
```

jj-server reads its tokens at startup, so after editing the Secret run `kubectl rollout restart deployment/jj-server`. After switching Secrets, update `JJ_SERVER_CLIENT_AUTH_TOKEN` on clients to a token from `jj-server-tokens`; if you use the `kubectl get secret` command above, replace `jj-server-auth` with `jj-server-tokens` and keep `| head -n 1` to export a single token.

## With Podman

Replace `docker` with `podman`, and run `export KIND_EXPERIMENTAL_PROVIDER=podman` before the kind commands. kind's [rootless guide](https://kind.sigs.k8s.io/docs/user/rootless/) lists what rootless Podman needs on the host. `kind load docker-image` calls the docker CLI, so replace each `kind load docker-image <image>` with an archive load:

```bash
podman save <image> > /tmp/image.tar && kind load image-archive /tmp/image.tar
```

## Other Clusters

On minikube, load both images with `minikube image load`. On other clusters, push both images to a registry your nodes can pull from, install with `--set image.repository=<registry>/jj-server --set image.tag=<tag>`, and pass the client image to `kubectl run`. Clusters without a default StorageClass need `--set persistence.storageClass=<class>`.

The Service is reachable only inside the cluster, and jj-server serves plaintext gRPC. To reach it from outside the cluster, put a TLS-terminating ingress or load balancer in front of it that speaks gRPC (HTTP/2) to the backend.

## What the Chart Sets Up

* **One Replica:** SQLite allows one writer process, so the deployment runs one replica and uses the `Recreate` strategy to stop the old pod before a new one opens the database. For several replicas, use [PostgreSQL and S3-compatible storage](postgres.md) or [Cloud Spanner and Cloud Storage](google-cloud.md).
* **Storage:** The PersistentVolumeClaim holds `/data/jj_server.db` and `/data/blobs`, so repositories survive pod restarts and upgrades. A 1 GiB `emptyDir` at `/tmp` holds spilled upload streams.
* **Security:** The server runs as UID 65532 with a read-only root filesystem, no Linux capabilities, the `RuntimeDefault` seccomp profile, and no service account token.

## Clean Up

`helm uninstall jj-server` removes the server but keeps the `jj-server-data` volume, so installing again with the same release name finds the same repositories, with a new token. `kubectl delete pvc jj-server-data` deletes the repositories, `kubectl delete secret jj-server-tokens` removes your own token Secret if you created one, and `kind delete cluster` removes the whole cluster.
