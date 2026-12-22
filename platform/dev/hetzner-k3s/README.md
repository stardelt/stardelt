# Hetzner k3s — development cluster

A cheap single-node dev cluster on Hetzner Cloud, created with
[hetzner-k3s](https://github.com/vitobotta/hetzner-k3s). The full chart set does not fit on a
laptop, so the product deploys here.

## What you get

- One node (default **`cpx32`**, 4 vCPU / 8 GB) with **one master**; workloads
  are scheduled on it (`schedule_workloads_on_masters: true`).
- A private network, firewall (SSH/API restricted to your IP; 80/443 open), Hetzner CCM + CSI
  driver, system-upgrade-controller and metrics-server.
- **No load balancer** (`create_load_balancer_for_the_kubernetes_api: false`) and **no
  bundled ingress** — ingress comes from
  [dev/playground](../playground) (ingress-nginx, host-network), so there is no LB cost.
- A kubeconfig at `~/.kube/stardelt-dev.yaml`.
- Playground DNS (A + wildcard A) for `$INGRESS_HOST`, when Cloudflare credentials exist.

## Prerequisites

| Thing | Where |
|---|---|
| `hetzner-k3s` | `dev/install-tools.sh` (<https://github.com/vitobotta/hetzner-k3s>) |
| Hetzner API token | `~/.config/stardelt/hetzner.env` (`HCLOUD_TOKEN=…`) or `dev/hetzner-k3s/.env` |
| SSH keypair | `~/.ssh/id_ed25519{,.pub}` (no passphrase) |
| Cloudflare creds (optional) | `~/.config/stardelt/cloudflare.env` |
| `kubectl`, `helm` | `dev/install-tools.sh` |

## Bring it up

```sh
set -a; . ~/.config/stardelt/hetzner.env; set +a
make dev-up                 # renders cluster.yaml, creates the cluster, points DNS
export KUBECONFIG="$HOME/.kube/stardelt-dev.yaml"
kubectl get nodes
```

`provision.sh` writes `dev/hetzner-k3s/cluster.yaml` (gitignored, mode 600) from the settings
below and runs `hetzner-k3s create`. Re-running is safe (hetzner-k3s is idempotent).

## Deploy stardelt

```sh
make install-core SLIM=1    # core: storage + catalog + query + Nova (fits cpx32)
# or, on a 16 GB node (NODE_TYPE=cpx42):
make install                # full: + Airflow + Superset
```

Then set up ingress + TLS from [dev/playground](../playground).

## Gateway API (Envoy Gateway)

ingress-nginx gets no releases and no security fixes after March 2026, so the lab
moves to the Gateway API with Envoy Gateway (Apache-2.0, an OSI-permissive licence).
The product side already renders `HTTPRoute` per component in
`operator/crates/stardelt-operator/src/http_route.rs` and `GRPCRoute` for the Spark
front in `operator/crates/stardelt-operator/src/grpc_route.rs`. The switch itself
stays a maintainer step after the v0.0.6 tag; this runbook is what the maintainer runs.

### Install

Chart `oci://docker.io/envoyproxy/gateway-helm`, version `v1.10.0`, pinned by the
values file `dev/playground/envoy-gateway-values.yaml` (host-network DaemonSet on
:80/:443, `Service` stays `ClusterIP`, so there is still no Hetzner load-balancer cost —
the same shape as `ingress-nginx-values.yaml`):

```sh
helm install eg oci://docker.io/envoyproxy/gateway-helm --version v1.10.0 \
  -n envoy-gateway-system --create-namespace \
  -f dev/playground/envoy-gateway-values.yaml --wait
kubectl wait --timeout=5m -n envoy-gateway-system deployment/envoy-gateway --for=condition=Available
```

The lab's `GatewayClass` is `envoy`
(`spec.controllerName: gateway.envoyproxy.io/gatewayclass-controller`), and the lab
`Gateway` is `lab` in namespace `envoy-gateway-system` (listeners HTTP :80 /
HTTPS :443, `allowedRoutes.namespaces.from: All`, backed by a host-network
`EnvoyProxy` so the node IP answers directly). Keep both names: the operator's
`spec.ingress.gateway` points at them (`name: lab`,
`namespace: envoy-gateway-system`), and every `HTTPRoute`/`GRPCRoute` below carries
that `parentRef`.

### Switch `mode: ingress` to `mode: gateway`

On the lab `PlatformInstance`, flip `spec.ingress.mode: ingress` to
`spec.ingress.mode: gateway` with `spec.ingress.gateway: {name: lab,
namespace: envoy-gateway-system}` (TLS, the listener hostnames and source filtering
move to the `lab` Gateway; `className`, `allowedCidrs` and `tls` are ignored in this
mode). The operator then renders, instead of one `Ingress` per component, one
`HTTPRoute` per component from
`operator/crates/stardelt-operator/src/http_route.rs` (Nova on the base domain,
`id.`/Keycloak, `airflow.`, `jupyter.`, `superset.`, `trino.` — same hosts, pillars and
identity gates as the Ingresses), plus one `GRPCRoute` per group SparkCluster from
`operator/crates/stardelt-operator/src/grpc_route.rs` on
`spark-<cluster>.<baseDomain>` (the `spark.<baseDomain>` shape) to
`spc-<cluster>-auth:15002` (the token-checking front, the ticket's shorthand
`spark-connect-auth:15002`). Expect with `kubectl -n stardelt get httproutes,grpcroutes`
one `HTTPRoute` per enabled component and one `GRPCRoute` per SparkCluster, all with
`parentRef` `lab`/`envoy-gateway-system`.

### Rollback

Set `spec.ingress.mode: ingress` again (keep `className`/TLS/`allowedCidrs` as before).
The operator restores the `Ingress` objects and deletes the `HTTPRoute` and `GRPCRoute`
objects it rendered — verify with `kubectl -n stardelt get httproutes,grpcroutes`
that the `HTTPRoute` removal (and the `GRPCRoute` removal) is complete, then check the
`Ingress` objects answer again.

### `AllowListNotEnforced`

In `gateway` mode `spec.ingress.allowedCidrs` is ignored (the operator reports the
`AllowListNotEnforced` condition: `reason: GatewayOwnsSourceFiltering`, message names
`allowedCidrs`). The check: set `allowedCidrs` on a gateway-mode instance and read
`kubectl -n stardelt get platforminstance <name> -o jsonpath='{.status.conditions}'` —
`AllowListNotEnforced=True` must be there. Source filtering now lives on the lab
`Gateway` (`lab` in `envoy-gateway-system`), not in an annotation: configure the
allowed ranges on its listeners (or a `NetworkPolicy`), never
`nginx.ingress.kubernetes.io/whitelist-source-range`, which no Gateway implementation
reads.

## Configure

| Var | Default | Meaning |
|---|---|---|
| `CLUSTER_NAME` | `stardelt-dev` | cluster name |
| `K3S_VERSION` | `v1.37.1+k3s1` | see `hetzner-k3s releases` |
| `NODE_TYPE` | `cpx32` | 4 vCPU / 8 GB; `cpx42` = 16 GB for the demo profile |
| `LOCATION` | `nbg1` | `nbg1` \| `fsn1` \| `hel1` \| `ash` \| `hil` |
| `INGRESS_HOST` | `alpha.dev.stardelt.io` | playground hostname |
| `ALLOW_IPV4` / `ALLOW_IPV6` | your current public IPs | SSH + API allowlist (plain address = /32 or /128, or a CIDR) |

Reference config: [`cluster.yaml.example`](./cluster.yaml.example).

`cluster.yaml` is the only record `dev-down` has of what to delete, so `provision.sh`
refuses to overwrite one that describes a different `CLUSTER_NAME`; run `make dev-down`
for the old cluster first.

## Tear down

```sh
make dev-down                 # hetzner-k3s delete; DNS records are KEPT
REMOVE_DNS=1 make dev-down    # ...and remove them too
make dev-dns-down             # remove the records on their own
```

`dev-down` prints the cluster named in `cluster.yaml`, says whether it will touch DNS,
and asks before going on when run from a terminal (`FORCE=1` skips the question; without
a terminal it proceeds). If the cluster delete fails it stops and leaves DNS alone.

**DNS is opt-in** (`REMOVE_DNS=1`) because the name outlives this cluster: a replacement
stage — e.g. the single home node in [`../home-k3s`](../home-k3s) — may already own
`alpha.dev.stardelt.io`, and tearing the retired cluster down must not point it at
nothing. `make dev-dns-down` is the explicit way to delete the records.

What disappears: the server, k3s itself, and **everything on its disk** — every
PersistentVolumeClaim (SeaweedFS data, Lakekeeper's Postgres, JupyterHub homes,
Trino spill). No Hetzner volumes are provisioned (`cluster.yaml` defines none), so
local-path storage is the node's disk. The Cloudflare records for
`alpha.dev.stardelt.io` and `*.alpha.dev.stardelt.io` stay unless you ask for their
removal.

**Nothing on the cluster is irreplaceable.** The stack is reproducible from this repo
(pinned chart versions in the `Makefile` + `helm-values/`) and the container images
from `ghcr.io/stardelt/*`, which CI rebuilds from `main`. Tear it down whenever it
stops being useful.

Before the teardown, if you rotated `HCLOUD_TOKEN`, refresh the copy embedded in the
cluster config — otherwise `dev-down` authenticates with a dead token:

```sh
set -a; . ~/.config/stardelt/hetzner.env; set +a
sed -i "s|^hetzner_token:.*|hetzner_token: $HCLOUD_TOKEN|" dev/hetzner-k3s/cluster.yaml
```

Leftovers `dev-down` does not touch (safe to keep or remove):

| Leftover | Path | Notes |
|---|---|---|
| Kubeconfig | `~/.kube/stardelt-dev.yaml` | points at a dead endpoint afterwards |
| Cluster config | `dev/hetzner-k3s/cluster.yaml` | gitignored, mode 600, contains the Hetzner token |
| Scratch | `/tmp/opencode/` | Kaniko manifests and other one-off files |
| GHCR packages | `github.com/orgs/stardelt/packages` | images outlive the cluster on purpose; delete orphans by hand |

If a browser still resolves the old hostname after teardown, it is the local resolver
cache, not DNS: `sudo resolvectl flush-caches`.

## One run, end to end

```console
FRESH_DOMAIN=fresh.example.com YES=1 make e2e-fresh-node
make e2e-cleanup
```

One `cpx42` exists for the run and is deleted at the end, on failure too (unless
`KEEP_ON_FAILURE=1`). The report is printed and written to
`~/.cache/stardelt-e2e/<run>/report.txt`, with the pod, event, CR and operator logs next to
it. The run itself is a person's: it needs the Hetzner and Cloudflare credentials.

## Notes

- Single node, no HA — a development environment, not production.
- **Do not put real data here.**
