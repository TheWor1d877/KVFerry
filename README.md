[中文版](README.zh-CN.md)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo/kvferry-logo-dark.svg">
  <img src="docs/assets/logo/kvferry-logo.svg" width="420" alt="KVFerry">
</picture>

KVFerry is the KV decision layer between an inference engine and a tiered store: it rules per block whether to fetch the prefix KV into HBM or to recompute that prefix, and overlaps the transfer with GPU compute.

[![CI](https://github.com/TheWor1d877/KVFerry/actions/workflows/ci.yml/badge.svg)](https://github.com/TheWor1d877/KVFerry/actions/workflows/ci.yml)
[![Main](https://github.com/TheWor1d877/KVFerry/actions/workflows/main.yml/badge.svg)](https://github.com/TheWor1d877/KVFerry/actions/workflows/main.yml)
[![DR Check](https://github.com/TheWor1d877/KVFerry/actions/workflows/check-dr.yml/badge.svg)](https://github.com/TheWor1d877/KVFerry/actions/workflows/check-dr.yml)
[![Release](https://github.com/TheWor1d877/KVFerry/actions/workflows/release.yml/badge.svg)](https://github.com/TheWor1d877/KVFerry/actions/workflows/release.yml)

[![v0.7.2](https://img.shields.io/badge/release-v0.7.2-blue)](https://github.com/TheWor1d877/KVFerry/releases)
[![Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-blue)](docs/1-kvferry-introduction.md)
[![Go 1.23](https://img.shields.io/badge/Go-1.23-blue)](docs/1-kvferry-introduction.md)
[![vLLM 0.34.0](https://img.shields.io/badge/vLLM-0.34.0-green)](docs/1-kvferry-introduction.md)

[![RDMA and TCP](https://img.shields.io/badge/transport-RDMA%20%7C%20TCP-blue)](docs/8.0-transmission-engine.md)
[![Kubernetes](https://img.shields.io/badge/deploy-Kubernetes-blue)](deploy/)
[![Bilingual docs](https://img.shields.io/badge/docs-English%20%7C%20%E4%B8%AD%E6%96%87-blue)](README.zh-CN.md)

![How a batch moves through the tiers](docs/assets/gifs/kvferry-flow.gif)

*Figure 1: One session, three requests: a full recompute, a fetch that copies the blocks out of the tiers, and a non-contiguous hit that keeps the blocks after the gap.*

## The gap

Three ways of reusing a cached prefix each stop working under a different condition.

| Approach | Condition under which it fails |
|:--|:--|
| Engine prefix cache | Hit semantics are continuous: once an earlier segment is missing, later resident blocks do not count, and after one block is evicted the whole-segment reuse is lost. |
| Connector whole-segment fetch | There is no fetch admission, and fetch contends with compute for the same bandwidth, so under high load fetching the whole segment takes longer than recomputing the same prefix. |
| Static pinning | Pinned blocks skip the eviction decision, so capacity stays occupied for the lifetime of the session; pinning is registered per session, so the destination of a block cannot be ruled per block under the current load. |

KVFerry rules the same question per block at request arrival, against a cost table bound to the machine.

## How it decides

The decision service makes one decision at each of three moments, and each decision covers one hop between adjacent tiers.

| Moment | Inputs | Actions |
|:--|:--|:--|
| Request arrival | Effective bandwidth and effective compute composed from the static capability table and the runtime snapshot, plus the current hit depth and tier | Fetch / recompute / not retrievable |
| HBM eviction | Statistics on session reactivation intervals, plus one prediction | Stay in the near tier / sink to the far tier / drop |
| Session reactivation | The same statistics and prediction | Warm-up / no warm-up |

Not retrievable means the KV form of the block cannot be moved at block granularity; on the request path this state falls back to recompute. Blocks the application declares as retained skip the eviction decision.

One decision compares two accounts:

```
fetch time        = queueing delay + fixed overhead + prefix bytes ÷ effective bandwidth
effective bandwidth = cold-state cap of the path × forward discount × (1 − in-flight occupancy ratio), in-flight occupancy ratio clamped to 0.9

recompute time    = hit-segment token count × per-token time × reverse amplification ratio
```

Both accounts read the 25th percentile of the cost table. A coordinate that falls between two grid points is interpolated between them, and before interpolation the coordinate is rounded toward the recompute side: overstating the fetch cost lengthens the time to the first token and takes bandwidth away from other requests, while overstating the recompute cost only spends extra compute. When the two accounts fall inside the hysteresis band, the action does not flip and the previous decision stands. Blocks spread over several tiers are fetched per tier, each block from its registered tier, and the per-tier times are summed.

When the lookup and arithmetic time plus the decision callback RPC time exceeds 1% of the current decode step time, the request is answered with recompute and one overhead event is recorded. Each fetch carries a per-block deadline; a block that misses its deadline is cancelled, the contiguous prefix that was assembled is kept, and the segments after the truncation point are recomputed.

![Per-block decision mix](docs/assets/figures/fig-decision-mix.en.png)

*Figure 2: Under low load 56 of the 96 blocks are recomputed; under high load 48 are recomputed and 8 are fetched from the far tier instead. Qwen3-4B, A100-SXM4-40GB, 6K input, 50% prefix hit, local block storage, 2 replicas, 5 rounds per cell.*

## The cost table

The calibration device writes the static capability table on an idle machine. Four tables hold the unit prices the decision needs.

| ID | Name | Question it answers | When it changes |
|:--|:--|:--|:--|
| T1 | Fetch bandwidth table | How long does this path take to move X bytes, without interference | New version on each recalibration |
| T2 | Recompute time table | How long does this model take to compute N tokens, without interference | Whole table recalibrated when the model or the precision changes |
| T3 | Interference table | How much bandwidth compute takes away, how much compute transfer slows down | New version on each recalibration |
| T4 | Decision overhead table | What does one decision cost in lookup and RPC time | Ships with the version |

The tables record cold-state limits, the physical capacity of an idle machine; the difference made by load is carried by the T3 discounts and the runtime snapshot, so no table holds hot-state data.

A table is bound to its machine. The same code runs on another machine, but the cost table has to be recalibrated. An active probe sends a fixed 64 MiB block every 30 seconds; when the measured time deviates from the table value beyond the threshold for three consecutive windows, the bandwidth table is marked expired. Only the affected rows are recalibrated, the new version is read at runtime without restarting the process, and while the recalibration runs the decision falls back to recompute, so the product semantics equal the native engine plus a local prefix cache.

## Architecture

The gateway routes requests to engine replicas, the decision service rules whether this request fetches or recomputes, and the transfer engine moves blocks from the storage nodes into the replica HBM by deadline.

| Module | Language | Responsibility | Location |
|:--|:--|:--|:--|
| `decision/` | Go | Decision service: the three decisions, cost table lookup and arithmetic, block index and form index | In cluster, single-replica Deployment |
| `gateway/` | Go | Gateway: ingress, forwarding of `session_id` and the policy fields, rendezvous routing, upstream eviction and rerouting | In cluster, Deployment with two replicas |
| `storage/` | Go | Storage node: blocks written to disk as segment files, local and far roles, heartbeat and eviction | DaemonSet on the engine host for the local role, separate DaemonSet for the far role |
| `connector/` | Python | Engine-side fetch component: hit lookup, block assembly, transfer orchestration | Inside the engine process |
| `kvferry_vllm_ext/` | Python | vLLM extension set: per-segment accounting on the engine side, no vLLM source file changed | Inside the engine process |
| `mockreplica/` | Go | Replica mock, for bringing the system up without a GPU | In cluster, StatefulSet |
| `bench/` | Python | Experiment device: trace generation, group orchestration, metric aggregation | Offline |
| `calibrate/` | Python | Cost table calibration and drift probing | Offline |
| `survey/` | Shell + Python | Field measurement and hardware survey | Offline |
| `deploy/` | YAML | Container images and cluster manifests, rendered by kustomize | — |
| `scripts/` | Python + Bash | Bring-up, drill, verification and routine scripts | — |

The gateway only accepts, forwards, routes and evicts upstream members. It forwards `X-Session-ID` as `X-KVFerry-Session` and as `session_id` in the request body, forwards the policy fields under `kv_transfer_params.kvferry_policy`, and picks the highest-scoring replica with rendezvous routing, so one session stays on one replica. The policy values are `pin`, `must_fetch` and `release` (`docs/5.0-gateway.md`, `docs/9.0-decision-service.md`).

The decision service keeps the block index and the form index in one process and answers on the request path over gRPC (`QueryDecision`, `ReportCompletion`, `ReportGear`, `ReportProbeDrift`, `QueryRetention`). Its answer carries the source-tier block list with the block order, the per-block shard source, the per-block deadline, the reason and the warm-up instruction. A decision call that runs longer than the 100 millisecond timeout is answered with recompute, so the request path does not block when the decision service is unavailable.

The transfer engine sends from the storage node process and receives inside the replica's fetch component. It queues blocks by priority and deadline, collects them in a shared pinned staging buffer, copies them into HBM on a CUDA stream separate from the inference compute, and marks completion with a CUDA event. Its two data paths are TCP and RDMA, and the path switch is fixed at assembly time. Storage nodes run one image and one process in two roles: the local node sits on the engine host and serves local hits, the far node runs on separate machines and holds a consistent-hash ring. Same-host NVMe direct read is a separate module, described in `docs/13.0-gds-direct-path.md`.

<picture>
  <source srcset="docs/assets/kvferry-architecture.en.svg" type="image/svg+xml">
  <img src="docs/assets/kvferry-architecture.en.png" alt="Architecture overview">
</picture>

*Figure 3: The control plane, the data plane, the storage nodes and the offline work, and the three steps that keep a later block usable after an earlier one is gone.*

## Results

The table below uses one measurement setup: Qwen3-4B, A100-SXM4-40GB, 6K input, 50% prefix hit, local block storage, 2 replicas, 5 rounds per cell.

| Configuration | Low-load TTFT P50 | Against native | High-load TTFT P50 | Against native |
|:--|--:|--:|--:|--:|
| Native | 623 ms | — | 982 ms | — |
| Static pin | 578 ms | −7.2% | 883 ms | −10.1% |
| Connector | 597 ms | −4.2% | 1012 ms | +3.1% |
| KVFerry | 551 ms | −11.6% | 798 ms | −18.7% |

KVFerry gives the lowest TTFT P50 at both load levels. The gain is larger under load, because recompute becomes more expensive while the fetch cost stays the same. The connector has no fetch admission, so under high load it is 3.1% slower than the native engine.

![TTFT P50](docs/assets/figures/fig-ttft-p50.en.png)

*Figure 4: KVFerry gives the lowest TTFT P50 at both load levels, 11.6% below native under low load and 18.7% below native under high load. Qwen3-4B, A100-SXM4-40GB, 6K input, 50% prefix hit, local block storage, 2 replicas, 5 rounds per cell.*

![Gain against the prefix hit ratio](docs/assets/figures/fig-gain-vs-prefix.en.png)

*Figure 5: The gain grows with the prefix hit ratio: 11.6% at low load and 18.7% at high load at a 50% hit, and 26.6% at high load at a 100% hit, while the low-load gain flattens at 11.6% beyond a 42% hit. Qwen3-4B, A100-SXM4-40GB, 6K input, local block storage, 2 replicas, 5 rounds per cell.*

## Quick start

The kind cluster is brought up by one script, with three commands.

```bash
bash scripts/cluster.sh check
bash scripts/cluster.sh up
bash scripts/cluster.sh down
```

| Command | What it does | Pass criterion |
|:--|:--|:--|
| `check` | Renders the mock and the real overlay and verifies that the resources are complete and that the image tags agree; it does not call the Kubernetes API | Exit code 0 |
| `up` | Creates the kind cluster, builds and imports the images including `kvferry-replica:v0.7.2`, applies the mock overlay, waits for readiness | Exit code 0, the four workload kinds report Ready, `/health` on gateway `:9000` and `/healthz` on decision `:9201` both return 200 |
| `down` | Runs `kind delete cluster --name kvferry-dev` | Exit code 0 |

The three commands share one exit-code scheme: 0 when every stage succeeds, 1 when a precheck or a stage fails, 2 when the arguments are invalid.

Three limits apply to `up`:

- The base image `vllm/vllm-openai:v0.34.0` has to exist locally, or `KVFERRY_CLUSTER_VLLM_BASE` has to point at an equivalent image.
- `up` starts mock replicas and produces no real inference; the real engine path is `deploy/overlays/real` with `scripts/e2e_non_contiguous_kind.sh`.
- The gateway is a ClusterIP service, so access from the host needs `kubectl port-forward`.

The kind parameters are owned by the platform-shell documents `docs/12.0-platform-shell.md` and `docs/OPERATIONS.md`; `docs/4.4-bench-manual.md` is not a source of them. The benchmark device is a separate host-process form, described in the same manual: it builds the Go binaries into `/tmp/kvferry-run`, starts the gateway and the storage node with `nohup`, writes `procs/S.json`, and runs `bench.recheck`.

## Repository and docs

| Path | Contents |
|:--|:--|
| `decision/` | Decision service: the three decisions, cost table lookup and arithmetic, block and form indexes |
| `gateway/` | Gateway: ingress, forwarding, rendezvous routing, upstream eviction and rerouting |
| `storage/` | Storage node: segment files on disk, local and far roles, heartbeat and eviction |
| `connector/` | Engine-side fetch component: hit lookup, block assembly, transfer orchestration |
| `kvferry_vllm_ext/` | vLLM extension set: per-segment accounting on the engine side |
| `mockreplica/` | Replica mock for bringing the system up without a GPU |
| `bench/` | Experiment device: trace generation, group orchestration, metric aggregation |
| `calibrate/` | Cost table calibration and drift probing |
| `survey/` | Field measurement and hardware survey |
| `deploy/` | Container images and cluster manifests, rendered by kustomize |
| `scripts/` | Bring-up, drill, verification and routine scripts |
| `docs/` | Design documents, operations guide, logging and metrics references |

| Numbering | Content |
|:--|:--|
| 1–3 | Introduction, architecture, field survey |
| 4.x | Experiment device (bench), where 4.4 is the user manual |
| 5.x | Gateway; 6.x cost table; 7.x block store; 8.x transmission engine; 9.x decision service |
| 10.x | Overlap execution; 11.x layered prefetch; 12.x platform shell; 13.x GDS direct path; 14.x non-contiguous hit |
| — | Each family numbers `.0` as the overview, `.1` as the design, `.2` as the decisions and `.3` as the tests |

Other documents: `docs/OPERATIONS.md`, `docs/RELEASE.md`, `docs/logging.md`, `docs/metrics.md`, `docs/pitfalls.md`, `docs/TODO.md`.

## Scope and limits

| In scope | Out of scope |
|:--|:--|
| Block-level hit decision, block granularity aligned with the engine KV block, a per-block ruling between fetch and recompute | Attention kernel and quantization implementation (different semantics) |
| Three decision moments — request arrival, block eviction, block reactivation — one judgment each | Cross-machine tensor parallelism and model parallelism splits (different semantics) |
| Two fetch data paths, TCP and RDMA, the path switch fixed at assembly time | KV form transformation: compression, quantization, reordering (different semantics) |
| Same-host NVMe direct read (GDS / cuFile), provided as a separate module | Request routing policy itself; the gateway only forwards fields and applies deterministic routing (upstream) |
| Calibration of cost tables t1–t4, versioned loading, updating with the machine | Rewriting the engine scheduler; only the prefix skip is done (upstream) |
| Single-host and cluster deployment, KV handover in a PD-separated topology | Training side and checkpoint management (not in the path) |
| Skipping resident segments on a non-contiguous hit and recomputing only the missing segments | Building a complete KV storage and transfer system; mature base capabilities are reused (not in the path) |
| Forwarding and enforcement of the session policies `pin`, `must_fetch` and `release` | Multi-NIC pooling and multi-protocol generalization (not in the path) |
| Four families of gate experiments: comparison, overlap, layered and non-contiguous hit | Collective communication semantics; NCCL is not introduced (different semantics) |
| Falling back to recompute when the decision service is unavailable or times out, without blocking the request path | Contract settlement and SLO compensation (not in the path) |

## License

KVFerry is released under the Apache License 2.0. The full text is in [LICENSE](LICENSE).
