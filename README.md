# sofmat

![sofmat — pool the VRAM of several machines to run one model that fits on none of them](assets/banner.png)

**Serve large LLMs from ordinary GPUs: one OpenAI-compatible endpoint, plain 10 GbE, no RDMA.**

sofmat is an orchestration layer on top of llama.cpp that makes several consumer machines behave like one inference server:

- **Bigger models.** [Pools the VRAM of several machines](#mode-1--one-large-model-across-several-machines) to run a model that fits on none of them.
- **Steady streams under load.** [Hands the prompt's KV cache from one node to another](#mode-2--prefilldecode-with-kv-cache-hand-off), so a huge prompt never stalls the users already being served.

> **A personal project**, built in the open on my own hardware — not a company product, no support contract. Apache-2.0. Every figure here is a wall-clock measurement on that hardware.

## At a glance

| | **Mode 1 — one model across machines** | **Mode 2 — prefill/decode with KV hand-off** |
|---|---|---|
| Solves | The model is too big for any single machine | A long prompt freezes every stream on that engine |
| How | Layers across hosts, tensors across each host's GPUs | The prompt is ingested on one node; its KV cache moves to the node that generates |
| On the wire | ~10 KB per token | The slot state: 2.6 GB for an 80k-token prompt |
| Result | 27B at full precision (55 GB) on five consumer GPUs: **~32 tok/s**, level with two A100s | A running stream keeps **58–60 tok/s** instead of dropping to **~1 tok/s** for 32 s |

Use either mode on its own, or both together.

## Mode 1 — one large model across several machines

A model that fits on no single machine runs as **one instance**: layers are split across hosts, tensors across the GPUs inside each host. Only the per-token activation crosses the network, so ordinary Ethernet is enough.

Measured in August 2026:

| Model | Hardware | Context | Single-stream speed |
|---|---|---|---|
| 27B · Q8_0 · 29 GB | 2 hosts / 3 GPUs (16 GB each) | 150k tokens | up to **~70 tok/s**, 8/8 needle-in-a-haystack recall |
| 27B · BF16 · 55 GB | 3 hosts / 5 GPUs | 100k tokens | **~32 tok/s** |

<!-- panel screenshot (sanitized: anonymized node labels, no infra IPs) -->
![sofmat live panel — 27B BF16, 100k context, one instance across 3 nodes / 5 GPUs](assets/panel-bf16.png)

**Against datacenter hardware** — same 55 GB model, same context, same speculative decoding:

| Setup | Interconnect | Single-stream decode |
|---|---|---|
| 2× A100 80GB | PCIe | ~34 tok/s |
| **sofmat — 5× RTX 5080 across 3 machines** | **plain 10 GbE** | **~32 tok/s** |
| 1× unified-memory desktop box (128 GB) | on-package | ~7.5 tok/s |

Within ~5 % of a pair of A100s, and about 4× a 128 GB unified-memory desktop box.

## Mode 2 — prefill/decode with KV-cache hand-off

Ingesting a long prompt and generating tokens fight over the same GPU: while one user's big prompt is processed, everyone else's stream stalls. sofmat ingests the prompt on a **separate node** and hands its **KV cache** to the node that generates, which then processes a single token.

<!-- panel screenshot, cropped to the two instances (sanitized: anonymized node labels, no infra IPs) -->
![The two instances during a real run — decode: GEN 927 tok · 59.6 tk/s; prefill: PROMPT 24576 / 31334 · 1637.7 tk/s](assets/panel-prefill-decode-cards.png)

One stream is already running when a cold prompt arrives (27B Q6_K, 100k context, speculative decoding on; two runs each, measured 2026-11-27):

| The cold prompt goes… | 32k-token prompt | 80k-token prompt |
|---|---|---|
| straight to the generating node | stream drops to **1.4–2.2 tok/s** for ~11 s | stream drops to **0.9–1.1 tok/s** for 32 s |
| **through sofmat** (prefill node + KV hand-off) | stream keeps **53–57 tok/s** | stream keeps **58–60 tok/s** |

- **Cost of the hand-off:** 2.6 GB moved in ~3.5 s for 80k tokens (1.4 GB in ~2.0 s for 32k), at the 10 GbE limit.
- **Automatic:** the gateway only hands off when it pays — from 8k new tokens up, and it leaves warm conversations where they are.
- **Honest trade-off:** the big prompt itself is not faster (38–39 s vs 32 s direct). The gain is for everyone else.
- **When it matters:** several users or agents sharing an engine, or large cold prompts. One user with a warm conversation rarely triggers it (see below).

<!-- panel screenshot (sanitized: anonymized node labels, no infra IPs) -->
![sofmat live panel — decode streaming at ~60 tok/s while the prefill node ingests a 32k-token prompt](assets/panel-prefill-decode-live.png)

Full numbers, method and history: [`docs/MEASUREMENTS.md`](docs/MEASUREMENTS.md) · design: [`docs/design/kv-handoff-desagregado.md`](docs/design/kv-handoff-desagregado.md).

## What to expect in real use

The tables above are controlled tests. This is a real agent workload instead — 155 turns, 869 model calls, an agent with 92 tools, measured in October 2026 on an earlier version:

- **The prompt cache does most of the work.** Each call reused ~20.8k cached tokens and processed ~125 new ones; first token in **0.33 s** median (0.60 s at p90). A cold turn, with ~17.7k tokens to reprocess, takes **10–12 s**.
- **sofmat's part is keeping the cache warm:** 867 of 869 calls landed on the slot that already held their conversation. The reuse itself is llama.cpp's.
- **The KV hand-off fired once in 869 calls.** With a warm history it is rarely needed; it is insurance for the cold, large prompt that arrives while others are generating.

**Not measured:** a head-to-head against a single llama-server on the same workload. These figures do not say "N× faster than llama.cpp", and should not be read that way.

## How it gets the speed

- **Pipeline parallelism across hosts, tensor parallelism inside each host** — the split that plain Ethernet tolerates.
- **Speculative decoding with the model's own draft head (MTP)** — ×2.5–2.8 on decode when the model is split across hosts (measured in that topology), losslessly.
- **Q8 weights and q4 KV cache** — decode is memory-bandwidth-bound: fewer bytes per weight is more tokens per second, and room for 150k of context.
- **Load-aware tensor split** — took one configuration from 6 tok/s and out-of-memory to ~32 tok/s.
- **Continuous batching** — concurrent users share the compute.
- **Disaggregated prefill/decode** — the pattern Azure (Splitwise), Moonshot (Mooncake) and NVIDIA (Dynamo) run in production, on consumer hardware.

Details and the measurement behind each: [`docs/MEASUREMENTS.md`](docs/MEASUREMENTS.md).

## What it is, and isn't

sofmat is the **orchestration layer**, not a new inference engine: the math is done by **llama.cpp**. sofmat adds what a single engine does not do on its own — partitioning by memory bandwidth, failover when a node leaves, authenticated transport, prefill/decode disaggregation and network-vs-compute instrumentation. On one node it is just llama.cpp.

It is early, and it is one person's project. All figures come from one cluster of consumer GPUs and one model family; some are months old and each is dated. Expect rough edges, and measure on your own hardware before relying on it.

## Architecture — a single Go binary

sofmat's production stack is one **Go** binary spanning three planes, so there's one runtime, one build chain, one debug mode:

- **data-plane** — authenticated framed transport + bulk KV handoff (`internal/transport`, `internal/kvhandoff`)
- **control-plane** — admission, routing / hash-ring, and the role/replica solver (`internal/gateway`, `internal/partitioner`)
- **engine** — a cgo binding to `libllama` for KV extract/inject (`internal/engine`)

orchestrated by `internal/coordinator`, which fronts the OpenAI-compatible API. The model weights are never touched by sofmat — everything here is orchestration.

## Quickstart

```bash
git clone https://github.com/Custok/sofmat.git && cd sofmat
go build ./... && go vet ./... && go test ./...      # pure-Go planes, no deps
```

No Go on your box? Run the toolchain in a container (no host install):

```bash
docker run --rm -v "$PWD":/src -w /src golang:1.22-alpine \
  sh -c "go build ./... && go vet ./... && go test ./..."
```

A real multi-GPU run: copy `config.example.json` → `config.local.json` (git-ignored), describe your cluster, and see [`docs/design/`](docs/design/). The engine binding needs `libllama` (cgo).

## Repository layout

```
cmd/sofmat/            CLI entrypoint (sofmat serve)
internal/transport/    inter-host framed transport + bulk KV handoff (auth, sha256, TCP)
internal/kvhandoff/    prefill->decode KV handoff protocol
internal/partitioner/  heterogeneous role/replica/layer solver (memory-bandwidth aware)
internal/gateway/      admission + routing (prefix-cache, disaggregation, fail-soft)
internal/engine/       cgo binding to libllama (state_seq_get/set)
internal/coordinator/  the serve loop: wires the planes behind the OpenAI API
docs/design/           specs (Go stack, KV handoff, low-latency, scheduler)
config.example.json    copy to config.local.json (git-ignored) and describe your cluster
```

## Design principles

- **Config-driven, infra-agnostic.** You describe *your* cluster; nothing about any deployment is baked in. Real endpoints live only in `config.local.*` (git-ignored); the repo uses anonymous node labels.
- **Security first (OWASP Top 10).** Authenticated transport, binary wire framing (**never `pickle`** — deserializing untrusted data over a socket is remote code execution), strict validation before anything touches the GPU. A leak-guard scanner + anti-deserialization gate runs pre-commit and in CI.
- **Measure before you build.** Every speed claim above is a wall-clock measurement on real hardware, not an estimate.

## Status

The distributed-systems core (transport, KV handoff, solver, gateway) is built and tested in Go; the coordinator wires them behind the API. The cgo engine binding is what lights up real multi-GPU inference. `go test ./...` is the gate.
