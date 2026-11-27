# sofmat

![sofmat — pool the VRAM of several machines to run one model that fits on none of them](assets/banner.png)

**Run large LLMs on ordinary machines behind a single OpenAI-compatible API — over the plain 10 GbE Ethernet you already have.**

sofmat does two things on top of llama.cpp:

1. **[One large model split across machines](#mode-1--one-large-model-split-across-several-machines)** — pools the GPUs of several machines to serve a model that fits on none of them. Point any OpenAI client at one endpoint; sofmat runs the model across every GPU in your cluster.
2. **[Prefill/decode with KV-cache hand-off](#mode-2--prefilldecode-with-kv-cache-hand-off)** — a long prompt is ingested on one node and its **KV cache is handed off to the node that generates**, so a big prompt never stalls the streams already running.

Consumer hardware and TCP — no InfiniBand, no RDMA.

> Early, built in the open. Apache-2.0.

## The two modes at a glance

| | **Mode 1 — one model split across machines** | **Mode 2 — prefill/decode with KV hand-off** |
|---|---|---|
| The problem | The model is too big for any single machine | A long prompt freezes every stream already running on that engine |
| What sofmat does | Layers across hosts, tensors across each host's GPUs: one model, one instance | The prompt is ingested on one node; its KV cache is handed to the node that generates |
| What crosses the network | The per-token activation (~10 KB) | The slot state (≈ 1.4 GB for a 32k-token prompt) |
| Measured | 27B BF16 (55 GB) over 3 nodes / 5 GPUs → ~32 tok/s | With an 80k-token prompt arriving, a running stream holds **58–60 tok/s** instead of dropping to **~1 tok/s** for 32 s |

The two modes are independent and combine: a deployment can run one, the other, or both.

## Mode 1 — one large model split across several machines

A **27B** model at **Q8** precision with a **150k-token context**, served across **two nodes of consumer GPUs** (16 GB each) over standard **10 GbE**, at **up to ~70 tokens/s** single-stream decode (content-dependent) — with full **8/8 needle-in-a-haystack recall** at 150k.

<!-- panel screenshot (sanitized: anonymized node labels, no infra IPs) -->
![sofmat live panel — 27B Q8 as a single instance, 150k context, ~70 tok/s across 2 nodes / 3 GPUs](assets/panel-q8-single.png)

**27B · Q8_0 · 29 GB of weights · 150k-token context · 2 hosts / 3 GPUs → up to ~70 tok/s** (content-dependent). Served as a single decode instance — the run shown above.

**27B · BF16 · 55 GB of weights · 100k-token context · 3 hosts / 5 GPUs → ~32 tok/s.** At **BF16** — full precision, maximum quality — the same **27B** runs as a single instance spread across five GPUs on three nodes, still over plain **10 GbE**:

<!-- panel screenshot (sanitized: anonymized node labels, no infra IPs) -->
![sofmat live panel — 27B BF16, 100k context, one instance across 3 nodes / 5 GPUs](assets/panel-bf16.png)

### How it compares

Same 55 GB BF16 model, same 100k context, same speculative decoding — measured head-to-head against **two datacenter A100s** and a single **128 GB unified-memory desktop box**:

| Setup | CUDA cores | Memory bandwidth | Interconnect | Single-stream decode |
|---|---|---|---|---|
| 2× A100 80GB (160 GB HBM2e) | 13,824 (6,912 ×2) | ~1.9 TB/s per GPU | PCIe | ~34 tok/s |
| **sofmat — 5× RTX 5080 (80 GB GDDR7, 3 nodes)** | **53,760 (10,752 ×5)** | **~960 GB/s per GPU · ~4.8 TB/s pooled** | **plain 10 GbE** | **~32 tok/s** |
| 1× unified-memory desktop box (128 GB LPDDR5X) | 6,144 | ~273 GB/s | on-package | ~7.5 tok/s |

Within ~5% of the A100s — and neither setup uses a fancy interconnect: the A100s are on ordinary PCIe, sofmat is on plain 10 GbE Ethernet. Five consumer GPUs across three machines keep pace with a pair of A100s on this workload, at a fraction of the cost. sofmat actually fields far more total CUDA cores (~54k vs ~14k) and higher pooled bandwidth, but single-stream decode is bound by *one GPU's* bandwidth per pipeline stage, not the totals — which is why five 5080s land *level* with two A100s rather than ahead. (The A100s also hold 2× the VRAM, so they pull ahead on concurrency and much larger contexts.)

And **~4× a single unified-memory desktop box** on the exact same model + speculation. The reason is bandwidth (see the table): five pooled RTX 5080s move weights far faster than that box's one *unified LPDDR5X* pool. Decode here is memory-bandwidth-bound, so that gap shows up directly — the Spark held ~7.5 tok/s whether the context was near-empty or at 95k (it's the weight reads, not the KV, that bind), and its prefill is slower too: ingesting a 95k-token prompt took it ~100 s.

<!-- reference: the same 27B (qwen3.8-27b), same 55.59 GB, same MTP speculation — both baselines side by side: 1× unified-memory desktop box and 2× A100 -->
![The same 27B BF16 + MTP on both reference baselines — a single unified-memory desktop box (top) and 2× A100 (bottom), identical 55.59 GB model](assets/cmp-baselines.png)

## Mode 2 — prefill/decode with KV-cache hand-off

Prefill (ingesting the prompt) and decode (generating tokens) want opposite things from a GPU. On the same engine a long prompt takes it over and every stream in flight stalls. sofmat runs them on **separate nodes** and moves the prompt's **KV cache** from the prefill node to the decode node, which then only has to process a single token.

<!-- panel screenshot, cropped to the two instances (sanitized: anonymized node labels, no infra IPs) -->
![The two instances during the run — decode: GEN 927 tok · 59.6 tk/s; prefill: PROMPT 24576 / 31334 · 1637.7 tk/s](assets/panel-prefill-decode-cards.png)

<!-- panel screenshot (sanitized: anonymized node labels, no infra IPs) -->
![sofmat live panel — decode streaming at ~60 tok/s while the prefill node ingests a 32k-token prompt](assets/panel-prefill-decode-live.png)

The panel during a real run: the **decode** instance keeps generating at ~60 tok/s while the **prefill** instance works through a 32k-token prompt (`PROMPT 24576 / 31334`). After the hand-off the decode node processes **one** token of that prompt (`prompt_n = 1`).

### Measured 2026-11-27

Stack: **27B Q6_K, 100k-token context, 4 slots, MTP speculation**, two nodes of 2× consumer 16 GB GPUs over 10 GbE. One stream is already generating on the decode node when a **cold prompt** arrives — first 32k tokens, then **80k, most of the 100k context**. Two runs of each, wall-clock, cache emptied between cases:

| The cold prompt goes… | 32k tokens: stream already running | 80k tokens: stream already running |
|---|---|---|
| nowhere (stream alone, reference) | 58–60 tok/s | 54–56 tok/s |
| **straight to the decode node** | **1.4–2.2 tok/s** for ~11 s (pauses up to 2.8 s) | **0.9–1.1 tok/s** for 32 s (pauses up to 4.0 s) |
| **through the gateway** (prefill node + KV hand-off) | **53–57 tok/s** (longest pause 0.28 s) | **58–60 tok/s** (longest pause 0.50 s) |

Without the hand-off, an 80k-token prompt leaves everyone else on that engine with about one token per second for half a minute. With it, they do not notice.

What the hand-off costs today: the slot state for 32k tokens is **1.4 GB** and moves in **~2.0 s** (save 0.41 + transfer 1.28 + restore 0.27); for 80k tokens it is **2.6 GB** and **~3.5 s** (0.77 + 2.20 + 0.49) — the transfer runs at the 10 GbE limit. That is more than the 0.9 s measured in September because current llama.cpp writes more into the slot file: besides the KV cache it now carries the **context checkpoints** and the **MTP draft state** inline, so the `.dft` sidecar patch below is only needed on the older engine build. Speculation survives the trip: draft acceptance **32 %** after a hand-off vs **33–34 %** when the same prompt is processed directly.

The hand-off does not make a lone request faster — it protects everyone else: the 80k prompt itself took 38–39 s through the gateway against 32 s sent directly. The gateway only uses it for **≥ 8k new tokens**; below that, re-prefilling is cheaper than save + transfer + restore.

### First measurements (September 2026, older engine build)

The panel also shows sofmat's **disaggregated prefill/decode** — the same **27B Q8 (29 GB) at 150k** split into two roles on separate GPUs: a **prefill** stage (**1 host / 2 GPUs**) ingests the prompt while a separate **decode** stage (**2 hosts / 3 GPUs**) streams the answer — different jobs at once, on different GPUs. Prompt-ingestion and generation are separate metrics, not additive: prefill *reads the prompt* at **~1,600 tokens/s** while decode *streams the answer* at **~65 tok/s**. Splitting the phases is what keeps them from fighting over the same GPUs: interference drops from **~5.8× slowdown** (prefill and decode co-located) to **~1.0×** (disaggregated) — near-total isolation, so one user's huge prompt never stalls another user's token stream. The live **KV hand-off** between the two stages is implemented (v202609061750+): a long prompt is prefilled on its own node, the engine's saved slot state is pulled straight to the decode node and restored there, and the decode processes a single token (`prompt_n = 1`) — measured on a 27B Q6_K pair over 10 GbE: state ≈ 19 KB/token, hand-off 0.35 / 0.9 / 2.2 s at 8k / 32k / 100k tokens. With another user streaming on the decode, a 32k prompt sent to the decode directly drops that stream to **3.4 tok/s**; sent through the gateway it stays at **~38 tok/s**. One engine-side gap had to be closed on the way: llama-server's slot save file does not carry the speculative (MTP) draft context, so a state restored in another process generated at half speed; the bundled patch (`docs/patches/llama-a3b1eff-slot-save-dft.patch`) writes it as a `.dft` sidecar that the hand-off ships along, and post-hand-off generation is back to **60-66 tok/s** (= direct). At 46k tokens the disaggregated path is even faster end-to-end than the decode alone (28 s vs 36 s). Policy: `kv_handoff: always` or `busy` (offload only while the decode serves others) — see `docs/design/kv-handoff-desagregado.md`.

<!-- panel screenshot (sanitized: anonymized node labels, no infra IPs) -->
![sofmat live panel — 27B Q8 disaggregated into prefill + decode roles, 150k context](assets/panel-q8.png)

## What sofmat is (and isn't)

sofmat is the **orchestration layer**, not a new inference engine — the layer math is done by a proven engine (**llama.cpp**). sofmat is what drives it across a cluster and adds what a single engine doesn't do on its own: memory-bandwidth-aware partitioning, serve-the-model-once, elastic membership with failover, authenticated transport, disaggregated prefill/decode, and network-vs-compute instrumentation. On one node it's just llama.cpp; sofmat makes several mismatched machines act as one.

## The techniques that get the speed

Single-stream decode of a large model split across a network is **latency-bound by construction**: token *t+1* waits on *t*, and every token pays the per-hop round-trip. Going from a ~25 tok/s baseline to ~70 is a stack of orthogonal techniques, each **measured wall-clock**:

1. **Q8_0 weight quantization** — decode is memory-bandwidth-bound, so halving the bytes-per-weight (vs BF16) roughly doubles decode speed *and* frees the VRAM the model needs to breathe. Measured, matched settings: **BF16 ~32 → Q8 ~70 tok/s**; Q8 fits 150k context where BF16 barely reaches 100k.
2. **q4_0 KV-cache quantization + FlashAttention** — shrinks the key/value cache ~4×, which is what makes a **150k** context fit in the VRAM budget. Recall preserved (**8/8** at 150k).
3. **Speculative decoding via the model's integrated MTP draft head** (`--spec-type draft-mtp`) — the model's co-trained "next-n" head proposes tokens essentially for free (no separate draft model, no tokenizer mismatch), paying the per-hop latency once per *wave* instead of once per token: **×2.5–2.8** decode (**~25 → ~70 tok/s**), losslessly.
4. **Balanced tensor-split across GPUs** — layers weighted by each GPU's real load; the "main" GPU (which also holds the output head + sampler) gets a *lighter* share. A naïve even split saturated one GPU and ran **6 tok/s + OOM**; rebalancing took the same config to **~32 tok/s (×5.3)**.
5. **Pipeline parallelism across hosts × tensor parallelism within a host** — pools VRAM so a model that fits in no single node runs across several. Only the per-token activation (~10 KB) crosses the wire, so plain 10 GbE is never the bottleneck — the GPU compute is.
6. **Continuous batching** — concurrent requests share the per-token verification compute; aggregate throughput scales with load and coexists with speculation.
7. **Disaggregated prefill/decode** — a long prompt's prefill runs on a *separate* node from the decode, so it can't stall in-flight generation. Measured: co-located, a concurrent 27k-token prefill degraded decode **×5.79** (32 → 5.6 tok/s); disaggregated, decode was **untouched (×0.99)**. This is the pattern Azure (Splitwise), Moonshot (Mooncake) and NVIDIA (Dynamo) run in production — reproduced here on consumer hardware.

Every figure is wall-clock (`completion_tokens / seconds`), never a speculation-confounded per-second field.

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
