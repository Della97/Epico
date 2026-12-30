# Use Case: Non-Transitive Dynamic Fusion on CIRA-CIC-DoHBrw-2020

## 1. Motivation

In a single-host, co-partitioned CPU pipeline where every stage shares the same shard key (as in [stateful-feasibility](../stateful-feasibility/pipeline.yaml), where `maple`, `ash`, and `elm` all partition by `sensor_id`), **static full fusion + replica autoscaling** can eliminate intermediate MPMC hops, rounding waste, and runtime morph pauses altogether.

Real-world streaming security pipelines rarely satisfy that ideal. This use case uses the **CIRA-CIC-DoHBrw-2020** dataset ([UNB CIC](https://www.unb.ca/cic/datasets/dohbrw-2020.html)) to design a realistic benchmark where:

1. **Full 3-stage fusion is genuinely illegal** because the two stateful stages require **different partitioning keys** (`SourceIP` vs. `DestinationIP`).
2. **Pairwise fusion is non-transitive** through a stateless middle stage (`tunnel_classifier`).
3. **Bottleneck shifts happen naturally** from real traffic mix changes (`Non-DoH` browsing vs. `Malicious DoH` tunneling vs. `Benign DoH`).

---

## 2. Dataset Overview

**CIRA-CIC-DoHBrw-2020** captures HTTPS flows generated with browsers and DNS-over-HTTPS (DoH) tunneling tools, with flow-level features extracted by DoHLyzer (~28–34 columns):

- **Layer 1:** `DoH` vs. `Non-DoH` (standard HTTPS browsing over top Alexa sites).
- **Layer 2:** `Benign DoH` (Cloudflare, Google DNS, Quad9, AdGuard) vs. `Malicious DoH` tunneling (`dns2tcp`, `dnscat2`, `iodine`).
- **Key identifiers:** `SourceIP`, `DestinationIP`, `SourcePort`, `DestinationPort`, `Protocol`, `Timestamp`.
- **Statistical features:** packet-length metrics (mean, median, mode, variance, std, skew, byte rates) and inter-arrival time (IAT) / active-idle timing features.

---

## 3. Pipeline Architecture

```mermaid
flowchart LR
    S["source<br/>(DoHBrw-2020 flows)"]
    A["client_prof<br/>stateful · key: SourceIP"]
    B["tunnel_classifier<br/>stateless · ML donor"]
    C["resolver_rep<br/>stateful · key: DestinationIP"]
    K["sink<br/>(alerts / oracle)"]

    S --> A --> B --> C --> K
    A -. "fusible (SourceIP)" .- B
    B -. "fusible (DestinationIP)" .- C
```

| Stage | State | Partition Key | Role |
| --- | --- | --- | --- |
| `client_prof` | Stateful | `SourceIP` | Tracks per-client flow cadence, burstiness, and rolling DoH ratio. |
| `tunnel_classifier` | Stateless | Inherits neighbor | Layer 1 (`DoH` vs `Non-DoH`) filter + Layer 2 tunnel scorer (heavy only on DoH flows). |
| `resolver_rep` | Stateful | `DestinationIP` | Aggregates per-resolver / C2-endpoint reputation, anomaly streaks, and rolling risk across all clients. |

### Non-Transitive Fusibility Matrix

| Combination | Legal? | Partition Key | Reason |
| --- | :---: | --- | --- |
| `client_prof -> tunnel_classifier` | Yes | `SourceIP` | `tunnel_classifier` is stateless and adopts `client_prof`'s key. |
| `tunnel_classifier -> resolver_rep` | Yes | `DestinationIP` | `tunnel_classifier` is stateless and adopts `resolver_rep`'s key. |
| `client_prof -> tunnel_classifier -> resolver_rep` | **No** | Conflict | `SourceIP ≠ DestinationIP`; both stateful maps cannot be co-located on a single shard key without cross-worker synchronization or duplicating state globally. |

Because full fusion is semantically impossible, a static deployment is forced to pick **one** boundary (`unfused`, `client_prof+tunnel_classifier`, or `tunnel_classifier+resolver_rep`) and leave the other side under-provisioned during traffic shifts. Dynamic `fuse`/`split` is strictly required to move `tunnel_classifier`'s capacity across the key boundary at runtime.

---

## 4. Traffic Phases & Natural Bottleneck Shifts

Phases are built by replaying real flows from the corresponding dataset classes:

| Phase | Traffic Mix | Dominant Cost | Optimal Topology |
| --- | --- | --- | --- |
| **1. Normal browsing** | High rate, mostly **`Non-DoH`** HTTPS | Per-client tracking (`SourceIP`); Layer 2 scoring skipped via fast path | `fuse(client_prof -> tunnel_classifier)` |
| **2. Tunneling wave** | Heavy **`Malicious DoH`** (`dns2tcp`, `dnscat2`, `iodine`) | Deep Layer 2 scoring + heavy per-endpoint reputation updates (`DestinationIP`) | `split`, then `fuse(tunnel_classifier -> resolver_rep)` |
| **3. Off-peak** | Lower rate, mostly **`Benign DoH`** | Low load across all stages | Scale down / reclaim cores |

---

## 5. Draft `pipeline.yaml` Sketch

> **Note:** Key fields and stage budgets below are a design sketch matching Epico's YAML conventions. Verify validator support for heterogeneous `key_field` values across non-transitive `fusible` edges before running.

```yaml
package: epico:dohbrw_2020@1.0.0

nodes:
  - name: local
    host: 127.0.0.1
    force_tcp: false

types:
  flow_raw:
    source_ip:      string
    dest_ip:        string
    key_seq:        u64
    is_doh:         bool
    is_malicious:   bool
    pkt_len_mean:   f64
    pkt_len_std:    f64
    iat_mean:       f64
    bytes_per_sec:  f64

  client_feat:
    source_ip:      string
    dest_ip:        string
    key_seq:        u64
    client_doh_ema: f64
    pkt_len_mean:   f64
    pkt_len_std:    f64
    iat_mean:       f64
    bytes_per_sec:  f64

  tunnel_score:
    dest_ip:        string
    key_seq:        u64
    client_doh_ema: f64
    doh_prob:       f64
    tunnel_prob:    f64

  resolver_alert:
    dest_ip:        string
    key_seq:        u64
    tunnel_prob:    f64
    risk_ema:       f64
    alert_count:    u64

stages:
  - name: client_prof
    placement: local
    in: flow_raw
    out: client_feat
    state:
      key_field: source_ip
      shards: 64
    scaling: { min: 1, max: 8, queue_up: 50, queue_down: 12 }

  - name: tunnel_classifier
    placement: local
    in: client_feat
    out: tunnel_score
    scaling: { min: 1, max: 12, queue_up: 50, queue_down: 12 }

  - name: resolver_rep
    placement: local
    in: tunnel_score
    out: resolver_alert
    state:
      key_field: dest_ip
      shards: 64
    scaling: { min: 1, max: 8, queue_up: 50, queue_down: 12 }

edges:
  - client_prof -> tunnel_classifier
  - tunnel_classifier -> resolver_rep

fusible:
  - client_prof -> tunnel_classifier
  - tunnel_classifier -> resolver_rep

intents:
  latency: { p99_ms: 100 }
  budget:  { max_instances: 28, max_cores: 28 }

deploy:
  host: localhost
  this_host: local
  edge_impl: mpmc
  source_format: binary
  event_format: binary
  compile_mode: aot
  ingress_mode: inprocess
  edge_cap: 16384
```

---

## 6. Design & Implementation Notes

1. **Real compute instead of synthetic spin loops:**
   - `client_prof`: per-`SourceIP` EMA, inter-flow delta, and request-rate windowing.
   - `tunnel_classifier`: lightweight Layer 1 gate (`Non-DoH` fast path) + real tree-ensemble / logistic scoring for `DoH` flows.
   - `resolver_rep`: per-`DestinationIP` rolling risk EMA, unique-client sketch / counter, and alert streak tracking (heavier update path for high `tunnel_prob` flows).
2. **Cold-start LLM + deterministic validator fit:**
   - A developer can provide only the 3 stage source files, the edges, and the 28-core budget.
   - An LLM drafts `pipeline.yaml` before launch (proposing `key_field: source_ip` / `dest_ip`, marking `tunnel_classifier` stateless, and listing both pairwise `fusible` edges).
   - The deterministic validator checks type safety, key compatibility per edge, and enforces that `client_prof + tunnel_classifier + resolver_rep` is **never** fused together.
   - Epico runs AOT-compiled Rust with the deterministic runtime optimizer handling `set-scaling` and `fuse`/`split` on the hot path (zero LLM calls during execution).
3. **Key caveat:**
   - Ensure the source assigns deterministic per-key sequence numbers (or per-`dest_ip` / per-flow oracle checks) so end-to-end correctness can be verified across live scaling and `fuse`/`split` cutovers.
   - Since `client_prof` (`SourceIP`) and `resolver_rep` (`DestinationIP`) re-key the stream, ordering between them is preserved **per `DestinationIP`**, not globally across `SourceIP`s.

---

## 7. Suggested Evaluation Arms

| Arm | Description | Expected Behavior |
| --- | --- | --- |
| `static-unfused` | `client_prof: 8`, `tunnel_classifier: 12`, `resolver_rep: 8` | Bottlenecked in both Phase 1 and Phase 2; wastes `tunnel_classifier` slots. |
| `static-client_tunnel` | `fuse(client_prof -> tunnel_classifier)` fixed | Strong in Phase 1 (`Non-DoH`), starves `resolver_rep` in Phase 2 (`Malicious DoH`). |
| `static-tunnel_resolver` | `fuse(tunnel_classifier -> resolver_rep)` fixed | Weak in Phase 1 (`Non-DoH`), strong in Phase 2 (`Malicious DoH`). |
| `dynamic-constrained` | Live `set-scaling` + fluid `fuse`/`split` | Adapts across all 3 phases; best throughput, p99 latency, and window SLA. |
| `dynamic-pareto` | Predictive Pareto controller (fluid vs STW) | Compares switch/cutover overhead against `constrained`. |
| `static-full-fused` | **Illegal (omitted by design)** | Impossible because `SourceIP ≠ DestinationIP`. |
