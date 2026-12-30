# Epico Distributed Control-Loop Architecture (Conceptual)

> **Core Invariant:** Both autonomous agents operate **outside** the data-plane runtime and mutate the system exclusively through a single admitted **Authority Channel**. Agents may exchange ephemeral, soft **hints** over an **Advisory Channel**.

---

## 1. Three-Tier Timescale-Partitioned Control Hierarchy

Control is divided strictly by reaction speed so that each layer operates at the natural timescale of the problem it solves:

```mermaid
flowchart TD
    T3["Tier 3 · Strategic Control (10-60 seconds)<br/>Structural graph changes & cross-host placement<br/><i>External · Probabilistic / LLM-capable</i>"]
    T2["Tier 2 · Envelope Tuning (1-5 seconds)<br/>Adjusts scaling bounds (min, max, threshold)<br/><i>External · Deterministic</i>"]
    T1["Tier 1 · Reactive Autoscaling (milliseconds)<br/>Spawns/stops workers from local queue depth<br/><i>In-process per host · Deterministic</i>"]

    T3 -->|"Admitted, generation-fenced mutations"| T2
    T2 -->|"Non-disruptive bound updates"| T1
```

| Architectural Choice | Reason Behind It |
| :--- | :--- |
| **Keep reactive autoscaling inside each host** | Micro-bursts must be absorbed immediately without waiting on remote control-plane round-trips or cross-agent consensus. |
| **Separate envelope tuning from structural/placement changes** | Adjusting scaling bounds (change min and max replicas for a stage) is cheap, reversible, and non-disruptive; it should not stall behind costly graph rewrites or migrations. |
| **Isolate strategic reasoning in the slowest tier** | Structural morphs and cross-host moves are rare, high-impact decisions and the only layer slow enough to absorb coordination overhead or probabilistic (LLM) latency. |

---

## 2. Trust Boundaries & Channel Separation

The topology enforces strict separation between **authority**, **advice**, and **execution**:

```mermaid
flowchart LR
    subgraph Agents["External Control Agents"]
        LA["Logical Agent<br/>(Graph Structure)"]
        PA["Physical Agent<br/>(Scaling & Placement)"]
    end

    subgraph CP["Single Cluster Coordinator"]
        TEL["Telemetry Aggregator<br/>(SLO: met / violated / unavailable)"]
        API["Control API<br/>(Admission Gate)"]
        ACT["Serialized Actuator<br/>(FIFO Execution)"]
        TEL --> API --> ACT
    end

    subgraph DP["Data Plane (Cluster Hosts)"]
        N1["Host 1"]
        N2["Host 2"]
        N3["Host 3"]
    end

    LA <-->|"Advisory Channel<br/>(ephemeral hints)"| PA
    LA -->|"Authority Channel"| API
    PA -->|"Authority Channel"| API
    ACT -->|"Internal Node Control"| N1 & N2 & N3

    style Agents fill:none,stroke:#94a3b8,stroke-dasharray: 5 5
    style LA fill:#dbeafe,stroke:#2563eb,stroke-width:2px,color:#1e3a8a
    style PA fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#78350f

    style CP fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d
    style DP fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d
    style TEL fill:#f0fdf4,stroke:#16a34a,color:#14532d
    style API fill:#f0fdf4,stroke:#16a34a,color:#14532d
    style ACT fill:#f0fdf4,stroke:#16a34a,color:#14532d
    style N1 fill:#f0fdf4,stroke:#16a34a,color:#14532d
    style N2 fill:#f0fdf4,stroke:#16a34a,color:#14532d
    style N3 fill:#f0fdf4,stroke:#16a34a,color:#14532d
```

* **Authority Channel (single admission path):** The *only* interface through which agents observe authoritative state, inspect SLOs/budgets, submit proposed actions, and read confirmed outcomes.
  * *Why:* Establishes a single source of truth and makes safety invariants enforceable in one place rather than duplicated across agents.
* **Advisory Channel (non-authoritative hint bus):** Asynchronous, non-blocking, peer-to-peer exchange of soft intent and feasibility context.
  * *Why:* Lets agents coordinate toward better global outcomes without coupling their availability. If this channel fails or one agent crashes, the surviving agent degrades cleanly to standalone mode and remains completely safe.
* **Internal Node Control Channel:** Private link strictly between the coordinator and data-plane hosts.
  * *Why:* Prevents agents from bypassing admission checks, violating ordering, or creating split-brain mutations directly on hosts.

---

## 3. Separation of Concerns: Two Specialized Agents

Rather than a single monolithic optimizer, control is split along two distinct optimization domains:

* **Logical Agent — Graph Structure:**
  * Decides whether adjacent stages should be **fused** (to eliminate inter-stage communication overhead), **split** (to remove compute/replica skew or relieve placement pressure), or left alone (**hold**).
  * *Why:* Structural optimality depends on graph semantics (fusibility, communication-to-compute ratio, intra-stage skew) rather than raw machine availability.
* **Physical Agent — Resource Topology:**
  * Composed of two internal loops sharing one view of cluster capacity and traffic:
    1. **Fast Scaling Loop (deterministic):** Tunes per-stage scaling envelopes using threshold/hysteresis logic over a smoothed window so it does not fight the local autoscaler.
    2. **Slow Placement Planner:** Scores cross-host **moves** by weighing host relief, network traffic saved, co-location hints, and migration cost.
  * An **Action Arbiter** resolves conflicts on the same tick by preferring non-disruptive **envelope scaling** over disruptive **moves** unless scaling is blocked, a host is critically saturated, or SLOs are met with a high-value co-location opportunity.
  * *Why:* Splits transient capacity pressure from long-term bin-packing so short load spikes never trigger expensive cross-host migrations.

---

## 4. Soft Advisory Coordination Protocol

Because neither agent can command the other, cross-domain wins emerge through soft, bidirectional **hints**:

* **Logical → Physical:** Signals desire to co-locate hot fusible cross-host edges, requests temporary keep-apart cooldowns after splits, announces upcoming morphs, or asks whether splitting a stage would relieve pressure.
* **Physical → Logical:** Reports whether co-location requests are feasible/planned/rejected/completed, flags stages pinned at scaling ceilings (budget, transport limit, or full host), flags fused stages blocking bin-packing, announces imminent host drains, and shares compact cluster-slack summaries.

---

## 5. Where Probabilistic Reasoning (LLMs) Fits—and Doesn't

| Layer | Approach | Rationale |
| :--- | :--- | :--- |
| **Reactive autoscaling & envelope tuning** | Strictly deterministic | Too fast for inference latency; numeric threshold/hysteresis control is cheaper, predictable, and verifiable. |
| **Strategic structural decisions** | Hybrid (deterministic envelope + LLM choice) | Best fit for weighing multi-factor trade-offs (communication savings, skew, parallelism, soft hints) on a slow cadence. |
| **Cross-host move planning** | Rules enforce feasibility; LLM optionally breaks ties | Keeps hard capacity/budget constraints deterministic while letting probabilistic reasoning pick among equally legal plans. |
| **Decision explanations** | Async / probabilistic | Produces human-readable rationale for auditing without sitting on the critical control path. |

**The Deterministic Envelope Pattern:**  
Deterministic logic always defines the safe action space (hard feasibility, closed grammar, budget, cooldowns, confidence threshold). When an LLM is used, it only selects from the shortlisted legal candidates. Any timeout, malformed output, or low-confidence choice degrades safely to **hold**.

*Why:* Captures the reasoning benefits of an LLM while making it structurally impossible for model hallucinations or latency spikes to break system invariants.
