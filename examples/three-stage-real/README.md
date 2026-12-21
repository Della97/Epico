# three-stage-real

A three-stage pipeline with a real stateless workload, built to measure runtime
overhead changes (ZAI/IMPROVEMENTS.md 1.1, 1.2, 1.6) against something that
actually works for a living.

```
source ──> validate ──> score ──> fingerprint ──> sink
           (strings)    (float)    (hashing)
```

Every stage is a pure `fn(In) -> Out`. Nothing is carried between events, so
replicas are interchangeable and can be spawned or drained mid-run — which is
what makes `min: 0, max: 3` on every stage safe, and what makes the cold-start
path (`current == 0 && qd > 0`) run on every single execution.

## The stages

| stage | work | wasm p50 |
|---|---|---|
| `validate` | canonicalize the sensor id, resolve the zone, convert to SI units, scan a rule table, then resolve the id against a 24-entry sensor registry by edit distance | ~5.0 µs |
| `score` | haversine to 4 gateway anchors, a 56-term Fourier calibration series, `sqrt`/`ln1p`/`atan2` risk blend | ~6.0 µs |
| `fingerprint` | 12 rounds of domain-separated SHA-256 over the canonical key and the numeric payload, hex digest, severity bucket | ~7.9 µs |

~19 µs of real compute per event across the pipeline — comfortably above the
~1 µs serde cost and comparable to the transport overhead, which is what "not
too heavy, not too light" has to mean for this to be a useful measurement
substrate.

Each stage deliberately leans on a *different* resource, so a change in runtime
overhead is visible against three backdrops rather than one.

### On the cost knobs

`REGISTRY` (validate), `HARMONICS` (score) and `ROUNDS` (fingerprint) are real
parameters of real algorithms — a bigger registry catches more corrupted ids, a
longer series is a better calibration, more rounds is a more expensive key to
enumerate. They are also, honestly, the dials that were turned to place the
pipeline in its target per-event cost band. Both things are true; the second is
not hidden.

## Running it

```bash
epico build -c pipeline.yaml
epico run   -c pipeline.yaml --no-build          # ~285k ev/s, 4M events
EPICO_SOURCE_COUNT=500000 epico run -c pipeline.yaml --no-build
```

`pipeline_lowrate.yaml` is the same pipeline behind a paced 4k ev/s loadgen
instead of the native blast source. See `bench/README.md` for why both exist.

## Configuration notes

- `edge_impl: spsc` — in-process SPSC mesh on the interior hops, so no
  dispatcher sockets sit between the stages.
- `source_format: binary` — binary envelope at ingress, no JSON parse.
- `resource_sample_interval_ms: 250` — denser than the 1000 ms default, because
  agent CPU is the headline metric for what this example measures.
