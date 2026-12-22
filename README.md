<div align="center">

# ⛈️ Retrocalypse

**Forecast retry storms before they take down production.**

A simulation API for microservice reliability. Describe your services and their retry policies, inject a fault, and see whether the system recovers or collapses, before it happens in production.

[![CI](https://github.com/shekharsanskar9/retrocalypse/actions/workflows/ci.yml/badge.svg)](https://github.com/shekharsanskar9/retrocalypse/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![License: MIT](https://img.shields.io/github/license/shekharsanskar9/retrocalypse)](LICENSE)

[Quick start](#quick-start) · [Describe your system](#describe-your-system) · [API](#api) · [How it works](#how-it-works) · [Examples](#example-scenarios) · [Contributing](#contributing)

</div>

---

## Why Retrocalypse?

Retries are meant to make systems more reliable. Stacked across layers, they do the opposite.

```mermaid
flowchart LR
    U([1 user click]) --> G[gateway]
    G -- "3 retries" --> O[orders]
    O -- "3 retries" --> P[payments]
    P -- "3 retries" --> D[(db)]
```

If `db` slows down, every layer times out and retries. Each layer makes up to 4 attempts, so one click can become **4 × 4 × 4 = 64 requests** to a database that is already struggling. The slowdown becomes an outage, and the outage sustains itself after the original fault is gone. This is called a *metastable failure*.

Teams usually discover this during a real incident. With Retrocalypse you can find it from a YAML file in a few seconds.

## Features

- **Discrete-event simulation** of traffic through your service graph: arrivals, queueing, concurrency limits, latency distributions, and timeouts.
- **Realistic resilience policies:** max retries, exponential backoff, jitter, per-call timeouts, retry budgets, and circuit breakers.
- **Fault injection:** latency spikes, error-rate spikes, or a service going down for a time window.
- **Metrics that matter:**
  - retry amplification per edge and end to end
  - peak load on each service vs. its capacity
  - goodput (successful user requests per second) vs. raw throughput
  - time to collapse and time to recover
  - a **metastability** verdict: is the system still failing after the fault ends?
- **Recommendations that are proven, not guessed.** Each suggested fix is re-simulated, so you see the effect before you change anything.
- **Config comparison** to test a change before you deploy it.
- **Deterministic runs.** The same config and seed always give the same result.

## Quick start

**Requirements:** Python 3.11+

```bash
git clone https://github.com/shekharsanskar9/retrocalypse.git
cd retrocalypse
pip install -e ".[dev]"
uvicorn retrocalypse.api:app --reload
```

The interactive API docs are at <http://localhost:8000/docs>.

<details>
<summary><b>Run with Docker instead</b></summary>

```bash
docker compose up
```

</details>

## Describe your system

A config has four parts: **traffic**, **services**, **policies**, and **faults**. Here is `examples/checkout.yaml`:

```yaml
duration_s: 120
traffic:
  entry: gateway
  rps: 200

services:
  gateway:
    capacity: 500            # max concurrent requests
    latency_ms: {p50: 5, p99: 20}
    calls: [orders]
  orders:
    capacity: 200
    latency_ms: {p50: 20, p99: 80}
    calls: [payments]
  payments:
    capacity: 100
    latency_ms: {p50: 30, p99: 120}
    calls: [db]
  db:
    capacity: 80
    latency_ms: {p50: 10, p99: 40}

policies:                    # applied to each caller → callee edge
  default:
    timeout_ms: 500
    max_retries: 3
    backoff: {type: exponential, base_ms: 50, jitter: none}

faults:
  - service: db
    type: latency
    latency_ms: 2000
    start_s: 30
    end_s: 60
```

<details>
<summary><b>Field reference</b></summary>

| Field | Meaning |
|---|---|
| `duration_s` | Length of the simulated run, in seconds |
| `traffic.entry` | Service that receives user requests |
| `traffic.rps` | Incoming requests per second |
| `services.<name>.capacity` | Maximum concurrent requests the service can handle |
| `services.<name>.latency_ms` | Latency distribution (`p50`, `p99`) |
| `services.<name>.calls` | Downstream services this service calls |
| `policies.default` | Policy applied to every caller → callee edge unless overridden |
| `timeout_ms` | Per-call timeout |
| `max_retries` | Retries after the first attempt |
| `backoff` | Retry delay: `type`, `base_ms`, and `jitter` |
| `retry_budget` | Cap on retries as a fraction of traffic (for example `0.1`) |
| `faults[]` | Failures to inject: `service`, `type`, and a `start_s` / `end_s` window |

</details>

## Run a simulation

```bash
curl -X POST localhost:8000/simulate \
  -H "Content-Type: application/yaml" \
  --data-binary @examples/checkout.yaml
```

Example response (shortened):

```json
{
  "verdict": "METASTABLE_FAILURE",
  "summary": "System did not recover after the fault ended at t=60s.",
  "end_to_end_amplification": 41.7,
  "goodput_rps": {"before_fault": 199.8, "during_fault": 3.1, "after_fault": 4.6},
  "time_to_collapse_s": 4.2,
  "time_to_recover_s": null,
  "hotspots": [
    {"service": "db", "peak_load_vs_capacity": 38.2},
    {"service": "payments", "peak_load_vs_capacity": 9.4}
  ],
  "recommendations": [
    {
      "change": "Set max_retries=0 on gateway → orders; retry only at the edge closest to the failure.",
      "simulated_effect": {"verdict": "RECOVERED", "time_to_recover_s": 3.8, "amplification": 4.0}
    },
    {
      "change": "Add retry_budget=0.1 and full jitter on payments → db.",
      "simulated_effect": {"verdict": "RECOVERED", "time_to_recover_s": 6.1, "amplification": 1.3}
    }
  ]
}
```

> [!TIP]
> Every recommendation includes a `simulated_effect`. Retrocalypse re-runs the simulation with the fix applied, so you can see the result before changing any real config.

## API

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/simulate` | Run one simulation and return metrics, verdict, and recommendations |
| `POST` | `/compare` | Run two configs against the same fault and diff the results |
| `POST` | `/sweep` | Sweep one parameter (for example `max_retries` 0–5) and find the safe range |
| `POST` | `/validate` | Check a config for cycles, unknown services, and impossible settings |
| `GET` | `/simulations/{id}/timeline` | Per-second time series of load, latency, errors, and retries, for charting |
| `GET` | `/health` | Health check |

The full OpenAPI spec is generated automatically at `/docs`.

## How it works

```mermaid
flowchart TD
    A[YAML or JSON config] --> B[Parser]
    B -->|validated graph, policies, faults| C[Engine]
    C -->|request traces| D[Analyzer]
    D -->|verdict and metrics| E[JSON report]
    D -->|failing run| F[Recommender]
    F -->|candidate fix| C
    F -->|fixes that improve the verdict| E
```

- **Engine.** Each request is a [SimPy](https://simpy.readthedocs.io/) process, and each service is a resource with limited concurrency, so an overloaded service builds a queue. Timeouts cancel the caller's wait but **not** the callee's work. That wasted work is the main cause of retry storms, and Retrocalypse models it on purpose.
- **Analyzer.** It tracks every attempt with a trace ID, so it can separate a user's first request from its retries and compute amplification per edge.
- **Recommender.** It applies a small set of proven fixes (retry at one layer only, retry budgets, jitter, circuit breakers, timeouts that shrink at each deeper layer). It re-runs the simulation with the same random seed and keeps only the changes that improve the verdict.
- **Deterministic.** Runs are seeded, so the same config and seed always give the same result. That makes results testable and easy to share.

## Example scenarios

| File | What it shows |
|---|---|
| [`examples/checkout.yaml`](examples/checkout.yaml) | Classic 3-layer retry amplification → metastable failure |
| [`examples/thundering_herd.yaml`](examples/thundering_herd.yaml) | Retries with no jitter all fire at the same moment |
| [`examples/budget_saves_the_day.yaml`](examples/budget_saves_the_day.yaml) | The same fault, survived by adding a retry budget |
| [`examples/breaker_vs_retry.yaml`](examples/breaker_vs_retry.yaml) | Circuit breaker vs. retries under a hard outage |

## Project structure

<details>
<summary><b>Show layout</b></summary>

```
retrocalypse/
├── src/retrocalypse/
│   ├── api.py            # FastAPI app and routes
│   ├── models.py         # Pydantic schemas for configs and reports
│   ├── engine/
│   │   ├── simulator.py  # SimPy event loop
│   │   ├── service.py    # service resource, latency sampling
│   │   └── policies.py   # retries, backoff, jitter, budgets, breakers
│   ├── analyzer.py       # metrics, verdicts, metastability detection
│   └── recommender.py    # fix search and re-simulation
├── examples/             # ready-to-run scenarios
├── tests/
├── Dockerfile
├── docker-compose.yml
└── .github/workflows/ci.yml
```

</details>

## Testing

```bash
pytest -q
```

Tests include analytical checks:

- With no fault, measured amplification must be exactly `1.0`.
- With 100% errors and `max_retries=n` at each of `k` layers, amplification must equal `(n+1)^k`.
- Golden-file tests pin the verdict for every example scenario.

## Tech stack

Python 3.11+ · FastAPI · Pydantic v2 · SimPy · NumPy · pytest · Docker · GitHub Actions

## Roadmap

- [ ] Import service graphs from OpenTelemetry traces instead of hand-written YAML
- [ ] Import real policies from Envoy, Istio, and resilience4j configs
- [ ] Load shedding and adaptive concurrency limits
- [ ] CLI: `retrocalypse run examples/checkout.yaml`
- [ ] CI mode: fail a pull request if a config change makes the system metastable

Have an idea? [Open an issue](https://github.com/shekharsanskar9/retrocalypse/issues).

## Background

Large production outages often follow the same pattern: a small slowdown, then retries everywhere, then a system that can't recover on its own. Load tests rarely catch it because they don't inject faults, and chaos tests are risky to run against real systems. Retrocalypse sits in between. It is cheap and safe to run, and it shows clearly what will happen.

## Contributing

Contributions are welcome.

1. Fork the repo and create a branch: `git checkout -b my-change`
2. Install dev dependencies: `pip install -e ".[dev]"`
3. Make your change and add or update tests
4. Run `pytest -q` and make sure everything passes
5. Open a pull request describing what changed and why

For bugs and feature requests, please [open an issue](https://github.com/shekharsanskar9/retrocalypse/issues).

## License

Released under the [MIT License](LICENSE). © Sanskar Shekhar
