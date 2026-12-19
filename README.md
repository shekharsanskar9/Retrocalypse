# ⛈️ Retrocalypse

**Forecast retry storms before they take down production.**

Retrocalypse is a simulation API for microservice reliability. You describe your services, how they call each other, and their timeout / retry / backoff settings. Stormcast injects a failure (say, the database slows to 2 s for 30 s) and simulates, request by request, how retries multiply traffic through the system. It tells you whether the system recovers or collapses, and recommends safer settings.

[![CI](https://github.com/shekharsanskar9/stormcast/actions/workflows/ci.yml/badge.svg)](https://github.com/shekharsanskar9/stormcast/actions)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-0.11x-009688)
![License](https://img.shields.io/badge/license-MIT-green)

---

## The problem

Retries are supposed to make systems more reliable. Stacked across layers, they do the opposite.

```
gateway ──(3 retries)──▶ orders ──(3 retries)──▶ payments ──(3 retries)──▶ db
```

If `db` slows down, every layer times out and retries. Each layer makes up to 4 attempts, so one user click can become **4 × 4 × 4 = 64 requests** to an already struggling database. The slowdown becomes an outage, and the outage keeps itself going even after the original fault is gone (a *metastable failure*).

Teams usually find this during a real incident. Stormcast lets you find it from a YAML file in a few seconds.

## What it does

- **Simulates traffic through your service graph** with a discrete-event engine: arrivals, queueing, concurrency limits, latency distributions, timeouts.
- **Models real resilience policies**: max retries, exponential backoff, jitter, per-call timeouts, retry budgets, and circuit breakers.
- **Injects faults**: latency spikes, error-rate spikes, or a service going down for a time window.
- **Measures what matters**:
  - retry amplification per edge and end to end
  - peak load on each service vs. its capacity
  - goodput (successful user requests per second) vs. raw throughput
  - time to collapse and time to recover
  - whether the system is **metastable** (still failing after the fault ends)
- **Recommends fixes** such as "add a 10% retry budget on `orders → payments`" or "remove retries at the gateway", and re-runs the simulation to prove each one helps.
- **Compares configs** so you can test a change before you deploy it.

## Quick start

```bash
git clone https://github.com/shekharsanskar9/stormcast.git
cd stormcast
pip install -e ".[dev]"
uvicorn stormcast.api:app --reload
```

Open the interactive API docs at <http://localhost:8000/docs>.

Or with Docker:

```bash
docker compose up
```

## Describe your system

`examples/checkout.yaml`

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

## API

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/simulate` | Run one simulation and return metrics, verdict, and recommendations |
| `POST` | `/compare` | Run two configs against the same fault and diff the results |
| `POST` | `/sweep` | Sweep one parameter (e.g. `max_retries` 0–5) and find the safe range |
| `POST` | `/validate` | Check a config for cycles, unknown services, and impossible settings |
| `GET` | `/simulations/{id}/timeline` | Per-second time series of load, latency, errors, and retries for charting |
| `GET` | `/health` | Health check |

The full OpenAPI spec is generated automatically at `/docs`.

## How it works

```
 YAML/JSON config
        │
        ▼
  ┌─────────────┐   validate graph, policies, faults
  │   Parser    │──────────────────────────────────────┐
  └─────────────┘                                      │
        │                                              ▼
        ▼                                     ┌──────────────────┐
  ┌─────────────┐   SimPy discrete-event      │   Recommender    │
  │   Engine    │   simulation: arrivals,     │ proposes changes │
  │             │◀──queues, timeouts, ────────│ & re-simulates   │
  └─────────────┘   retries, breakers         └──────────────────┘
        │                                              ▲
        ▼                                              │
  ┌─────────────┐   amplification, goodput,            │
  │  Analyzer   │   collapse/recovery, verdict ────────┘
  └─────────────┘
        │
        ▼
    JSON report
```

- **Engine.** Each request is a SimPy process. Each service is a resource with limited concurrency, so an overloaded service builds a queue. Timeouts cancel the caller's wait but **not** the callee's work. That wasted work is the main cause of retry storms, and Stormcast models it on purpose.
- **Analyzer.** It tracks every attempt with a trace ID, so it can separate a user's first request from retries and compute amplification per edge.
- **Recommender.** It applies a small set of proven fixes (retry at one layer only, retry budgets, jitter, circuit breakers, timeouts that shrink at each deeper layer), re-runs the simulation with the same random seed, and keeps only changes that actually improve the verdict.
- **Deterministic.** Runs are seeded, so the same config and seed always give the same result. That makes results testable and easy to share.

## Project structure

```
stormcast/
├── src/stormcast/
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

## Example scenarios

| File | What it shows |
|---|---|
| `examples/checkout.yaml` | Classic 3-layer retry amplification → metastable failure |
| `examples/thundering_herd.yaml` | Retries with no jitter all fire at the same moment |
| `examples/budget_saves_the_day.yaml` | The same fault, survived by adding a retry budget |
| `examples/breaker_vs_retry.yaml` | Circuit breaker vs. retries under a hard outage |

## Testing

```bash
pytest -q
```

Tests include analytical checks. With no fault, measured amplification must be 1.0. With 100% errors and `max_retries=n` at each of `k` layers, it must equal `(n+1)^k`. Golden-file tests pin the verdict for every example scenario.

## Tech stack

Python 3.11+ · FastAPI · Pydantic v2 · SimPy · NumPy · pytest · Docker · GitHub Actions

## Roadmap

- [ ] Import service graphs from OpenTelemetry traces instead of hand-written YAML
- [ ] Import real policies from Envoy / Istio / resilience4j configs
- [ ] Load-shedding and adaptive concurrency limits
- [ ] CLI: `stormcast run examples/checkout.yaml`
- [ ] CI mode: fail a pull request if a config change makes the system metastable

## Why this exists

Large production outages often follow the same pattern: a small slowdown, then retries everywhere, then a system that can't recover on its own. Load tests rarely catch it because they don't inject faults, and chaos tests are risky to run against real systems. Stormcast sits in between: it's cheap and safe to run, and it shows clearly what will happen.

## License

MIT © Sanskar Shekhar
