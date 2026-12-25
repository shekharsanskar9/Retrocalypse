<div align="center">

# ⛈️ Retrocalypse

**Forecast retry storms before they take down production.**

A simulation API for microservice reliability. Describe your services and their retry policies, inject a fault, and see whether the system recovers or collapses, before it happens in production.

[![Python](https://img.shields.io/badge/python-3.11%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)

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
git clone https://github.com/shekharsanskar9/Retrocalypse.git
cd Retrocalypse
pip install -r requirements.txt
python app.py run checkout      # run a built-in scenario
uvicorn app:app --reload        # or start the API
```

The interactive API docs are at <http://localhost:8000/docs>.

## Describe your system

A config has four parts: **traffic**, **services**, **policies**, and **faults**. Here is the built-in `checkout` scenario:

```yaml
# A 20-second database slowdown in a 4-service checkout path.
duration_s: 90
seed: 7
traffic: {entry: gateway, rps: 50, client_timeout_ms: 5000}
services:
  gateway:  {capacity: 500,  latency_ms: {p50: 5,  p99: 20}, calls: [orders]}
  orders:   {capacity: 300,  latency_ms: {p50: 15, p99: 60}, calls: [payments]}
  payments: {capacity: 150,  latency_ms: {p50: 20, p99: 80}, calls: [db]}
  db:       {capacity: 13,   latency_ms: {p50: 60, p99: 150}}
policies:
  default: {timeout_ms: 500, max_retries: 3, backoff: {type: exponential, base_ms: 50, jitter: none}}
faults:
  - {service: db, type: latency, latency_ms: 2000, start_s: 20, end_s: 40}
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

Save the config above as `checkout.yaml`, then run it from the shell:

```bash
python app.py run checkout.yaml
```

or send it to the running API:

```bash
curl -X POST localhost:8000/simulate \
  -H "Content-Type: application/yaml" \
  --data-binary @checkout.yaml
```

For this scenario the verdict is `METASTABLE_FAILURE`: the database slowdown ends at t=40s, but the system never recovers. The report includes recommendations such as a retry budget or a circuit breaker.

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
| `GET` | `/examples` | List the built-in scenarios |
| `GET` | `/examples/{name}` | Get a scenario as a config |
| `POST` | `/examples/{name}/simulate` | Run a built-in scenario |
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

Run any of these with `python app.py run <name>`.

| Name | What it shows |
|---|---|
| `checkout` | Classic 3-layer retry amplification: a short DB slowdown becomes an outage that outlives the fault. |
| `budget_saves_the_day` | Same system and fault as checkout, but retries are capped by a budget and jittered. |
| `breaker_vs_retry` | A feature store starts failing every request; compare how retries, budgets and breakers cope. |
| `deep_chain` | Five services in a line, each retrying twice. A failing leaf receives 3^4 = 81 attempts per user request. |
| `healthy_baseline` | Plenty of headroom and a single retry: the system rides out a short slowdown. |

## Project structure

```
Retrocalypse/
├── app.py              # models, engine, analyzer, recommender, API and CLI
├── test_app.py         # tests
├── requirements.txt
└── README.md
```

## Testing

```bash
pytest -q
```

Tests include analytical checks:

- With no fault, measured amplification must be exactly `1.0`.
- With 100% errors and `max_retries=n` at each of `k` layers, amplification must equal `(n+1)^k`.
- Every example scenario has its expected verdict pinned.

## Tech stack

Python 3.11+ · FastAPI · Pydantic v2 · SimPy · NumPy · pytest

## Roadmap

- [ ] Import service graphs from OpenTelemetry traces instead of hand-written YAML
- [ ] Import real policies from Envoy, Istio, and resilience4j configs
- [ ] Load shedding and adaptive concurrency limits
- [ ] CI mode: fail a pull request if a config change makes the system metastable

Have an idea? [Open an issue](https://github.com/shekharsanskar9/retrocalypse/issues).

## Background

Large production outages often follow the same pattern: a small slowdown, then retries everywhere, then a system that can't recover on its own. Load tests rarely catch it because they don't inject faults, and chaos tests are risky to run against real systems. Retrocalypse sits in between. It is cheap and safe to run, and it shows clearly what will happen.

## Contributing

Contributions are welcome.

1. Fork the repo and create a branch: `git checkout -b my-change`
2. Install dev dependencies: `pip install -r requirements.txt`
3. Make your change and add or update tests
4. Run `pytest -q` and make sure everything passes
5. Open a pull request describing what changed and why

For bugs and feature requests, please [open an issue](https://github.com/shekharsanskar9/retrocalypse/issues).
