"""
Retrocalypse: forecast retry storms before they take down production.

Describe your services, how they call each other, and their timeout/retry
settings. Retrocalypse injects a fault, simulates every request and retry with a
discrete-event engine, and tells you whether the system recovers or collapses,
and which config change would save it.

Run the API:      uvicorn app:app --reload        (docs at http://localhost:8000/docs)
Run from a shell: python app.py run checkout      (or a path to your own YAML file)
List examples:    python app.py examples
"""

from __future__ import annotations

import argparse
import json
import math
import random
import sys
import time
import uuid
from collections import OrderedDict, defaultdict, deque
from dataclasses import dataclass
from typing import Any, Literal, Optional

import simpy
import yaml
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, Field, ValidationError, model_validator

__version__ = "0.1.0"

CLIENT = "client"            # reserved name for the users calling the entry service
MAX_ATTEMPTS = 3_000_000     # safety cap on simulated attempts per run
MAX_WALL_S = 30.0            # safety cap on real time per run
MAX_STORED_TIMELINES = 50
NOISE_SIGMAS = 3.0           # how far below the SLO a second may dip before it counts as "bad"

VERDICT_RANK = {"HEALTHY": 0, "RECOVERED": 1, "INCONCLUSIVE": 2, "METASTABLE_FAILURE": 3, "OVERLOADED": 4}


# ─────────────────────────────────────────────────────────────────────────────
# Config schema
# ─────────────────────────────────────────────────────────────────────────────

class Latency(BaseModel):
    """Service latency, modelled as a log-normal distribution fitted to p50 and p99."""
    p50: float = Field(gt=0, description="Median latency in ms")
    p99: float = Field(gt=0, description="99th percentile latency in ms")

    @model_validator(mode="after")
    def _p99_not_below_p50(self) -> "Latency":
        if self.p99 < self.p50:
            raise ValueError("p99 must be >= p50")
        return self


class Backoff(BaseModel):
    type: Literal["none", "constant", "exponential"] = "exponential"
    base_ms: float = Field(50, ge=0)
    max_ms: float = Field(5000, ge=0)
    jitter: Literal["none", "full", "equal"] = "none"


class CircuitBreaker(BaseModel):
    failure_ratio: float = Field(0.5, gt=0, le=1, description="Open when this share of calls in the window fail")
    min_requests: int = Field(20, ge=1, description="Minimum calls in the window before the breaker can open")
    window_s: float = Field(5, gt=0)
    open_s: float = Field(5, gt=0, description="How long to fail fast before sending a probe")


class Policy(BaseModel):
    """Resilience policy for one caller → callee edge."""
    timeout_ms: float = Field(1000, gt=0)
    max_retries: int = Field(0, ge=0, le=10)
    backoff: Backoff = Field(default_factory=Backoff)
    retry_budget: Optional[float] = Field(
        None, ge=0, le=1,
        description="Retries allowed as a share of first attempts over a 10 s window (e.g. 0.1 = 10%)",
    )
    circuit_breaker: Optional[CircuitBreaker] = None


class Service(BaseModel):
    capacity: int = Field(gt=0, le=100_000, description="Max requests processed concurrently")
    latency_ms: Latency
    error_rate: float = Field(0, ge=0, le=1, description="Baseline share of requests that fail")
    calls: list[str] = Field(default_factory=list, description="Downstream services, called in order")
    max_queue: Optional[int] = Field(None, ge=0, description="Reject when this many requests are waiting (load shedding)")


class Traffic(BaseModel):
    entry: str
    rps: float = Field(gt=0, le=5000, description="Average user requests per second (Poisson arrivals)")
    client_timeout_ms: float = Field(3000, gt=0)
    client_retries: int = Field(0, ge=0, le=5)


class Fault(BaseModel):
    service: str
    type: Literal["latency", "errors", "down"]
    latency_ms: Optional[float] = Field(None, gt=0)
    error_rate: Optional[float] = Field(None, ge=0, le=1)
    start_s: float = Field(ge=0)
    end_s: float = Field(gt=0)

    @model_validator(mode="after")
    def _check(self) -> "Fault":
        if self.end_s <= self.start_s:
            raise ValueError("end_s must be after start_s")
        if self.type == "latency" and self.latency_ms is None:
            raise ValueError("latency faults need latency_ms")
        if self.type == "errors" and self.error_rate is None:
            raise ValueError("errors faults need error_rate")
        return self


class Config(BaseModel):
    duration_s: float = Field(120, gt=0, le=600, description="How long users keep sending traffic")
    seed: int = Field(42, description="Same config + same seed = same result")
    slo: float = Field(0.95, gt=0, lt=1, description="Share of user requests that must succeed for a second to count as healthy")
    traffic: Traffic
    services: dict[str, Service]
    policies: dict[str, Policy] = Field(
        default_factory=lambda: {"default": Policy()},
        description='Keys are "default" or an edge like "orders->payments"',
    )
    faults: list[Fault] = Field(default_factory=list)

    @model_validator(mode="after")
    def _normalise_policy_keys(self) -> "Config":
        self.policies = {k.replace("→", "->").replace(" ", ""): v for k, v in self.policies.items()}
        return self


# ─────────────────────────────────────────────────────────────────────────────
# Graph helpers and static checks
# ─────────────────────────────────────────────────────────────────────────────

def call_edges(cfg: Config) -> list[tuple[str, str]]:
    return [(a, b) for a, svc in cfg.services.items() for b in svc.calls]


def all_edges(cfg: Config) -> list[tuple[str, str]]:
    return [(CLIENT, cfg.traffic.entry)] + call_edges(cfg)


def policy_for(cfg: Config, caller: str, callee: str) -> Policy:
    key = f"{caller}->{callee}"
    if key in cfg.policies:
        return cfg.policies[key]
    if caller == CLIENT:
        return Policy(
            timeout_ms=cfg.traffic.client_timeout_ms,
            max_retries=cfg.traffic.client_retries,
            backoff=Backoff(type="exponential", base_ms=100, jitter="full"),
        )
    return cfg.policies.get("default", Policy())


def lognormal_params(lat: Latency) -> tuple[float, float]:
    mu = math.log(lat.p50)
    sigma = (math.log(lat.p99) - mu) / 2.326  # z-score of the 99th percentile
    return mu, sigma


def mean_latency_ms(lat: Latency) -> float:
    mu, sigma = lognormal_params(lat)
    return math.exp(mu + sigma * sigma / 2)


def backoff_s(b: Backoff, retry_no: int, rng: random.Random | None = None) -> float:
    """Delay before retry number `retry_no` (1-based). Without rng, returns the maximum."""
    if b.type == "none":
        return 0.0
    base = b.base_ms if b.type == "constant" else b.base_ms * 2 ** (retry_no - 1)
    base = min(base, b.max_ms)
    if rng is not None:
        if b.jitter == "full":
            base = rng.uniform(0, base)
        elif b.jitter == "equal":
            base = base / 2 + rng.uniform(0, base / 2)
    return base / 1000


def worst_case_call_s(p: Policy) -> float:
    """Longest a caller can spend on one call: every attempt times out, plus every backoff."""
    return p.timeout_ms / 1000 * (p.max_retries + 1) + sum(backoff_s(p.backoff, i) for i in range(1, p.max_retries + 1))


def topo_order(cfg: Config) -> list[str]:
    """Services reachable from the entry, callers before callees. Assumes no cycles."""
    seen, order = set(), []

    def visit(n: str) -> None:
        if n in seen or n not in cfg.services:
            return
        seen.add(n)
        for c in cfg.services[n].calls:
            visit(c)
        order.append(n)

    visit(cfg.traffic.entry)
    return order[::-1]


def visits_per_request(cfg: Config) -> dict[str, int]:
    """How many times one user request reaches each service when nothing fails."""
    visits = {s: 0 for s in cfg.services}
    visits[cfg.traffic.entry] = 1
    for s in topo_order(cfg):
        for c in cfg.services[s].calls:
            visits[c] += visits[s]
    return visits


def find_cycle(cfg: Config) -> Optional[list[str]]:
    WHITE, GREY, BLACK = 0, 1, 2
    colour = {s: WHITE for s in cfg.services}
    stack: list[str] = []

    def dfs(n: str) -> Optional[list[str]]:
        colour[n] = GREY
        stack.append(n)
        for c in cfg.services[n].calls:
            if c not in colour:
                continue
            if colour[c] == GREY:
                return stack[stack.index(c):] + [c]
            if colour[c] == WHITE and (cyc := dfs(c)):
                return cyc
        stack.pop()
        colour[n] = BLACK
        return None

    for s in cfg.services:
        if colour[s] == WHITE and (cyc := dfs(s)):
            return cyc
    return None


def check_config(cfg: Config) -> dict[str, Any]:
    """Structural errors (block simulation), warnings (likely mistakes) and a load estimate."""
    errors: list[str] = []
    warnings: list[str] = []

    if CLIENT in cfg.services:
        errors.append(f'"{CLIENT}" is a reserved name for the users; rename that service.')
    if cfg.traffic.entry not in cfg.services:
        errors.append(f'traffic.entry "{cfg.traffic.entry}" is not a defined service.')
    for a, b in call_edges(cfg):
        if b not in cfg.services:
            errors.append(f'"{a}" calls unknown service "{b}".')
        if a == b:
            errors.append(f'"{a}" calls itself.')
    for f in cfg.faults:
        if f.service not in cfg.services:
            errors.append(f'Fault targets unknown service "{f.service}".')
    if (cyc := find_cycle(cfg)) and not errors:
        errors.append("Call cycle: " + " → ".join(cyc))
    if errors:
        return {"valid": False, "errors": errors, "warnings": warnings, "estimated_utilization": {}}

    known_edges = {f"{a}->{b}" for a, b in all_edges(cfg)}
    for key in cfg.policies:
        if key != "default" and key not in known_edges:
            warnings.append(f'Policy "{key}" does not match any edge; it will be ignored.')

    reachable = set(topo_order(cfg))
    for s in cfg.services:
        if s not in reachable:
            warnings.append(f'"{s}" is never reached from "{cfg.traffic.entry}".')

    if cfg.faults:
        last_end = max(f.end_s for f in cfg.faults)
        if last_end > cfg.duration_s:
            warnings.append("A fault ends after duration_s, so recovery can't be observed.")
        elif cfg.duration_s - last_end < 10:
            warnings.append("Less than 10 s of traffic after the last fault; recovery may be INCONCLUSIVE.")

    # Worst-case time each service takes to answer when its dependencies fail.
    worst: dict[str, float] = {}
    for s in reversed(topo_order(cfg)):
        svc = cfg.services[s]
        worst[s] = svc.latency_ms.p99 / 1000 + sum(worst_case_call_s(policy_for(cfg, s, c)) for c in svc.calls)
    for a, b in all_edges(cfg):
        if b not in worst:
            continue
        p = policy_for(cfg, a, b)
        if p.timeout_ms / 1000 < worst[b] and (cfg.services[b].calls or p.timeout_ms < cfg.services[b].latency_ms.p99):
            warnings.append(
                f"{a}→{b}: timeout {p.timeout_ms:.0f} ms is shorter than {b}'s worst case "
                f"({worst[b] * 1000:.0f} ms). {a} may give up and retry while {b} is still working, which wastes capacity."
            )

    # Rough utilisation: a service holds a slot for its own work plus all its downstream calls.
    hold: dict[str, float] = {}
    for s in reversed(topo_order(cfg)):
        hold[s] = mean_latency_ms(cfg.services[s].latency_ms) / 1000 + sum(hold[c] for c in cfg.services[s].calls)
    visits = visits_per_request(cfg)
    util = {}
    for s in topo_order(cfg):
        u = cfg.traffic.rps * visits[s] * hold[s] / cfg.services[s].capacity
        util[s] = round(u, 3)
        if u > 0.8:
            warnings.append(f'"{s}" is at ~{u:.0%} of capacity before any fault; it has no headroom for retries.')

    return {"valid": True, "errors": [], "warnings": warnings, "estimated_utilization": util}


# ─────────────────────────────────────────────────────────────────────────────
# Simulation engine
# ─────────────────────────────────────────────────────────────────────────────

class _StopSimulation(Exception):
    pass


@dataclass
class _Attempt:
    abandoned: bool = False  # set when the caller timed out; the callee keeps working anyway


class _Breaker:
    def __init__(self, spec: CircuitBreaker, env: simpy.Environment):
        self.spec, self.env = spec, env
        self.state = "closed"
        self.opened_at = 0.0
        self.window: deque[tuple[float, bool]] = deque()
        self.failures = 0
        self.probe_in_flight = False
        self.times_opened = 0

    def allow(self) -> bool:
        if self.state == "open":
            if self.env.now - self.opened_at < self.spec.open_s:
                return False
            self.state, self.probe_in_flight = "half_open", False
        if self.state == "half_open":
            if self.probe_in_flight:
                return False
            self.probe_in_flight = True
        return True

    def record(self, ok: bool) -> None:
        now = self.env.now
        if self.state == "half_open":
            self.probe_in_flight = False
            if ok:
                self.state = "closed"
                self.window.clear()
                self.failures = 0
            else:
                self._open(now)
            return
        if self.state == "open":
            return
        self.window.append((now, ok))
        self.failures += not ok
        while self.window and self.window[0][0] < now - self.spec.window_s:
            self.failures -= not self.window.popleft()[1]
        n = len(self.window)
        if n >= self.spec.min_requests and self.failures / n >= self.spec.failure_ratio:
            self._open(now)

    def _open(self, now: float) -> None:
        self.state, self.opened_at = "open", now
        self.times_opened += 1


class _RetryBudget:
    """Finagle-style budget: retries may be at most `ratio` of first attempts (plus a small floor)."""
    WINDOW_S = 10.0
    FLOOR = 10

    def __init__(self, ratio: float, env: simpy.Environment):
        self.ratio, self.env = ratio, env
        self.requests: deque[float] = deque()
        self.retries: deque[float] = deque()

    def _trim(self) -> None:
        cutoff = self.env.now - self.WINDOW_S
        for q in (self.requests, self.retries):
            while q and q[0] < cutoff:
                q.popleft()

    def note_request(self) -> None:
        self.requests.append(self.env.now)

    def try_retry(self) -> bool:
        self._trim()
        if len(self.retries) < self.ratio * len(self.requests) + self.FLOOR:
            self.retries.append(self.env.now)
            return True
        return False


class _Edge:
    def __init__(self, policy: Policy, env: simpy.Environment, n: int):
        self.policy = policy
        self.breaker = _Breaker(policy.circuit_breaker, env) if policy.circuit_breaker else None
        self.budget = _RetryBudget(policy.retry_budget, env) if policy.retry_budget is not None else None
        self.stats = dict(attempts=0, retries=0, timeouts=0, errors=0, breaker_rejections=0, budget_denied=0)
        self.attempts_s = [0] * n
        self.retries_s = [0] * n


class Simulation:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.env = simpy.Environment()
        self.rng = random.Random(cfg.seed)
        client_policy = policy_for(cfg, CLIENT, cfg.traffic.entry)
        self.horizon = cfg.duration_s + worst_case_call_s(client_policy) + 1.0
        n = self.n = int(math.ceil(self.horizon)) + 2

        self.resources = {s: simpy.Resource(self.env, capacity=svc.capacity) for s, svc in cfg.services.items()}
        self.lat = {s: lognormal_params(svc.latency_ms) for s, svc in cfg.services.items()}
        self.faults: dict[str, list[Fault]] = defaultdict(list)
        for f in cfg.faults:
            self.faults[f.service].append(f)
        self.edges = {f"{a}->{b}": _Edge(policy_for(cfg, a, b), self.env, n) for a, b in all_edges(cfg)}

        self.user_started = [0] * n
        self.user_ok = [0] * n          # by the second the request started
        self.user_done_ok = [0] * n     # by the second it finished (goodput)
        self.user_latencies: list[float] = []
        self.arrivals = {s: [0] * n for s in cfg.services}
        self.rejected = {s: 0 for s in cfg.services}
        self.wasted = {s: 0 for s in cfg.services}
        self.peak_load = {s: [0.0] * n for s in cfg.services}
        self.peak_queue = {s: [0] * n for s in cfg.services}

        self.total_attempts = 0
        self.truncated: Optional[str] = None
        self.wall_time_s = 0.0

    # ── processes ──────────────────────────────────────────────────────────

    def run(self) -> "Simulation":
        self._wall0 = time.perf_counter()
        self.env.process(self._arrivals())
        self.env.process(self._sampler())
        try:
            self.env.run(until=self.horizon)
        except _StopSimulation as stop:
            self.truncated = str(stop)
        self.wall_time_s = time.perf_counter() - self._wall0
        return self

    def _arrivals(self):
        while True:
            yield self.env.timeout(self.rng.expovariate(self.cfg.traffic.rps))
            if self.env.now >= self.cfg.duration_s:
                return
            self.env.process(self._user())

    def _user(self):
        start = self.env.now
        sec = int(start)
        self.user_started[sec] += 1
        ok = yield from self._call(CLIENT, self.cfg.traffic.entry)
        if ok:
            self.user_ok[sec] += 1
            self.user_done_ok[int(self.env.now)] += 1
            self.user_latencies.append((self.env.now - start) * 1000)

    def _sampler(self):
        while True:
            sec = int(self.env.now)
            for s, res in self.resources.items():
                load = (res.count + len(res.queue)) / res.capacity
                if load > self.peak_load[s][sec]:
                    self.peak_load[s][sec] = load
                if len(res.queue) > self.peak_queue[s][sec]:
                    self.peak_queue[s][sec] = len(res.queue)
            if time.perf_counter() - self._wall0 > MAX_WALL_S:
                raise _StopSimulation(f"stopped after {MAX_WALL_S:.0f} s of real time")
            yield self.env.timeout(0.25)

    def _call(self, caller: str, callee: str):
        """One logical call with timeout, retries, backoff, retry budget and circuit breaker."""
        env, edge = self.env, self.edges[f"{caller}->{callee}"]
        p = edge.policy
        retry_no = 0
        while True:
            if edge.breaker and not edge.breaker.allow():
                edge.stats["breaker_rejections"] += 1
                return False  # fail fast; retrying into an open breaker is pointless

            self.total_attempts += 1
            if self.total_attempts > MAX_ATTEMPTS:
                raise _StopSimulation(f"stopped after {MAX_ATTEMPTS:,} attempts")
            sec = int(env.now)
            edge.stats["attempts"] += 1
            edge.attempts_s[sec] += 1
            if retry_no == 0:
                if edge.budget:
                    edge.budget.note_request()
            else:
                edge.stats["retries"] += 1
                edge.retries_s[sec] += 1

            attempt = _Attempt()
            work = env.process(self._handle(callee, attempt))
            result = yield work | env.timeout(p.timeout_ms / 1000)
            if work in result:
                ok = result[work]
                if not ok:
                    edge.stats["errors"] += 1
            else:
                ok = False
                attempt.abandoned = True
                edge.stats["timeouts"] += 1

            if edge.breaker:
                edge.breaker.record(ok)
            if ok:
                return True
            if retry_no >= p.max_retries:
                return False
            if edge.budget and not edge.budget.try_retry():
                edge.stats["budget_denied"] += 1
                return False
            retry_no += 1
            delay = backoff_s(p.backoff, retry_no, self.rng)
            if delay > 0:
                yield env.timeout(delay)

    def _handle(self, name: str, attempt: _Attempt):
        """Work done by a service for one attempt. Holds a slot for its own work and its downstream calls."""
        env, svc, res = self.env, self.cfg.services[name], self.resources[name]
        self.arrivals[name][int(env.now)] += 1

        if any(f.type == "down" for f in self._active(name)):
            return False
        if svc.max_queue is not None and len(res.queue) >= svc.max_queue:
            self.rejected[name] += 1
            return False

        with res.request() as slot:
            yield slot
            active = self._active(name)  # faults apply when work starts, not when it queued
            mu, sigma = self.lat[name]
            latency_ms = self.rng.lognormvariate(mu, sigma)
            error_rate = svc.error_rate
            for f in active:
                if f.type == "latency":
                    latency_ms = max(latency_ms, f.latency_ms * self.rng.uniform(0.9, 1.1))
                elif f.type == "errors":
                    error_rate = max(error_rate, f.error_rate)
            yield env.timeout(latency_ms / 1000)

            ok = not (error_rate and self.rng.random() < error_rate)
            if ok:
                for callee in svc.calls:
                    if not (yield from self._call(name, callee)):
                        ok = False
                        break

        if attempt.abandoned:
            self.wasted[name] += 1
        return ok

    def _active(self, name: str) -> list[Fault]:
        now = self.env.now
        return [f for f in self.faults.get(name, ()) if f.start_s <= now < f.end_s]


# ─────────────────────────────────────────────────────────────────────────────
# Analysis
# ─────────────────────────────────────────────────────────────────────────────

def _percentile(values: list[float], q: float) -> Optional[float]:
    if not values:
        return None
    s = sorted(values)
    return round(s[min(len(s) - 1, int(q * len(s)))], 1)


def _ratio(num: float, den: float) -> Optional[float]:
    return round(num / den, 3) if den else None


def analyze(sim: Simulation, warnings: list[str]) -> dict[str, Any]:
    cfg = sim.cfg
    D = int(cfg.duration_s)
    started, ok = sim.user_started[:D], sim.user_ok[:D]
    slo = cfg.slo

    def good(i: int) -> bool:
        n = started[i]
        if n == 0:
            return True
        allowance = NOISE_SIGMAS * math.sqrt(n * slo * (1 - slo))
        return ok[i] >= n * slo - allowance

    def success(i: int) -> Optional[float]:
        return ok[i] / started[i] if started[i] else None

    def phase(lo: float, hi: float) -> tuple[Optional[float], Optional[float]]:
        a, b = int(lo), max(int(lo) + 1, int(hi))
        st, k = sum(started[a:b]), sum(ok[a:b])
        return round(k / (b - a), 1), _ratio(k, st)

    visits = visits_per_request(cfg)
    f0 = min((f.start_s for f in cfg.faults), default=None)
    f1 = max((f.end_s for f in cfg.faults), default=None)
    time_to_collapse = time_to_recover = None
    goodput: dict[str, Optional[float]] = {}
    success_ratio: dict[str, Optional[float]] = {}

    if f0 is None:
        goodput["overall"], success_ratio["overall"] = phase(0, D)
        healthy_share = sum(good(i) for i in range(1, D)) / max(1, D - 1)
        verdict = "HEALTHY" if healthy_share >= 0.9 else "OVERLOADED"
        window = (0, D)
    else:
        f1c = min(f1, D)
        goodput["before_fault"], success_ratio["before_fault"] = phase(0, f0)
        goodput["during_fault"], success_ratio["during_fault"] = phase(f0, f1c)
        goodput["after_fault"], success_ratio["after_fault"] = phase(f1c, D) if f1c < D else (None, None)
        window = (int(f0), max(int(f0) + 1, int(f1c)))

        before = range(1, int(f0))
        baseline_ok = (sum(good(i) for i in before) / len(before)) >= 0.9 if len(before) else True
        bad = [i for i in range(int(f0), D) if not good(i)]
        collapsed = [i for i in range(int(f0), D) if (s := success(i)) is not None and s < 0.5]
        if collapsed:
            time_to_collapse = round(collapsed[0] - f0, 1)

        if not baseline_ok:
            verdict = "OVERLOADED"
        elif len(bad) < 2 and not collapsed:
            verdict = "HEALTHY"
        else:
            last_bad = max(bad + collapsed)
            recovered_at = max(last_bad + 1, int(math.ceil(f1c)))
            if recovered_at <= D - 3:
                verdict = "RECOVERED"
                time_to_recover = round(max(0.0, recovered_at - f1c), 1)
            elif D - f1c < 10:
                verdict = "INCONCLUSIVE"
            else:
                verdict = "METASTABLE_FAILURE"

    # Amplification: actual arrivals vs. what the same users would cause if nothing failed.
    lo, hi = window
    users_in_window = sum(sim.user_started[lo:hi])
    amp = {}
    for s in topo_order(cfg):
        expected = users_in_window * visits[s]
        amp[s] = round(sum(sim.arrivals[s][lo:hi]) / expected, 2) if expected else None
    e2e = max((v for v in amp.values() if v is not None), default=None)

    hotspots = []
    for s in topo_order(cfg):
        total = sum(sim.arrivals[s])
        hotspots.append({
            "service": s,
            "peak_load_vs_capacity": round(max(sim.peak_load[s]), 2),
            "peak_queue": max(sim.peak_queue[s]),
            "arrivals": total,
            "wasted_work_pct": round(100 * sim.wasted[s] / total, 1) if total else 0.0,
            "rejected": sim.rejected[s],
        })
    hotspots.sort(key=lambda h: h["peak_load_vs_capacity"], reverse=True)

    edges = {}
    for key, e in sim.edges.items():
        st = dict(e.stats)
        st["retry_ratio"] = _ratio(st["retries"], st["attempts"]) or 0.0
        if e.breaker:
            st["breaker_opened"] = e.breaker.times_opened
        edges[key] = st

    report = {
        "verdict": verdict,
        "summary": "",
        "seed": cfg.seed,
        "fault_window_s": [f0, f1] if f0 is not None else None,
        "end_to_end_amplification": e2e,
        "amplification_by_service": amp,
        "goodput_rps": goodput,
        "success_ratio": success_ratio,
        "time_to_collapse_s": time_to_collapse,
        "time_to_recover_s": time_to_recover,
        "user_latency_ms": {"p50": _percentile(sim.user_latencies, 0.5), "p99": _percentile(sim.user_latencies, 0.99)},
        "hotspots": hotspots,
        "edges": edges,
        "warnings": warnings,
        "recommendations": [],
        "truncated": sim.truncated,
        "sim": {"attempts": sim.total_attempts, "wall_time_s": round(sim.wall_time_s, 2)},
    }
    report["summary"] = _summarize(report)
    return report


def _summarize(r: dict[str, Any]) -> str:
    v, amp = r["verdict"], r["end_to_end_amplification"]
    amps = {k: v for k, v in r["amplification_by_service"].items() if v is not None}
    hot = max(amps, key=amps.get) if amps else "?"
    amp_txt = f" Retries multiplied traffic by up to {amp}x (worst at {hot})." if amp and amp >= 1.5 else ""
    if r["truncated"]:
        return f"Simulation {r['truncated']}; results are partial.{amp_txt}"
    if v == "HEALTHY":
        return "The system absorbed the fault without breaching the SLO." if r["fault_window_s"] else "The system meets its SLO under this traffic."
    if v == "RECOVERED":
        return f"Degraded during the fault, then recovered {r['time_to_recover_s']} s after it ended.{amp_txt}"
    if v == "METASTABLE_FAILURE":
        end = r["fault_window_s"][1]
        return f"The system did not recover after the fault ended at t={end:g}s: retries keep it overloaded.{amp_txt}"
    if v == "OVERLOADED":
        return "The system is already failing its SLO before any fault; add capacity or reduce traffic first."
    return "Not enough traffic after the fault to tell whether the system recovers; increase duration_s."


def build_timeline(sim: Simulation) -> dict[str, Any]:
    n = int(math.ceil(sim.horizon))
    return {
        "t": list(range(n)),
        "user_rps": sim.user_started[:n],
        "success_ratio": [round(o / s, 3) if s else None for o, s in zip(sim.user_ok[:n], sim.user_started[:n])],
        "goodput_rps": sim.user_done_ok[:n],
        "services": {
            s: {"arrivals": sim.arrivals[s][:n], "peak_load": [round(x, 2) for x in sim.peak_load[s][:n]], "peak_queue": sim.peak_queue[s][:n]}
            for s in sim.cfg.services
        },
        "edges": {k: {"attempts": e.attempts_s[:n], "retries": e.retries_s[:n]} for k, e in sim.edges.items()},
    }


# ─────────────────────────────────────────────────────────────────────────────
# Recommender
# ─────────────────────────────────────────────────────────────────────────────

def materialize(cfg: Config) -> Config:
    """Copy of cfg with an explicit policy on every service-to-service edge, so each can be edited."""
    new = cfg.model_copy(deep=True)
    for a, b in call_edges(cfg):
        new.policies[f"{a}->{b}"] = policy_for(cfg, a, b).model_copy(deep=True)
    return new


def _fix_retry_one_layer(cfg: Config):
    new, changed = materialize(cfg), []
    for a, b in call_edges(cfg):
        p = new.policies[f"{a}->{b}"]
        if cfg.services[b].calls and p.max_retries > 0:
            p.max_retries = 0
            changed.append(f"{a}→{b}")
    if changed:
        return new, f"Retry only at the layer next to the failing dependency: set max_retries=0 on {', '.join(changed)}."


def _fix_retry_budget(cfg: Config):
    new, changed = materialize(cfg), []
    for a, b in call_edges(cfg):
        p = new.policies[f"{a}->{b}"]
        if p.max_retries > 0 and p.retry_budget is None:
            p.retry_budget = 0.1
            changed.append(f"{a}→{b}")
    if changed:
        return new, f"Add retry_budget=0.1 (retries ≤ 10% of requests) on {', '.join(changed)}."


def _fix_jitter(cfg: Config):
    new, changed = materialize(cfg), []
    for a, b in call_edges(cfg):
        p = new.policies[f"{a}->{b}"]
        if p.max_retries > 0 and (p.backoff.type != "exponential" or p.backoff.jitter != "full" or p.backoff.base_ms < 100):
            p.backoff = Backoff(type="exponential", base_ms=max(100, p.backoff.base_ms), max_ms=p.backoff.max_ms, jitter="full")
            changed.append(f"{a}→{b}")
    if changed:
        return new, f"Use exponential backoff from 100 ms with full jitter on {', '.join(changed)}."


def _fix_breakers(cfg: Config):
    faulted = {f.service for f in cfg.faults}
    new, changed = materialize(cfg), []
    for a, b in call_edges(cfg):
        p = new.policies[f"{a}->{b}"]
        if b in faulted and p.circuit_breaker is None:
            p.circuit_breaker = CircuitBreaker()
            changed.append(f"{a}→{b}")
    if changed:
        return new, f"Add a circuit breaker (opens at 50% failures, 5 s) on {', '.join(changed)}."


def _fix_combined(cfg: Config):
    steps = [_fix_retry_one_layer, _fix_retry_budget, _fix_jitter]
    cur, notes = cfg, []
    for step in steps:
        if out := step(cur):
            cur, _ = out
            notes.append(step.__name__.replace("_fix_", "").replace("_", " "))
    if len(notes) > 1:
        return cur, "Combine: " + " + ".join(notes) + "."


FIXES = [_fix_retry_one_layer, _fix_retry_budget, _fix_jitter, _fix_breakers, _fix_combined]


def _score(r: dict[str, Any]) -> tuple:
    rec = r["time_to_recover_s"]
    return (VERDICT_RANK[r["verdict"]], rec if rec is not None else 1e9,
            -(r["goodput_rps"].get("during_fault") or r["goodput_rps"].get("overall") or 0))


def _effect(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "verdict": r["verdict"],
        "time_to_recover_s": r["time_to_recover_s"],
        "end_to_end_amplification": r["end_to_end_amplification"],
        "goodput_rps": r["goodput_rps"],
    }


def recommend(cfg: Config, base: dict[str, Any]) -> list[dict[str, Any]]:
    if base["verdict"] in ("HEALTHY", "OVERLOADED"):
        return []
    base_score = _score(base)
    out = []
    for fix in FIXES:
        proposal = fix(cfg)
        if not proposal:
            continue
        new_cfg, change = proposal
        r = analyze(Simulation(new_cfg).run(), [])
        s = _score(r)
        better = s[0] < base_score[0] or (s[0] == base_score[0] and (s[1] < base_score[1] - 1 or s[2] < base_score[2] * 1.1))
        if better and not r["truncated"]:
            out.append({
                "id": fix.__name__.removeprefix("_fix_"),
                "change": change,
                "simulated_effect": _effect(r),
                "policies": {k: v.model_dump(exclude_none=True) for k, v in new_cfg.policies.items()},
                "_score": s,
            })
    out.sort(key=lambda x: x.pop("_score"))
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Running simulations
# ─────────────────────────────────────────────────────────────────────────────

_timelines: "OrderedDict[str, dict]" = OrderedDict()


def simulate(cfg: Config, with_recommendations: bool = True, keep_timeline: bool = True) -> dict[str, Any]:
    checks = check_config(cfg)
    if not checks["valid"]:
        raise ValueError("; ".join(checks["errors"]))
    sim = Simulation(cfg).run()
    report = analyze(sim, checks["warnings"])
    if with_recommendations:
        report["recommendations"] = recommend(cfg, report)
    sim_id = uuid.uuid4().hex[:12]
    report = {"id": sim_id, **report}
    if keep_timeline:
        _timelines[sim_id] = build_timeline(sim)
        while len(_timelines) > MAX_STORED_TIMELINES:
            _timelines.popitem(last=False)
        report["timeline_url"] = f"/simulations/{sim_id}/timeline"
    return report


def apply_parameter(cfg: Config, edge: str, parameter: str, value: float) -> Config:
    if parameter == "rps":
        new = cfg.model_copy(deep=True)
        new.traffic.rps = float(value)
        return new
    new = materialize(cfg)
    keys = [k for k in new.policies if k != "default"] if edge == "*" else [edge.replace("→", "->").replace(" ", "")]
    for k in keys:
        if k not in new.policies:
            raise ValueError(f'Unknown edge "{edge}". Use "*" or one of: {", ".join(new.policies)}')
        p = new.policies[k]
        if parameter == "max_retries":
            p.max_retries = int(value)
        elif parameter == "timeout_ms":
            p.timeout_ms = float(value)
        elif parameter == "retry_budget":
            p.retry_budget = float(value)
    return new


# ─────────────────────────────────────────────────────────────────────────────
# Built-in example scenarios
# ─────────────────────────────────────────────────────────────────────────────

_CHECKOUT = """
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
"""

EXAMPLES: dict[str, dict[str, str]] = {
    "checkout": {
        "description": "Classic 3-layer retry amplification: a short DB slowdown becomes an outage that outlives the fault.",
        "yaml": _CHECKOUT,
    },
    "budget_saves_the_day": {
        "description": "Same system and fault as checkout, but retries are capped by a budget and jittered.",
        "yaml": _CHECKOUT.replace(
            "default: {timeout_ms: 500, max_retries: 3, backoff: {type: exponential, base_ms: 50, jitter: none}}",
            "default: {timeout_ms: 500, max_retries: 3, retry_budget: 0.1, backoff: {type: exponential, base_ms: 100, jitter: full}}",
        ).replace("# A 20-second", "# Retry budget + jitter version of checkout. A 20-second"),
    },
    "breaker_vs_retry": {
        "description": "A feature store starts failing every request; compare how retries, budgets and breakers cope.",
        "yaml": """
duration_s: 90
seed: 3
traffic: {entry: frontend, rps: 150, client_timeout_ms: 4000}
services:
  frontend:        {capacity: 400, latency_ms: {p50: 10, p99: 40}, calls: [recommendations]}
  recommendations: {capacity: 60,  latency_ms: {p50: 40, p99: 120}, calls: [feature_store]}
  feature_store:   {capacity: 40,  latency_ms: {p50: 15, p99: 50}}
policies:
  default: {timeout_ms: 800, max_retries: 2, backoff: {type: constant, base_ms: 200, jitter: none}}
faults:
  - {service: feature_store, type: errors, error_rate: 1.0, start_s: 20, end_s: 45}
""",
    },
    "deep_chain": {
        "description": "Five services in a line, each retrying twice. A failing leaf receives 3^4 = 81 attempts per user request.",
        "yaml": """
duration_s: 40
seed: 1
traffic: {entry: s1, rps: 20, client_timeout_ms: 60000}
services:
  s1: {capacity: 5000, latency_ms: {p50: 1, p99: 2}, calls: [s2]}
  s2: {capacity: 5000, latency_ms: {p50: 1, p99: 2}, calls: [s3]}
  s3: {capacity: 5000, latency_ms: {p50: 1, p99: 2}, calls: [s4]}
  s4: {capacity: 5000, latency_ms: {p50: 1, p99: 2}, calls: [s5]}
  s5: {capacity: 5000, latency_ms: {p50: 1, p99: 2}}
policies:
  default: {timeout_ms: 20000, max_retries: 2, backoff: {type: none}}
faults:
  - {service: s5, type: errors, error_rate: 1.0, start_s: 10, end_s: 20}
""",
    },
    "healthy_baseline": {
        "description": "Plenty of headroom and a single retry: the system rides out a short slowdown.",
        "yaml": """
duration_s: 60
seed: 5
traffic: {entry: api, rps: 80, client_timeout_ms: 3000}
services:
  api:   {capacity: 400, latency_ms: {p50: 8, p99: 30}, calls: [cache]}
  cache: {capacity: 200, latency_ms: {p50: 2, p99: 10}}
policies:
  default: {timeout_ms: 300, max_retries: 1, retry_budget: 0.2, backoff: {type: exponential, base_ms: 50, jitter: full}}
faults:
  - {service: cache, type: latency, latency_ms: 150, start_s: 20, end_s: 30}
""",
    },
}


def load_example(name: str) -> Config:
    if name not in EXAMPLES:
        raise KeyError(name)
    return Config.model_validate(yaml.safe_load(EXAMPLES[name]["yaml"]))


# ─────────────────────────────────────────────────────────────────────────────
# HTTP API
# ─────────────────────────────────────────────────────────────────────────────

app = FastAPI(
    title="Retrocalypse",
    version=__version__,
    description="Forecast retry storms before they take down production. "
                "Send a config as JSON or YAML; try `GET /examples/checkout` for a ready-made one.",
)

_BODY_DOC = {
    "requestBody": {
        "required": True,
        "content": {
            "application/json": {"schema": {"$ref": "#/components/schemas/Config"}},
            "application/x-yaml": {"schema": {"type": "string"}, "example": _CHECKOUT.strip()},
        },
    }
}


async def _read_body(request: Request) -> Any:
    raw = await request.body()
    if not raw.strip():
        raise HTTPException(400, "Request body is empty. Send a config as JSON or YAML.")
    try:
        return yaml.safe_load(raw)  # YAML is a superset of JSON, so this reads both
    except yaml.YAMLError as e:
        raise HTTPException(400, f"Body is not valid JSON or YAML: {e}") from e


def _to_config(data: Any, label: str = "config") -> Config:
    if not isinstance(data, dict):
        raise HTTPException(400, f"{label} must be an object.")
    try:
        cfg = Config.model_validate(data)
    except ValidationError as e:
        raise HTTPException(422, e.errors(include_url=False, include_context=False)) from e
    checks = check_config(cfg)
    if not checks["valid"]:
        raise HTTPException(422, checks["errors"])
    return cfg


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "version": __version__}


@app.post("/simulate", openapi_extra=_BODY_DOC, summary="Run one simulation")
async def simulate_endpoint(request: Request, recommend_fixes: bool = Query(True, alias="recommend")):
    cfg = _to_config(await _read_body(request))
    return await run_in_threadpool(simulate, cfg, recommend_fixes)


@app.post("/validate", openapi_extra=_BODY_DOC, summary="Check a config without simulating")
async def validate_endpoint(request: Request):
    data = await _read_body(request)
    if not isinstance(data, dict):
        return {"valid": False, "errors": ["Config must be an object."], "warnings": []}
    try:
        cfg = Config.model_validate(data)
    except ValidationError as e:
        errs = [f"{'.'.join(map(str, x['loc']))}: {x['msg']}" for x in e.errors(include_url=False)]
        return {"valid": False, "errors": errs, "warnings": []}
    return check_config(cfg)


class CompareRequest(BaseModel):
    baseline: dict[str, Any]
    candidate: dict[str, Any]


@app.post("/compare", summary="Run two configs against the same fault and diff the results")
async def compare_endpoint(body: CompareRequest):
    base_cfg, cand_cfg = _to_config(body.baseline, "baseline"), _to_config(body.candidate, "candidate")

    def run() -> dict[str, Any]:
        a = simulate(base_cfg, with_recommendations=False)
        b = simulate(cand_cfg, with_recommendations=False)
        better = _score(b) < _score(a)
        return {
            "winner": "candidate" if better else ("tie" if _score(a) == _score(b) else "baseline"),
            "diff": {
                "verdict": [a["verdict"], b["verdict"]],
                "time_to_recover_s": [a["time_to_recover_s"], b["time_to_recover_s"]],
                "end_to_end_amplification": [a["end_to_end_amplification"], b["end_to_end_amplification"]],
                "goodput_rps": [a["goodput_rps"], b["goodput_rps"]],
            },
            "baseline": a,
            "candidate": b,
        }

    return await run_in_threadpool(run)


class SweepRequest(BaseModel):
    config: dict[str, Any]
    parameter: Literal["max_retries", "timeout_ms", "retry_budget", "rps"]
    values: list[float] = Field(min_length=1, max_length=12)
    edge: str = Field("*", description='Edge like "payments->db", or "*" for every service-to-service edge. Ignored for rps.')


@app.post("/sweep", summary="Try several values of one setting and find the safe range")
async def sweep_endpoint(body: SweepRequest):
    cfg = _to_config(body.config)

    def run() -> dict[str, Any]:
        rows = []
        for v in body.values:
            try:
                variant = apply_parameter(cfg, body.edge, body.parameter, v)
            except ValueError as e:
                raise HTTPException(422, str(e)) from e
            r = simulate(variant, with_recommendations=False, keep_timeline=False)
            rows.append({"value": v, **_effect(r)})
        safe = [row["value"] for row in rows if row["verdict"] in ("HEALTHY", "RECOVERED")]
        return {"parameter": body.parameter, "edge": body.edge, "results": rows, "safe_values": safe}

    return await run_in_threadpool(run)


@app.get("/simulations/{sim_id}/timeline", summary="Per-second time series for charting")
def timeline_endpoint(sim_id: str):
    if sim_id not in _timelines:
        raise HTTPException(404, "Unknown simulation id (only the most recent runs are kept).")
    return _timelines[sim_id]


@app.get("/examples", summary="List built-in scenarios")
def list_examples():
    return [{"name": k, "description": v["description"]} for k, v in EXAMPLES.items()]


@app.get("/examples/{name}", response_model=Config, summary="Get a built-in scenario as a config")
def get_example(name: str):
    try:
        return load_example(name)
    except KeyError:
        raise HTTPException(404, f"No example named {name!r}. Try: {', '.join(EXAMPLES)}") from None


@app.post("/examples/{name}/simulate", summary="Run a built-in scenario")
async def simulate_example(name: str, recommend_fixes: bool = Query(True, alias="recommend")):
    cfg = get_example(name)
    return await run_in_threadpool(simulate, cfg, recommend_fixes)


# ─────────────────────────────────────────────────────────────────────────────
# Command line
# ─────────────────────────────────────────────────────────────────────────────

_BARS = " ▁▂▃▄▅▆▇█"


def _sparkline(values: list[Optional[float]]) -> str:
    return "".join(" " if v is None else _BARS[min(8, int(round(v * 8)))] for v in values)


def _print_report(r: dict[str, Any], cfg: Config) -> None:
    colours = {"HEALTHY": "32", "RECOVERED": "33", "INCONCLUSIVE": "36", "METASTABLE_FAILURE": "31", "OVERLOADED": "31"}
    tty = sys.stdout.isatty()
    paint = (lambda s, c: f"\033[{c}m{s}\033[0m") if tty else (lambda s, c: s)

    print(f"\n  {paint(r['verdict'], colours[r['verdict']] + ';1')}  {r['summary']}\n")
    tl = _timelines.get(r["id"])
    if tl:
        D = int(cfg.duration_s)
        print("  success  " + _sparkline(tl["success_ratio"][:D]))
        if r["fault_window_s"]:
            f0, f1 = r["fault_window_s"]
            print("  fault    " + "".join("^" if f0 <= i < f1 else " " for i in range(D)))
        print(f"           0s{' ' * max(0, D - 6)}{D}s\n")

    print(f"  amplification   {r['end_to_end_amplification']}x")
    print("  goodput rps     " + ", ".join(f"{k.replace('_', ' ')}: {v}" for k, v in r["goodput_rps"].items()))
    print(f"  collapse/recover {r['time_to_collapse_s']} s / {r['time_to_recover_s']} s")
    print("\n  hotspots")
    for h in r["hotspots"][:4]:
        print(f"    {h['service']:<16} peak load {h['peak_load_vs_capacity']:>6}x capacity · "
              f"queue {h['peak_queue']:>5} · wasted work {h['wasted_work_pct']}%")
    if r["warnings"]:
        print("\n  warnings")
        for w in r["warnings"]:
            print(f"    - {w}")
    if r["recommendations"]:
        print("\n  recommendations")
        for rec in r["recommendations"]:
            e = rec["simulated_effect"]
            print(f"    ✓ {rec['change']}\n      → {e['verdict']}, recover {e['time_to_recover_s']} s, "
                  f"amplification {e['end_to_end_amplification']}x")
    print(f"\n  ({r['sim']['attempts']:,} attempts simulated in {r['sim']['wall_time_s']} s)\n")


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="retrocalypse", description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    run_p = sub.add_parser("run", help="simulate an example name or a YAML/JSON file")
    run_p.add_argument("target")
    run_p.add_argument("--no-recommend", action="store_true")
    run_p.add_argument("--json", action="store_true", help="print the full JSON report")
    sub.add_parser("examples", help="list built-in examples")
    serve_p = sub.add_parser("serve", help="start the HTTP API")
    serve_p.add_argument("--host", default="127.0.0.1")
    serve_p.add_argument("--port", type=int, default=8000)
    args = parser.parse_args(argv)

    if args.cmd == "examples":
        for k, v in EXAMPLES.items():
            print(f"{k:<22} {v['description']}")
        return 0
    if args.cmd == "serve":
        import uvicorn
        uvicorn.run(app, host=args.host, port=args.port)
        return 0

    try:
        if args.target in EXAMPLES:
            cfg = load_example(args.target)
        else:
            with open(args.target, encoding="utf-8") as fh:
                cfg = Config.model_validate(yaml.safe_load(fh))
        report = simulate(cfg, with_recommendations=not args.no_recommend)
    except FileNotFoundError:
        print(f"No such file or example: {args.target}. Examples: {', '.join(EXAMPLES)}", file=sys.stderr)
        return 2
    except (ValidationError, ValueError) as e:
        print(f"Invalid config: {e}", file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        _print_report(report, cfg)
    return 0 if report["verdict"] in ("HEALTHY", "RECOVERED") else 1


if __name__ == "__main__":
    sys.exit(main())
