import pytest
from fastapi.testclient import TestClient

from app import CLIENT, EXAMPLES, Config, Simulation, app, check_config, load_example, simulate

client = TestClient(app)


def chain(layers, retries, error_rate=0.0):
    """s1 -> s2 -> ... with `layers` service-to-service edges."""
    names = [f"s{i}" for i in range(1, layers + 2)]
    services = {
        n: {"capacity": 5000, "latency_ms": {"p50": 1, "p99": 2}, "calls": names[i + 1 : i + 2]}
        for i, n in enumerate(names)
    }
    services[names[-1]]["error_rate"] = error_rate
    return Config.model_validate({
        "duration_s": 10,
        "traffic": {"entry": "s1", "rps": 10, "client_timeout_ms": 60000},
        "services": services,
        "policies": {"default": {"timeout_ms": 20000, "max_retries": retries, "backoff": {"type": "none"}}},
    })


def test_no_failures_means_no_amplification():
    report = simulate(chain(layers=3, retries=3), with_recommendations=False)
    assert report["end_to_end_amplification"] == 1.0
    assert report["verdict"] == "HEALTHY"


@pytest.mark.parametrize("layers,retries", [(1, 3), (2, 2), (3, 3), (4, 2)])
def test_total_failure_amplifies_by_retries_plus_one_per_layer(layers, retries):
    sim = Simulation(chain(layers, retries, error_rate=1.0)).run()
    users = sum(sim.user_started)
    leaf = sim.edges[f"s{layers}->s{layers + 1}"]
    assert users > 0
    assert sim.edges[f"{CLIENT}->s1"].stats["attempts"] == users
    assert leaf.stats["attempts"] == users * (retries + 1) ** layers


@pytest.mark.parametrize("name,verdict", [
    ("checkout", "METASTABLE_FAILURE"),
    ("budget_saves_the_day", "RECOVERED"),
    ("breaker_vs_retry", "RECOVERED"),
    ("deep_chain", "RECOVERED"),
    ("healthy_baseline", "HEALTHY"),
])
def test_example_verdicts(name, verdict):
    assert simulate(load_example(name), with_recommendations=False)["verdict"] == verdict


def test_same_seed_gives_same_result():
    def run():
        report = simulate(load_example("checkout"), with_recommendations=False)
        for key in ("id", "timeline_url", "sim"):
            report.pop(key)
        return report

    assert run() == run()


def test_cycle_is_rejected():
    cfg = chain(layers=2, retries=0)
    cfg.services["s3"].calls = ["s1"]
    result = check_config(cfg)
    assert not result["valid"]
    assert "cycle" in result["errors"][0].lower()


def test_api_health_and_examples():
    assert client.get("/health").json()["status"] == "ok"
    assert {e["name"] for e in client.get("/examples").json()} == set(EXAMPLES)


def test_api_simulate_and_timeline():
    response = client.post("/simulate?recommend=false", content=EXAMPLES["healthy_baseline"]["yaml"])
    assert response.status_code == 200
    assert client.get(response.json()["timeline_url"]).status_code == 200


def test_api_rejects_empty_body():
    assert client.post("/simulate", content="").status_code == 400
