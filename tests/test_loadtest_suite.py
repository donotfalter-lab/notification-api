"""Static checks on the load-test suite (the k6 scripts themselves run in k6)."""

import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ["smoke", "load", "stress", "spike", "soak"]


@pytest.mark.parametrize("name", SCRIPTS)
def test_script_uses_shared_journey_and_a_ramping_executor(name):
    source = (ROOT / "loadtests" / f"{name}.js").read_text()
    assert "./lib/config.js" in source and "./lib/journey.js" in source
    assert re.search(r"executor: 'ramping-(vus|arrival-rate)'", source)


def test_thresholds():
    source = (ROOT / "loadtests" / "lib" / "config.js").read_text()
    assert "http_req_duration: ['p(95)<200', 'p(99)<500']" in source
    assert "http_req_failed: ['rate<0.01']" in source
    assert "checks: ['rate>0.99']" in source
    assert "expectedStatuses(200, 202, 429, 503)" in source


def test_backpressure_is_expected_and_tracked_like_rate_limiting():
    config = (ROOT / "loadtests" / "lib" / "config.js").read_text()
    journey = (ROOT / "loadtests" / "lib" / "journey.js").read_text()
    assert "new Rate('backpressure')" in config and "new Rate('rate_limited')" in config
    # Only a 503 that carries Retry-After counts as backpressure (and passes its check).
    assert "res.status === 503 && !!res.headers['Retry-After']" in journey
    assert "backpressure.add(isBackpressure, tags)" in journey
    assert "|| isBackpressure" in journey


def test_compose_override_scales_api_and_workers_without_reload():
    services = yaml.safe_load((ROOT / "docker-compose.loadtest.yml").read_text())["services"]
    assert "--workers ${API_PROCESSES:-4}" in services["api"]["command"]
    assert "--reload" not in services["api"]["command"]
    assert services["worker"]["deploy"]["replicas"] == "${WORKER_REPLICAS:-6}"
    # Every process gets the real counts, for the connection budget check.
    for name in ("api", "worker"):
        env = services[name]["environment"]
        assert env["API_PROCESSES"] == "${API_PROCESSES:-4}" and env["WORKER_REPLICAS"] == "${WORKER_REPLICAS:-6}"


def test_makefile_has_a_target_per_test():
    makefile = (ROOT / "Makefile").read_text()
    declared = re.search(r"^TESTS := (.+)$", makefile, re.M).group(1).split()
    assert declared == SCRIPTS
    assert re.search(r"^noisy:", makefile, re.M)


def test_every_k6_target_streams_results_to_prometheus():
    makefile = (ROOT / "Makefile").read_text()
    # Recursive (=), so $@ is the target being run, not empty.
    assert re.search(r"^K6 = .*-o experimental-prometheus-rw --tag testid=\$@$", makefile, re.M)
    k6 = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]["k6"]["environment"]
    assert k6["K6_PROMETHEUS_RW_SERVER_URL"] == "http://prometheus:9090/api/v1/write"
    assert k6["K6_PROMETHEUS_RW_TREND_STATS"] == "p(95),p(99),avg"


def test_prometheus_scrapes_every_worker_replica_and_accepts_remote_write():
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]
    assert "--web.enable-remote-write-receiver" in services["prometheus"]["command"]
    config = yaml.safe_load((ROOT / "observability" / "prometheus.yml").read_text())
    assert config["global"]["scrape_interval"] == "5s"
    jobs = {job["job_name"]: job for job in config["scrape_configs"]}
    assert jobs["worker"]["dns_sd_configs"] == [{"names": ["worker"], "type": "A", "port": 9100, "refresh_interval": "10s"}]
    assert {"api", "worker", "redis", "postgres", "cadvisor", "container_labels"} <= jobs.keys()


def test_dashboard_has_every_row():
    import json

    dashboard = json.loads((ROOT / "observability" / "grafana" / "dashboards" / "notification-api.json").read_text())
    rows = [p["title"].split(":")[0] for p in dashboard["panels"] if p["type"] == "row"]
    assert rows == ["Infra", "API", "Tenants", "Queue", "Delivery", "k6 (load test client)"]
    exprs = " ".join(t["expr"] for p in dashboard["panels"] for t in p.get("targets", []))
    for metric in ("container_cpu_usage_seconds_total", "http_requests_total", "rate_limited_total",
                   "backpressure_total", "emails_sent_total", "queue_depth", "inflight_jobs", "dead_letter_depth",
                   "email_delivery_latency_seconds_bucket", "job_duration_seconds_bucket",
                   "pg_stat_activity_count", "redis_memory_used_bytes", "k6_vus", "k6_http_req_duration_p95"):
        assert metric in exprs, metric


def test_every_load_test_starts_from_an_empty_notifications_table():
    makefile = (ROOT / "Makefile").read_text()
    assert re.search(r"^\$\(TESTS\): reset-data$", makefile, re.M)
    assert re.search(r"^noisy: reset-data$", makefile, re.M)
    assert re.search(r"^reset-data: drain$", makefile, re.M)  # never truncate under queued jobs
    recipe = makefile.split("reset-data: drain", 1)[1].split("\n\n", 1)[0]
    assert '"TRUNCATE notifications, notification_batches"' in recipe  # tenants, customers, keys stay
    assert "TRUNCATE tenants" not in recipe and "customers" not in recipe.split("echo")[0]
    assert "restart mailpit" in recipe
    assert "KEEP_DATA" in recipe


def test_k6_sends_a_unique_idempotency_key_with_every_send_and_batch():
    journey = (ROOT / "loadtests" / "lib" / "journey.js").read_text()
    assert "params('send', 'POST /v1/notifications', idempotencyKey())" in journey
    assert "params('batch', 'POST /v1/notifications/batch', idempotencyKey())" in journey
    config = (ROOT / "loadtests" / "lib" / "config.js").read_text()
    # Time, virtual user, iteration and a random part: never repeats, even across runs.
    assert "return `k6-${Date.now()}-${__VU}-${__ITER}-${Math.random().toString(36).slice(2, 10)}`;" in config
