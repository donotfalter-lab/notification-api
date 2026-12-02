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
    assert "expectedStatuses(200, 202, 429)" in source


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
