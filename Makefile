# Load tests. Each target starts the stack in load-test mode (see
# docker-compose.loadtest.yml), waits for the queue to drain, then runs one k6 script.
#   make load
#   TIME_SCALE=0.1 make load    same shape, 10x shorter (not for `noisy`)
#   DRAIN_TIMEOUT=1800 make load    wait up to 30 min for the queue (default 15)
#   make dev                    back to the normal dev setup

COMPOSE := docker compose -f docker-compose.yml -f docker-compose.loadtest.yml
K6 := $(COMPOSE) run --rm k6 run
TESTS := smoke load stress spike soak
DRAIN_TIMEOUT ?= 900

.PHONY: $(TESTS) noisy up drain dev

$(TESTS): drain
	$(K6) /loadtests/$@.js

noisy: drain
	$(K6) /loadtests/noisy_neighbor.js

up:
	@test -e loadtests/keys.json || { echo "loadtests/keys.json is missing. With the stack up, run: docker compose exec api python -m scripts.seed"; exit 1; }
	$(COMPOSE) up -d --wait api worker mailpit

drain: up
	$(COMPOSE) exec -T api python -m scripts.wait_for_drain --timeout $(DRAIN_TIMEOUT)

dev:
	docker compose up -d --wait api worker
