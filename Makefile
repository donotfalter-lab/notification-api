# Load tests. Each target starts the stack in load-test mode (see
# docker-compose.loadtest.yml), then runs one k6 script.
#   make load
#   TIME_SCALE=0.1 make load    same shape, 10x shorter (not for `noisy`)
#   make dev                    back to the normal dev setup

COMPOSE := docker compose -f docker-compose.yml -f docker-compose.loadtest.yml
K6 := $(COMPOSE) run --rm k6 run
TESTS := smoke load stress spike soak

.PHONY: $(TESTS) noisy up dev

$(TESTS): up
	$(K6) /loadtests/$@.js

noisy: up
	$(K6) /loadtests/noisy_neighbor.js

up:
	@test -e loadtests/keys.json || { echo "loadtests/keys.json is missing. With the stack up, run: docker compose exec api python -m scripts.seed"; exit 1; }
	$(COMPOSE) up -d --wait api worker mailpit

dev:
	docker compose up -d --wait api worker
