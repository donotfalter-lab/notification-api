# Load tests. Each target starts the stack in load-test mode (see
# docker-compose.loadtest.yml), waits for the queue to drain, empties the
# notifications table and Mailpit (reset-data), then runs one k6 script.
#   make load
#   KEEP_DATA=1 make load       skip reset-data (keep earlier notifications)
#   make reset-data             only empty notifications + Mailpit
#   TIME_SCALE=0.1 make load    same shape, 10x shorter (not for `noisy`)
#   DRAIN_TIMEOUT=1800 make load    wait up to 30 min for the queue (default 15)
#   make dev                    back to the normal dev setup
# Watch a run live in Grafana: http://localhost:3000

COMPOSE := docker compose -f docker-compose.yml -f docker-compose.loadtest.yml
# Every run also streams its results to Prometheus (shown on the Grafana dashboard),
# tagged with testid=<target>.
K6 = $(COMPOSE) run --rm k6 run -o experimental-prometheus-rw --tag testid=$@
OBSERVABILITY := prometheus grafana redis_exporter postgres_exporter cadvisor container_labels
TESTS := smoke load stress spike soak
DRAIN_TIMEOUT ?= 900

.PHONY: $(TESTS) noisy up drain reset-data dev

$(TESTS): reset-data
	$(K6) /loadtests/$@.js

noisy: reset-data
	$(K6) /loadtests/noisy_neighbor.js

up:
	@test -e loadtests/keys.json || { echo "loadtests/keys.json is missing. With the stack up, run: docker compose exec api python -m scripts.seed"; exit 1; }
	$(COMPOSE) up -d --wait api worker mailpit $(OBSERVABILITY)

drain: up
	$(COMPOSE) exec -T api python -m scripts.wait_for_drain --timeout $(DRAIN_TIMEOUT)

# Every test starts from the same state: a big notifications table makes the API and
# workers measurably slower (p95 171 ms fresh vs ~225 ms with 738k rows). Keeps
# tenants, customers and API keys, so loadtests/keys.json stays valid. Runs after
# drain, so no queued job points at a deleted row; the dead-letter list is cleared
# for the same reason.
reset-data: drain
	@if [ -n "$(KEEP_DATA)" ]; then echo "KEEP_DATA is set: keeping notifications"; else \
	  $(COMPOSE) exec -T postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -qc "TRUNCATE notifications, notification_batches"' && \
	  $(COMPOSE) exec -T redis redis-cli DEL notifications:dead > /dev/null && \
	  $(COMPOSE) restart mailpit && \
	  $(COMPOSE) up -d --wait mailpit && \
	  echo "reset-data: notifications, batches and Mailpit emptied (tenants, customers, API keys kept)"; fi

dev:
	docker compose up -d --wait api worker $(OBSERVABILITY)
