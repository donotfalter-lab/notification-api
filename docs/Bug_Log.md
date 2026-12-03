# Bug Log

Every bug found while building and load testing this notification API: what happened, why, how it was fixed, and the measured result.

## Engineering bugs (found by testing)

| # | Problem | Cause | Fix | Result | Status |
| --- | --- | --- | --- | --- | --- |
| 1 | One tenant's flood delayed every tenant's email (noisy neighbor) | One shared first-in-first-out queue | Per-tenant queues, round-robin scheduling, 5-in-flight cap per tenant, backpressure at 20,000 queued | Quiet tenants' p95 delivery: 315 to 320 s before, 81 to 99 ms after (baseline 73 to 75 ms); rechecked after later fixes at 92 to 105 ms | Fixed |
| 2 | Postgres ran out of connections under heavy load (500 errors) | Up to 135 connections possible (API 60 + workers 75) against a limit of 100 | Capped connection pools (84 total); a request waits up to 5 s for a connection, then gets 503 with Retry-After | 1,071 500s in the stress test before; 0 after in full-length spike, stress, and load tests | Fixed |
| 3 | Some requests appeared to hang for up to 5 min 44 s under stress | Mostly the host PC/WSL pausing (logged "Clock change detected"); no timeouts to guard against real hangs | 504 after 10 s (60 s for /admin); Postgres statement timeout of 10 s | Longest request 3.44 s in stress, even with another 4-minute host pause during the run | Fixed |
| 4 | First request-timeout version leaked database connections until Postgres was full | Cancelling in-progress work left connections unreturned | A timed-out request returns 504, but its work is not cancelled | No connection errors in full-length runs | Fixed |
| 5 | Workers used about 9 ms of CPU per email and topped out at about 155 emails/s with 3 workers | A new SMTP connection for every email (5,019 connects for 5,000 emails), heavy email header parsing, ORM overhead per job (found with cProfile) | Reused SMTP connections, lighter `compat32` message policy, prebuilt SQL instead of ORM objects; 6 workers with a startup connection-budget check (4 x 9 + 6 x 8 = 84) | 6.2 ms CPU per email (down 33%); about 265 emails/s delivered; workers at 58% CPU instead of 100% | Fixed |
| 6 | Workers claimed up to 20 jobs but had only 12 database connections | Extra claimed jobs sat idle while counting against their tenant's in-flight limit | A worker runs at most `WORKER_DB_POOL_SIZE` jobs at once | Covered by a new test | Fixed |
| 7 | Stress test started with 63,668 jobs left over from the previous test | Load tests ran back to back | Every `make` test waits for the queue to drain (up to 15 min) and stops if no workers are running | All full-length runs started with an empty queue | Fixed |
| 8 | Delivery stats mixed one load-test run with the run before it | Stats covered the last 5 minutes, not just the current run | Added `?since=` so each k6 report covers exactly one run | Each report covers one run | Fixed |
| 9 | Quota tests failed when `LOADTEST_MODE=true` | Load-test mode raises daily quotas, which the tests did not expect | Tests always assume normal quotas | Full test suite passes | Fixed |
| 10 | Queue stats showed `workers: 0` while workers were running | Not a code bug: the test ran right after the host had been idle, so worker heartbeats had expired | None needed; wait for workers to check in after the host wakes | Every later run shows `workers: 3` | Resolved |
| 11 | Normal load test (100 users) gets 503 backpressure | Per-tenant cap: 5 jobs in flight x about 68 ms per job = about 74 emails/s per tenant, while the two largest tenants send more | Burst scheduling tried and shelved (it slowed quiet tenants); workers made faster and scaled to 6 | 907 refused (3.0%) before; 842 refused (2.85%) after; load p95 171 ms (within threshold) | Open: tuning `TENANT_MAX_INFLIGHT` |
| 12 | Batch endpoint ignores `Idempotency-Key` | The batch endpoint did not support the header, so a retried batch (for example after a 504) created and sent every email again | Per-tenant key stored with a unique constraint; a repeat returns the original batch (same ids), a different body gets 422, a request still in progress gets 409 with Retry-After, and the rows and the key's "completed" state commit together | A retried batch creates no new rows and sends nothing twice; two simultaneous identical requests create one batch | Fixed |

## Local setup issues

| Problem | Fix |
| --- | --- |
| `docker: command not found` in WSL | Installed Docker Engine inside WSL |
| `.env not found` on `docker compose up` | `cp .env.example .env` |
| `permission denied` on `docker.sock` in a new terminal | `newgrp docker`, or `wsl --shutdown` to make it permanent |
| `ModuleNotFoundError: No module named 'app'` when seeding | Run as a module: `python -m scripts.seed` |
| `ModuleNotFoundError: No module named 'redis'` | Rebuild the image after adding packages: `docker compose up --build` |
| API crashed at startup: `redis_url` and `admin_token` missing | Add new settings to `.env` after each phase (`diff .env.example .env`) |
| `.env` parse error on line 13 | A shell command had been pasted into `.env`; removed it |
| WSL "Catastrophic failure" (`Wsl/Service/E_UNEXPECTED`) | Restart the computer, or `Restart-Service WslService` as admin |