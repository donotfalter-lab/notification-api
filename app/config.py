from dataclasses import dataclass, replace
from functools import lru_cache

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL


LOADTEST_DAILY_EMAIL_QUOTA = 10_000_000
POSTGRES_RESERVED_CONNECTIONS = 3  # Postgres's superuser_reserved_connections default


@dataclass(frozen=True)
class PlanLimits:
    plan: str
    rps: float
    burst: int
    daily_email_quota: int


class Settings(BaseSettings):
    """API settings. All configuration comes from environment variables (or a local .env)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    postgres_user: str
    postgres_password: SecretStr
    postgres_db: str
    postgres_host: str
    postgres_port: int = 5432

    db_echo: bool = False
    # Database connections are capped per process. The API and every worker check at
    # startup that API_PROCESSES * DB_POOL_SIZE + WORKER_REPLICAS * WORKER_DB_POOL_SIZE
    # stays within DB_CONNECTION_BUDGET (Postgres allows 100, 3 reserved; 84 leaves room
    # for psql, migrations and monitoring).
    db_pool_size: int = Field(default=9, ge=1)  # per API process
    worker_db_pool_size: int = Field(default=8, ge=1)  # per worker; also caps its concurrent jobs
    api_processes: int = Field(default=1, ge=1)  # uvicorn --workers (docker compose passes it in)
    worker_replicas: int = Field(default=1, ge=1)  # worker containers (docker compose passes it in)
    db_connection_budget: int = Field(default=84, ge=1)
    # Everything else that connects to Postgres must fit too: postgres_exporter keeps
    # one connection, and Postgres keeps 3 of max_connections for superusers.
    postgres_max_connections: int = Field(default=100, ge=1)
    db_exporter_connections: int = Field(default=1, ge=0)
    # How long to wait for a free connection before answering 503.
    db_pool_timeout_seconds: float = Field(default=5, gt=0)
    db_connect_timeout_seconds: float = Field(default=5, gt=0)
    # Postgres stops any single statement that runs longer than this.
    db_statement_timeout_seconds: float = Field(default=10, gt=0)

    # No client waits longer than this for a response (504). Admin reports get more time.
    request_timeout_seconds: float = Field(default=10, gt=0)
    admin_request_timeout_seconds: float = Field(default=60, gt=0)

    redis_url: str

    # Bearer token for /admin endpoints.
    admin_token: SecretStr
    # How long a valid API key lookup stays cached in Redis.
    api_key_cache_ttl_seconds: int = 60

    # Per-plan limits. Rate limit = token bucket: refills at RPS tokens/second
    # and holds at most BURST tokens; each /v1 request spends one token.
    rate_limit_free_rps: float = Field(default=10, gt=0)
    rate_limit_free_burst: int = Field(default=20, ge=1)
    rate_limit_pro_rps: float = Field(default=100, gt=0)
    rate_limit_pro_burst: int = Field(default=200, ge=1)
    # Emails per tenant per UTC day (each email in a batch counts).
    daily_email_quota_free: int = Field(default=5_000, ge=0)
    daily_email_quota_pro: int = Field(default=100_000, ge=0)

    # Backpressure: once a tenant has this many jobs waiting, its new sends get 503
    # (other tenants are unaffected) until its queue drains.
    tenant_max_queue: int = Field(default=20_000, ge=1)
    tenant_backpressure_retry_after_seconds: int = Field(default=5, ge=1)

    # Idempotency-Key on POST /v1/notifications/batch. A repeat of a batch that is still
    # being processed waits up to this long for it, then gets 409...
    batch_idempotency_wait_seconds: float = Field(default=2, ge=0)
    # ...and a claim still "processing" after this long belongs to a request that died
    # before creating anything, so a retry may take it over. Must be well above
    # REQUEST_TIMEOUT_SECONDS (the work behind a 504 is still running).
    batch_idempotency_stale_seconds: float = Field(default=60, gt=0)

    # Load testing: every plan's daily email quota becomes LOADTEST_DAILY_EMAIL_QUOTA,
    # so load tests measure the queue, not the quota. Rate limits still apply.
    loadtest_mode: bool = False

    def plan_limits(self, plan: str) -> "PlanLimits":
        """Limits for a plan; unknown plans get the free limits."""
        if plan == "pro":
            limits = PlanLimits("pro", self.rate_limit_pro_rps, self.rate_limit_pro_burst, self.daily_email_quota_pro)
        else:
            limits = PlanLimits("free", self.rate_limit_free_rps, self.rate_limit_free_burst, self.daily_email_quota_free)
        if self.loadtest_mode:
            limits = replace(limits, daily_email_quota=LOADTEST_DAILY_EMAIL_QUOTA)
        return limits

    @model_validator(mode="after")
    def _connections_fit_the_budget(self):
        total = self.api_processes * self.db_pool_size + self.worker_replicas * self.worker_db_pool_size
        if total > self.db_connection_budget:
            raise ValueError(
                f"database connections over budget: API_PROCESSES {self.api_processes} x DB_POOL_SIZE "
                f"{self.db_pool_size} + WORKER_REPLICAS {self.worker_replicas} x WORKER_DB_POOL_SIZE "
                f"{self.worker_db_pool_size} = {total} > DB_CONNECTION_BUDGET {self.db_connection_budget}. "
                "Lower a pool size or the number of processes."
            )
        usable = self.postgres_max_connections - POSTGRES_RESERVED_CONNECTIONS
        if self.db_connection_budget + self.db_exporter_connections > usable:
            raise ValueError(
                f"DB_CONNECTION_BUDGET {self.db_connection_budget} + DB_EXPORTER_CONNECTIONS "
                f"{self.db_exporter_connections} > {usable} (POSTGRES_MAX_CONNECTIONS "
                f"{self.postgres_max_connections} minus {POSTGRES_RESERVED_CONNECTIONS} reserved). "
                "Lower DB_CONNECTION_BUDGET."
            )
        return self

    @field_validator("admin_token")
    @classmethod
    def _admin_token_long_enough(cls, value: SecretStr) -> SecretStr:
        if len(value.get_secret_value()) < 16:
            raise ValueError("ADMIN_TOKEN must be at least 16 characters")
        return value

    @property
    def database_url(self) -> URL:
        return URL.create(
            "postgresql+asyncpg",
            username=self.postgres_user,
            password=self.postgres_password.get_secret_value(),
            host=self.postgres_host,
            port=self.postgres_port,
            database=self.postgres_db,
        )


class WorkerSettings(Settings):
    """Extra settings only the email worker needs (the API never loads these)."""

    smtp_host: str
    smtp_port: int = 1025
    smtp_from: str
    smtp_timeout_seconds: float = Field(default=10, gt=0)

    # Prometheus scrapes each worker at http://<worker>:WORKER_METRICS_PORT/metrics.
    worker_metrics_port: int = Field(default=9100, ge=1, le=65535)

    # Fake a real email provider: random latency up to this many ms...
    smtp_delay_ms: int = Field(default=50, ge=0)
    # ...and this share of sends fail on purpose (0.0 - 1.0).
    smtp_fail_rate: float = Field(default=0.02, ge=0, le=1)

    worker_concurrency: int = Field(default=20, ge=1)
    # Bulkhead: max jobs of any single tenant in flight at once, across all workers.
    tenant_max_inflight: int = Field(default=5, ge=1)
    worker_max_attempts: int = Field(default=5, ge=1)
    # Retry n waits base * 2^(n-1) seconds (plus jitter), capped at worker_retry_max_seconds.
    worker_retry_base_seconds: float = Field(default=1, gt=0)
    worker_retry_max_seconds: float = Field(default=300, gt=0)
    # On SIGTERM, how long to wait for in-flight jobs before giving up.
    worker_shutdown_timeout_seconds: float = Field(default=25, gt=0)


@lru_cache
def get_settings() -> Settings:
    return Settings()


@lru_cache
def get_worker_settings() -> WorkerSettings:
    return WorkerSettings()
