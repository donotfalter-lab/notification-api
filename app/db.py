from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.config import Settings, get_settings


def make_engine(settings: Settings, pool_size: int) -> AsyncEngine:
    """Engine with a hard cap of `pool_size` connections for this process.

    When all are busy, callers wait up to DB_POOL_TIMEOUT_SECONDS for one, instead of
    opening more and exhausting Postgres (max_overflow=0)."""
    return create_async_engine(
        settings.database_url,
        echo=settings.db_echo,
        pool_pre_ping=True,
        pool_size=pool_size,
        max_overflow=0,
        pool_timeout=settings.db_pool_timeout_seconds,
        connect_args={
            "timeout": settings.db_connect_timeout_seconds,
            # Enforced by Postgres, so a stuck query ends cleanly (milliseconds).
            "server_settings": {"statement_timeout": str(int(settings.db_statement_timeout_seconds * 1000))},
        },
    )


engine = make_engine(get_settings(), get_settings().db_pool_size)

SessionLocal = async_sessionmaker(engine, expire_on_commit=False)


async def get_session() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency: one session per request."""
    async with SessionLocal() as session:
        yield session
