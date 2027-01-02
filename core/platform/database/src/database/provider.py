"""Enterprise PostgreSQL async connection pool and AsyncSession factory."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

import structlog
from sqlalchemy import exc, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from database.constants import (
    DEFAULT_DB_COMMAND_TIMEOUT_SECONDS,
    DEFAULT_DB_IDLE_IN_TX_TIMEOUT_MS,
    DEFAULT_DB_MAX_OVERFLOW,
    DEFAULT_DB_POOL_RECYCLE_SECONDS,
    DEFAULT_DB_POOL_SIZE,
    DEFAULT_DB_POOL_TIMEOUT_SECONDS,
    DEFAULT_DB_STATEMENT_TIMEOUT_MS,
)
from database.exceptions import DatabaseConfigurationError
from database.utils import is_postgres_dsn, normalize_to_asyncpg, redact_database_url

logger = structlog.get_logger(__name__)


def _validate_pool_and_timeout_options(
    *,
    pool_size: int,
    max_overflow: int,
    pool_recycle: int,
    pool_timeout: float,
    command_timeout_seconds: float | None,
    statement_timeout_ms: int | None,
    idle_in_transaction_session_timeout_ms: int | None,
) -> None:
    if isinstance(pool_size, bool) or pool_size <= 0:
        raise DatabaseConfigurationError("pool_size must be a positive integer.")
    if isinstance(max_overflow, bool) or max_overflow < 0:
        raise DatabaseConfigurationError("max_overflow must be a non-negative integer.")
    if isinstance(pool_recycle, bool) or pool_recycle < -1:
        raise DatabaseConfigurationError("pool_recycle must be >= -1 seconds.")
    if isinstance(pool_timeout, bool) or pool_timeout <= 0:
        raise DatabaseConfigurationError("pool_timeout must be a positive number of seconds.")
    if command_timeout_seconds is not None and (
        isinstance(command_timeout_seconds, bool) or command_timeout_seconds <= 0
    ):
        raise DatabaseConfigurationError(
            "command_timeout_seconds must be a positive number of seconds."
        )
    if statement_timeout_ms is not None and (
        isinstance(statement_timeout_ms, bool) or statement_timeout_ms < 0
    ):
        raise DatabaseConfigurationError("statement_timeout_ms must be a non-negative integer.")
    if idle_in_transaction_session_timeout_ms is not None and (
        isinstance(idle_in_transaction_session_timeout_ms, bool)
        or idle_in_transaction_session_timeout_ms < 0
    ):
        raise DatabaseConfigurationError(
            "idle_in_transaction_session_timeout_ms must be a non-negative integer."
        )


def _build_connect_args(
    *,
    server_settings: dict[str, str] | None,
    statement_cache_size: int | None,
    command_timeout_seconds: float | None,
    statement_timeout_ms: int | None,
    idle_in_transaction_session_timeout_ms: int | None,
) -> dict[str, int | float | dict[str, str]]:
    connect_args: dict[str, int | float | dict[str, str]] = {}
    is_pgbouncer_tx_mode = statement_cache_size == 0

    merged_settings: dict[str, str] = dict(server_settings) if server_settings else {}
    effective_stmt_ms = (
        statement_timeout_ms
        if statement_timeout_ms is not None
        else (None if is_pgbouncer_tx_mode else DEFAULT_DB_STATEMENT_TIMEOUT_MS)
    )
    effective_idle_tx_ms = (
        idle_in_transaction_session_timeout_ms
        if idle_in_transaction_session_timeout_ms is not None
        else (None if is_pgbouncer_tx_mode else DEFAULT_DB_IDLE_IN_TX_TIMEOUT_MS)
    )
    if effective_stmt_ms is not None and "statement_timeout" not in merged_settings:
        merged_settings["statement_timeout"] = str(effective_stmt_ms)
    if (
        effective_idle_tx_ms is not None
        and "idle_in_transaction_session_timeout" not in merged_settings
    ):
        merged_settings["idle_in_transaction_session_timeout"] = str(effective_idle_tx_ms)

    if merged_settings:
        connect_args["server_settings"] = merged_settings
    if statement_cache_size is not None:
        connect_args["statement_cache_size"] = statement_cache_size
    if command_timeout_seconds is not None:
        connect_args["command_timeout"] = command_timeout_seconds
    return connect_args


def get_async_engine(
    url: str,
    pool_size: int = DEFAULT_DB_POOL_SIZE,
    max_overflow: int = DEFAULT_DB_MAX_OVERFLOW,
    pool_pre_ping: bool = True,
    pool_recycle: int = DEFAULT_DB_POOL_RECYCLE_SECONDS,
    pool_timeout: float = DEFAULT_DB_POOL_TIMEOUT_SECONDS,
    echo: bool = False,
    server_settings: dict[str, str] | None = None,
    statement_cache_size: int | None = None,
    command_timeout_seconds: float | None = DEFAULT_DB_COMMAND_TIMEOUT_SECONDS,
    statement_timeout_ms: int | None = None,
    idle_in_transaction_session_timeout_ms: int | None = None,
) -> AsyncEngine:
    """Create and configure a hardened SQLAlchemy AsyncEngine for PostgreSQL."""
    clean_url = url.strip() if url else ""
    if not clean_url:
        logger.error("database_url_validation_failed", reason="URL string is empty or unconfigured")
        raise DatabaseConfigurationError(
            "Cannot initialize database engine: database connection URL is empty or unconfigured."
        )
    safe_url = redact_database_url(clean_url)
    if not is_postgres_dsn(clean_url):
        logger.error("database_url_validation_failed", reason="Unsupported non-PostgreSQL DSN")
        raise DatabaseConfigurationError(
            "Integrena deployment cells require a PostgreSQL connection URL.",
            url=safe_url,
        )
    _validate_pool_and_timeout_options(
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_recycle=pool_recycle,
        pool_timeout=pool_timeout,
        command_timeout_seconds=command_timeout_seconds,
        statement_timeout_ms=statement_timeout_ms,
        idle_in_transaction_session_timeout_ms=idle_in_transaction_session_timeout_ms,
    )

    try:
        normalized_url = normalize_to_asyncpg(clean_url)
    except (exc.ArgumentError, ValueError) as norm_err:
        logger.error("database_url_normalization_failed", reason=str(norm_err))
        raise DatabaseConfigurationError(
            f"Failed to normalize database connection URL: {norm_err}",
            url=safe_url,
        ) from norm_err

    connect_args = _build_connect_args(
        server_settings=server_settings,
        statement_cache_size=statement_cache_size,
        command_timeout_seconds=command_timeout_seconds,
        statement_timeout_ms=statement_timeout_ms,
        idle_in_transaction_session_timeout_ms=idle_in_transaction_session_timeout_ms,
    )

    try:
        engine = create_async_engine(
            normalized_url,
            echo=echo,
            pool_pre_ping=pool_pre_ping,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_recycle=pool_recycle,
            pool_timeout=pool_timeout,
            connect_args=connect_args,
        )
    except (exc.ArgumentError, ValueError) as arg_err:
        logger.error("database_url_parse_failed", reason=str(arg_err))
        raise DatabaseConfigurationError(
            f"Failed to parse database connection URL: {arg_err}",
            url=safe_url,
        ) from arg_err

    logger.info(
        "database_engine_created",
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_pre_ping=pool_pre_ping,
        pool_recycle=pool_recycle,
        pool_timeout=pool_timeout,
        statement_cache_size=statement_cache_size,
        command_timeout_seconds=command_timeout_seconds,
    )
    return engine


class DatabaseProvider:
    """Centralized single-tenant PostgreSQL connection pool and AsyncSession factory."""

    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self.session_factory = async_sessionmaker(
            self.engine,
            expire_on_commit=False,
            class_=AsyncSession,
        )

    @classmethod
    def from_url(
        cls,
        url: str,
        pool_size: int = DEFAULT_DB_POOL_SIZE,
        max_overflow: int = DEFAULT_DB_MAX_OVERFLOW,
        pool_pre_ping: bool = True,
        pool_recycle: int = DEFAULT_DB_POOL_RECYCLE_SECONDS,
        pool_timeout: float = DEFAULT_DB_POOL_TIMEOUT_SECONDS,
        echo: bool = False,
        server_settings: dict[str, str] | None = None,
        statement_cache_size: int | None = None,
        command_timeout_seconds: float | None = DEFAULT_DB_COMMAND_TIMEOUT_SECONDS,
        statement_timeout_ms: int | None = None,
        idle_in_transaction_session_timeout_ms: int | None = None,
    ) -> DatabaseProvider:
        engine = get_async_engine(
            url=url,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_pre_ping=pool_pre_ping,
            pool_recycle=pool_recycle,
            pool_timeout=pool_timeout,
            echo=echo,
            server_settings=server_settings,
            statement_cache_size=statement_cache_size,
            command_timeout_seconds=command_timeout_seconds,
            statement_timeout_ms=statement_timeout_ms,
            idle_in_transaction_session_timeout_ms=idle_in_transaction_session_timeout_ms,
        )
        return cls(engine=engine)

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        async with self.session_factory() as session:
            yield session

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        """Yield a single auto-committing ACID transaction (commits on exit, rolls back on error)."""
        async with self.session() as session, session.begin():
            yield session

    @contextlib.asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        """Yield a single REPEATABLE READ READ ONLY snapshot transaction."""
        async with self.session_factory() as session, session.begin():
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            yield session

    async def close(self) -> None:
        await self.engine.dispose()
        logger.info("database_engine_disposed")
