"""aiohttp API for the minimal read-only Schwab gateway."""

from __future__ import annotations

import asyncio
import datetime as dt
import functools
import math
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Literal, NoReturn, Protocol, cast, get_args

from aiohttp import web
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel
from schwab_gateway_sdk.models import (
    ChainMetadataResponseV1,
    GatewayHealthV1,
    GatewayReadinessV1,
    HistoryResponseV1,
    MoverIndex,
    MoversResponseV1,
    OptionChainResponseV1,
    OptionChainV1,
    OrderBookRecentResponseV1,
    OrderBookStreamEnvelopeV1,
    PartialQuoteResponseV1,
    QuoteResponseV1,
    SessionHistoryResponseV1,
    SessionHistoryV1,
    SpotResponseV1,
)
from schwab_token_store import (
    TokenManagerHealth,
    TokenManagerState,
)

from schwab_gateway.admission import (
    AdmissionCapacityError,
    AdmissionController,
    AdmissionPolicy,
)
from schwab_gateway.auth import (
    AUTHENTICATOR_KEY,
    POSITION_QUOTES_CAPABILITY,
    PRINCIPAL_KEY,
    InternalKeyAuthenticator,
    PriorityClass,
    authentication_middleware,
    require_capability,
)
from schwab_gateway.failures import (
    FailureMetadata,
    ReadCooldowns,
    classify,
    read_recovery,
    upstream_failures,
)
from schwab_gateway.latency import LATENCY_BUCKETS, option_chain_stage
from schwab_gateway.logging import get_logger
from schwab_gateway.order_book_store import OrderBookSnapshotStore, OrderBookVenue
from schwab_gateway.scheduler import (
    ExecutionScheduler,
    SchedulerCapacityError,
    SchedulerQueueTimeoutError,
    SchedulerUpstreamTimeoutError,
)
from schwab_gateway.symbols import SYMBOL_PATTERN, is_option_symbol, is_quote_symbol
from schwab_gateway.upstream import (
    ChainMetadataUpstream,
    HistoryUpstream,
    MoversUpstream,
    OptionChainUpstream,
    QuoteUpstream,
    SessionHistoryUpstream,
    SpotUpstream,
    UpstreamMalformedError,
    UpstreamUnavailableError,
)

log = get_logger(__name__)
UTC = dt.timezone.utc
MAX_SYMBOLS = 100
HISTORY_FREQUENCIES = ("daily", "minute")
# (minimum, maximum, default) bars-back bounds per history frequency. The daily default
# is 20, not the direct wrapper's 10, because it matches the equity scanner's actual
# consumer: ButterflyGuy's fetch_avg_volumes/prior_session_pct_change compute a 20-day
# rolling average, so a caller that omits days_back gets a window that already satisfies
# that lookback instead of needing to know to override it. The daily maximum is 250, a
# full trading year, matching the trailing year the live provider now requests from
# Schwab (see ``LiveDataProvider.get_daily_bars``) -- callers like AfterHoursLab's
# event-page "Daily context" chart can ask for a real year of trend instead of ~1 month.
HISTORY_DAYS_BACK_BOUNDS: dict[str, tuple[int, int, int]] = {
    "daily": (1, 250, 20),
    "minute": (1, 5, 1),
}
MOVER_INDEXES = frozenset(
    {
        "$DJI",
        "$COMPX",
        "$SPX",
        "NYSE",
        "NASDAQ",
        "OTCBB",
        "INDEX_ALL",
        "EQUITY_ALL",
        "OPTION_ALL",
        "OPTION_PUT",
        "OPTION_CALL",
    }
)
MOVER_DIRECTIONS = ("up", "down")
SESSION_TYPES = ("regular", "extended")
ORDER_BOOK_VENUES = get_args(OrderBookVenue)
MAX_RECENT_ORDER_BOOK_SNAPSHOTS = 1000
MAX_STREAM_ORDER_BOOK_SYMBOLS = 25
# Prometheus scrapes and the Docker healthcheck were ~70% of all log lines. Their
# successful calls are still counted in `gateway_client_requests_total`; only failures
# are logged.
UNLOGGED_SUCCESSFUL_OPERATIONS = frozenset({"health", "ready", "metrics"})
# Request parameters are public tickers, dates, and bounds (the API key travels in a
# header), but a caller controls their length.
MAX_LOGGED_QUERY_CHARS = 256

gateway_requests = Counter(
    "gateway_client_requests_total",
    "Internal gateway client requests",
    ["operation", "status"],
)
# The protected-failure alert needs the caller's class, which the route name only
# guessed at: background callers read history too, and ButterflyGuy's held-leg quotes
# are protected. A separate series keeps ``gateway_client_requests_total`` unchanged.
# Labels stay bounded: two classes, the registered route names, and HTTP statuses.
gateway_priority_requests = Counter(
    "gateway_priority_requests_total",
    "Authenticated gateway requests by the caller's priority class",
    ["priority_class", "operation", "status"],
)
gateway_consumer_requests = Counter(
    "gateway_consumer_requests_total",
    "Authenticated requests by configured consumer, priority, operation and status",
    ["consumer", "priority_class", "operation", "status"],
)
gateway_consumer_failures = Counter(
    "gateway_consumer_failures_total",
    "Authenticated failed requests by bounded internal failure reason",
    ["consumer", "priority_class", "operation", "reason"],
)
gateway_latency = Histogram(
    "gateway_client_request_latency_seconds",
    "Internal gateway request latency",
    ["operation"],
    buckets=LATENCY_BUCKETS,
)
gateway_admission = Counter(
    "gateway_admission_total",
    "Bounded gateway admission decisions",
    ["priority_class", "outcome"],
)
gateway_event_loop_lag = Gauge(
    "gateway_event_loop_lag_seconds",
    "Delay beyond the expected event-loop observation interval",
)
# The gauge only holds the latest sample, so a scrape can miss a spike and no percentile
# can be computed from it. The histogram records every sample, which is what the
# full-session gate "event-loop lag p99 below 100 ms" needs; 0.1 is a bucket boundary.
gateway_event_loop_lag_distribution = Histogram(
    "gateway_event_loop_lag_distribution_seconds",
    "Every event-loop lag sample, for percentile and spike-count queries",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
EVENT_LOOP_LAG_INTERVAL_SECONDS = 1.0
MAX_LOGGED_MISSING_QUOTE_SYMBOLS = 10
gateway_quote_partial_responses = Counter(
    "gateway_quote_partial_responses_total",
    "Quote reads where Schwab omitted one or more requested symbols",
    ["outcome"],
)

# Market-data reads whose protected 503/504s the request alert counts. Order-book
# routes are left out: the stream is disabled in production and answers 503 by design.
PROTECTED_ALERT_OPERATIONS = (
    "quotes_v1",
    "spot_v1",
    "chain_v1",
    "option_chain_v1",
    "history_v1",
    "movers_v1",
    "session_history_v1",
)

Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]
ResponseBuilder = Callable[[], Awaitable[BaseModel]]
UPSTREAM_TIMEOUT_MESSAGE = "market data upstream timed out"
UPSTREAM_UNAVAILABLE_MESSAGE = "market data upstream is unavailable"
UPSTREAM_MALFORMED_MESSAGE = "market data upstream returned invalid data"

UPSTREAM_KEY = web.AppKey("gateway_quote_upstream", QuoteUpstream)
SPOT_UPSTREAM_KEY = web.AppKey("gateway_spot_upstream", SpotUpstream)
CHAIN_UPSTREAM_KEY = web.AppKey("gateway_chain_upstream", ChainMetadataUpstream)
OPTION_CHAIN_UPSTREAM_KEY = web.AppKey("gateway_option_chain_upstream", OptionChainUpstream)
HISTORY_UPSTREAM_KEY = web.AppKey("gateway_history_upstream", HistoryUpstream)
MOVERS_UPSTREAM_KEY = web.AppKey("gateway_movers_upstream", MoversUpstream)
SESSION_HISTORY_UPSTREAM_KEY = web.AppKey(
    "gateway_session_history_upstream", SessionHistoryUpstream
)
READ_COOLDOWNS_KEY = web.AppKey("gateway_read_cooldowns", ReadCooldowns)
QUEUED_CHAINS_KEY = web.AppKey("gateway_queued_chains", dict)
FAILURE_REASON_KEY = web.ResponseKey("gateway_failure_reason", str)
# The Schwab endpoint family each scheduler operation calls. A 429 cools only its own
# family (see ``ReadCooldowns``). The chain summary and the full chain are the same
# ``/chains`` read. Spot is a single-symbol ``/quotes`` read; grouping it with batch
# quotes is an assumption, since no quote or spot read has been throttled to tell them
# apart. Daily, minute and session history are all ``/pricehistory``.
SCHWAB_THROTTLE_FAMILIES = {
    "option_chain": "chains",
    "chain_metadata": "chains",
    "spot": "quotes",
    "quotes": "quotes",
    "history": "price_history",
    "session_history": "price_history",
    "movers": "movers",
}
UPSTREAM_TIMEOUT_KEY = web.AppKey("gateway_upstream_timeout", float)
PROTECTED_QUEUE_TIMEOUT_KEY = web.AppKey("gateway_protected_queue_timeout", float)
BACKGROUND_QUEUE_TIMEOUT_KEY = web.AppKey("gateway_background_queue_timeout", float)
TOKEN_READINESS_PROVIDER_KEY = web.AppKey(
    "gateway_token_readiness_provider", "TokenReadinessProvider"
)
EXECUTION_SCHEDULER_KEY = web.AppKey("gateway_execution_scheduler", ExecutionScheduler)
ORDER_BOOK_STORE_KEY = web.AppKey("gateway_order_book_store", OrderBookSnapshotStore)
ORDER_BOOK_STREAM_ADMISSION_KEY = web.AppKey(
    "gateway_order_book_stream_admission", AdmissionController
)
ORDER_BOOK_MAX_AGE_KEY = web.AppKey("gateway_order_book_max_age_seconds", float)


class TokenReadinessProvider(Protocol):
    """Injected boundary for the token manager's bounded readiness state."""

    def health(self) -> TokenManagerHealth: ...


class StaticTokenReadinessProvider:
    """Deterministic fake-only readiness provider for the demo runner."""

    def __init__(self, state: TokenManagerState) -> None:
        self._state = state

    def health(self) -> TokenManagerHealth:
        return TokenManagerHealth(
            state=self._state,
            reason="static_provider",
            updated_at=dt.datetime.now(UTC),
        )


class _UnavailableSpotUpstream:
    """Fail closed when an app declares no spot surface."""

    async def get_spot(self, _symbol: str) -> NoReturn:
        raise UpstreamUnavailableError("spot upstream is not configured")


class _UnavailableChainMetadataUpstream:
    """Fail closed when an app declares no chain-metadata surface."""

    async def get_chain_metadata(self, _symbol: str, _expiration: dt.date) -> NoReturn:
        raise UpstreamUnavailableError("chain upstream is not configured")


class _UnavailableOptionChainUpstream:
    """Fail closed when an app declares no full option-chain surface."""

    async def get_option_chain(self, _symbol: str, _expiration: dt.date) -> NoReturn:
        raise UpstreamUnavailableError("option-chain upstream is not configured")


class _UnavailableHistoryUpstream:
    """Fail closed when an app declares no history surface."""

    async def get_history(self, _symbol: str, _frequency: str, _days_back: int) -> NoReturn:
        raise UpstreamUnavailableError("history upstream is not configured")


class _UnavailableMoversUpstream:
    """Fail closed when an app declares no movers surface."""

    async def get_movers(self, _index: str, _direction: str) -> NoReturn:
        raise UpstreamUnavailableError("movers upstream is not configured")


class _UnavailableSessionHistoryUpstream:
    """Fail closed when an app declares no session-history surface."""

    async def get_session_history(self, _symbol: str, _date: dt.date, _session: str) -> NoReturn:
        raise UpstreamUnavailableError("session history upstream is not configured")


class _UnavailableTokenReadinessProvider:
    """Fail closed when an app has no injected readiness dependency."""

    def health(self) -> TokenManagerHealth:
        return TokenManagerHealth(
            state=TokenManagerState.UNINITIALIZED,
            reason="provider_not_configured",
            updated_at=dt.datetime.now(UTC),
        )


READINESS_REASON_BY_STATE = {
    TokenManagerState.UNINITIALIZED: "token_not_checked",
    TokenManagerState.READY: "token_ready",
    TokenManagerState.REFRESHING: "token_refreshing",
    TokenManagerState.MISSING: "token_missing",
    TokenManagerState.CORRUPT: "token_corrupt",
    TokenManagerState.EXPIRED: "refresh_token_expired",
    TokenManagerState.REVOKED: "token_revoked",
    TokenManagerState.REAUTHORIZATION_REQUIRED: "token_reauthorization_required",
    TokenManagerState.LOCK_TIMEOUT: "token_lock_timeout",
    TokenManagerState.REFRESH_FAILED: "token_refresh_failed",
    TokenManagerState.PERSISTENCE_FAILED: "token_persistence_failed",
}
READINESS_UNAVAILABLE_REASON = "token_readiness_unavailable"


def _json(model: BaseModel, *, status: int = 200) -> web.Response:
    # Pydantic's native encoder is ~2.5x faster than model_dump + json.dumps on a large
    # option chain, and emits the same JSON document.
    if isinstance(model, OptionChainResponseV1):
        with option_chain_stage.labels(stage="http_encode").time():
            payload = model.model_dump_json()
    else:
        payload = model.model_dump_json()
    return web.Response(text=payload, status=status, content_type="application/json")


def _error(
    code: str, message: str, status: int, *, reason: str | None = None
) -> web.Response:
    response = web.json_response(
        {
            "schema_version": "1.0",
            "error": {"code": code, "message": message},
        },
        status=status,
    )
    response[FAILURE_REASON_KEY] = reason or code
    return response


def _parse_symbols(request: web.Request, *, allow_options: bool = False) -> tuple[str, ...]:
    value = request.query.get("symbols", "")
    symbols = tuple(part.strip().upper() for part in value.split(",") if part.strip())
    if not symbols:
        raise _InvalidRequestError("at least one symbol is required")
    if len(symbols) > MAX_SYMBOLS:
        raise _InvalidRequestError(f"at most {MAX_SYMBOLS} symbols are allowed")
    if len(set(symbols)) != len(symbols):
        raise _InvalidRequestError("symbols must be unique")
    valid_symbol = is_quote_symbol if allow_options else SYMBOL_PATTERN.fullmatch
    if any(not valid_symbol(symbol) for symbol in symbols):
        raise _InvalidRequestError("one or more symbols are invalid")
    return symbols


def _parse_symbol(request: web.Request) -> str:
    symbol = request.query.get("symbol", "").strip().upper()
    if not symbol:
        raise _InvalidRequestError("a symbol is required")
    if not SYMBOL_PATTERN.fullmatch(symbol):
        raise _InvalidRequestError("the symbol is invalid")
    return symbol


def _parse_iso_date(
    request: web.Request, name: str, *, required_message: str, format_message: str
) -> dt.date:
    value = request.query.get(name, "").strip()
    if not value:
        raise _InvalidRequestError(required_message)
    if len(value) != 10:
        raise _InvalidRequestError(format_message)
    try:
        return dt.date.fromisoformat(value)
    except ValueError as exc:
        raise _InvalidRequestError(format_message) from exc


def _parse_expiration(request: web.Request) -> dt.date:
    return _parse_iso_date(
        request,
        "expiration",
        required_message="an expiration is required",
        format_message="the expiration must be an ISO-8601 date",
    )


def _parse_session_date(request: web.Request) -> dt.date:
    return _parse_iso_date(
        request,
        "date",
        required_message="a date is required",
        format_message="the date must be an ISO-8601 date",
    )


def _parse_session(request: web.Request) -> Literal["regular", "extended"]:
    value = request.query.get("session", "").strip().lower()
    if value not in SESSION_TYPES:
        raise _InvalidRequestError("session must be 'regular' or 'extended'")
    return value  # type: ignore[return-value]


def _parse_allow_partial(request: web.Request) -> bool:
    value = request.query.get("allow_partial", "false").strip().lower()
    if value not in ("true", "false"):
        raise _InvalidRequestError("allow_partial must be 'true' or 'false'")
    return value == "true"


def _parse_frequency(request: web.Request) -> Literal["daily", "minute"]:
    value = request.query.get("frequency", "daily").strip().lower()
    if value not in HISTORY_FREQUENCIES:
        raise _InvalidRequestError("frequency must be 'daily' or 'minute'")
    return value  # type: ignore[return-value]


def _parse_days_back(request: web.Request, frequency: Literal["daily", "minute"]) -> int:
    minimum, maximum, default = HISTORY_DAYS_BACK_BOUNDS[frequency]
    value = request.query.get("days_back", "").strip()
    if not value:
        return default
    try:
        days_back = int(value)
    except ValueError as exc:
        raise _InvalidRequestError("days_back must be an integer") from exc
    if not minimum <= days_back <= maximum:
        raise _InvalidRequestError(f"days_back must be between {minimum} and {maximum}")
    return days_back


def _parse_index(request: web.Request) -> MoverIndex:
    value = request.query.get("index", "").strip().upper()
    if value not in MOVER_INDEXES:
        raise _InvalidRequestError("index must be one of the supported Schwab mover indexes")
    return cast(MoverIndex, value)


def _parse_direction(request: web.Request) -> Literal["up", "down"]:
    value = request.query.get("direction", "up").strip().lower()
    if value not in MOVER_DIRECTIONS:
        raise _InvalidRequestError("direction must be 'up' or 'down'")
    return value  # type: ignore[return-value]


def _parse_order_book_venue(request: web.Request) -> OrderBookVenue:
    value = request.query.get("venue", "").strip().upper()
    if value not in ORDER_BOOK_VENUES:
        raise _InvalidRequestError("venue must be 'NASDAQ' or 'NYSE'")
    return cast(OrderBookVenue, value)


def _parse_order_book_limit(request: web.Request) -> int:
    raw = request.query.get("limit", "100").strip()
    try:
        limit = int(raw)
    except ValueError as exc:
        raise _InvalidRequestError("limit must be an integer") from exc
    if not 1 <= limit <= MAX_RECENT_ORDER_BOOK_SNAPSHOTS:
        raise _InvalidRequestError(f"limit must be between 1 and {MAX_RECENT_ORDER_BOOK_SNAPSHOTS}")
    return limit


class _InvalidRequestError(ValueError):
    """A query parameter failed validation; answered with 400 ``invalid_request``."""


def _market_data_handler(handler: Handler) -> Handler:
    """Require ``market_data:read``, then answer parameter validation failures with 400.

    Handlers parse their parameters before anything else, so the fixed order stays
    capability, validation, readiness, admission, upstream. Only the parsers raise
    ``_InvalidRequestError``; an upstream ``ValueError`` is never reported as a 400.
    """

    @functools.wraps(handler)
    async def checked(request: web.Request) -> web.StreamResponse:
        principal = request[PRINCIPAL_KEY]
        position_quotes = (
            handler.__name__ == "quotes"
            and POSITION_QUOTES_CAPABILITY in principal.capabilities
        )
        denied = None if position_quotes else require_capability(request, "market_data:read")
        if denied is not None:
            return denied
        try:
            return await handler(request)
        except _InvalidRequestError as exc:
            return _error("invalid_request", str(exc), 400)

    return checked


@web.middleware
async def audit_middleware(request: web.Request, handler: Handler) -> web.StreamResponse:
    started = time.perf_counter()
    status = 500
    response = None
    operation = request.match_info.route.name or "unknown"
    try:
        response = await handler(request)
        status = response.status
        return response
    except web.HTTPException as exc:
        status = exc.status
        raise
    except asyncio.CancelledError:
        # The client disconnected before the handler produced a response. This is
        # not a server error; record it under its own status so it neither inflates
        # the 5xx rate nor hides which caller went away.
        status = 499
        raise
    finally:
        principal = request.get(PRINCIPAL_KEY)
        caller = principal.client_id if principal is not None else "anonymous"
        elapsed = time.perf_counter() - started
        gateway_requests.labels(operation=operation, status=str(status)).inc()
        if principal is not None:
            gateway_priority_requests.labels(
                priority_class=principal.priority_class.value,
                operation=operation,
                status=str(status),
            ).inc()
            gateway_consumer_requests.labels(
                consumer=principal.client_id, priority_class=principal.priority_class.value,
                operation=operation, status=str(status),
            ).inc()
            if status >= 400:
                reason = (
                    response.get(FAILURE_REASON_KEY, f"http_{status}")
                    if response is not None else f"http_{status}"
                )
                gateway_consumer_failures.labels(
                    consumer=principal.client_id, priority_class=principal.priority_class.value,
                    operation=operation, reason=reason,
                ).inc()
        gateway_latency.labels(operation=operation).observe(elapsed)
        if status >= 400 or operation not in UNLOGGED_SUCCESSFUL_OPERATIONS:
            fields: dict[str, object] = {}
            if request.query_string:
                # Keeps the parameters the retired aiohttp access log used to carry.
                fields["query"] = request.query_string[:MAX_LOGGED_QUERY_CHARS]
            log.info(
                "gateway_request",
                caller=caller,
                operation=operation,
                status=status,
                latency_ms=round(elapsed * 1000, 2),
                **fields,
            )


async def health(_request: web.Request) -> web.Response:
    return _json(
        GatewayHealthV1(
            status="ok",
            timestamp=dt.datetime.now(UTC),
        )
    )


TOKEN_REFRESH_GRACE_SECONDS = 0.25


async def _not_ready_response(app: web.Application) -> web.Response | None:
    """Allow a brief atomic token write to finish, then require READY.

    schwab-py's write callback marks REFRESHING during token persistence. Rejecting
    that short transition caused otherwise healthy protected reads to return 503.
    Wait asynchronously only for REFRESHING; failures still fail closed and /ready
    continues to report the actual state immediately.
    """
    state, _reason = _token_readiness(app)
    if state is TokenManagerState.REFRESHING:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + min(TOKEN_REFRESH_GRACE_SECONDS, app[UPSTREAM_TIMEOUT_KEY])
        while state is TokenManagerState.REFRESHING:
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            await asyncio.sleep(min(0.01, remaining))
            state, _reason = _token_readiness(app)
    if state is TokenManagerState.READY:
        return None
    return _error("gateway_not_ready", "gateway is not ready", 503)


def _token_readiness(app: web.Application) -> tuple[TokenManagerState, str]:
    try:
        manager_health = app[TOKEN_READINESS_PROVIDER_KEY].health()
        state = manager_health.state
        reason = READINESS_REASON_BY_STATE.get(state)
    except Exception:
        state = TokenManagerState.UNINITIALIZED
        reason = None
        log.warning("gateway_readiness_provider_failed", reason="provider_unavailable")
    if reason is None:
        state = TokenManagerState.UNINITIALIZED
        reason = READINESS_UNAVAILABLE_REASON
    return state, reason


async def ready(request: web.Request) -> web.Response:
    state, reason = _token_readiness(request.app)
    is_ready = state is TokenManagerState.READY
    return _json(
        GatewayReadinessV1(
            status="ready" if is_ready else "not_ready",
            timestamp=dt.datetime.now(UTC),
            token_state=state.value,
            reason=reason,
        ),
        status=200 if is_ready else 503,
    )


async def metrics(_request: web.Request) -> web.Response:
    return web.Response(body=generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


async def _observe_event_loop_lag() -> None:
    loop = asyncio.get_running_loop()
    expected = loop.time() + EVENT_LOOP_LAG_INTERVAL_SECONDS
    while True:
        await asyncio.sleep(EVENT_LOOP_LAG_INTERVAL_SECONDS)
        now = loop.time()
        lag = max(0.0, now - expected)
        gateway_event_loop_lag.set(lag)
        gateway_event_loop_lag_distribution.observe(lag)
        expected = now + EVENT_LOOP_LAG_INTERVAL_SECONDS


async def event_loop_lag_context(_app: web.Application) -> AsyncIterator[None]:
    """Expose one process-level loop-lag sample for the application lifetime.

    Registered only by the live runner: the demo app serves static fakes under no
    real load, so a lag sample from it would mean nothing.
    """
    task = asyncio.create_task(_observe_event_loop_lag())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        gateway_event_loop_lag.set(0.0)


async def execution_scheduler_context(app: web.Application) -> AsyncIterator[None]:
    """Drain detached worker work before graceful application shutdown completes."""
    yield
    await app[EXECUTION_SCHEDULER_KEY].shutdown()


@_market_data_handler
async def quotes(request: web.Request) -> web.Response:
    symbols = _parse_symbols(request, allow_options=True)
    allow_partial = _parse_allow_partial(request)
    if POSITION_QUOTES_CAPABILITY in request[PRINCIPAL_KEY].capabilities and (
        len(symbols) > 3 or not all(is_option_symbol(symbol) for symbol in symbols)
    ):
        raise _InvalidRequestError("position quotes require up to three exact option symbols")

    async def build_response() -> BaseModel:
        result = await request.app[UPSTREAM_KEY].get_quotes(symbols)
        by_symbol = {quote.symbol: quote for quote in result}
        if set(by_symbol) == set(symbols):
            ordered = tuple(by_symbol[symbol] for symbol in symbols)
            if allow_partial:
                return PartialQuoteResponseV1(quotes=ordered, missing_symbols=())
            return QuoteResponseV1(quotes=ordered)
        # A partial set is served only to callers that opted in, and only when every
        # returned symbol was requested. An empty result for a batch or a foreign
        # result says more about the upstream than about any one ticker, but an empty
        # result for a single symbol unambiguously names that ticker as unquotable.
        serve_partial = (
            allow_partial
            and (bool(by_symbol) or len(symbols) == 1)
            and set(by_symbol) <= set(symbols)
        )
        _log_partial_quote_response(symbols, by_symbol, served=serve_partial)
        if not serve_partial:
            raise UpstreamMalformedError("upstream returned a partial symbol set")
        return PartialQuoteResponseV1(
            quotes=tuple(by_symbol[symbol] for symbol in symbols if symbol in by_symbol),
            missing_symbols=tuple(symbol for symbol in symbols if symbol not in by_symbol),
        )

    return await _serve_upstream(
        request,
        "quotes",
        build_response,
        timeout_message="quote upstream timed out",
        unavailable_message="quote upstream is unavailable",
        malformed_message="quote upstream returned invalid data",
    )


def _log_partial_quote_response(
    requested: tuple[str, ...], returned: dict[str, object], *, served: bool = False
) -> None:
    """Name the symbols Schwab omitted so a bad ticker can be found.

    Symbols are public tickers the caller already validated; the list is bounded so a
    large scanner batch cannot produce an unbounded log line. A partial set served to an
    opted-in caller logs at info; one that failed the request (a 502) logs a warning.
    """
    missing = [symbol for symbol in requested if symbol not in returned]
    unexpected = sorted(set(returned) - set(requested))
    outcome = "served_partial" if served else "failed"
    gateway_quote_partial_responses.labels(outcome=outcome).inc()
    emit = log.info if served else log.warning
    emit(
        "gateway_quote_partial_symbol_set",
        outcome=outcome,
        requested_count=len(requested),
        missing_count=len(missing),
        missing_symbols=missing[:MAX_LOGGED_MISSING_QUOTE_SYMBOLS],
        unexpected_count=len(unexpected),
    )


class _RateLimitedReadError(UpstreamUnavailableError, FailureMetadata):
    def __init__(self, seconds: float) -> None:
        UpstreamUnavailableError.__init__(self, "upstream cooldown active")
        FailureMetadata.__init__(self, "rate_limited", seconds)


def _cooldown_seconds(failure: FailureMetadata) -> float:
    return max(1.0, failure.retry_after or 1.0)


def _arm_cooldown(request: web.Request, operation_name: str, failure: FailureMetadata) -> None:
    """Record one observed Schwab 429. Called only where an upstream call ran."""
    seconds = _cooldown_seconds(failure)
    family = SCHWAB_THROTTLE_FAMILIES.get(operation_name)
    cooldowns = request.app[READ_COOLDOWNS_KEY]
    now = asyncio.get_running_loop().time()
    scope = cooldowns.arm(family, seconds, now)
    log.warning(
        "gateway_upstream_cooldown_armed",
        operation=operation_name,
        scope=scope,
        cooldown_seconds=cooldowns.remaining(family, now),
        retry_after_provided=failure.retry_after is not None,
    )


def _failure_response(
    request: web.Request, exc: BaseException, message: str, operation_name: str,
    *, shared: bool = False,
) -> web.Response:
    """Map a failure to its response. Never arms or extends a cooldown.

    A rate-limited response always carries ``Retry-After``: the gateway rejects this
    family locally until then, so a caller that retries sooner only spends a request.
    """
    failure = classify(exc)
    if failure.cause == "rate_limited":
        remaining = request.app[READ_COOLDOWNS_KEY].remaining(
            SCHWAB_THROTTLE_FAMILIES.get(operation_name), asyncio.get_running_loop().time()
        )
        reason = "upstream_rate_limited"
        if isinstance(exc, _RateLimitedReadError):
            reason = "cooldown_rejected"
        elif shared:
            reason = "shared_upstream_rate_limited"
        response = _error("upstream_rate_limited", message, 503, reason=reason)
        response.headers["Retry-After"] = str(
            math.ceil(max(remaining, _cooldown_seconds(failure)))
        )
        return response
    code = "upstream_connect_timeout" if failure.cause == "connect_timeout" else (
        "upstream_unavailable"
    )
    return _error(code, message, 503)


async def _serve_upstream(
    request: web.Request,
    operation_name: str,
    build_response: ResponseBuilder,
    *,
    timeout_message: str = UPSTREAM_TIMEOUT_MESSAGE,
    unavailable_message: str = UPSTREAM_UNAVAILABLE_MESSAGE,
    malformed_message: str = UPSTREAM_MALFORMED_MESSAGE,
) -> web.Response:
    """Readiness, admission, timeout, and upstream classification for a market-data read.

    Callers must have already checked capability and validated their parameters, so this
    preserves the quote handler's fixed order: capability, validation, readiness,
    admission, upstream.

    ``build_response`` returns the response model; it is serialized only after the
    scheduler releases the single Schwab execution slot, so encoding a large payload
    neither holds that slot nor counts against the upstream execution budget.
    """
    not_ready = await _not_ready_response(request.app)
    if not_ready is not None:
        return not_ready

    principal = request[PRINCIPAL_KEY]
    priority = principal.priority_class
    admitted = False
    try:
        queue_timeout = request.app[
            PROTECTED_QUEUE_TIMEOUT_KEY
            if priority is PriorityClass.PROTECTED
            else BACKGROUND_QUEUE_TIMEOUT_KEY
        ]
        loop = asyncio.get_running_loop()
        # Conservatively charge initial queueing and backoff to the execution budget.
        # Never renew this deadline for a replacement attempt.
        deadline = loop.time() + request.app[UPSTREAM_TIMEOUT_KEY]
        cooldowns = request.app[READ_COOLDOWNS_KEY]
        family = SCHWAB_THROTTLE_FAMILIES.get(operation_name)

        async def guarded_response() -> BaseModel:
            # Work queued before a 429 in its own family is shed at dispatch. The
            # rejection reports the remaining cooldown and never re-arms it.
            cooldown = cooldowns.remaining(family, loop.time())
            if cooldown > 0:
                read_recovery.labels(outcome="cooldown_rejected").inc()
                raise _RateLimitedReadError(cooldown)
            try:
                return await build_response()
            except UpstreamUnavailableError as exc:
                failure = classify(exc)
                if failure.cause == "rate_limited":
                    _arm_cooldown(request, operation_name, failure)
                raise

        for attempt in range(2):
            cooldown = cooldowns.remaining(family, loop.time())
            if cooldown > 0:
                read_recovery.labels(outcome="cooldown_rejected").inc()
                response = _error(
                    "upstream_rate_limited", unavailable_message, 503,
                    reason="cooldown_rejected",
                )
                response.headers["Retry-After"] = str(math.ceil(cooldown))
                return response
            try:
                result = await request.app[EXECUTION_SCHEDULER_KEY].execute(
                    priority,
                    operation_name,
                    guarded_response,
                    queue_timeout_seconds=queue_timeout if attempt == 0 else min(
                        queue_timeout, max(.001, deadline - loop.time())
                    ),
                    execution_timeout_seconds=request.app[UPSTREAM_TIMEOUT_KEY]
                    if attempt == 0 else max(.001, deadline - loop.time()),
                    request_deadline=deadline if attempt else None,
                    position_critical=(
                        operation_name == "quotes"
                        and POSITION_QUOTES_CAPABILITY in principal.capabilities
                    ),
                )
                break
            except UpstreamUnavailableError as exc:
                admitted = True
                failure = classify(exc)
                if failure.cause == "rate_limited":
                    # No automatic 429 retry; fail closed with safe metadata.
                    return _failure_response(request, exc, unavailable_message, operation_name)
                if failure.cause == "connect_timeout":
                    if attempt == 0 and operation_name in {
                        "spot", "quotes", "option_chain", "chain_metadata", "history",
                        "movers", "session_history",
                    } and deadline - loop.time() >= 1.1:
                        # The failed operation has completed and released its transaction.
                        # Sleep outside scheduler ownership; cancellation stops the retry.
                        read_recovery.labels(outcome="connection_retry").inc()
                        await asyncio.sleep(.1)
                        continue
                    read_recovery.labels(outcome="connection_exhausted").inc()
                    return _error("upstream_connect_timeout", unavailable_message, 503)
                raise
        admitted = True
        return _json(result)
    except SchedulerCapacityError:
        gateway_admission.labels(
            priority_class=priority.value,
            outcome="rejected",
        ).inc()
        return _error(
            "gateway_capacity_exceeded",
            "gateway request capacity is unavailable",
            429,
        )
    except SchedulerQueueTimeoutError:
        admitted = True
        return _error(
            "gateway_queue_timeout",
            "gateway worker queue wait timed out",
            503,
        )
    except SchedulerUpstreamTimeoutError:
        upstream_failures.labels(operation=operation_name, cause="scheduler_timeout").inc()
        admitted = True
        return _error("upstream_timeout", timeout_message, 504)
    except UpstreamUnavailableError:
        admitted = True
        return _error("upstream_unavailable", unavailable_message, 503)
    except (UpstreamMalformedError, ValueError):
        admitted = True
        return _error("upstream_malformed", malformed_message, 502)
    finally:
        if admitted:
            gateway_admission.labels(
                priority_class=priority.value,
                outcome="admitted",
            ).inc()


@_market_data_handler
async def spot(request: web.Request) -> web.Response:
    symbol = _parse_symbol(request)

    async def build_response() -> BaseModel:
        result = await request.app[SPOT_UPSTREAM_KEY].get_spot(symbol)
        if result.symbol != symbol:
            raise UpstreamMalformedError("upstream returned a different symbol")
        return SpotResponseV1(spot=result)

    return await _serve_upstream(request, "spot", build_response)


@_market_data_handler
async def chain_metadata(request: web.Request) -> web.Response:
    symbol = _parse_symbol(request)
    expiration = _parse_expiration(request)

    async def build_response() -> BaseModel:
        result = await request.app[CHAIN_UPSTREAM_KEY].get_chain_metadata(symbol, expiration)
        if result.symbol != symbol or result.expiration != expiration:
            raise UpstreamMalformedError("upstream returned a different chain")
        return ChainMetadataResponseV1(chain=result)

    return await _serve_upstream(request, "chain_metadata", build_response)


@_market_data_handler
async def option_chain(request: web.Request) -> web.Response:
    symbol = _parse_symbol(request)
    expiration = _parse_expiration(request)

    upstream = request.app[OPTION_CHAIN_UPSTREAM_KEY]
    served = await _serve_option_chain_without_worker(request, upstream, symbol, expiration)
    if served is not None:
        return served

    async def build_response() -> BaseModel:
        result = await upstream.get_option_chain(symbol, expiration)
        return _option_chain_response(result, symbol, expiration)

    if not (
        callable(getattr(upstream, "cached_option_chain", None))
        and callable(getattr(upstream, "join_inflight_option_chain", None))
    ):
        return await _serve_upstream(request, "option_chain", build_response)

    # Reuse work that is still waiting for the worker. Scope joins to the same
    # priority so a protected caller never inherits a background queue deadline.
    key = (symbol, expiration, request[PRINCIPAL_KEY].priority_class)
    pending = request.app[QUEUED_CHAINS_KEY]
    loop = asyncio.get_running_loop()
    queue_budget = request.app[
        PROTECTED_QUEUE_TIMEOUT_KEY
        if key[2] is PriorityClass.PROTECTED else BACKGROUND_QUEUE_TIMEOUT_KEY
    ]
    deadline = loop.time() + queue_budget + request.app[UPSTREAM_TIMEOUT_KEY]
    waited = False
    while (existing := pending.get(key)) is not None:
        not_ready = await _not_ready_response(request.app)
        if not_ready is not None:
            return not_ready
        # A cancelled owner leaves a sentinel so remaining callers can re-admit.
        # Each caller owns its own response object and audit record.
        waited = True
        try:
            async with asyncio.timeout_at(deadline):
                response = await asyncio.shield(existing)
        except TimeoutError:
            return _error(
                "gateway_queue_timeout", "shared option chain wait timed out", 503,
                reason="coalesced_wait_timeout",
            )
        if response is not None:
            read_recovery.labels(outcome="queued_chain_coalesced").inc()
            copy = web.Response(
                body=response.body, status=response.status, headers=response.headers
            )
            reason = response.get(FAILURE_REASON_KEY)
            if reason is not None:
                copy[FAILURE_REASON_KEY] = (
                    "shared_upstream_rate_limited"
                    if reason == "upstream_rate_limited" else reason
                )
            return copy
    future = loop.create_future()
    pending[key] = future
    response = None
    try:
        if waited:
            # A previous owner disappeared. Do not restart this caller's full
            # deadline while re-admitting its still-needed read.
            try:
                async with asyncio.timeout_at(deadline):
                    response = await _serve_upstream(request, "option_chain", build_response)
            except TimeoutError:
                response = _error(
                    "gateway_queue_timeout", "shared option chain wait timed out", 503,
                    reason="coalesced_wait_timeout",
                )
        else:
            response = await _serve_upstream(request, "option_chain", build_response)
        return response
    finally:
        del pending[key]
        future.set_result(response)


def _option_chain_response(
    result: OptionChainV1, symbol: str, expiration: dt.date
) -> OptionChainResponseV1:
    if result.symbol != symbol or result.expiration != expiration:
        raise UpstreamMalformedError("upstream returned a different option chain")
    return OptionChainResponseV1(option_chain=result)


async def _serve_option_chain_without_worker(
    request: web.Request,
    upstream: OptionChainUpstream,
    symbol: str,
    expiration: dt.date,
) -> web.Response | None:
    """Answer a cache hit or an in-flight duplicate without a scheduler slot.

    Neither issues a Schwab call, so queueing them behind the single execution slot only
    added latency: the 2026-09 investigation measured ~1.5s cache hits caused purely by
    queue wait. Readiness still gates this path so a not-ready gateway fails closed even
    with a warm cache. Returns ``None`` when the read needs a real upstream fetch.
    """
    read_cached = getattr(upstream, "cached_option_chain", None)
    join_inflight = getattr(upstream, "join_inflight_option_chain", None)
    if not callable(read_cached) or not callable(join_inflight):
        return None
    not_ready = await _not_ready_response(request.app)
    if not_ready is not None:
        return not_ready
    try:
        result = read_cached(symbol, expiration)
        if result is None:
            pending = join_inflight(symbol, expiration)
            if pending is None:
                return None
            # The joined fetch was already dispatched under its owner's budget; bound
            # this wait by one full upstream budget rather than queueing for a slot.
            async with asyncio.timeout(request.app[UPSTREAM_TIMEOUT_KEY]):
                result = await pending
        response = _option_chain_response(result, symbol, expiration)
    except TimeoutError:
        return _error("upstream_timeout", UPSTREAM_TIMEOUT_MESSAGE, 504)
    except UpstreamUnavailableError as exc:
        # A joined fetch's 429 was armed once by the request that dispatched it.
        return _failure_response(
            request, exc, UPSTREAM_UNAVAILABLE_MESSAGE, "option_chain", shared=True
        )
    except (UpstreamMalformedError, ValueError):
        return _error("upstream_malformed", UPSTREAM_MALFORMED_MESSAGE, 502)
    return _json(response)


@_market_data_handler
async def history(request: web.Request) -> web.Response:
    symbol = _parse_symbol(request)
    frequency = _parse_frequency(request)
    days_back = _parse_days_back(request, frequency)

    async def build_response() -> BaseModel:
        result = await request.app[HISTORY_UPSTREAM_KEY].get_history(symbol, frequency, days_back)
        if result.symbol != symbol or result.frequency != frequency:
            raise UpstreamMalformedError("upstream returned a different history series")
        return HistoryResponseV1(history=result)

    return await _serve_upstream(request, "history", build_response)


@_market_data_handler
async def movers(request: web.Request) -> web.Response:
    index = _parse_index(request)
    direction = _parse_direction(request)

    async def build_response() -> BaseModel:
        result = await request.app[MOVERS_UPSTREAM_KEY].get_movers(index, direction)
        if result.index != index or result.direction != direction:
            raise UpstreamMalformedError("upstream returned different movers")
        return MoversResponseV1(movers=result)

    return await _serve_upstream(request, "movers", build_response)


@_market_data_handler
async def session_history(request: web.Request) -> web.Response:
    symbol = _parse_symbol(request)
    date = _parse_session_date(request)
    session = _parse_session(request)

    upstream = request.app[SESSION_HISTORY_UPSTREAM_KEY]
    read_cached = getattr(upstream, "cached_session_history", None)
    if callable(read_cached):
        # A completed session is answered from the cache without a scheduler slot, the
        # same way option-chain hits are. Readiness still gates it.
        not_ready = await _not_ready_response(request.app)
        if not_ready is not None:
            return not_ready
        try:
            cached = read_cached(symbol, date, session)
            if cached is not None:
                return _json(_session_history_response(cached, symbol, date, session))
        except (UpstreamMalformedError, ValueError):
            return _error("upstream_malformed", UPSTREAM_MALFORMED_MESSAGE, 502)

    async def build_response() -> BaseModel:
        result = await upstream.get_session_history(symbol, date, session)
        return _session_history_response(result, symbol, date, session)

    return await _serve_upstream(request, "session_history", build_response)


def _session_history_response(
    result: SessionHistoryV1, symbol: str, date: dt.date, session: Literal["regular", "extended"]
) -> SessionHistoryResponseV1:
    if result.symbol != symbol or result.date != date or result.session != session:
        raise UpstreamMalformedError("upstream returned a different session history")
    return SessionHistoryResponseV1(session_history=result)


@_market_data_handler
async def recent_order_book(request: web.Request) -> web.Response:
    """Return bounded recent venue depth without implying a consolidated book."""

    symbol = _parse_symbol(request)
    venue = _parse_order_book_venue(request)
    limit = _parse_order_book_limit(request)
    store = request.app[ORDER_BOOK_STORE_KEY]
    fresh, age_seconds, reason = store.snapshot_health(
        symbol,
        venue,
        max_age_seconds=request.app[ORDER_BOOK_MAX_AGE_KEY],
    )
    if not fresh or age_seconds is None:
        return _error(
            "order_book_unavailable",
            f"order-book snapshot is unavailable ({reason})",
            503,
        )
    snapshots = store.recent(symbol, venue, limit=limit)
    return _json(
        OrderBookRecentResponseV1(
            symbol=symbol,
            venue=venue,
            snapshots=snapshots,
            generated_at=dt.datetime.now(UTC),
            age_seconds=age_seconds,
        )
    )


@_market_data_handler
async def stream_order_book(request: web.Request) -> web.StreamResponse:
    """Stream authenticated snapshots through a bounded slow-consumer queue."""

    symbols = _parse_symbols(request)
    if len(symbols) > MAX_STREAM_ORDER_BOOK_SYMBOLS:
        raise _InvalidRequestError(
            f"at most {MAX_STREAM_ORDER_BOOK_SYMBOLS} order-book stream symbols are allowed"
        )
    venue = _parse_order_book_venue(request)

    store = request.app[ORDER_BOOK_STORE_KEY]
    if store.feed_state(venue) != "connected":
        return _error(
            "order_book_unavailable",
            "order-book feed is not connected",
            503,
        )
    principal = request[PRINCIPAL_KEY]
    try:
        async with request.app[ORDER_BOOK_STREAM_ADMISSION_KEY].admit(principal.priority_class):
            gateway_admission.labels(
                priority_class=principal.priority_class.value,
                outcome="admitted",
            ).inc()
            socket = web.WebSocketResponse(heartbeat=30, autoping=True)
            await socket.prepare(request)
            subscription = store.subscribe(frozenset(symbols), venue)
            try:
                for symbol in symbols:
                    for snapshot in store.recent(symbol, venue, limit=1):
                        envelope = OrderBookStreamEnvelopeV1(snapshot=snapshot)
                        await socket.send_str(envelope.model_dump_json())
                while not socket.closed:
                    snapshot_task = asyncio.create_task(subscription.queue.get())
                    receive_task = asyncio.create_task(socket.receive())
                    done, pending = await asyncio.wait(
                        (snapshot_task, receive_task),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    if receive_task in done:
                        message = receive_task.result()
                        if message.type in {
                            web.WSMsgType.CLOSE,
                            web.WSMsgType.CLOSED,
                            web.WSMsgType.ERROR,
                        }:
                            break
                    if snapshot_task in done:
                        envelope = OrderBookStreamEnvelopeV1(snapshot=snapshot_task.result())
                        await socket.send_str(envelope.model_dump_json())
            finally:
                store.unsubscribe(subscription)
                await socket.close()
            return socket
    except AdmissionCapacityError:
        gateway_admission.labels(
            priority_class=principal.priority_class.value,
            outcome="rejected",
        ).inc()
        return _error(
            "gateway_capacity_exceeded",
            "order-book stream capacity is unavailable",
            429,
        )


def create_app(
    upstream: QuoteUpstream,
    authenticator: InternalKeyAuthenticator,
    *,
    upstream_timeout_seconds: float = 3.0,
    protected_queue_timeout_seconds: float = 7.0,
    background_queue_timeout_seconds: float = 1.0,
    token_readiness_provider: TokenReadinessProvider | None = None,
    admission_policy: AdmissionPolicy | None = None,
    spot_upstream: SpotUpstream | None = None,
    chain_upstream: ChainMetadataUpstream | None = None,
    option_chain_upstream: OptionChainUpstream | None = None,
    history_upstream: HistoryUpstream | None = None,
    movers_upstream: MoversUpstream | None = None,
    session_history_upstream: SessionHistoryUpstream | None = None,
    order_book_store: OrderBookSnapshotStore | None = None,
    order_book_stream_policy: AdmissionPolicy | None = None,
    order_book_max_age_seconds: float = 15.0,
) -> web.Application:
    if not math.isfinite(upstream_timeout_seconds) or upstream_timeout_seconds <= 0:
        raise ValueError("upstream timeout must be positive")
    if any(
        not math.isfinite(value) or value <= 0
        for value in (
            protected_queue_timeout_seconds,
            background_queue_timeout_seconds,
        )
    ):
        raise ValueError("queue timeouts must be positive")
    if order_book_max_age_seconds <= 0:
        raise ValueError("order-book maximum age must be positive")
    app = web.Application(middlewares=[audit_middleware, authentication_middleware])
    app[UPSTREAM_KEY] = upstream
    app[SPOT_UPSTREAM_KEY] = spot_upstream or _UnavailableSpotUpstream()
    app[CHAIN_UPSTREAM_KEY] = chain_upstream or _UnavailableChainMetadataUpstream()
    app[OPTION_CHAIN_UPSTREAM_KEY] = option_chain_upstream or _UnavailableOptionChainUpstream()
    app[HISTORY_UPSTREAM_KEY] = history_upstream or _UnavailableHistoryUpstream()
    app[MOVERS_UPSTREAM_KEY] = movers_upstream or _UnavailableMoversUpstream()
    app[SESSION_HISTORY_UPSTREAM_KEY] = (
        session_history_upstream or _UnavailableSessionHistoryUpstream()
    )
    app[AUTHENTICATOR_KEY] = authenticator
    app[READ_COOLDOWNS_KEY] = ReadCooldowns()
    app[QUEUED_CHAINS_KEY] = {}
    for outcome in (
        "connection_retry", "connection_exhausted", "cooldown_rejected",
        "queued_chain_coalesced",
    ):
        read_recovery.labels(outcome=outcome).inc(0)
    app[UPSTREAM_TIMEOUT_KEY] = upstream_timeout_seconds
    app[PROTECTED_QUEUE_TIMEOUT_KEY] = protected_queue_timeout_seconds
    app[BACKGROUND_QUEUE_TIMEOUT_KEY] = background_queue_timeout_seconds
    app[TOKEN_READINESS_PROVIDER_KEY] = (
        token_readiness_provider or _UnavailableTokenReadinessProvider()
    )
    app[EXECUTION_SCHEDULER_KEY] = ExecutionScheduler(
        admission_policy or AdmissionPolicy(protected_capacity=8, background_capacity=8)
    )
    # Prometheus ``increase()`` needs a zero sample before the first failure. Seed the
    # protected status series so the first 503/504 after process start is alertable.
    for operation in ("spot_v1", "option_chain_v1", "history_v1"):
        for status in ("503", "504"):
            gateway_requests.labels(operation=operation, status=status).inc(0)
    for operation in PROTECTED_ALERT_OPERATIONS:
        for status in ("503", "504"):
            gateway_priority_requests.labels(
                priority_class=PriorityClass.PROTECTED.value, operation=operation, status=status
            ).inc(0)
    app.cleanup_ctx.append(execution_scheduler_context)
    app[ORDER_BOOK_STORE_KEY] = order_book_store or OrderBookSnapshotStore()
    app[ORDER_BOOK_STREAM_ADMISSION_KEY] = AdmissionController(
        order_book_stream_policy or AdmissionPolicy(protected_capacity=4, background_capacity=2)
    )
    app[ORDER_BOOK_MAX_AGE_KEY] = order_book_max_age_seconds
    app.router.add_get("/health", health, name="health")
    app.router.add_get("/ready", ready, name="ready")
    app.router.add_get("/metrics", metrics, name="metrics")
    app.router.add_get("/v1/quotes", quotes, name="quotes_v1")
    app.router.add_get("/v1/spot", spot, name="spot_v1")
    app.router.add_get("/v1/chain", chain_metadata, name="chain_v1")
    app.router.add_get("/v1/option-chain", option_chain, name="option_chain_v1")
    app.router.add_get("/v1/history", history, name="history_v1")
    app.router.add_get("/v1/movers", movers, name="movers_v1")
    app.router.add_get("/v1/session-history", session_history, name="session_history_v1")
    app.router.add_get("/v1/order-book/recent", recent_order_book, name="order_book_recent_v1")
    app.router.add_get("/v1/order-book/stream", stream_order_book, name="order_book_stream_v1")
    return app
