"""Contract proof for the bounded, normalized full option-chain surface."""

from __future__ import annotations

import asyncio
import datetime as dt

import httpx
import pytest
from aiohttp.test_utils import TestServer
from pydantic import ValidationError
from schwab_gateway_sdk.client import GatewayMarketDataClient
from schwab_gateway_sdk.models import (
    MAX_OPTION_CHAIN_CONTRACTS_V1,
    OptionChainV1,
    OptionContractV1,
)
from schwab_token_store import TokenManagerState
from support import (
    BlockingSpotUpstream,
    EmptyQuoteUpstream,
    FakeReadiness,
    serving,
    single_principal_authenticator,
)

from schwab_gateway.admission import AdmissionPolicy
from schwab_gateway.api import create_app
from schwab_gateway.upstream import (
    OPTION_CHAIN_CACHE_AGE_BUCKETS,
    DirectSchwabOptionChainUpstream,
    UpstreamMalformedError,
    UpstreamUnavailableError,
    normalize_schwab_option_chain,
    normalize_schwab_quote,
    option_chain_crossed_market_normalizations,
    option_chain_negative_intrinsic_value_normalizations,
    option_chain_negative_theoretical_value_normalizations,
    option_chain_negative_time_value_normalizations,
)

UTC = dt.timezone.utc
EXPIRATION = dt.date(2026, 8, 24)
RECEIVED_AT = dt.datetime(2026, 8, 24, 17, 0, 1, tzinfo=UTC)
EVENT_MILLIS = int((RECEIVED_AT - dt.timedelta(seconds=1)).timestamp() * 1000)


def test_cache_age_histogram_covers_the_deployable_ttl_ceiling() -> None:
    assert OPTION_CHAIN_CACHE_AGE_BUCKETS[-5:] == (4, 5, 6, 7, 8)


def _contract(symbol: str, **overrides: object) -> dict[str, object]:
    contract: dict[str, object] = {
        "symbol": symbol,
        "bid": 1.1,
        "ask": 1.3,
        "mark": 1.2,
        "last": 1.15,
        "totalVolume": 17,
        "openInterest": 29,
        "volatility": 18.5,
        "delta": 0.51,
        "gamma": 0.02,
        "theta": -0.11,
        "vega": 0.08,
        "bidSize": 3,
        "askSize": 4,
        "rho": 0.01,
        "intrinsicValue": 2.5,
        "timeValue": 1.2,
        "inTheMoney": True,
        "daysToExpiration": 0,
        "multiplier": 100.0,
        "theoreticalOptionValue": 1.22,
        "quoteTimeInLong": EVENT_MILLIS,
    }
    contract.update(overrides)
    return contract


def _payload() -> dict[str, object]:
    return {
        "underlyingPrice": 6450.25,
        "underlying": {"quoteTime": EVENT_MILLIS},
        "callExpDateMap": {
            "2026-08-24:0": {
                "6450.0": [_contract("SPXW 260824C06450000")],
                "6460.0": [
                    _contract("SPXW 260824C06460000-a"),
                    _contract("SPXW 260824C06460000-b"),
                ],
            },
            "2026-08-25:1": {
                "6450.0": [_contract("SPXW 260825C06450000")],
            },
        },
        "putExpDateMap": {
            "2026-08-24:0": {
                "6450.0": [_contract("SPXW 260824P06450000", delta=-0.49)],
            }
        },
    }


def test_normalizer_preserves_every_consumer_field_and_every_matching_contract() -> None:
    chain = normalize_schwab_option_chain(
        "SPX",
        _payload(),
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert chain.symbol == "SPX"
    assert chain.expiration == EXPIRATION
    assert chain.underlying_price == 6450.25
    assert chain.call_contract_count == 3
    assert chain.put_contract_count == 1
    assert chain.strike_count == 2
    assert chain.event_timestamp == RECEIVED_AT - dt.timedelta(seconds=1)
    assert chain.age_seconds == 1
    assert chain.stale is False
    assert [contract.symbol for contract in chain.contracts] == [
        "SPXW 260824C06450000",
        "SPXW 260824C06460000-a",
        "SPXW 260824C06460000-b",
        "SPXW 260824P06450000",
    ]

    contract = chain.contracts[0]
    assert contract.model_dump(mode="json") == {
        "symbol": "SPXW 260824C06450000",
        "option_type": "CALL",
        "expiration": "2026-08-24",
        "strike": 6450.0,
        "bid": 1.1,
        "ask": 1.3,
        "mark": 1.2,
        "last": 1.15,
        "total_volume": 17,
        "open_interest": 29,
        "volatility": 18.5,
        "delta": 0.51,
        "gamma": 0.02,
        "theta": -0.11,
        "vega": 0.08,
        "bid_size": 3,
        "ask_size": 4,
        "rho": 0.01,
        "intrinsic_value": 2.5,
        "time_value": 1.2,
        "in_the_money": True,
        "days_to_expiration": 0,
        "multiplier": 100.0,
        "theoretical_option_value": 1.22,
        "event_timestamp": "2026-08-24T17:00:00Z",
        "stale": False,
        "age_seconds": 1.0,
        "data_quality_flags": [],
    }


def test_normalizer_maps_schwab_optional_analytics_sentinels_to_null() -> None:
    payload = _payload()
    first_call = payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]
    sentinel_fields = (
        "volatility",
        "delta",
        "gamma",
        "theta",
        "vega",
        "rho",
        "timeValue",
        "theoreticalOptionValue",
    )
    first_call.update({field: -999 for field in sentinel_fields})

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    contract = chain.contracts[0]
    assert contract.bid == 1.1
    assert contract.ask == 1.3
    assert contract.mark == 1.2
    normalized = contract.model_dump(mode="json")
    assert {
        normalized[field]
        for field in (
            "volatility",
            "delta",
            "gamma",
            "theta",
            "vega",
            "rho",
            "time_value",
            "theoretical_option_value",
        )
    } == {None}


@pytest.mark.parametrize("negative_intrinsic_value", [-1e-12, -1.08, -999.0, -14576.492])
def test_normalizer_clamps_finite_negative_intrinsic_value_to_zero(
    negative_intrinsic_value: float,
) -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["intrinsicValue"] = (
        negative_intrinsic_value
    )
    before = option_chain_negative_intrinsic_value_normalizations._value.get()

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    contract = chain.contracts[0]
    assert contract.intrinsic_value == 0.0
    assert (contract.bid, contract.ask, contract.mark) == (1.1, 1.3, 1.2)
    assert option_chain_negative_intrinsic_value_normalizations._value.get() == before + 1


@pytest.mark.parametrize("intrinsic_value", [0.0, 2.5])
def test_normalizer_preserves_zero_and_positive_intrinsic_value(
    intrinsic_value: float,
) -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["intrinsicValue"] = intrinsic_value

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert chain.contracts[0].intrinsic_value == intrinsic_value


@pytest.mark.parametrize(
    "intrinsic_value",
    ["not-a-number", True, float("nan"), float("inf"), float("-inf")],
)
def test_normalizer_rejects_malformed_or_nonfinite_intrinsic_value(
    intrinsic_value: object,
) -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["intrinsicValue"] = intrinsic_value

    with pytest.raises(ValueError, match="intrinsicValue"):
        normalize_schwab_option_chain(
            "SPX",
            payload,
            EXPIRATION,
            received_at=RECEIVED_AT,
            stale_after_seconds=90,
        )


def test_intrinsic_normalization_does_not_mask_an_unsafe_market() -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0].update(
        {"intrinsicValue": -1000.0, "bid": -0.01}
    )

    with pytest.raises(ValidationError, match="prices"):
        normalize_schwab_option_chain(
            "SPX",
            payload,
            EXPIRATION,
            received_at=RECEIVED_AT,
            stale_after_seconds=90,
        )


@pytest.mark.parametrize("negative_time_value", [-265.57, -833.552, -14.6])
def test_normalizer_maps_negative_schwab_time_value_to_null_with_observability(
    negative_time_value: float,
) -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["timeValue"] = negative_time_value
    before = option_chain_negative_time_value_normalizations._value.get()

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert chain.contracts[0].time_value is None
    assert chain.contracts[0].bid == 1.1
    assert chain.contracts[0].ask == 1.3
    assert chain.contracts[0].mark == 1.2
    assert (
        chain.call_contract_count,
        chain.put_contract_count,
        chain.strike_count,
        len(chain.contracts),
    ) == (3, 1, 2, 4)
    assert option_chain_negative_time_value_normalizations._value.get() == before + 1


@pytest.mark.parametrize("negative_theoretical_value", [-0.01, -3.25])
def test_normalizer_maps_negative_schwab_theoretical_value_to_null_with_observability(
    negative_theoretical_value: float,
) -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["theoreticalOptionValue"] = (
        negative_theoretical_value
    )
    before = option_chain_negative_theoretical_value_normalizations._value.get()

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert chain.contracts[0].theoretical_option_value is None
    assert chain.contracts[0].bid == 1.1
    assert chain.contracts[0].ask == 1.3
    assert chain.contracts[0].mark == 1.2
    assert len(chain.contracts) == 4
    assert option_chain_negative_theoretical_value_normalizations._value.get() == before + 1


@pytest.mark.parametrize(
    ("theoretical_value", "expected"),
    [(1.22, 1.22), (0.0, 0.0), (-999.0, None), (None, None)],
)
def test_normalizer_preserves_nonnegative_or_null_theoretical_value(
    theoretical_value: float | None,
    expected: float | None,
) -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["theoreticalOptionValue"] = (
        theoretical_value
    )
    before = option_chain_negative_theoretical_value_normalizations._value.get()

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert chain.contracts[0].theoretical_option_value == expected
    assert option_chain_negative_theoretical_value_normalizations._value.get() == before


@pytest.mark.parametrize(
    ("time_value", "expected"),
    [(1.2, 1.2), (0.0, 0.0), (None, None)],
)
def test_normalizer_preserves_nonnegative_or_null_time_value(
    time_value: float | None,
    expected: float | None,
) -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["timeValue"] = time_value

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert chain.contracts[0].time_value == expected


def test_normalizer_maps_missing_time_value_to_null() -> None:
    payload = _payload()
    del payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["timeValue"]

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert chain.contracts[0].time_value is None


def test_normalizer_conservatively_orders_schwab_ndx_crossed_market() -> None:
    payload = _payload()
    ndx_call = payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]
    ndx_call.update(
        {
            "symbol": "NDX 260824C06450000",
            "bid": 126.2,
            "ask": 126.0,
            "mark": 126.1,
        }
    )
    before = option_chain_crossed_market_normalizations._value.get()

    chain = normalize_schwab_option_chain(
        "NDX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    contract = chain.contracts[0]
    assert (contract.bid, contract.ask, contract.mark) == (126.0, 126.2, 126.1)
    assert "crossed_market_normalized" in contract.data_quality_flags
    assert "crossed_markets_normalized" in chain.data_quality_flags
    assert (
        chain.call_contract_count,
        chain.put_contract_count,
        chain.strike_count,
        len(chain.contracts),
    ) == (3, 1, 2, 4)
    assert option_chain_crossed_market_normalizations._value.get() == before + 1


@pytest.mark.parametrize(
    ("bid", "ask"),
    [(1.0, -0.1), (float("inf"), 1.0)],
)
def test_normalizer_does_not_repair_unsafe_crossed_prices(
    bid: float,
    ask: float,
) -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0].update({"bid": bid, "ask": ask})

    with pytest.raises(ValidationError, match="prices"):
        normalize_schwab_option_chain(
            "NDX",
            payload,
            EXPIRATION,
            received_at=RECEIVED_AT,
            stale_after_seconds=90,
        )


def test_mixed_age_chain_keeps_rows_and_counts_without_aggregate_stale() -> None:
    payload = _payload()
    stale_millis = int((RECEIVED_AT - dt.timedelta(minutes=2)).timestamp() * 1000)
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["quoteTimeInLong"] = stale_millis

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert len(chain.contracts) == 4
    assert chain.call_contract_count == 3
    assert chain.put_contract_count == 1
    assert chain.strike_count == 2
    assert chain.contracts[0].stale is True
    assert all(not contract.stale for contract in chain.contracts[1:])
    assert chain.event_timestamp == RECEIVED_AT - dt.timedelta(seconds=1)
    assert chain.age_seconds == 1
    assert chain.stale is False
    assert "stale_contracts_present" in chain.data_quality_flags
    assert "stale" not in chain.data_quality_flags


async def test_quiet_contract_remains_fresh_with_bounded_live_policy() -> None:
    """A valid quiet leg must not disappear at the former 90-second boundary."""
    payload = _payload()
    quiet_millis = int((RECEIVED_AT - dt.timedelta(seconds=120)).timestamp() * 1000)
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["quoteTimeInLong"] = quiet_millis
    clock = _Clock()
    upstream = DirectSchwabOptionChainUpstream(
        _Provider(payload),
        monotonic_clock=clock.monotonic,
        utcnow=clock.utcnow,
    )

    chain = await upstream.get_option_chain("XSP", EXPIRATION)

    assert chain.contracts[0].age_seconds == 120
    assert chain.contracts[0].stale is False
    assert "stale" not in chain.contracts[0].data_quality_flags


def test_quiet_contract_policy_remains_fail_closed_after_five_minutes() -> None:
    payload = _payload()
    stale_millis = int((RECEIVED_AT - dt.timedelta(seconds=301)).timestamp() * 1000)
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["quoteTimeInLong"] = stale_millis

    chain = normalize_schwab_option_chain(
        "XSP",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=300,
    )

    assert chain.contracts[0].age_seconds == 301
    assert chain.contracts[0].stale is True
    assert "stale" in chain.contracts[0].data_quality_flags


def _millis_before(seconds: float) -> int:
    return int((RECEIVED_AT - dt.timedelta(seconds=seconds)).timestamp() * 1000)


OCC_CALL = "SPXW  260824C06450000"


def _timed_payload(quote_millis: int | None, trade_millis: int | None) -> dict[str, object]:
    """``_payload`` with the first call's quote and trade times replaced."""
    payload = _payload()
    contract = payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]
    contract["symbol"] = OCC_CALL
    contract.pop("quoteTimeInLong")
    for name, value in (("quoteTimeInLong", quote_millis), ("tradeTimeInLong", trade_millis)):
        if value is not None:
            contract[name] = value
    return payload


def test_old_quote_is_stale_even_when_the_last_trade_is_recent() -> None:
    """The audit reproduction: a ten-minute-old bid/ask with a one-second-old print."""
    payload = _timed_payload(_millis_before(600), _millis_before(1))

    chain = normalize_schwab_option_chain(
        "XSP", payload, EXPIRATION, received_at=RECEIVED_AT, stale_after_seconds=300
    )
    contract = chain.contracts[0]
    raw = payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]
    quote = normalize_schwab_quote(
        OCC_CALL,
        {"quote": {"quoteTime": raw["quoteTimeInLong"], "tradeTime": raw["tradeTimeInLong"]}},
        received_at=RECEIVED_AT,
        stale_after_seconds=300,
    )

    assert contract.event_timestamp == RECEIVED_AT - dt.timedelta(seconds=600)
    assert contract.age_seconds == 600
    assert contract.stale is True
    assert "stale" in contract.data_quality_flags
    # The chain and the targeted quote endpoint now agree about the same contract.
    assert (quote.event_timestamp, quote.age_seconds, quote.stale) == (
        contract.event_timestamp,
        contract.age_seconds,
        contract.stale,
    )


def test_recent_quote_is_fresh_even_when_the_last_trade_is_old() -> None:
    payload = _timed_payload(_millis_before(2), _millis_before(3600))

    contract = normalize_schwab_option_chain(
        "XSP", payload, EXPIRATION, received_at=RECEIVED_AT, stale_after_seconds=300
    ).contracts[0]

    assert contract.event_timestamp == RECEIVED_AT - dt.timedelta(seconds=2)
    assert contract.age_seconds == 2
    assert contract.stale is False
    assert contract.data_quality_flags == ()
    assert contract.last == 1.15


@pytest.mark.parametrize(
    "quote_millis",
    [
        None,
        0,
        -5,
        "not-a-time",
        10**20,  # beyond datetime's range
        float("inf"),  # json.loads accepts Infinity
        _millis_before(-61),  # past the clock-skew allowance
        _millis_before(-3 * 365 * 86400),  # years ahead
    ],
)
def test_missing_or_unusable_quote_time_is_unknown_despite_a_recent_trade(quote_millis) -> None:
    payload = _timed_payload(None, _millis_before(1))
    if quote_millis is not None:
        payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["quoteTimeInLong"] = quote_millis

    chain = normalize_schwab_option_chain(
        "XSP", payload, EXPIRATION, received_at=RECEIVED_AT, stale_after_seconds=300
    )
    contract = chain.contracts[0]

    assert contract.event_timestamp is None
    assert contract.age_seconds is None
    assert contract.stale is True
    assert contract.data_quality_flags == ("missing_event_timestamp", "stale")
    # Existing chain-level vocabulary only: ButterflyGuy treats any other flag as fatal.
    assert chain.stale is False
    assert set(chain.data_quality_flags) == {
        "missing_contract_event_timestamp",
        "stale_contracts_present",
    }


def test_quote_slightly_ahead_of_the_gateway_clock_is_fresh() -> None:
    payload = _timed_payload(_millis_before(-7), None)

    contract = normalize_schwab_option_chain(
        "XSP", payload, EXPIRATION, received_at=RECEIVED_AT, stale_after_seconds=300
    ).contracts[0]

    assert contract.event_timestamp == RECEIVED_AT + dt.timedelta(seconds=7)
    assert (contract.age_seconds, contract.stale) == (0, False)


def test_unusable_trade_time_falls_back_to_the_quote_time_on_the_quote_endpoint() -> None:
    quote = normalize_schwab_quote(
        "$SPX",
        {"quote": {"quoteTime": _millis_before(3), "tradeTime": 10**20}},
        received_at=RECEIVED_AT,
        stale_after_seconds=15,
    )

    assert quote.event_timestamp == RECEIVED_AT - dt.timedelta(seconds=3)
    assert quote.stale is False


def test_mixed_chain_aggregate_follows_the_freshest_quote_not_the_freshest_trade() -> None:
    payload = _timed_payload(_millis_before(600), _millis_before(0.5))

    chain = normalize_schwab_option_chain(
        "NDX", payload, EXPIRATION, received_at=RECEIVED_AT, stale_after_seconds=300
    )

    assert [contract.stale for contract in chain.contracts] == [True, False, False, False]
    assert chain.event_timestamp == RECEIVED_AT - dt.timedelta(seconds=1)
    assert chain.age_seconds == 1
    assert chain.stale is False
    assert "stale_contracts_present" in chain.data_quality_flags


def test_chain_with_only_old_quotes_is_stale_even_when_every_contract_just_traded() -> None:
    payload = _payload()
    for side in ("callExpDateMap", "putExpDateMap"):
        for options in payload[side]["2026-08-24:0"].values():
            for option in options:
                option["quoteTimeInLong"] = _millis_before(600)
                option["tradeTimeInLong"] = _millis_before(1)

    chain = normalize_schwab_option_chain(
        "NDX", payload, EXPIRATION, received_at=RECEIVED_AT, stale_after_seconds=300
    )

    assert chain.event_timestamp == RECEIVED_AT - dt.timedelta(seconds=600)
    assert chain.age_seconds == 600
    assert chain.stale is True
    assert all(contract.stale for contract in chain.contracts)


async def test_cache_hit_keeps_quote_observation_time_and_ages_it() -> None:
    clock = _Clock()
    payload = _timed_payload(_millis_before(299), _millis_before(1))
    provider = _Provider(payload)
    upstream = DirectSchwabOptionChainUpstream(
        provider,
        stale_after_seconds=300,
        monotonic_clock=clock.monotonic,
        utcnow=clock.utcnow,
    )

    first = await upstream.get_option_chain("XSP", EXPIRATION)
    clock.advance(2)
    cached = upstream.cached_option_chain("XSP", EXPIRATION)

    assert provider.calls == [("XSP", EXPIRATION)]
    assert cached is not None
    assert cached.gateway_received_at == first.gateway_received_at == RECEIVED_AT
    assert cached.contracts[0].event_timestamp == first.contracts[0].event_timestamp
    assert first.contracts[0].age_seconds == 299
    assert first.contracts[0].stale is False
    # Two seconds in the cache take the quote past 300s; the recent trade does not help.
    assert cached.contracts[0].age_seconds == 301
    assert cached.contracts[0].stale is True
    assert "stale_contracts_present" in cached.data_quality_flags
    assert cached.age_seconds == first.age_seconds + 2


@pytest.mark.parametrize(
    "payload",
    [
        {"underlyingPrice": 645.0},
        {
            "underlyingPrice": 645.0,
            "callExpDateMap": {"2026-08-24:0": {"645": [_contract("XSP CALL")]}},
        },
    ],
)
def test_normalizer_refuses_empty_or_one_sided_strategy_chains(payload) -> None:
    with pytest.raises(ValueError, match="contracts|both call and put"):
        normalize_schwab_option_chain(
            "XSP",
            payload,
            EXPIRATION,
            received_at=RECEIVED_AT,
            stale_after_seconds=90,
        )


def test_normalizer_refuses_oversized_chains_instead_of_truncating(monkeypatch) -> None:
    monkeypatch.setattr("schwab_gateway.upstream.MAX_OPTION_CHAIN_CONTRACTS_V1", 2)
    payload = {
        "callExpDateMap": {
            "2026-08-24:0": {
                "1": [_contract("C1")],
                "2": [_contract("C2")],
                "3": [_contract("C3")],
            }
        }
    }

    with pytest.raises(ValueError, match="maximum contract count"):
        normalize_schwab_option_chain(
            "SPX",
            payload,
            EXPIRATION,
            received_at=RECEIVED_AT,
            stale_after_seconds=90,
        )


def test_model_accepts_the_5000_contract_boundary_and_rejects_one_more() -> None:
    contracts = tuple(
        OptionContractV1(
            symbol=f"SPXW {option_type[0]} {index}",
            option_type=option_type,
            expiration=EXPIRATION,
            strike=float(index + 1),
            bid=1.1,
            ask=1.3,
            mark=1.2,
            stale=False,
        )
        for option_type in ("CALL", "PUT")
        for index in range(MAX_OPTION_CHAIN_CONTRACTS_V1 // 2)
    )
    base = {
        "symbol": "SPX",
        "expiration": EXPIRATION,
        "call_contract_count": 2500,
        "put_contract_count": 2500,
        "strike_count": 2500,
        "gateway_received_at": RECEIVED_AT,
        "source": "test",
        "stale": False,
    }

    chain = OptionChainV1(
        **base,
        contracts=contracts,
    )
    assert len(chain.contracts) == 5000

    with pytest.raises(ValidationError, match="at most 5000"):
        OptionChainV1(
            **{
                **base,
                "call_contract_count": 2501,
                "put_contract_count": 2500,
            },
            contracts=contracts + (contracts[0],),
        )


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("strike", float("nan"), "strike"),
        ("strike", 0.0, "strike"),
        ("bid", float("inf"), "prices"),
        ("ask", -0.01, "prices"),
        ("mark", float("nan"), "prices"),
        ("delta", float("inf"), "numeric fields"),
        ("intrinsic_value", float("nan"), "intrinsic value"),
        ("intrinsic_value", float("inf"), "intrinsic value"),
        ("intrinsic_value", -0.01, "intrinsic value"),
        ("time_value", float("nan"), "time value"),
        ("time_value", float("inf"), "time value"),
        ("time_value", -0.01, "time value"),
    ],
)
def test_contract_model_rejects_nonfinite_or_unsafe_numbers(
    field: str, value: float, message: str
) -> None:
    values = {
        "symbol": "SPXW 260824C06450000",
        "option_type": "CALL",
        "expiration": EXPIRATION,
        "strike": 6450.0,
        "bid": 1.1,
        "ask": 1.3,
        "mark": 1.2,
        "stale": False,
        field: value,
    }
    with pytest.raises(ValidationError, match=message):
        OptionContractV1(**values)


def test_contract_model_rejects_a_crossed_market() -> None:
    with pytest.raises(ValidationError, match="bid must not exceed ask"):
        OptionContractV1(
            symbol="SPXW 260824C06450000",
            option_type="CALL",
            expiration=EXPIRATION,
            strike=6450,
            bid=1.3,
            ask=1.2,
            mark=1.25,
            stale=False,
        )


@pytest.mark.parametrize("missing", ["bid", "ask", "mark"])
def test_contract_model_requires_selection_and_valuation_prices(missing: str) -> None:
    values = {
        "symbol": "SPXW 260824C06450000",
        "option_type": "CALL",
        "expiration": EXPIRATION,
        "strike": 6450,
        "bid": 1.1,
        "ask": 1.3,
        "mark": 1.2,
        "stale": False,
    }
    del values[missing]
    with pytest.raises(ValidationError):
        OptionContractV1(**values)


def test_chain_model_rejects_count_mismatch_and_duplicate_symbols() -> None:
    call = OptionContractV1(
        symbol="SPXW 260824C06450000",
        option_type="CALL",
        expiration=EXPIRATION,
        strike=6450,
        bid=1.1,
        ask=1.3,
        mark=1.2,
        stale=False,
    )
    put = OptionContractV1(
        symbol="SPXW 260824P06450000",
        option_type="PUT",
        expiration=EXPIRATION,
        strike=6450,
        bid=1.1,
        ask=1.3,
        mark=1.2,
        stale=False,
    )
    base = {
        "symbol": "SPX",
        "expiration": EXPIRATION,
        "call_contract_count": 1,
        "put_contract_count": 1,
        "strike_count": 1,
        "gateway_received_at": RECEIVED_AT,
        "source": "test",
        "stale": False,
    }

    with pytest.raises(ValidationError, match="counts must match"):
        OptionChainV1(**{**base, "call_contract_count": 2}, contracts=(call, put))

    duplicate_put = put.model_copy(update={"symbol": call.symbol})
    with pytest.raises(ValidationError, match="symbols must be unique"):
        OptionChainV1(**base, contracts=(call, duplicate_put))


def test_normalizer_preserves_internal_spaces_in_contract_symbols_exactly() -> None:
    payload = _payload()
    internal_symbol = "SPXW  260824C06450000"
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["symbol"] = internal_symbol

    chain = normalize_schwab_option_chain(
        "SPX",
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert chain.contracts[0].symbol == internal_symbol


@pytest.mark.parametrize(
    ("underlying", "contract_root"),
    [("SPX", "SPXW"), ("NDX", "NDX"), ("XSP", "XSP")],
)
def test_normalizer_preserves_index_and_contract_symbol_families(
    underlying: str,
    contract_root: str,
) -> None:
    payload = _payload()
    contract_number = 0
    for map_key in ("callExpDateMap", "putExpDateMap"):
        strike_map = payload[map_key]["2026-08-24:0"]
        for contracts in strike_map.values():
            for contract in contracts:
                contract_number += 1
                contract["symbol"] = f"{contract_root} CONTRACT {contract_number}"

    chain = normalize_schwab_option_chain(
        underlying,
        payload,
        EXPIRATION,
        received_at=RECEIVED_AT,
        stale_after_seconds=90,
    )

    assert chain.symbol == underlying
    assert all(contract.symbol.startswith(contract_root) for contract in chain.contracts)
    assert (chain.call_contract_count, chain.put_contract_count) == (3, 1)


@pytest.mark.parametrize(
    "payload",
    [
        {"callExpDateMap": []},
        {"callExpDateMap": {"2026-08-24:0": []}},
        {"callExpDateMap": {"2026-08-24:0": {"not-a-strike": []}}},
        {"callExpDateMap": {"2026-08-24:0": {"6450": {}}}},
        {"callExpDateMap": {"2026-08-24:0": {"6450": ["not-an-object"]}}},
        {"callExpDateMap": {"2026-08-24:0": {"6450": [{}]}}},
    ],
)
def test_normalizer_fails_closed_on_malformed_contract_structures(payload) -> None:
    with pytest.raises(ValueError):
        normalize_schwab_option_chain(
            "SPX",
            payload,
            EXPIRATION,
            received_at=RECEIVED_AT,
            stale_after_seconds=90,
        )


class _Provider:
    def __init__(self, payload: dict[str, object]) -> None:
        self.payload = payload
        self.calls: list[tuple[str, dt.date]] = []

    async def get_option_chain(self, symbol: str, expiration: dt.date):
        self.calls.append((symbol, expiration))
        return self.payload


class _Clock:
    def __init__(self) -> None:
        self.monotonic_value = 100.0
        self.utc_value = RECEIVED_AT

    def monotonic(self) -> float:
        return self.monotonic_value

    def utcnow(self) -> dt.datetime:
        return self.utc_value

    def advance(self, seconds: float) -> None:
        self.monotonic_value += seconds
        self.utc_value += dt.timedelta(seconds=seconds)


async def test_direct_upstream_maps_malformed_chain_to_bounded_failure() -> None:
    provider = _Provider({"callExpDateMap": []})
    upstream = DirectSchwabOptionChainUpstream(provider)

    with pytest.raises(UpstreamMalformedError):
        await upstream.get_option_chain("SPX", EXPIRATION)
    with pytest.raises(UpstreamMalformedError):
        await upstream.get_option_chain("SPX", EXPIRATION)

    assert provider.calls == [("SPX", EXPIRATION), ("SPX", EXPIRATION)]


async def test_direct_upstream_cache_hit_preserves_evidence_and_recomputes_age() -> None:
    clock = _Clock()
    provider = _Provider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider,
        monotonic_clock=clock.monotonic,
        utcnow=clock.utcnow,
    )

    first = await upstream.get_option_chain("$SPX", EXPIRATION)
    clock.advance(3.5)
    cached = await upstream.get_option_chain("$SPX", EXPIRATION)

    assert provider.calls == [("$SPX", EXPIRATION)]
    assert cached.gateway_received_at == first.gateway_received_at
    assert cached.event_timestamp == first.event_timestamp
    assert [item.event_timestamp for item in cached.contracts] == [
        item.event_timestamp for item in first.contracts
    ]
    assert cached.age_seconds == 4.5
    assert cached.contracts[0].age_seconds == 4.5


async def test_direct_upstream_negative_time_value_cache_miss_and_hit_are_identical() -> None:
    clock = _Clock()
    payload = _payload()
    payload["putExpDateMap"]["2026-08-24:0"]["6450.0"][0]["timeValue"] = -14.6
    provider = _Provider(payload)
    upstream = DirectSchwabOptionChainUpstream(
        provider,
        monotonic_clock=clock.monotonic,
        utcnow=clock.utcnow,
    )

    first = await upstream.get_option_chain("XSP", EXPIRATION)
    clock.advance(3.5)
    cached = await upstream.get_option_chain("XSP", EXPIRATION)

    assert provider.calls == [("XSP", EXPIRATION)]
    assert first.contracts[-1].time_value is None
    assert cached.contracts[-1].time_value is None
    assert cached.contracts[-1].model_dump(exclude={"age_seconds"}) == (
        first.contracts[-1].model_dump(exclude={"age_seconds"})
    )


async def test_direct_upstream_cached_contract_can_cross_stale_threshold() -> None:
    clock = _Clock()
    provider = _Provider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider,
        stale_after_seconds=2,
        monotonic_clock=clock.monotonic,
        utcnow=clock.utcnow,
    )

    await upstream.get_option_chain("SPX", EXPIRATION)
    clock.advance(2)
    cached = await upstream.get_option_chain("SPX", EXPIRATION)

    assert cached.stale is True
    assert all(contract.stale for contract in cached.contracts)
    assert "stale" in cached.data_quality_flags
    assert all("stale" in contract.data_quality_flags for contract in cached.contracts)


class _FailAfterFirstProvider(_Provider):
    async def get_option_chain(self, symbol: str, expiration: dt.date):
        self.calls.append((symbol, expiration))
        if len(self.calls) > 1:
            raise RuntimeError("test upstream failure")
        return self.payload


async def test_direct_upstream_expiry_fails_closed_without_stale_fallback() -> None:
    clock = _Clock()
    provider = _FailAfterFirstProvider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider,
        monotonic_clock=clock.monotonic,
        utcnow=clock.utcnow,
    )

    await upstream.get_option_chain("SPX", EXPIRATION)
    clock.advance(4)
    with pytest.raises(UpstreamUnavailableError, match="option chain request failed"):
        await upstream.get_option_chain("SPX", EXPIRATION)
    await asyncio.sleep(0)
    with pytest.raises(UpstreamUnavailableError, match="option chain request failed"):
        await upstream.get_option_chain("SPX", EXPIRATION)

    assert len(provider.calls) == 3
    assert upstream._cache == {}


class _BlockingProvider(_Provider):
    def __init__(self, payload: dict[str, object]) -> None:
        super().__init__(payload)
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def get_option_chain(self, symbol: str, expiration: dt.date):
        self.calls.append((symbol, expiration))
        self.entered.set()
        await self.release.wait()
        return self.payload


async def test_direct_upstream_coalesces_same_key_and_shields_cancelled_waiter() -> None:
    provider = _BlockingProvider(_payload())
    upstream = DirectSchwabOptionChainUpstream(provider)
    cancelled_waiter = asyncio.create_task(upstream.get_option_chain("SPX", EXPIRATION))
    await provider.entered.wait()
    surviving_waiter = asyncio.create_task(upstream.get_option_chain("SPX", EXPIRATION))

    cancelled_waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled_waiter
    provider.release.set()
    result = await surviving_waiter
    await asyncio.sleep(0)

    assert result.symbol == "SPX"
    assert provider.calls == [("SPX", EXPIRATION)]
    assert upstream._inflight == {}


class _DistinctKeyProvider(_Provider):
    def __init__(self, payload: dict[str, object]) -> None:
        super().__init__(payload)
        self.all_entered = asyncio.Event()
        self.release = asyncio.Event()

    async def get_option_chain(self, symbol: str, expiration: dt.date):
        self.calls.append((symbol, expiration))
        if len(self.calls) == 2:
            self.all_entered.set()
        await self.release.wait()
        return self.payload


async def test_direct_upstream_never_coalesces_distinct_exact_keys() -> None:
    provider = _DistinctKeyProvider(_payload())
    upstream = DirectSchwabOptionChainUpstream(provider)
    spx = asyncio.create_task(upstream.get_option_chain("SPX", EXPIRATION))
    dollar_spx = asyncio.create_task(upstream.get_option_chain("$SPX", EXPIRATION))

    await asyncio.wait_for(provider.all_entered.wait(), timeout=1)
    provider.release.set()
    results = await asyncio.gather(spx, dollar_spx)

    assert [result.symbol for result in results] == ["SPX", "$SPX"]
    assert set(provider.calls) == {("SPX", EXPIRATION), ("$SPX", EXPIRATION)}


async def test_direct_upstream_bounds_detached_timeouts_and_recovers() -> None:
    provider = _DistinctKeyProvider(_payload())
    upstream = DirectSchwabOptionChainUpstream(provider, max_inflight=2)

    async def timed_out_read(symbol: str) -> None:
        async with asyncio.timeout(0.01):
            await upstream.get_option_chain(symbol, EXPIRATION)

    results = await asyncio.gather(
        timed_out_read("SPX"),
        timed_out_read("NDX"),
        return_exceptions=True,
    )
    assert all(isinstance(result, TimeoutError) for result in results)
    assert len(upstream._inflight) == 2

    with pytest.raises(UpstreamUnavailableError, match="in-flight capacity"):
        await upstream.get_option_chain("XSP", EXPIRATION)
    assert len(upstream._inflight) == 2

    provider.release.set()
    for _ in range(10):
        if not upstream._inflight:
            break
        await asyncio.sleep(0)
    assert upstream._inflight == {}

    recovered = await upstream.get_option_chain("RUT", EXPIRATION)
    assert recovered.symbol == "RUT"


async def test_direct_upstream_prunes_globally_and_enforces_storage_bounds() -> None:
    clock = _Clock()
    provider = _Provider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider,
        cache_max_entries=2,
        monotonic_clock=clock.monotonic,
        utcnow=clock.utcnow,
    )

    await upstream.get_option_chain("SPX", EXPIRATION)
    await upstream.get_option_chain("NDX", EXPIRATION)
    await upstream.get_option_chain("XSP", EXPIRATION)
    assert list(upstream._cache) == [("NDX", EXPIRATION), ("XSP", EXPIRATION)]
    assert upstream._cache_bytes <= upstream._cache_max_bytes

    clock.advance(4)
    await upstream.get_option_chain("RUT", EXPIRATION)
    assert list(upstream._cache) == [("RUT", EXPIRATION)]

    uncached_provider = _Provider(_payload())
    uncached = DirectSchwabOptionChainUpstream(uncached_provider, cache_max_bytes=1)
    await uncached.get_option_chain("SPX", EXPIRATION)
    await uncached.get_option_chain("SPX", EXPIRATION)
    assert len(uncached_provider.calls) == 2
    assert uncached._cache_bytes == 0


class _OptionChainUpstream:
    def __init__(self, payload: dict[str, object] | None = None) -> None:
        self.calls: list[tuple[str, dt.date]] = []
        self.payload = payload or _payload()

    async def get_option_chain(self, symbol: str, expiration: dt.date) -> OptionChainV1:
        self.calls.append((symbol, expiration))
        return normalize_schwab_option_chain(
            symbol,
            self.payload,
            expiration,
            received_at=RECEIVED_AT,
            stale_after_seconds=90,
        )


async def test_sdk_calls_distinct_full_chain_route_and_returns_typed_contract() -> None:
    upstream = _OptionChainUpstream()
    app = create_app(
        EmptyQuoteUpstream(),
        single_principal_authenticator(),
        token_readiness_provider=FakeReadiness(),
        option_chain_upstream=upstream,
    )
    async with serving(app) as server:
        client = GatewayMarketDataClient(str(server.make_url("/")), "valid-key")
        response = await client.get_option_chain("SPX", EXPIRATION)
        await client.close()

    assert response.schema_version == "1.0"
    assert response.option_chain.symbol == "SPX"
    assert len(response.option_chain.contracts) == 4
    assert upstream.calls == [("SPX", EXPIRATION)]


async def test_negative_time_value_is_null_through_http_and_sdk_contract() -> None:
    payload = _payload()
    payload["callExpDateMap"]["2026-08-24:0"]["6450.0"][0]["timeValue"] = -265.57
    upstream = _OptionChainUpstream(payload)
    app = create_app(
        EmptyQuoteUpstream(),
        single_principal_authenticator(),
        token_readiness_provider=FakeReadiness(),
        option_chain_upstream=upstream,
    )
    async with serving(app) as server:
        client = GatewayMarketDataClient(str(server.make_url("/")), "valid-key")
        response = await client.get_option_chain("SPX", EXPIRATION)
        await client.close()

    assert response.option_chain.contracts[0].time_value is None
    assert response.option_chain.contracts[0].mark == 1.2
    assert upstream.calls == [("SPX", EXPIRATION)]


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"symbol": "SPX"},
        {"symbol": "bad symbol", "expiration": "2026-08-24"},
        {"symbol": "SPX", "expiration": "not-a-date"},
    ],
)
async def test_full_chain_route_validates_before_calling_upstream(params) -> None:
    upstream = _OptionChainUpstream()
    app = create_app(
        EmptyQuoteUpstream(),
        single_principal_authenticator(),
        token_readiness_provider=FakeReadiness(),
        option_chain_upstream=upstream,
    )
    async with serving(app) as server:
        async with httpx.AsyncClient(base_url=str(server.make_url("/"))) as client:
            response = await client.get(
                "/v1/option-chain",
                params=params,
                headers={"X-Internal-API-Key": "valid-key"},
            )

    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_request"
    assert upstream.calls == []


class _BlockingOptionChainUpstream(_OptionChainUpstream):
    def __init__(self) -> None:
        super().__init__()
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def get_option_chain(self, symbol: str, expiration: dt.date) -> OptionChainV1:
        self.entered.set()
        await self.release.wait()
        return await super().get_option_chain(symbol, expiration)


async def test_full_chain_capacity_is_bounded_and_fails_closed_with_429() -> None:
    upstream = _BlockingOptionChainUpstream()
    app = create_app(
        EmptyQuoteUpstream(),
        single_principal_authenticator(),
        token_readiness_provider=FakeReadiness(),
        option_chain_upstream=upstream,
        admission_policy=AdmissionPolicy(protected_capacity=1, background_capacity=1),
    )
    server = TestServer(app)
    await server.start_server()
    first: asyncio.Task[httpx.Response] | None = None
    try:
        async with httpx.AsyncClient(base_url=str(server.make_url("/"))) as client:
            params = {"symbol": "SPX", "expiration": EXPIRATION.isoformat()}
            headers = {"X-Internal-API-Key": "valid-key"}
            first = asyncio.create_task(
                client.get("/v1/option-chain", params=params, headers=headers)
            )
            await upstream.entered.wait()
            rejected = await client.get("/v1/option-chain", params=params, headers=headers)
            upstream.release.set()
            admitted = await first
    finally:
        upstream.release.set()
        if first is not None and not first.done():
            await first
        await server.close()

    assert admitted.status_code == 200
    assert rejected.status_code == 429
    assert rejected.json()["error"] == {
        "code": "gateway_capacity_exceeded",
        "message": "gateway request capacity is unavailable",
    }


async def test_full_chain_timeout_fails_closed_with_504() -> None:
    upstream = _BlockingOptionChainUpstream()
    app = create_app(
        EmptyQuoteUpstream(),
        single_principal_authenticator(),
        token_readiness_provider=FakeReadiness(),
        option_chain_upstream=upstream,
        upstream_timeout_seconds=0.01,
    )
    server = TestServer(app)
    await server.start_server()
    try:
        async with httpx.AsyncClient(base_url=str(server.make_url("/"))) as client:
            response = await client.get(
                "/v1/option-chain",
                params={"symbol": "SPX", "expiration": EXPIRATION.isoformat()},
                headers={"X-Internal-API-Key": "valid-key"},
            )
    finally:
        upstream.release.set()
        await server.close()

    assert response.status_code == 504
    assert response.json()["error"] == {
        "code": "upstream_timeout",
        "message": "market data upstream timed out",
    }


def _one_slot_app(upstream, readiness=None, spot=None, **kwargs):
    # Capacity 1 means any request that reaches the scheduler while the slot is
    # occupied is rejected with 429: a 200 proves the scheduler was bypassed.
    return create_app(
        EmptyQuoteUpstream(),
        single_principal_authenticator(),
        token_readiness_provider=readiness or FakeReadiness(),
        option_chain_upstream=upstream,
        spot_upstream=spot,
        admission_policy=AdmissionPolicy(protected_capacity=1, background_capacity=1),
        **kwargs,
    )


CHAIN_PARAMS = {"symbol": "SPX", "expiration": EXPIRATION.isoformat()}
HEADERS = {"X-Internal-API-Key": "valid-key"}


async def test_cache_hit_is_served_without_waiting_for_the_busy_scheduler_slot() -> None:
    clock = _Clock()
    provider = _Provider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider, monotonic_clock=clock.monotonic, utcnow=clock.utcnow
    )
    spot = BlockingSpotUpstream()
    server = TestServer(_one_slot_app(upstream, spot=spot))
    await server.start_server()
    try:
        async with httpx.AsyncClient(base_url=str(server.make_url("/"))) as client:
            warm = await client.get("/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS)
            clock.advance(1)
            busy = asyncio.create_task(
                client.get("/v1/spot", params={"symbol": "SPX"}, headers=HEADERS)
            )
            await spot.entered.wait()
            hit = await asyncio.wait_for(
                client.get("/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS),
                timeout=1,
            )
            spot.release.set()
            await busy
    finally:
        spot.release.set()
        await server.close()

    assert warm.status_code == 200
    assert hit.status_code == 200
    assert hit.headers["Content-Type"] == "application/json; charset=utf-8"
    assert provider.calls == [("SPX", EXPIRATION)]
    assert (
        hit.json()["option_chain"]["age_seconds"] == warm.json()["option_chain"]["age_seconds"] + 1
    )


async def test_duplicate_request_joins_inflight_fetch_without_a_scheduler_slot() -> None:
    clock = _Clock()
    provider = _BlockingProvider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider, monotonic_clock=clock.monotonic, utcnow=clock.utcnow
    )
    server = TestServer(_one_slot_app(upstream))
    await server.start_server()
    try:
        async with httpx.AsyncClient(base_url=str(server.make_url("/"))) as client:
            owner = asyncio.create_task(
                client.get("/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS)
            )
            await provider.entered.wait()
            joiner = asyncio.create_task(
                client.get("/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS)
            )
            for _ in range(50):
                if joiner.done():
                    break
                await asyncio.sleep(0.01)
            assert not joiner.done(), "joiner must wait for the fetch, not get a 429"
            provider.release.set()
            responses = await asyncio.gather(owner, joiner)
    finally:
        provider.release.set()
        await server.close()

    assert [response.status_code for response in responses] == [200, 200]
    assert responses[0].json() == responses[1].json()
    assert provider.calls == [("SPX", EXPIRATION)]


async def test_joined_inflight_fetch_is_bounded_by_the_upstream_budget() -> None:
    provider = _BlockingProvider(_payload())
    upstream = DirectSchwabOptionChainUpstream(provider)
    server = TestServer(_one_slot_app(upstream, upstream_timeout_seconds=0.05))
    await server.start_server()
    try:
        async with httpx.AsyncClient(base_url=str(server.make_url("/"))) as client:
            owner = asyncio.create_task(
                client.get("/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS)
            )
            await provider.entered.wait()
            joined = await client.get("/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS)
            provider.release.set()
            await owner
    finally:
        provider.release.set()
        await server.close()

    assert joined.status_code == 504
    assert joined.json()["error"]["code"] == "upstream_timeout"
    assert provider.calls == [("SPX", EXPIRATION)]


async def test_warm_cache_still_fails_closed_when_gateway_is_not_ready() -> None:
    clock = _Clock()
    provider = _Provider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider, monotonic_clock=clock.monotonic, utcnow=clock.utcnow
    )
    readiness = FakeReadiness()
    async with serving(_one_slot_app(upstream, readiness=readiness)) as server:
        async with httpx.AsyncClient(base_url=str(server.make_url("/"))) as client:
            warm = await client.get("/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS)
            readiness.state = TokenManagerState.REFRESH_FAILED
            refused = await client.get("/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS)

    assert warm.status_code == 200
    assert refused.status_code == 503
    assert refused.json()["error"]["code"] == "gateway_not_ready"
    assert provider.calls == [("SPX", EXPIRATION)]


async def test_queued_same_key_chain_shares_one_admission_and_one_provider_call() -> None:
    from schwab_gateway.api import EXECUTION_SCHEDULER_KEY, QUEUED_CHAINS_KEY

    clock = _Clock()
    provider = _Provider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider, monotonic_clock=clock.monotonic, utcnow=clock.utcnow,
    )
    spot = BlockingSpotUpstream()
    app = create_app(
        EmptyQuoteUpstream(), single_principal_authenticator(),
        token_readiness_provider=FakeReadiness(), option_chain_upstream=upstream,
        spot_upstream=spot, admission_policy=AdmissionPolicy(2, 1),
    )
    async with serving(app) as server:
        async with httpx.AsyncClient(base_url=str(server.make_url("/"))) as client:
            busy = asyncio.create_task(client.get(
                "/v1/spot", params={"symbol": "SPX"}, headers=HEADERS
            ))
            await spot.entered.wait()
            first = asyncio.create_task(client.get(
                "/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS
            ))
            async with asyncio.timeout(1):
                while not app[QUEUED_CHAINS_KEY]:
                    await asyncio.sleep(0)
            second = asyncio.create_task(client.get(
                "/v1/option-chain", params=CHAIN_PARAMS, headers=HEADERS
            ))
            try:
                await asyncio.sleep(0.05)
                assert not second.done()
                assert app[EXECUTION_SCHEDULER_KEY].snapshot().queued_protected == 1
            finally:
                spot.release.set()
            responses = await asyncio.gather(first, second, busy)
    assert [r.status_code for r in responses] == [200, 200, 503]
    assert responses[0].json() == responses[1].json()
    assert provider.calls == [("SPX", EXPIRATION)]
    assert not app[QUEUED_CHAINS_KEY]


async def test_cancelled_queued_chain_owner_allows_remaining_waiter_to_read() -> None:
    from aiohttp.test_utils import make_mocked_request

    from schwab_gateway import api
    from schwab_gateway.auth import InternalPrincipal, PriorityClass, hash_api_key

    clock = _Clock()
    provider = _Provider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider, monotonic_clock=clock.monotonic, utcnow=clock.utcnow,
    )
    app = create_app(
        EmptyQuoteUpstream(), single_principal_authenticator(),
        token_readiness_provider=FakeReadiness(), option_chain_upstream=upstream,
        admission_policy=AdmissionPolicy(2, 1),
    )
    scheduler = app[api.EXECUTION_SCHEDULER_KEY]
    release = asyncio.Event()
    blocker = asyncio.create_task(scheduler.execute(
        PriorityClass.PROTECTED, "history", release.wait,
        queue_timeout_seconds=1, execution_timeout_seconds=1,
    ))
    principal = InternalPrincipal(
        "test", hash_api_key("synthetic"), frozenset({"market_data:read"}),
        PriorityClass.PROTECTED,
    )

    async def read():
        request = make_mocked_request(
            "GET", f"/v1/option-chain?symbol=SPX&expiration={EXPIRATION}", app=app,
        )
        request[api.PRINCIPAL_KEY] = principal
        return await api.option_chain(request)

    owner = asyncio.create_task(read())
    async with asyncio.timeout(1):
        while scheduler.snapshot().queued_protected != 1:
            await asyncio.sleep(0)
    waiter = asyncio.create_task(read())
    await asyncio.sleep(0.01)
    owner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await owner
    async with asyncio.timeout(1):
        while scheduler.snapshot().queued_protected != 1:
            await asyncio.sleep(0)
    release.set()
    result = await waiter
    await blocker
    assert result.status == 200
    assert provider.calls == [("SPX", EXPIRATION)]
    assert scheduler.snapshot().total == 0
    assert not app[api.QUEUED_CHAINS_KEY]


async def test_protected_chain_never_joins_background_queued_owner() -> None:
    from aiohttp.test_utils import make_mocked_request

    from schwab_gateway import api
    from schwab_gateway.auth import InternalPrincipal, PriorityClass, hash_api_key

    clock = _Clock()
    provider = _Provider(_payload())
    upstream = DirectSchwabOptionChainUpstream(
        provider, monotonic_clock=clock.monotonic, utcnow=clock.utcnow,
    )
    app = create_app(
        EmptyQuoteUpstream(), single_principal_authenticator(),
        token_readiness_provider=FakeReadiness(), option_chain_upstream=upstream,
        admission_policy=AdmissionPolicy(2, 1),
    )
    scheduler = app[api.EXECUTION_SCHEDULER_KEY]
    release = asyncio.Event()
    blocker = asyncio.create_task(scheduler.execute(
        PriorityClass.PROTECTED, "history", release.wait,
        queue_timeout_seconds=1, execution_timeout_seconds=1,
    ))
    completion_order = []

    async def read(priority):
        request = make_mocked_request(
            "GET", f"/v1/option-chain?symbol=SPX&expiration={EXPIRATION}", app=app,
        )
        request[api.PRINCIPAL_KEY] = InternalPrincipal(
            priority.value, hash_api_key(priority.value),
            frozenset({"market_data:read"}), priority,
        )
        response = await api.option_chain(request)
        completion_order.append(priority)
        return response

    background = asyncio.create_task(read(PriorityClass.BACKGROUND))
    async with asyncio.timeout(1):
        while scheduler.snapshot().queued_background != 1:
            await asyncio.sleep(0)
    protected = asyncio.create_task(read(PriorityClass.PROTECTED))
    async with asyncio.timeout(1):
        while scheduler.snapshot().queued_protected != 1:
            await asyncio.sleep(0)
    release.set()
    responses = await asyncio.gather(protected, background)
    await blocker
    assert [response.status for response in responses] == [200, 200]
    assert completion_order == [PriorityClass.PROTECTED, PriorityClass.BACKGROUND]
    assert provider.calls == [("SPX", EXPIRATION)]
    assert scheduler.snapshot().total == 0
