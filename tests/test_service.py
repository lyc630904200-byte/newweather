from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from weatherbot.config import load_config
from weatherbot.models import OpenPaperPosition, SourceKind, WeatherSnapshot
from weatherbot.service import MonitorService
from weatherbot.market import ReplayClobClient


EVENT = {
    "id": "e1",
    "slug": "highest-temperature-in-test-on-july-19-2026",
    "title": "Highest temperature in Test on July 19?",
    "description": "Highest temperature in degrees Celsius; following date first datapoint finalizes.",
    "resolutionSource": "https://www.wunderground.com/history/daily/gb/london/EGLC",
    "markets": [
        {
            "conditionId": "c1",
            "question": "Will the highest temperature be 24 degrees C?",
            "description": "Highest temperature in degrees Celsius; following date first datapoint finalizes.",
            "resolutionSource": "https://www.wunderground.com/history/daily/gb/london/EGLC",
            "groupItemTitle": "24 degrees C",
            "outcomes": '["Yes", "No"]',
            "clobTokenIds": '["yes", "no"]',
            "active": True,
            "closed": False,
            "enableOrderBook": True,
            "acceptingOrders": True,
            "orderMinSize": 5,
            "orderPriceMinTickSize": 0.001,
        }
    ],
}


class FakeClob:
    async def get_book(self, token_id):
        return {"asks": [{"price": "0.901", "size": "100"}], "bids": []}


class TakeProfitClob:
    async def get_book(self, token_id):
        return {
            "asks": [{"price": "0.999", "size": "100"}],
            "bids": [{"price": "0.999", "size": "100"}],
        }


class FixedWeather:
    async def fetch(self, rule):
        return WeatherSnapshot(
            source_url=rule.source_url,
            source_kind=SourceKind.WUNDERGROUND,
            station=rule.station,
            local_date=rule.local_date,
            observed_high=Decimal("25"),
            current_temperature=None,
            published_at=None,
            fetched_at=datetime.now(timezone.utc),
            finalized=False,
            valid=True,
            unit="C",
            precision=0,
            timezone=rule.timezone,
            rule_hash=rule.rule_hash,
        )


class CurrentHighWeather:
    async def fetch(self, rule):
        return WeatherSnapshot(
            source_url=rule.source_url,
            source_kind=SourceKind.WUNDERGROUND,
            station=rule.station,
            local_date=rule.local_date,
            observed_high=Decimal("24"),
            current_temperature=Decimal("24"),
            published_at=None,
            fetched_at=datetime.now(timezone.utc),
            finalized=False,
            valid=True,
            unit="C",
            precision=0,
            timezone=rule.timezone,
            rule_hash=rule.rule_hash,
        )


class HighWeather:
    async def fetch(self, rule):
        return WeatherSnapshot(
            source_url=rule.source_url,
            source_kind=SourceKind.WUNDERGROUND,
            station=rule.station,
            local_date=rule.local_date,
            observed_high=Decimal("32"),
            current_temperature=None,
            published_at=None,
            fetched_at=datetime.now(timezone.utc),
            finalized=False,
            valid=True,
            unit="C",
            precision=0,
            timezone=rule.timezone,
            rule_hash=rule.rule_hash,
        )


class MultiBookClob:
    async def get_book(self, token_id):
        # Lower, already-excluded NO markets deliberately sit below 90¢: the
        # locked bucket is the only price-gated signal; lower buckets fill
        # because the official high has already made them impossible.
        price = "0.901" if token_id == "no32" else "0.20"
        return {"asks": [{"price": price, "size": "100"}], "bids": []}


def _multi_temperature_event():
    event = deepcopy(EVENT)
    markets = []
    for temperature in (29, 30, 31, 32):
        market = deepcopy(EVENT["markets"][0])
        market.update(
            {
                "conditionId": f"c{temperature}",
                "question": f"Will the highest temperature be {temperature} degrees C?",
                "groupItemTitle": f"{temperature} degrees C",
                "clobTokenIds": f'["yes{temperature}", "no{temperature}"]',
            }
        )
        markets.append(market)
    event["markets"] = markets
    return event


def _lower_band_event():
    event = deepcopy(EVENT)
    lower = deepcopy(EVENT["markets"][0])
    lower.update(
        {
            "conditionId": "cle19",
            "question": "Will the highest temperature be 19 degrees C or below?",
            "groupItemTitle": "19 degrees C or below",
            "clobTokenIds": '["yesle19", "nole19"]',
        }
    )
    exact = deepcopy(EVENT["markets"][0])
    exact.update(
        {
            "conditionId": "c20",
            "question": "Will the highest temperature be 20 degrees C?",
            "groupItemTitle": "20 degrees C",
            "clobTokenIds": '["yes20", "no20"]',
        }
    )
    event["markets"] = [lower, exact]
    return event


@pytest.mark.asyncio
async def test_service_paper_fills_after_price_and_exclusion(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        """
paper:
  shares: '100'
  per_market_budget: '100'
  per_city_day_budget: '500'
storage:
  records_path: records.jsonl
  snapshots_dir: snapshots
cities:
  - name: Test
    timezone: UTC
    query: Test
""",
        encoding="utf-8",
    )
    config = load_config(config_path)
    service = MonitorService(config, clob=FakeClob(), weather=FixedWeather())
    runtime = service.runtime_from_event(
        config.cities[0], EVENT, now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc)
    )
    runtime.lock_initialized = True
    runtime.locked_condition_id = "c1"
    results = await service.handle_frame(
        runtime,
        {
            "event_type": "book",
            "asset_id": "no",
            "bids": [],
            "asks": [{"price": "0.901", "size": "100"}],
        },
        now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
    )
    assert len(results) == 1
    assert results[0].status == "filled"
    assert results[0].filled_shares == Decimal("100")
    assert [row["event_type"] for row in service.store.read_all()] == [
        "temperature_lock",
        "weather_check",
        "paper_attempt",
        "paper_fill",
    ]


@pytest.mark.asyncio
async def test_locked_current_temperature_no_only_rechecks_without_paper_entry(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        """
storage:
  records_path: records.jsonl
  snapshots_dir: snapshots
cities:
  - name: Test
    timezone: UTC
    query: Test
""",
        encoding="utf-8",
    )
    config = load_config(config_path)
    service = MonitorService(config, clob=FakeClob(), weather=CurrentHighWeather())
    runtime = service.runtime_from_event(
        config.cities[0], EVENT, now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc)
    )
    runtime.lock_initialized = True
    runtime.locked_condition_id = "c1"
    runtime.locked_temperature = Decimal("24")
    result = await service.handle_frame(
        runtime,
        {
            "event_type": "book",
            "asset_id": "no",
            "bids": [],
            "asks": [{"price": "0.901", "size": "100"}],
        },
        now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
    )
    assert result and result[0].excluded is False
    assert not [row for row in service.store.read_all() if row["event_type"] == "paper_fill"]


@pytest.mark.asyncio
async def test_open_paper_position_exits_when_no_best_bid_reaches_999(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "storage:\n  records_path: records.jsonl\n  snapshots_dir: snapshots\n"
        "cities:\n  - name: Test\n    timezone: UTC\n    query: Test\n",
        encoding="utf-8",
    )
    config = load_config(config_path)
    service = MonitorService(config, clob=TakeProfitClob(), weather=CurrentHighWeather())
    runtime = service.runtime_from_event(
        config.cities[0], EVENT, now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc)
    )
    spec = runtime.specs[0]
    service._open_positions[(spec.event_id, spec.condition_id, spec.rule.local_date)] = OpenPaperPosition(
        event_id=spec.event_id, condition_id=spec.condition_id, token_id=spec.no_token_id,
        city="Test", local_date=spec.rule.local_date, entry_idempotency_key="entry",
        remaining_shares=Decimal("10"), remaining_cost_basis=Decimal("9.01"),
    )
    results = await service.handle_frame(
        runtime,
        {
            "event_type": "book", "asset_id": spec.no_token_id,
            "asks": [{"price": "0.999", "size": "100"}],
            "bids": [{"price": "0.999", "size": "100"}],
        },
        now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
    )
    assert results and results[0].status == "filled"
    assert results[0].realized_pnl > 0
    assert not service._open_positions
    assert any(row["event_type"] == "paper_exit" for row in service.store.read_all())


@pytest.mark.asyncio
async def test_service_ignores_non_locked_bucket_even_when_no_ask_exceeds_gate(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        """
storage:
  records_path: records.jsonl
  snapshots_dir: snapshots
cities:
  - name: Test
    timezone: UTC
    query: Test
""",
        encoding="utf-8",
    )
    config = load_config(config_path)
    service = MonitorService(config, clob=FakeClob(), weather=FixedWeather())
    runtime = service.runtime_from_event(
        config.cities[0], EVENT, now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc)
    )
    runtime.lock_initialized = True
    runtime.locked_condition_id = "another-condition"
    results = await service.handle_frame(
        runtime,
        {
            "event_type": "book",
            "asset_id": "no",
            "bids": [],
            "asks": [{"price": "0.901", "size": "100"}],
        },
        now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
    )
    assert results == []
    assert service.store.read_all() == []


@pytest.mark.asyncio
async def test_running_high_locks_exact_bucket_and_fills_all_lower_no_markets(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        """
paper:
  shares: '100'
  per_market_budget: '100'
  per_city_day_budget: '500'
storage:
  records_path: records.jsonl
  snapshots_dir: snapshots
cities:
  - name: Test
    timezone: UTC
    query: Test
""",
        encoding="utf-8",
    )
    config = load_config(config_path)
    service = MonitorService(config, clob=MultiBookClob(), weather=HighWeather())
    runtime = service.runtime_from_event(
        config.cities[0],
        _multi_temperature_event(),
        now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
    )
    await service._initialize_temperature_lock(runtime)
    assert runtime.lock_initialized
    assert runtime.locked_condition_id == "c32"
    assert runtime.locked_temperature == Decimal("32")
    before_gate = await service.handle_frame(
        runtime,
        {
            "event_type": "book",
            "asset_id": "no31",
            "bids": [],
            "asks": [{"price": "0.20", "size": "100"}],
        },
        now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
    )
    assert before_gate == []
    assert not [row for row in service.store.read_all() if row["event_type"] == "paper_fill"]
    results = await service.handle_frame(
        runtime,
        {
            "event_type": "book",
            "asset_id": "no32",
            "bids": [],
            "asks": [{"price": "0.901", "size": "100"}],
        },
        now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
    )

    assert results and results[0].condition_id == "c29"
    fills = [row for row in service.store.read_all() if row["event_type"] == "paper_fill"]
    assert [row["condition_id"] for row in fills] == ["c31", "c30", "c29"]
    automatic_checks = [
        row
        for row in service.store.read_all()
        if row["event_type"] == "weather_check"
        and row.get("automatic_lower_exclusion")
    ]
    assert [row["condition_id"] for row in automatic_checks] == ["c31", "c30", "c29"]


def test_lock_selection_uses_lower_band_when_exact_degree_is_absent(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "storage:\n  records_path: records.jsonl\n  snapshots_dir: snapshots\n"
        "cities:\n  - name: Test\n    timezone: UTC\n    query: Test\n",
        encoding="utf-8",
    )
    config = load_config(config_path)
    service = MonitorService(config, clob=FakeClob(), weather=FixedWeather())
    runtime = service.runtime_from_event(
        config.cities[0],
        _lower_band_event(),
        now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
    )

    selected = service._select_lock_spec(runtime.specs, Decimal("19"))

    assert selected is not None
    assert selected.condition_id == "cle19"


def test_adjacent_recheck_steps_cover_previous_and_next_temperature_buckets(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "storage:\n  records_path: records.jsonl\n  snapshots_dir: snapshots\n"
        "cities:\n  - name: Test\n    timezone: UTC\n    query: Test\n",
        encoding="utf-8",
    )
    config = load_config(config_path)
    service = MonitorService(config, clob=FakeClob(), weather=FixedWeather())
    runtime = service.runtime_from_event(config.cities[0], _multi_temperature_event())
    runtime.locked_condition_id = "c30"

    assert service._adjacent_recheck_steps(runtime) == {
        "c29": Decimal("0.05"),
        "c31": Decimal("0.05"),
        "c32": Decimal("0.06"),
    }


@pytest.mark.asyncio
async def test_service_restores_rest_book_before_initial_signal(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        """
paper:
  shares: '10'
  per_market_budget: '100'
  per_city_day_budget: '500'
storage:
  records_path: records.jsonl
  frames_path: frames.jsonl
  snapshots_dir: snapshots
cities:
  - name: Test
    timezone: UTC
    query: Test
""",
        encoding="utf-8",
    )
    config = load_config(config_path)
    service = MonitorService(config, clob=FakeClob(), weather=FixedWeather())
    runtime = service.runtime_from_event(
        config.cities[0], EVENT, now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc)
    )
    runtime.ready = False
    results = await service.handle_frame(
        runtime,
        {"event_type": "connection", "status": "connected", "generation": 1},
        now=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
    )
    assert results == []
    assert runtime.connection_generation == 1
    assert runtime.lock_initialized
    assert runtime.locked_condition_id is None


def test_replay_clob_uses_recorded_quote_without_network():
    replay = ReplayClobClient()
    replay.apply_frame(
        {
            "event_type": "book",
            "asset_id": "no",
            "bids": [],
            "asks": [{"price": "0.91", "size": "3"}],
        }
    )
    import asyncio

    assert asyncio.run(replay.get_price("no")) == Decimal("0.91")
