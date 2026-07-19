from datetime import date, datetime, timezone
from decimal import Decimal

import httpx
import pytest

from weatherbot.models import BucketKind, SourceKind, TemperatureBucket, WeatherSnapshot
from weatherbot.weather import (
    HkoAdapter,
    NoaaAdapter,
    NwsAdapter,
    ReplayWeatherService,
    WundergroundAdapter,
    evaluate_exclusion,
    parse_resolution_rule,
    parse_temperature_bucket,
)


def test_bucket_parser_handles_all_shapes():
    assert parse_temperature_bucket("20 degrees C or below").kind is BucketKind.LE
    assert parse_temperature_bucket("34 degrees C or higher").kind is BucketKind.GE
    middle = parse_temperature_bucket("22-23 degrees C")
    assert middle.kind is BucketKind.RANGE
    assert middle.lower == Decimal("22") and middle.upper == Decimal("23")
    exact = parse_temperature_bucket("21 degrees C")
    assert exact.kind is BucketKind.EXACT and exact.lower == Decimal("21")
    assert parse_temperature_bucket("75°F", unit="C").lower == (Decimal("75") - 32) * Decimal(5) / Decimal(9)
    assert parse_temperature_bucket("≤ 24°C").kind is BucketKind.LE


def test_rule_parser_uses_resolution_source_and_cutoff():
    rule = parse_resolution_rule(
        description=(
            "highest temperature recorded at London City Airport Station "
            "in degrees Celsius. It cannot resolve until the first data point "
            "for the following date has been published."
        ),
        source_url="https://www.wunderground.com/history/daily/gb/london/EGLC",
        local_date=date(2026, 7, 19),
        timezone="Europe/London",
    )
    assert rule.source_kind is SourceKind.WUNDERGROUND
    assert rule.station == "EGLC"
    assert rule.cutoff_kind == "next_day_first_observation"
    assert len(rule.rule_hash) == 64


def _snapshot(high: str, *, finalized: bool = False) -> WeatherSnapshot:
    return WeatherSnapshot(
        source_url="https://example.test",
        source_kind=SourceKind.WUNDERGROUND,
        station="TEST",
        local_date=date(2026, 7, 19),
        observed_high=Decimal(high),
        current_temperature=None,
        published_at=None,
        fetched_at=datetime.now(timezone.utc),
        finalized=finalized,
        valid=True,
        unit="C",
        precision=0,
    )


def test_exclusion_is_strict_at_boundary_and_lower_bucket_waits_for_final():
    bucket = TemperatureBucket(BucketKind.RANGE, "22-23", Decimal("22"), Decimal("23"))
    assert not evaluate_exclusion(bucket, _snapshot("23")).excluded
    assert evaluate_exclusion(bucket, _snapshot("24")).excluded

    lower_tail = TemperatureBucket(BucketKind.GE, "24 or higher", lower=Decimal("24"))
    assert not evaluate_exclusion(lower_tail, _snapshot("20")).excluded
    final = evaluate_exclusion(lower_tail, _snapshot("20", finalized=True))
    assert final.excluded and final.final


def test_current_station_temperature_only_excludes_strict_upper_side():
    snapshot = WeatherSnapshot(
        source_url="https://example.test",
        source_kind=SourceKind.WUNDERGROUND,
        station="TEST",
        local_date=date(2026, 7, 19),
        observed_high=None,
        current_temperature=Decimal("24"),
        published_at=datetime(2026, 7, 19, 12, tzinfo=timezone.utc),
        fetched_at=datetime.now(timezone.utc),
        finalized=False,
        valid=True,
        unit="C",
        precision=0,
    )
    assert evaluate_exclusion(
        TemperatureBucket(BucketKind.LE, "23 or below", upper=Decimal("23")), snapshot
    ).excluded
    assert not evaluate_exclusion(
        TemperatureBucket(BucketKind.EXACT, "24", lower=Decimal("24")), snapshot
    ).excluded
    assert not evaluate_exclusion(
        TemperatureBucket(BucketKind.GE, "25 or higher", lower=Decimal("25")), snapshot
    ).excluded


@pytest.mark.asyncio
async def test_wunderground_adapter_extracts_explicit_high():
    html = "<html><body><table><tr><th>High Temp</th><td>24</td></tr></table></body></html>"
    transport = httpx.MockTransport(lambda request: httpx.Response(200, text=html))
    async with httpx.AsyncClient(transport=transport) as client:
        adapter = WundergroundAdapter(client)
        rule = parse_resolution_rule(
            description="highest temperature in degrees Celsius; following date publication finalizes.",
            source_url="https://www.wunderground.com/history/daily/gb/london/EGLC",
            local_date=date(2026, 7, 19),
            timezone="Europe/London",
        )
        snapshot = await adapter.fetch(rule)
    assert snapshot.valid
    assert snapshot.observed_high == Decimal("24")


@pytest.mark.asyncio
async def test_wunderground_adapter_accepts_exact_station_current_observation():
    html = '''
    <html><body>2026-07-19
    <script>
    {\"temperature\":91,\"validTimeLocal\":\"2026-07-19T14:23:33+08:00\"}
    https://api.weather.com/v3/wx/observations/current?units=e&icaoCode=ZSPD
    </script></body></html>
    '''
    transport = httpx.MockTransport(lambda request: httpx.Response(200, text=html))
    async with httpx.AsyncClient(transport=transport) as client:
        rule = parse_resolution_rule(
            description="highest temperature in degrees Celsius",
            source_url="https://www.wunderground.com/history/daily/cn/shanghai/ZSPD",
            local_date=date(2026, 7, 19),
            timezone="Asia/Shanghai",
        )
        snapshot = await WundergroundAdapter(client).fetch(rule)
    assert snapshot.valid
    assert snapshot.observed_high is None
    assert snapshot.current_temperature == Decimal("33")
    assert snapshot.published_at is not None


@pytest.mark.asyncio
async def test_hko_adapter_reads_nested_maximum():
    payload = {"data": [{"maxTemp": 31}]}
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
    async with httpx.AsyncClient(transport=transport) as client:
        adapter = HkoAdapter(client)
        rule = parse_resolution_rule(
            description="Absolute Daily Max (deg. C)",
            source_url="https://data.weather.gov.hk/weatherAPI/opendata/opendata.php?dataType=CLMMAXT&station=HKO&year=2026&month=7",
            local_date=date(2026, 7, 19),
            timezone="Asia/Hong_Kong",
        )
        snapshot = await adapter.fetch(rule)
    assert snapshot.valid and snapshot.finalized
    assert snapshot.observed_high == Decimal("31")


@pytest.mark.asyncio
async def test_noaa_adapter_filters_station_and_local_calendar_day():
    rule = parse_resolution_rule(
        description="highest temperature in degrees Celsius",
        source_url="https://aviationweather.gov/api/data/metar?ids=KTEST",
        local_date=date(2026, 7, 19),
        timezone="America/New_York",
    )
    payload = [
        {"icaoId": "KTEST", "obsTime": 1784435400, "temp": 31},  # 00:30 EDT
        {"icaoId": "KTEST", "obsTime": 1784521800, "temp": 49},  # next local day
        {"icaoId": "KOTHER", "obsTime": 1784439000, "temp": 60},
    ]
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
    async with httpx.AsyncClient(transport=transport) as client:
        snapshot = await NoaaAdapter(client).fetch(rule)
    assert snapshot.valid
    assert snapshot.observed_high == Decimal("31")
    assert snapshot.timezone == "America/New_York"
    assert snapshot.rule_hash == rule.rule_hash


@pytest.mark.asyncio
async def test_nws_adapter_rejects_date_without_matching_station():
    rule = parse_resolution_rule(
        description="highest temperature in degrees Celsius",
        source_url="https://api.weather.gov/stations/KTEST/observations",
        local_date=date(2026, 7, 19),
        timezone="UTC",
    )
    payload = {
        "features": [
            {
                "properties": {
                    "station": "https://api.weather.gov/stations/KOTHER",
                    "timestamp": "2026-07-19T12:00:00Z",
                    "temperature": {"value": 40},
                }
            }
        ]
    }
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
    async with httpx.AsyncClient(transport=transport) as client:
        snapshot = await NwsAdapter(client).fetch(rule)
    assert not snapshot.valid
    assert snapshot.observed_high is None


@pytest.mark.asyncio
async def test_hko_adapter_reads_official_fields_data_shape():
    payload = {
        "fields": ["Year", "Month", "Day", "Value", "data Completeness"],
        "data": [
            ["2026", "7", "18", "99", "C"],
            ["2026", "7", "19", "31.2", "C"],
        ],
    }
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
    async with httpx.AsyncClient(transport=transport) as client:
        rule = parse_resolution_rule(
            description="Daily Maximum Temperature (°C)",
            source_url="https://data.weather.gov.hk/weatherAPI/opendata/opendata.php?dataType=CLMMAXT&station=HKO",
            local_date=date(2026, 7, 19),
            timezone="Asia/Hong_Kong",
        )
        snapshot = await HkoAdapter(client).fetch(rule)
    assert snapshot.valid and snapshot.finalized
    assert snapshot.observed_high == Decimal("31")


@pytest.mark.asyncio
async def test_wunderground_does_not_use_forecast_json_and_keeps_raw_error():
    html = '<html><body>No Data Recorded</body><script type="application/json">{"temperatureMax":[109]}</script></html>'
    transport = httpx.MockTransport(lambda request: httpx.Response(200, text=html))
    async with httpx.AsyncClient(transport=transport) as client:
        rule = parse_resolution_rule(
            description="highest temperature in degrees Celsius",
            source_url="https://www.wunderground.com/history/daily/gb/london/EGLC",
            local_date=date(2026, 7, 19),
            timezone="Europe/London",
        )
        snapshot = await WundergroundAdapter(client).fetch(rule)
    assert not snapshot.valid
    assert snapshot.observed_high is None
    assert snapshot.raw_text == html


@pytest.mark.asyncio
async def test_replay_weather_is_offline_and_matches_rule_hash(tmp_path):
    rule = parse_resolution_rule(
        description="highest temperature in degrees Celsius",
        source_url="https://www.wunderground.com/history/daily/gb/london/EGLC",
        local_date=date(2026, 7, 19),
        timezone="Europe/London",
    )
    snapshot = _snapshot("25")
    payload = {
        "source_url": rule.source_url,
        "source_kind": rule.source_kind.value,
        "station": rule.station,
        "local_date": rule.local_date.isoformat(),
        "observed_high": "25",
        "valid": True,
        "finalized": False,
        "unit": "C",
        "precision": 0,
        "fetched_at": snapshot.fetched_at.isoformat(),
        "timezone": rule.timezone,
        "rule_hash": rule.rule_hash,
    }
    path = tmp_path / "snapshot.json"
    path.write_text(__import__("json").dumps(payload), encoding="utf-8")
    service = ReplayWeatherService(path)
    loaded = await service.fetch(rule)
    assert loaded.valid and loaded.observed_high == Decimal("25")
    # One captured observation is reusable evidence for every child bucket in
    # the same event; replay must not consume it after the first check.
    repeated = await service.fetch(rule)
    assert repeated.valid and repeated.observed_high == Decimal("25")
