from datetime import date
from decimal import Decimal

from weatherbot.config import load_config


def test_config_loads_example(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(
        """
paper:
  shares: '100'
  per_market_budget: '100'
  per_city_day_budget: '500'
cities:
  - name: Test
    timezone: UTC
    query: Test
    market_date: '2026-07-20'
""",
        encoding="utf-8",
    )
    config = load_config(path)
    assert config.paper.shares == Decimal("100")
    assert config.cities[0].timezone == "UTC"
    assert config.cities[0].market_date == date(2026, 7, 20)


def test_config_parses_string_booleans_and_rejects_nonfinite_intervals(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(
        """
sources:
  allow_wunderground: 'false'
  allow_noaa: 'true'
  allow_hko: '0'
price:
  websocket_ping_seconds: 5
  discovery_seconds: 60
  weather_request_min_interval_seconds: 0
cities:
  - name: Test
    timezone: UTC
    query: Test
""",
        encoding="utf-8",
    )
    config = load_config(path)
    assert not config.sources.allow_wunderground
    assert config.sources.allow_noaa
    assert not config.sources.allow_hko

    path.write_text(
        """
price:
  discovery_seconds: .nan
cities:
  - name: Test
    timezone: UTC
    query: Test
""",
        encoding="utf-8",
    )
    import pytest

    with pytest.raises(ValueError):
        load_config(path)
