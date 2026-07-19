"""Configuration loading and normalized runtime settings."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
import math
from pathlib import Path
from typing import Any

import yaml

from .models import CityProfile


# Public internal name retained for callers that used the initial scaffold.
CityConfig = CityProfile


@dataclass(frozen=True)
class PaperConfig:
    shares: Decimal = Decimal("100")
    per_market_budget: Decimal = Decimal("100")
    per_city_day_budget: Decimal = Decimal("500")
    taker_fee_rate_default: Decimal = Decimal("0.05")


@dataclass(frozen=True)
class PriceConfig:
    threshold: Decimal = Decimal("0.90")
    increment: Decimal = Decimal("0.01")
    websocket_ping_seconds: float = 10.0
    discovery_seconds: float = 60.0
    weather_request_min_interval_seconds: float = 1.0


@dataclass(frozen=True)
class StorageConfig:
    records_path: Path = Path("data/records.jsonl")
    frames_path: Path = Path("data/frames.jsonl")
    snapshots_dir: Path = Path("data/snapshots")


@dataclass(frozen=True)
class SourceConfig:
    allow_wunderground: bool = True
    allow_noaa: bool = True
    allow_hko: bool = True


@dataclass(frozen=True)
class AppConfig:
    paper: PaperConfig
    price: PriceConfig
    storage: StorageConfig
    cities: tuple[CityConfig, ...]
    sources: SourceConfig


def _decimal(value: Any, default: str) -> Decimal:
    if value is None:
        value = default
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"invalid decimal configuration value: {value!r}") from exc
    if not parsed.is_finite():
        raise ValueError(f"configuration decimal must be finite: {value!r}")
    return parsed


def _bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().casefold() in {"1", "true", "yes", "y", "on"}


def load_config(path: str | Path) -> AppConfig:
    """Load YAML and validate the small, explicit public configuration surface."""
    config_path = Path(path)
    with config_path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}
    if not isinstance(raw, dict):
        raise ValueError("configuration root must be a mapping")

    paper_raw = raw.get("paper") or {}
    price_raw = raw.get("price") or {}
    storage_raw = raw.get("storage") or {}
    source_raw = raw.get("sources") or {}

    cities: list[CityConfig] = []
    for item in raw.get("cities") or []:
        if not isinstance(item, dict):
            raise ValueError("each cities entry must be a mapping")
        name = str(item.get("name") or "").strip()
        timezone = str(item.get("timezone") or "").strip()
        query = str(item.get("query") or name).strip()
        raw_market_date = item.get("market_date")
        market_date: date | None = None
        if raw_market_date is not None:
            try:
                market_date = date.fromisoformat(str(raw_market_date))
            except ValueError as exc:
                raise ValueError("market_date must use YYYY-MM-DD") from exc
        if not name or not timezone or not query:
            raise ValueError("each city requires name, timezone and query")
        # ZoneInfo validation gives an early, actionable error rather than a
        # silent UTC/local-time mismatch.
        from zoneinfo import ZoneInfo

        try:
            ZoneInfo(timezone)
        except Exception as exc:  # pragma: no cover - platform tz database
            raise ValueError(f"invalid IANA timezone: {timezone}") from exc
        cities.append(
            CityConfig(
                name=name,
                timezone=timezone,
                query=query,
                market_date=market_date,
            )
        )

    if len({city.name.casefold() for city in cities}) != len(cities):
        raise ValueError("city names must be unique")

    shares = _decimal(paper_raw.get("shares"), "100")
    per_market_budget = _decimal(paper_raw.get("per_market_budget"), "100")
    per_city_day_budget = _decimal(paper_raw.get("per_city_day_budget"), "500")
    default_fee = _decimal(paper_raw.get("taker_fee_rate_default"), "0.05")
    if shares <= 0 or per_market_budget <= 0 or per_city_day_budget <= 0:
        raise ValueError("paper shares and budgets must be positive")
    if shares > Decimal("100") or per_market_budget > Decimal("100") or per_city_day_budget > Decimal("500"):
        raise ValueError("paper caps are shares<=100, per_market_budget<=100, per_city_day_budget<=500")
    if default_fee < 0 or default_fee > 1:
        raise ValueError("default taker fee must be in [0, 1]")

    threshold = _decimal(price_raw.get("threshold"), "0.90")
    increment = _decimal(price_raw.get("increment"), "0.01")
    if threshold < 0 or threshold > 1 or increment <= 0:
        raise ValueError("price threshold must be in [0, 1] and increment positive")

    def resolve_path(value: Any, default: str) -> Path:
        candidate = Path(value or default)
        if not candidate.is_absolute():
            candidate = config_path.parent / candidate
        return candidate

    try:
        websocket_ping_seconds = float(price_raw.get("websocket_ping_seconds", 10))
        discovery_seconds = float(price_raw.get("discovery_seconds", 60))
        weather_interval = float(price_raw.get("weather_request_min_interval_seconds", 1))
    except (TypeError, ValueError) as exc:
        raise ValueError("polling intervals must be numeric") from exc
    if (
        not all(math.isfinite(value) for value in (websocket_ping_seconds, discovery_seconds, weather_interval))
        or websocket_ping_seconds <= 0
        or discovery_seconds <= 0
        or weather_interval < 0
    ):
        raise ValueError("polling intervals must be positive (weather interval may be zero)")

    return AppConfig(
        paper=PaperConfig(
            shares=shares,
            per_market_budget=per_market_budget,
            per_city_day_budget=per_city_day_budget,
            taker_fee_rate_default=default_fee,
        ),
        price=PriceConfig(
            threshold=threshold,
            increment=increment,
            websocket_ping_seconds=websocket_ping_seconds,
            discovery_seconds=discovery_seconds,
            weather_request_min_interval_seconds=weather_interval,
        ),
        storage=StorageConfig(
            records_path=resolve_path(storage_raw.get("records_path"), "data/records.jsonl"),
            frames_path=resolve_path(storage_raw.get("frames_path"), "data/frames.jsonl"),
            snapshots_dir=resolve_path(storage_raw.get("snapshots_dir"), "data/snapshots"),
        ),
        cities=tuple(cities),
        sources=SourceConfig(
            allow_wunderground=_bool(source_raw.get("allow_wunderground"), True),
            allow_noaa=_bool(source_raw.get("allow_noaa"), True),
            allow_hko=_bool(source_raw.get("allow_hko"), True),
        ),
    )
