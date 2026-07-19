"""Shared data models used by discovery, market data, weather and paper fills."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, Mapping, Optional


class SourceKind(str, Enum):
    WUNDERGROUND = "wunderground"
    NOAA = "noaa"
    NWS = "nws"
    HKO = "hko"
    UNKNOWN = "unknown"


class BucketKind(str, Enum):
    LE = "le"
    GE = "ge"
    RANGE = "range"
    EXACT = "exact"


class MonitorPhase(str, Enum):
    DISCOVER = "DISCOVER"
    SUBSCRIBE = "SUBSCRIBE"
    PRICE_GATE = "PRICE_GATE"
    WEATHER_CHECK = "WEATHER_CHECK"
    EXCLUSION = "EXCLUSION"
    PAPER_FILL = "PAPER_FILL"
    DONE = "DONE"
    HALT = "HALT"


@dataclass(frozen=True)
class CityProfile:
    """Configured city identity used for local-day and source matching."""

    name: str
    timezone: str
    query: str
    # Optional explicit market day.  This is useful when Polymarket lists the
    # next local-day event before midnight and it must replace today's event.
    market_date: date | None = None


@dataclass(frozen=True)
class TemperatureBucket:
    kind: BucketKind
    label: str
    lower: Optional[Decimal] = None
    upper: Optional[Decimal] = None

    def __post_init__(self) -> None:
        if not isinstance(self.kind, BucketKind):
            try:
                object.__setattr__(self, "kind", BucketKind(str(self.kind)))
            except ValueError as exc:
                raise ValueError("unknown temperature bucket kind") from exc
        for name in ("lower", "upper"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, Decimal):
                try:
                    object.__setattr__(self, name, Decimal(str(value)))
                except Exception as exc:
                    raise ValueError("temperature bucket bounds must be decimal") from exc
        for value in (self.lower, self.upper):
            if value is not None and not value.is_finite():
                raise ValueError("temperature bucket bounds must be finite")
        if self.kind is BucketKind.LE and self.upper is None:
            raise ValueError("<= bucket requires an upper bound")
        if self.kind is BucketKind.GE and self.lower is None:
            raise ValueError(">= bucket requires a lower bound")
        if self.kind is BucketKind.RANGE and (self.lower is None or self.upper is None):
            raise ValueError("range bucket requires both bounds")
        if self.kind is BucketKind.EXACT and self.lower is None:
            raise ValueError("exact bucket requires a value")
        if (
            self.kind is BucketKind.EXACT
            and self.upper is not None
            and self.upper != self.lower
        ):
            raise ValueError("exact bucket upper/lower values must match")
        if self.lower is not None and self.upper is not None and self.lower > self.upper:
            raise ValueError("temperature bucket bounds are reversed")

    def excludes_from_high(self, high: Decimal) -> bool:
        """Return whether a running/final high proves this bucket impossible."""
        if self.kind is BucketKind.LE:
            return self.upper is not None and high > self.upper
        if self.kind is BucketKind.EXACT:
            return self.lower is not None and high > self.lower
        if self.kind is BucketKind.RANGE:
            return self.upper is not None and high > self.upper
        # A lower-tail (>= L) bucket cannot be excluded by an intraday high;
        # finalization logic handles H < L separately.
        return False

    def excludes_from_final_high(self, high: Decimal) -> bool:
        if self.excludes_from_high(high):
            return True
        if self.kind is BucketKind.GE:
            return self.lower is not None and high < self.lower
        return False


@dataclass(frozen=True)
class ResolutionRule:
    source_url: str
    source_kind: SourceKind
    station: Optional[str]
    local_date: date
    timezone: str
    unit: str
    precision: int
    cutoff_kind: str
    rule_text: str
    rule_hash: str

    def __post_init__(self) -> None:
        if not isinstance(self.source_kind, SourceKind):
            try:
                object.__setattr__(self, "source_kind", SourceKind(str(self.source_kind)))
            except ValueError as exc:
                raise ValueError("unknown resolution source kind") from exc
        try:
            normalized_precision = int(self.precision)
        except (TypeError, ValueError) as exc:
            raise ValueError("resolution precision must be an integer") from exc
        object.__setattr__(self, "precision", normalized_precision)
        if normalized_precision < 0:
            raise ValueError("resolution precision cannot be negative")


@dataclass(frozen=True)
class MarketSpec:
    event_id: str
    event_slug: str
    event_title: str
    condition_id: str
    question: str
    group_item_title: str
    yes_token_id: str
    no_token_id: str
    bucket: TemperatureBucket
    rule: ResolutionRule
    neg_risk: bool = False
    active: bool = True
    accepting_orders: bool = True
    min_order_size: Decimal = Decimal("0")
    tick_size: Decimal = Decimal("0.01")
    fee_rate: Decimal = Decimal("0.05")
    # CLOB v2 fee-curve metadata.  Gamma may omit these fields; the live
    # service refreshes them from the read-only CLOB market-info endpoint
    # immediately before a paper fill.
    fee_exponent: Decimal = Decimal("1")
    fees_enabled: Optional[bool] = None
    raw: Mapping[str, Any] = field(default_factory=dict, compare=False, repr=False)


@dataclass
class PriceState:
    best_ask: Optional[Decimal] = None
    best_bid: Optional[Decimal] = None
    tick_size: Decimal = Decimal("0.01")
    last_checked_cent: Optional[int] = None
    connected: bool = False
    last_update: Optional[datetime] = None
    resolved: bool = False
    asks: list[tuple[Decimal, Decimal]] = field(default_factory=list)
    phase: MonitorPhase = MonitorPhase.DISCOVER


@dataclass(frozen=True)
class PriceTrigger:
    condition_id: str
    token_id: str
    price: Decimal
    cent: int
    observed_at: datetime
    sequence: int
    # ``price_step`` is the logical high-water step that caused this check.
    # It is 0.001 above 99c; interval checks have no price step.
    price_step: Optional[Decimal] = None
    kind: str = "price_step"


@dataclass(frozen=True)
class WeatherSnapshot:
    source_url: str
    source_kind: SourceKind
    station: Optional[str]
    local_date: date
    observed_high: Optional[Decimal]
    current_temperature: Optional[Decimal]
    published_at: Optional[datetime]
    fetched_at: datetime
    finalized: bool
    valid: bool
    unit: str
    precision: int
    raw_text: str = ""
    raw_payload: Any = None
    error: Optional[str] = None
    # Kept on the snapshot (rather than inferred later) so an audit record is
    # self-contained even if a market rule is edited after the fetch.
    timezone: str = ""
    rule_hash: str = ""


@dataclass(frozen=True)
class ExclusionDecision:
    excluded: bool
    final: bool
    reason: str
    observed_high: Optional[Decimal]
    snapshot: Optional[WeatherSnapshot]


@dataclass(frozen=True)
class OrderBookLevel:
    price: Decimal
    size: Decimal


@dataclass(frozen=True)
class PaperFill:
    condition_id: str
    token_id: str
    idempotency_key: str
    requested_shares: Decimal
    filled_shares: Decimal
    notional: Decimal
    fee: Decimal
    average_price: Optional[Decimal]
    levels: tuple[OrderBookLevel, ...]
    status: str
    reason: Optional[str] = None
    created_at: Optional[datetime] = None
    fee_rate: Optional[Decimal] = None
    fee_exponent: Optional[Decimal] = None


@dataclass(frozen=True)
class PaperExit:
    """A paper-only FAK sale of a previously simulated NO position."""

    condition_id: str
    token_id: str
    entry_idempotency_key: str
    exited_shares: Decimal
    proceeds: Decimal
    fee: Decimal
    cost_basis: Decimal
    average_price: Optional[Decimal]
    levels: tuple[OrderBookLevel, ...]
    status: str
    reason: Optional[str] = None
    created_at: Optional[datetime] = None
    realized_pnl: Decimal = Decimal("0")
    remaining_shares: Decimal = Decimal("0")


@dataclass
class OpenPaperPosition:
    event_id: str
    condition_id: str
    token_id: str
    city: str
    local_date: date
    entry_idempotency_key: str
    remaining_shares: Decimal
    remaining_cost_basis: Decimal


@dataclass(frozen=True)
class SignalRecord:
    event_type: str
    event_id: str
    condition_id: Optional[str]
    city: Optional[str]
    local_date: Optional[date]
    occurred_at: datetime
    payload: Mapping[str, Any] = field(default_factory=dict)
