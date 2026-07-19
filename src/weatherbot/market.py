"""Read-only CLOB market data, price thresholds and paper execution."""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN, ROUND_FLOOR, ROUND_HALF_UP, InvalidOperation
from typing import Any, AsyncIterator, Iterable, Mapping, Sequence

import httpx

from .models import (
    MarketSpec,
    OpenPaperPosition,
    OrderBookLevel,
    PaperExit,
    PaperFill,
    PriceTrigger,
)

LOG = logging.getLogger("weatherbot.market")
ZERO = Decimal("0")
MICRO = Decimal("0.000001")
HARD_MAX_SHARES = Decimal("100")
HARD_MAX_MARKET_BUDGET = Decimal("100")
HARD_MAX_CITY_DAY_BUDGET = Decimal("500")


def decimal(value: Any) -> Decimal:
    try:
        parsed = Decimal(str(value))
        if not parsed.is_finite():
            raise ValueError("decimal must be finite")
        return parsed
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"invalid decimal value: {value!r}") from exc


def normalize_best_ask(book: Mapping[str, Any]) -> Decimal | None:
    """Return the minimum valid ask; do not trust raw array ordering."""
    asks = book.get("asks") or []
    prices: list[Decimal] = []
    for level in asks:
        try:
            price = decimal(level.get("price") if isinstance(level, Mapping) else level[0])
            size = decimal(level.get("size") if isinstance(level, Mapping) else level[1])
        except (ValueError, TypeError, IndexError, KeyError):
            continue
        if price.is_finite() and size.is_finite() and ZERO < price <= Decimal("1") and size > ZERO:
            prices.append(price)
    return min(prices) if prices else None


def normalize_best_bid(book: Mapping[str, Any]) -> Decimal | None:
    bids = book.get("bids") or []
    prices: list[Decimal] = []
    for level in bids:
        try:
            price = decimal(level.get("price") if isinstance(level, Mapping) else level[0])
            size = decimal(level.get("size") if isinstance(level, Mapping) else level[1])
        except (ValueError, TypeError, IndexError, KeyError):
            continue
        if price.is_finite() and size.is_finite() and ZERO < price <= Decimal("1") and size > ZERO:
            prices.append(price)
    return max(prices) if prices else None


def sorted_asks(book: Mapping[str, Any]) -> list[OrderBookLevel]:
    result: list[OrderBookLevel] = []
    for level in book.get("asks") or []:
        try:
            price = decimal(level.get("price") if isinstance(level, Mapping) else level[0])
            size = decimal(level.get("size") if isinstance(level, Mapping) else level[1])
        except (ValueError, TypeError, IndexError, KeyError):
            continue
        if price.is_finite() and size.is_finite() and ZERO < price <= Decimal("1") and size > ZERO:
            result.append(OrderBookLevel(price, size))
    return sorted(result, key=lambda item: item.price)


def sorted_bids(book: Mapping[str, Any]) -> list[OrderBookLevel]:
    result: list[OrderBookLevel] = []
    for level in book.get("bids") or []:
        try:
            price = decimal(level.get("price") if isinstance(level, Mapping) else level[0])
            size = decimal(level.get("size") if isinstance(level, Mapping) else level[1])
        except (ValueError, TypeError, IndexError, KeyError):
            continue
        if price.is_finite() and size.is_finite() and ZERO < price <= Decimal("1") and size > ZERO:
            result.append(OrderBookLevel(price, size))
    return sorted(result, key=lambda item: item.price, reverse=True)


class PriceThresholdEngine:
    """Per-token high-water trigger engine.

    A price crossing from e.g. 0.905 to 0.923 emits the 0.91 and 0.92 logical
    cent triggers. From 99c onward it emits every 0.1c logical step. Falling
    prices never lower the high-water mark. At 99.9c, the caller may request a
    separate two-minute source recheck even without a new market message.
    """

    def __init__(self, threshold: Decimal = Decimal("0.90"), increment: Decimal = Decimal("0.01")):
        normalized_threshold = decimal(threshold)
        normalized_increment = decimal(increment)
        if (
            not normalized_threshold.is_finite()
            or not normalized_increment.is_finite()
            or normalized_threshold < ZERO
            or normalized_increment <= ZERO
        ):
            raise ValueError("threshold must be non-negative and increment positive")
        self.threshold = normalized_threshold
        self.increment = normalized_increment
        self._last_price: dict[str, Decimal] = {}
        self._last_weather_trigger_at: dict[str, datetime] = {}
        self._sequence = 0

    def reset(self, key: str) -> None:
        self._last_price.pop(key, None)
        self._last_weather_trigger_at.pop(key, None)

    def last_checked_cent(self, key: str) -> int | None:
        price = self._last_price.get(key)
        return int((price * 100).to_integral_value(rounding=ROUND_FLOOR)) if price is not None else None

    @staticmethod
    def _floor_step(price: Decimal, increment: Decimal) -> Decimal:
        return (price / increment).to_integral_value(rounding=ROUND_FLOOR) * increment

    def _next_sequence(self) -> int:
        self._sequence += 1
        return self._sequence

    def due_recheck(
        self,
        *,
        condition_id: str,
        token_id: str,
        best_ask: Decimal | str | float | None,
        observed_at: datetime | None = None,
        interval: timedelta = timedelta(minutes=2),
    ) -> PriceTrigger | None:
        """Emit the 99.9c periodic check without changing price high-water."""
        if best_ask is None:
            return None
        price = decimal(best_ask)
        if not price.is_finite() or price < Decimal("0.999") or price > Decimal("1"):
            return None
        now = observed_at or datetime.now(timezone.utc)
        previous = self._last_weather_trigger_at.get(condition_id)
        if previous is not None and now - previous < interval:
            return None
        self._last_weather_trigger_at[condition_id] = now
        return PriceTrigger(
            condition_id=condition_id,
            token_id=token_id,
            price=price,
            cent=int((price * 100).to_integral_value(rounding=ROUND_FLOOR)),
            observed_at=now,
            sequence=self._next_sequence(),
            kind="two_minute_recheck",
        )

    def update(
        self,
        *,
        condition_id: str,
        token_id: str,
        best_ask: Decimal | str | float | None,
        observed_at: datetime | None = None,
    ) -> list[PriceTrigger]:
        if best_ask is None:
            return []
        price = decimal(best_ask)
        if not price.is_finite():
            return []
        if not (ZERO < price <= Decimal("1")) or price <= self.threshold:
            return []
        previous = self._last_price.get(condition_id)
        if previous is not None and price <= previous:
            return []
        baseline = previous if previous is not None else self.threshold
        normal_start = self._floor_step(baseline, self.increment)
        normal_end = self._floor_step(min(price, Decimal("0.999")), self.increment)
        steps: list[Decimal] = []
        # Preserve the original first-observation behavior: a first 90.1c
        # quote emits the 90c logical slot, rather than manufacturing every
        # historical slot between the gate and the quote.
        candidate = (
            self._floor_step(price, self.increment)
            if previous is None
            else normal_start + self.increment
        )
        while candidate <= normal_end:
            if candidate >= self.threshold:
                steps.append(candidate)
            candidate += self.increment
        # The 99c step is retained above.  After that, use tenth-cent steps.
        if price >= Decimal("0.990"):
            fine_candidate = (
                Decimal("0.991")
                if previous is None or previous < Decimal("0.990")
                else self._floor_step(previous, Decimal("0.001")) + Decimal("0.001")
            )
            # The 99c step is handled by the normal tier.
            if fine_candidate <= Decimal("0.990"):
                fine_candidate = Decimal("0.991")
            fine_end = self._floor_step(price, Decimal("0.001"))
            while fine_candidate <= fine_end:
                steps.append(fine_candidate)
                fine_candidate += Decimal("0.001")
        self._last_price[condition_id] = price
        now = observed_at or datetime.now(timezone.utc)
        triggers: list[PriceTrigger] = []
        for price_step in steps:
            self._last_weather_trigger_at[condition_id] = now
            triggers.append(
                PriceTrigger(
                    condition_id=condition_id,
                    token_id=token_id,
                    price=price,
                    cent=int((price_step * 100).to_integral_value(rounding=ROUND_FLOOR)),
                    observed_at=now,
                    sequence=self._next_sequence(),
                    price_step=price_step,
                )
            )
        return triggers


class PriceMovementEngine:
    """Emit a trigger whenever a quote moves by a configured absolute amount."""

    def __init__(self) -> None:
        self._anchors: dict[str, Decimal] = {}
        self._sequence = 0

    def update(
        self,
        *,
        condition_id: str,
        token_id: str,
        best_ask: Decimal | str | float | None,
        movement: Decimal,
        observed_at: datetime | None = None,
        kind: str,
    ) -> list[PriceTrigger]:
        if best_ask is None:
            return []
        price = decimal(best_ask)
        step = decimal(movement)
        if not price.is_finite() or not step.is_finite() or not (ZERO < price <= Decimal("1")) or step <= ZERO:
            return []
        anchor = self._anchors.get(condition_id)
        if anchor is None:
            self._anchors[condition_id] = price
            return []
        distance = price - anchor
        count = int((abs(distance) / step).to_integral_value(rounding=ROUND_FLOOR))
        if count <= 0:
            return []
        direction = Decimal("1") if distance > ZERO else Decimal("-1")
        now = observed_at or datetime.now(timezone.utc)
        triggers: list[PriceTrigger] = []
        for _ in range(count):
            anchor += direction * step
            self._sequence += 1
            triggers.append(
                PriceTrigger(
                    condition_id=condition_id,
                    token_id=token_id,
                    price=price,
                    cent=int((anchor * 100).to_integral_value(rounding=ROUND_FLOOR)),
                    observed_at=now,
                    sequence=self._sequence,
                    price_step=anchor,
                    kind=kind,
                )
            )
        self._anchors[condition_id] = anchor
        return triggers


@dataclass
class LocalBook:
    """Mutable order book for one asset, normalized independently of feed order."""

    bids: dict[Decimal, Decimal] = field(default_factory=dict)
    asks: dict[Decimal, Decimal] = field(default_factory=dict)
    tick_size: Decimal | None = None
    needs_resync: bool = False

    def replace(self, book: Mapping[str, Any]) -> None:
        self.bids = {level.price: level.size for level in sorted_bids(book)}
        self.asks = {level.price: level.size for level in sorted_asks(book)}
        self.needs_resync = False

    def apply_change(self, *, side: str, price: Any, size: Any) -> None:
        p = decimal(price)
        s = decimal(size)
        if not p.is_finite() or not s.is_finite():
            raise ValueError("order-book level must be finite")
        if not (ZERO < p <= Decimal("1")) or s < ZERO:
            raise ValueError("order-book level has invalid price or size")
        normalized_side = side.upper()
        if normalized_side in {"BUY", "BID"}:
            target = self.bids
        elif normalized_side in {"SELL", "ASK"}:
            target = self.asks
        else:
            raise ValueError(f"unknown order-book side: {side}")
        if s <= ZERO:
            target.pop(p, None)
        else:
            target[p] = s

    @property
    def best_ask(self) -> Decimal | None:
        return min(self.asks) if self.asks else None

    @property
    def best_bid(self) -> Decimal | None:
        return max(self.bids) if self.bids else None

    def asks_sorted(self) -> list[OrderBookLevel]:
        return [OrderBookLevel(price, self.asks[price]) for price in sorted(self.asks)]


def process_market_message(
    message: Mapping[str, Any],
    books: dict[str, LocalBook],
) -> dict[str, Decimal | None]:
    """Apply one WSS message and return changed best asks by asset id.

    ``None`` is an explicit empty-ask marker.  Keeping that marker is
    important: a ``best_ask=0`` quote or an empty ``book`` must clear a
    previously cached quote rather than leaving stale high-price state live.
    """
    event_type = str(message.get("event_type") or message.get("type") or "")
    changed: dict[str, Decimal] = {}
    if event_type == "book":
        asset = str(message.get("asset_id") or "")
        if asset:
            book = books.setdefault(asset, LocalBook())
            if not isinstance(message.get("asks"), list) or not isinstance(
                message.get("bids"), list
            ):
                book.bids.clear()
                book.asks.clear()
                book.needs_resync = True
                changed[asset] = None
                return changed
            book.replace(message)
            if book.best_ask is not None:
                changed[asset] = book.best_ask
            else:
                changed[asset] = None
    elif event_type == "best_bid_ask":
        asset = str(message.get("asset_id") or "")
        if asset:
            book = books.setdefault(asset, LocalBook())
            if "best_ask" in message:
                try:
                    if message.get("best_ask") is None:
                        raise ValueError("empty best ask")
                    quote = decimal(message["best_ask"])
                    if ZERO < quote <= Decimal("1"):
                        changed[asset] = quote
                    else:
                        # The quote channel explicitly reports no asks.  It
                        # (or an invalid non-positive value) supersedes any
                        # depth retained from an earlier book.
                        book.asks.clear()
                        changed[asset] = None
                except ValueError:
                    book.asks.clear()
                    book.needs_resync = True
                    changed[asset] = None
            if message.get("best_bid") is not None:
                # best_bid_ask is a quote event, not a depth snapshot. Keep any
                # existing full book; paper execution refreshes /book anyway.
                pass
    elif event_type == "price_change":
        for item in message.get("price_changes") or []:
            if not isinstance(item, Mapping):
                continue
            asset = str(item.get("asset_id") or "")
            if not asset:
                continue
            book = books.setdefault(asset, LocalBook())
            try:
                book.apply_change(
                    side=str(item.get("side") or ""),
                    price=item.get("price"),
                    size=item.get("size", 0),
                )
            except (ValueError, TypeError):
                # An invalid level is not evidence of a valid quote. Clear
                # any cached ask so a malformed frame cannot leave a stale
                # high-price signal actionable.
                book.asks.clear()
                book.needs_resync = True
                changed[asset] = None
                continue
            # The feed carries the authoritative quote alongside each level
            # update. Use it when local depth is incomplete; execution still
            # performs a REST book refresh immediately before filling.
            has_best = "best_ask" in item
            raw_best = item.get("best_ask")
            try:
                quoted = decimal(raw_best) if has_best and raw_best is not None else None
            except ValueError:
                quoted = ZERO
            if has_best:
                if quoted is not None and ZERO < quoted <= Decimal("1"):
                    changed[asset] = quoted
                else:
                    book.asks.clear()
                    book.needs_resync = True
                    changed[asset] = None
            elif book.best_ask is not None:
                changed[asset] = book.best_ask
            else:
                changed[asset] = None
    elif event_type == "tick_size_change":
        asset = str(message.get("asset_id") or "")
        if asset:
            book = books.setdefault(asset, LocalBook())
            raw_tick = message.get("new_tick_size") or message.get("tick_size")
            if raw_tick is not None:
                try:
                    tick = decimal(raw_tick)
                    if tick > ZERO:
                        book.tick_size = tick
                except ValueError:
                    pass
    return changed


def taker_fee(
    shares: Decimal,
    price: Decimal,
    fee_rate: Decimal,
    exponent: Decimal = Decimal("1"),
) -> Decimal:
    """Estimate the documented CLOB taker fee in USDC.

    Fees are rounded to five decimal places by the venue.  The live service
    refreshes the rate from the read-only CLOB endpoint before paper fills;
    this helper remains compatible with fixture/replay callers.
    """
    shares = decimal(shares)
    price = decimal(price)
    fee_rate = decimal(fee_rate)
    exponent = decimal(exponent)
    if not all(value.is_finite() for value in (shares, price, fee_rate, exponent)):
        raise ValueError("fee inputs must be finite")
    if (
        shares < ZERO
        or not (ZERO <= price <= Decimal("1"))
        or not (ZERO <= fee_rate <= Decimal("1"))
        or not (ZERO < exponent <= Decimal("10"))
    ):
        raise ValueError("invalid fee inputs")
    curve = price * (Decimal("1") - price)
    value = shares * fee_rate * (curve**exponent)
    return value.quantize(Decimal("0.00001"), rounding=ROUND_HALF_UP)


class PaperExecutor:
    """FAK-style, ask-walking paper executor with per-market/day caps."""

    def __init__(
        self,
        *,
        target_shares: Decimal = Decimal("100"),
        per_market_budget: Decimal = Decimal("100"),
        per_city_day_budget: Decimal = Decimal("500"),
        default_fee_rate: Decimal = Decimal("0.05"),
        idempotency_keys: set[str] | None = None,
    ):
        # These are hard safety ceilings from the paper-trading contract. A
        # permissive config cannot accidentally widen the simulated order.
        self.target_shares = min(decimal(target_shares), HARD_MAX_SHARES)
        self.per_market_budget = min(decimal(per_market_budget), HARD_MAX_MARKET_BUDGET)
        self.per_city_day_budget = min(decimal(per_city_day_budget), HARD_MAX_CITY_DAY_BUDGET)
        self.default_fee_rate = decimal(default_fee_rate)
        if (
            self.target_shares <= ZERO
            or self.per_market_budget <= ZERO
            or self.per_city_day_budget <= ZERO
            or self.default_fee_rate < ZERO
            or self.default_fee_rate > Decimal("1")
            or not all(
                value.is_finite()
                for value in (
                    self.target_shares,
                    self.per_market_budget,
                    self.per_city_day_budget,
                    self.default_fee_rate,
                )
            )
        ):
            raise ValueError("paper shares/budgets must be positive and fee non-negative")
        self.used_city_day: dict[tuple[str, date], Decimal] = {}
        self.idempotency_keys = idempotency_keys if idempotency_keys is not None else set()

    def execute(
        self,
        spec: MarketSpec,
        asks: Iterable[OrderBookLevel | tuple[Any, Any] | Mapping[str, Any]],
        *,
        city: str,
        idempotency_key: str,
        now: datetime | None = None,
        fee_rate: Decimal | None = None,
        fee_exponent: Decimal | None = None,
        min_order_size: Decimal | None = None,
    ) -> PaperFill:
        created = now or datetime.now(timezone.utc)
        if idempotency_key in self.idempotency_keys:
            return PaperFill(
                condition_id=spec.condition_id,
                token_id=spec.no_token_id,
                idempotency_key=idempotency_key,
                requested_shares=self.target_shares,
                filled_shares=ZERO,
                notional=ZERO,
                fee=ZERO,
                average_price=None,
                levels=(),
                status="duplicate",
                reason="idempotency key already executed",
                created_at=created,
            )

        day_key = (city, spec.rule.local_date)
        used = self.used_city_day.get(day_key, ZERO)
        remaining_day = self.per_city_day_budget - used
        if remaining_day <= ZERO:
            self.idempotency_keys.add(idempotency_key)
            return self._empty(spec, idempotency_key, created, "city/day budget exhausted", "skipped")

        levels: list[OrderBookLevel] = []
        for raw in asks:
            try:
                if isinstance(raw, OrderBookLevel):
                    level = raw
                elif isinstance(raw, Mapping):
                    level = OrderBookLevel(decimal(raw["price"]), decimal(raw["size"]))
                else:
                    level = OrderBookLevel(decimal(raw[0]), decimal(raw[1]))
            except (ValueError, TypeError, KeyError, IndexError):
                continue
            if (
                level.price.is_finite()
                and level.size.is_finite()
                and ZERO < level.price <= Decimal("1")
                and level.size > ZERO
            ):
                levels.append(level)
        levels.sort(key=lambda item: item.price)

        remaining_shares = self.target_shares
        remaining_budget = min(self.per_market_budget, remaining_day)
        filled = ZERO
        notional = ZERO
        fee = ZERO
        consumed: list[OrderBookLevel] = []
        effective_fee_rate = (
            decimal(fee_rate)
            if fee_rate is not None
            else (
                ZERO
                if spec.fees_enabled is False
                else (spec.fee_rate if spec.fee_rate is not None else self.default_fee_rate)
            )
        )
        effective_fee_exponent = (
            decimal(fee_exponent) if fee_exponent is not None else spec.fee_exponent
        )
        effective_min_order = (
            decimal(min_order_size) if min_order_size is not None else spec.min_order_size
        )
        if (
            not effective_fee_rate.is_finite()
            or not effective_fee_exponent.is_finite()
            or not effective_min_order.is_finite()
            or effective_fee_rate < ZERO
            or effective_fee_rate > Decimal("1")
            or effective_fee_exponent <= ZERO
            or effective_fee_exponent > Decimal("10")
            or effective_min_order < ZERO
        ):
            self.idempotency_keys.add(idempotency_key)
            return self._empty(
                spec,
                idempotency_key,
                created,
                "invalid CLOB fee parameters",
                "unfilled",
            )
        for level in levels:
            if remaining_shares <= ZERO or remaining_budget <= ZERO:
                break
            curve = level.price * (Decimal("1") - level.price)
            per_share_cost = level.price + effective_fee_rate * (curve**effective_fee_exponent)
            if per_share_cost <= ZERO:
                continue
            max_take = min(remaining_shares, level.size)
            affordable = (remaining_budget / per_share_cost).quantize(MICRO, rounding=ROUND_DOWN)
            take = min(max_take, affordable)
            # The venue rounds each level's fee to five decimal places.  The
            # unrounded per-share estimate above can therefore be one rounding
            # unit too optimistic; trim by the share quantum until the strict
            # budget invariant is satisfied.
            while take > ZERO:
                candidate_fee = taker_fee(
                    take,
                    level.price,
                    effective_fee_rate,
                    effective_fee_exponent,
                )
                if take * level.price + candidate_fee <= remaining_budget:
                    break
                take = (take - MICRO).quantize(MICRO, rounding=ROUND_DOWN)
            if take <= ZERO:
                continue
            level_notional = take * level.price
            level_fee = taker_fee(
                take,
                level.price,
                effective_fee_rate,
                effective_fee_exponent,
            )
            levels_used = OrderBookLevel(level.price, take)
            consumed.append(levels_used)
            filled += take
            notional += level_notional
            fee += level_fee
            remaining_shares -= take
            remaining_budget -= level_notional + level_fee

        self.idempotency_keys.add(idempotency_key)
        spent = notional + fee
        self.used_city_day[day_key] = used + spent
        status = "filled" if filled >= self.target_shares else ("partial" if filled > ZERO else "unfilled")
        reason: str | None = None if filled > ZERO else "no affordable ask liquidity"
        if filled > ZERO and effective_min_order > ZERO and filled < effective_min_order:
            # A partial amount below the market minimum cannot be a valid order.
            self.used_city_day[day_key] = used
            status = "unfilled"
            filled = ZERO
            notional = ZERO
            fee = ZERO
            consumed = []
            reason = "filled amount below market minimum"
        average = notional / filled if filled > ZERO else None
        return PaperFill(
            condition_id=spec.condition_id,
            token_id=spec.no_token_id,
            idempotency_key=idempotency_key,
            requested_shares=self.target_shares,
            filled_shares=filled,
            notional=notional,
            fee=fee,
            average_price=average,
            levels=tuple(consumed),
            status=status,
            reason=reason,
            created_at=created,
            fee_rate=effective_fee_rate,
            fee_exponent=effective_fee_exponent,
        )

    def profitable_asks(
        self,
        asks: Iterable[OrderBookLevel],
        *,
        exit_price: Decimal,
        fee_rate: Decimal,
        fee_exponent: Decimal,
        minimum_profit_per_share: Decimal = Decimal("0.00001"),
    ) -> list[OrderBookLevel]:
        """Keep only the contiguous low asks that can profitably exit later.

        Both legs are charged the live CLOB taker-fee curve. Stopping at the
        first unprofitable ask avoids inventing a favourable fill from deeper,
        normally more expensive liquidity.
        """
        target = decimal(exit_price)
        rate = decimal(fee_rate)
        exponent = decimal(fee_exponent)
        required = decimal(minimum_profit_per_share)
        if not (ZERO < target <= Decimal("1")) or rate < ZERO or exponent <= ZERO:
            return []
        exit_net_per_share = target - taker_fee(Decimal("1"), target, rate, exponent)
        safe: list[OrderBookLevel] = []
        for level in sorted(asks, key=lambda item: item.price):
            entry_cost_per_share = level.price + taker_fee(
                Decimal("1"), level.price, rate, exponent
            )
            if exit_net_per_share - entry_cost_per_share <= required:
                break
            safe.append(level)
        return safe

    def execute_exit(
        self,
        position: "OpenPaperPosition",
        bids: Iterable[OrderBookLevel],
        *,
        minimum_price: Decimal,
        now: datetime | None = None,
        fee_rate: Decimal | None = None,
        fee_exponent: Decimal | None = None,
    ) -> PaperExit:
        """Simulate a FAK sale into bids at or above the take-profit price."""
        created = now or datetime.now(timezone.utc)
        target = decimal(minimum_price)
        rate = decimal(fee_rate) if fee_rate is not None else self.default_fee_rate
        exponent = decimal(fee_exponent) if fee_exponent is not None else Decimal("1")
        levels = sorted(
            (item for item in bids if item.price >= target and item.size > ZERO),
            key=lambda item: item.price,
            reverse=True,
        )
        remaining = position.remaining_shares
        exited = ZERO
        proceeds = ZERO
        fee = ZERO
        consumed: list[OrderBookLevel] = []
        for level in levels:
            if remaining <= ZERO:
                break
            take = min(remaining, level.size)
            if take <= ZERO:
                continue
            consumed.append(OrderBookLevel(level.price, take))
            exited += take
            proceeds += take * level.price
            fee += taker_fee(take, level.price, rate, exponent)
            remaining -= take
        cost_basis = (
            position.remaining_cost_basis * exited / position.remaining_shares
            if exited > ZERO and position.remaining_shares > ZERO
            else ZERO
        )
        status = "filled" if remaining <= ZERO and exited > ZERO else "partial" if exited > ZERO else "unfilled"
        return PaperExit(
            condition_id=position.condition_id,
            token_id=position.token_id,
            entry_idempotency_key=position.entry_idempotency_key,
            exited_shares=exited,
            proceeds=proceeds,
            fee=fee,
            cost_basis=cost_basis,
            average_price=proceeds / exited if exited > ZERO else None,
            levels=tuple(consumed),
            status=status,
            reason=None if exited > ZERO else "no bid at or above take-profit price",
            created_at=created,
            realized_pnl=proceeds - fee - cost_basis,
            remaining_shares=remaining,
        )

    def _empty(self, spec: MarketSpec, key: str, now: datetime, reason: str, status: str) -> PaperFill:
        return PaperFill(
            condition_id=spec.condition_id,
            token_id=spec.no_token_id,
            idempotency_key=key,
            requested_shares=self.target_shares,
            filled_shares=ZERO,
            notional=ZERO,
            fee=ZERO,
            average_price=None,
            levels=(),
            status=status,
            reason=reason,
            created_at=now,
        )


class ClobClient:
    """Read-only CLOB REST client used for discovery/reconnect validation."""

    def __init__(self, base_url: str = "https://clob.polymarket.com", client: httpx.AsyncClient | None = None, timeout: float = 15.0):
        self.base_url = base_url.rstrip("/")
        self.client = client
        self.timeout = timeout

    async def _get(self, path: str, params: Mapping[str, Any]) -> Any:
        if self.client is None:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                response = await client.get(f"{self.base_url}{path}", params=params)
                response.raise_for_status()
                return response.json()
        response = await self.client.get(f"{self.base_url}{path}", params=params)
        response.raise_for_status()
        return response.json()

    async def get_price(self, token_id: str) -> Decimal | None:
        payload = await self._get("/price", {"token_id": token_id, "side": "SELL"})
        if not isinstance(payload, Mapping) or payload.get("price") is None:
            return None
        price = decimal(payload["price"])
        return price if ZERO < price <= Decimal("1") else None

    async def get_fee_rate(self, token_id: str) -> Decimal | None:
        """Read the current taker base fee for a token (no auth required).

        The public endpoint returns basis points (``base_fee``).  A missing
        field is treated as unavailable rather than silently inventing a fee.
        """
        payload = await self._get("/fee-rate", {"token_id": token_id})
        if not isinstance(payload, Mapping) or payload.get("base_fee") is None:
            return None
        value = decimal(payload["base_fee"])
        return value / Decimal("10000")

    async def get_book(self, token_id: str) -> Mapping[str, Any]:
        payload = await self._get("/book", {"token_id": token_id})
        if not isinstance(payload, Mapping):
            raise ValueError("CLOB book response is not an object")
        return payload

    async def get_market_info(self, condition_id: str) -> Mapping[str, Any]:
        payload = await self._get(f"/clob-markets/{condition_id}", {})
        if not isinstance(payload, Mapping):
            raise ValueError("CLOB market info response is not an object")
        return payload


class ReplayClobClient:
    """Offline CLOB view populated only from recorded WebSocket frames."""

    def __init__(self) -> None:
        self.books: dict[str, LocalBook] = {}
        self.quotes: dict[str, Decimal] = {}
        self.specs: dict[str, MarketSpec] = {}

    def set_specs(self, specs: Iterable[MarketSpec]) -> None:
        self.specs = {spec.condition_id: spec for spec in specs}

    def apply_frame(self, frame: Mapping[str, Any]) -> None:
        changed = process_market_message(frame, self.books)
        for token, quote in changed.items():
            if quote is None:
                self.quotes.pop(token, None)
            else:
                self.quotes[token] = quote
        event_type = str(frame.get("event_type") or "")
        if event_type == "best_bid_ask":
            token = str(frame.get("asset_id") or "")
            if token and frame.get("best_ask") is not None:
                try:
                    quote = decimal(frame["best_ask"])
                    if quote > ZERO:
                        self.quotes[token] = quote
                    else:
                        self.quotes.pop(token, None)
                except ValueError:
                    pass
        elif event_type == "price_change":
            for item in frame.get("price_changes") or []:
                if not isinstance(item, Mapping) or item.get("best_ask") is None:
                    continue
                try:
                    token = str(item.get("asset_id") or "")
                    quote = decimal(item["best_ask"])
                    if not token:
                        continue
                    if quote > ZERO:
                        self.quotes[token] = quote
                    else:
                        self.quotes.pop(token, None)
                except ValueError:
                    continue

    async def get_book(self, token_id: str) -> Mapping[str, Any]:
        book = self.books.get(token_id)
        if book is None:
            return {"bids": [], "asks": []}
        return {
            "bids": [
                {"price": str(price), "size": str(size)}
                for price, size in book.bids.items()
            ],
            "asks": [
                {"price": str(price), "size": str(size)}
                for price, size in book.asks.items()
            ],
        }

    async def get_price(self, token_id: str) -> Decimal | None:
        if token_id in self.quotes:
            quote = self.quotes[token_id]
            return quote if ZERO < quote <= Decimal("1") else None
        book = self.books.get(token_id)
        if book is not None and book.best_ask is not None:
            return book.best_ask
        return None

    async def get_market_info(self, condition_id: str) -> Mapping[str, Any]:
        spec = self.specs.get(condition_id)
        if spec is None:
            raise ValueError("replay has no market spec for condition")
        return {
            "c": spec.condition_id,
            "t": [
                {"t": spec.yes_token_id, "o": "Yes"},
                {"t": spec.no_token_id, "o": "No"},
            ],
            "mos": str(spec.min_order_size),
            "mts": str(spec.tick_size),
            "ao": spec.accepting_orders,
            "nr": spec.neg_risk,
            "fd": {
                "r": str(spec.fee_rate),
                "e": str(spec.fee_exponent),
                "to": True,
            },
        }


class MarketStream:
    """Reconnectable public market-channel stream.

    The iterator yields decoded JSON frames; callers own business state and can
    fail closed while the stream is reconnecting.
    """

    endpoint = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

    def __init__(self, asset_ids: Sequence[str], *, ping_seconds: float = 10.0, max_backoff: float = 60.0):
        self.asset_ids = list(dict.fromkeys(str(x) for x in asset_ids if x))
        self.ping_seconds = max(0.1, ping_seconds)
        self.max_backoff = max_backoff
        self.connected = False
        self.generation = 0

    async def frames(self) -> AsyncIterator[Mapping[str, Any]]:
        import websockets

        backoff = 1.0
        while True:
            try:
                async with websockets.connect(self.endpoint, ping_interval=None) as socket:
                    self.connected = True
                    self.generation += 1
                    await socket.send(
                        json.dumps(
                            {
                                "assets_ids": self.asset_ids,
                                "type": "market",
                                "custom_feature_enabled": True,
                            }
                        )
                    )
                    ping_task = asyncio.create_task(self.ping_loop(socket))
                    try:
                        # A connection marker lets the orchestration layer
                        # restore every REST book before accepting a signal.
                        yield {
                            "event_type": "connection",
                            "status": "connected",
                            "generation": self.generation,
                        }
                        backoff = 1.0
                        async for raw in socket:
                            if isinstance(raw, bytes):
                                raw = raw.decode("utf-8", errors="replace")
                            if str(raw).strip().upper() == "PONG":
                                continue
                            try:
                                payload = json.loads(raw)
                            except json.JSONDecodeError:
                                continue
                            if isinstance(payload, list):
                                for item in payload:
                                    if isinstance(item, Mapping):
                                        yield item
                            elif isinstance(payload, Mapping):
                                yield payload
                    finally:
                        ping_task.cancel()
                        await asyncio.gather(ping_task, return_exceptions=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("CLOB market stream disconnected: %s", exc)
            finally:
                self.connected = False
            await asyncio.sleep(backoff)
            backoff = min(self.max_backoff, backoff * 2)

    async def ping_loop(self, socket: Any) -> None:
        while True:
            await asyncio.sleep(self.ping_seconds)
            try:
                await socket.send("PING")
            except asyncio.CancelledError:
                raise
            except Exception:
                # Force the reader to leave the current connection so the
                # outer iterator performs REST recovery on the next connect.
                close = getattr(socket, "close", None)
                if callable(close):
                    await close()
                raise
