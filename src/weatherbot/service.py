"""High-level monitor orchestration.

This layer is intentionally injectable: Gamma/CLOB/weather clients can be
replaced with fixture-backed fakes for replay and tests. No live order client is
present anywhere in the service.
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from .config import AppConfig, CityConfig
from .discovery import GammaClient, parse_event_specs
from .logging_utils import emit
from .market import (
    ClobClient,
    LocalBook,
    MarketStream,
    PaperExecutor,
    PriceMovementEngine,
    PriceThresholdEngine,
    process_market_message,
    sorted_bids,
)
from .models import (
    BucketKind,
    ExclusionDecision,
    MarketSpec,
    MonitorPhase,
    OpenPaperPosition,
    PriceState,
    PriceTrigger,
    SourceKind,
    WeatherSnapshot,
)
from .storage import JsonlStore
from .weather import WeatherService, evaluate_exclusion

LOG = logging.getLogger("weatherbot.service")
TAKE_PROFIT_PRICE = Decimal("0.999")


class MonitorHaltError(RuntimeError):
    """A safety-relevant rule/source drift that requires manual restart."""


def local_today(city: CityConfig, now: datetime | None = None) -> date:
    if city.market_date is not None:
        return city.market_date
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    return current.astimezone(ZoneInfo(city.timezone)).date()


@dataclass
class CityRuntime:
    city: CityConfig
    local_date: date
    specs: tuple[MarketSpec, ...]
    by_token: dict[str, MarketSpec]
    books: dict[str, LocalBook] = field(default_factory=dict)
    price_states: dict[str, PriceState] = field(default_factory=dict)
    threshold_engine: PriceThresholdEngine | None = None
    movement_engine: PriceMovementEngine = field(default_factory=PriceMovementEngine)
    halted: bool = False
    completed_conditions: set[str] = field(default_factory=set)
    # No signal is accepted until a REST book snapshot has been restored after
    # discovery/reconnect. Offline replay explicitly opts into ready=True.
    ready: bool = False
    connection_generation: int = 0
    # The live strategy watches exactly one temperature bucket: the exact
    # value of the best official running high observed for the local day.
    # Until the initial source check completes, no price signal is actionable.
    lock_initialized: bool = False
    locked_condition_id: str | None = None
    locked_temperature: Decimal | None = None
    official_running_high: Decimal | None = None
    official_snapshot: WeatherSnapshot | None = None
    # Lower, already-excluded buckets may execute only after the locked
    # bucket itself crossed the price gate and refreshed official evidence.
    lower_execution_armed: bool = False
    locked_last_recheck_at: datetime | None = None
    trigger_sequence: int = 0


class MonitorService:
    def __init__(
        self,
        config: AppConfig,
        *,
        gamma: GammaClient | None = None,
        clob: ClobClient | None = None,
        weather: WeatherService | None = None,
        store: JsonlStore | None = None,
        frames_store: JsonlStore | None = None,
        record_frames: bool = True,
        logger: logging.Logger | None = None,
    ):
        self.config = config
        self.gamma = gamma or GammaClient()
        self.clob = clob or ClobClient()
        self.weather = weather or WeatherService(
            snapshots_dir=config.storage.snapshots_dir,
            min_interval_seconds=config.price.weather_request_min_interval_seconds,
        )
        self.store = store or JsonlStore(config.storage.records_path)
        self.frames_store = frames_store or JsonlStore(config.storage.frames_path)
        self.record_frames = record_frames
        self.logger = logger or LOG
        self.paper = PaperExecutor(
            target_shares=config.paper.shares,
            per_market_budget=config.paper.per_market_budget,
            per_city_day_budget=config.paper.per_city_day_budget,
            default_fee_rate=config.paper.taker_fee_rate_default,
        )
        self._rule_hashes: dict[tuple[str, str, date], str] = {}
        self._rule_identities: dict[tuple[str, str, date], tuple[Any, ...]] = {}
        self._recorded_rule_keys: set[tuple[str, str, date]] = set()
        self._recorded_rule_token_keys: set[tuple[str, str, date]] = set()
        self._completed_keys: set[tuple[str, str, date]] = set()
        self._weather_highs: dict[tuple[str, date], Decimal] = {}
        # A current station observation is an immutable lower bound on the
        # day's eventual high.  Preserve the maximum across reconnects and
        # process restarts even when a later instantaneous reading declines.
        self._official_high_bounds: dict[tuple[str, date], Decimal] = {}
        self._open_positions: dict[tuple[str, str, date], OpenPaperPosition] = {}
        self.audit_safe = True
        # A restart must not replay a previously simulated order.  JSONL is
        # append-only, so loading keys is cheap and deterministic.
        try:
            for row in self.store.read_all():
                event_id = row.get("event_id")
                condition_id = row.get("condition_id")
                local_day = row.get("local_date")
                resolution = row.get("resolution_rule")
                if (
                    event_id
                    and condition_id
                    and local_day
                    and isinstance(resolution, Mapping)
                ):
                    day = date.fromisoformat(str(local_day))
                    rule_key = (str(event_id), str(condition_id), day)
                    rule_hash = str(
                        row.get("rule_hash") or resolution.get("rule_hash") or ""
                    )
                    if not rule_hash:
                        raise ValueError("audit resolution rule has no hash")
                    identity = (
                        SourceKind(str(resolution["source_kind"])),
                        str(resolution["source_url"]),
                        resolution.get("station"),
                        str(resolution["timezone"]),
                        str(resolution["unit"]),
                        int(resolution["precision"]),
                        str(resolution["cutoff_kind"]),
                    )
                    bucket_payload = row.get("bucket")
                    if isinstance(bucket_payload, Mapping):
                        identity += (
                            str(bucket_payload.get("kind")),
                            bucket_payload.get("lower"),
                            bucket_payload.get("upper"),
                        )
                    if rule_key in self._rule_hashes and self._rule_hashes[rule_key] != rule_hash:
                        raise ValueError("conflicting rule hashes in audit store")
                    if (
                        isinstance(bucket_payload, Mapping)
                        and rule_key in self._rule_identities
                        and self._rule_identities[rule_key] != identity
                    ):
                        raise ValueError("conflicting rule identities in audit store")
                    self._rule_hashes[rule_key] = rule_hash
                    if isinstance(bucket_payload, Mapping):
                        self._rule_identities[rule_key] = identity
                    self._recorded_rule_keys.add(rule_key)
                    if row.get("no_token_id"):
                        self._recorded_rule_token_keys.add(rule_key)
                decision = row.get("decision")
                snapshot = decision.get("snapshot") if isinstance(decision, Mapping) else None
                if isinstance(snapshot, Mapping) and snapshot.get("valid") is True:
                    high_raw = snapshot.get("observed_high")
                    current_raw = snapshot.get("current_temperature")
                    source_url = snapshot.get("source_url")
                    snapshot_day = snapshot.get("local_date")
                    if high_raw is not None and source_url and snapshot_day:
                        high = Decimal(str(high_raw))
                        if not high.is_finite():
                            raise ValueError("non-finite weather high in audit store")
                        weather_key = (
                            str(source_url),
                            date.fromisoformat(str(snapshot_day)),
                        )
                        self._weather_highs[weather_key] = max(
                            high, self._weather_highs.get(weather_key, high)
                        )
                    evidence_raw = high_raw if high_raw is not None else current_raw
                    if evidence_raw is not None and source_url and snapshot_day:
                        evidence = Decimal(str(evidence_raw))
                        if not evidence.is_finite():
                            raise ValueError("non-finite official temperature in audit store")
                        weather_key = (
                            str(source_url),
                            date.fromisoformat(str(snapshot_day)),
                        )
                        self._official_high_bounds[weather_key] = max(
                            evidence,
                            self._official_high_bounds.get(weather_key, evidence),
                        )
                key = row.get("idempotency_key")
                if key:
                    self.paper.idempotency_keys.add(str(key))
                if row.get("event_type") in {"paper_attempt", "paper_fill"}:
                    if event_id and condition_id and local_day:
                        self._completed_keys.add(
                            (str(event_id), str(condition_id), date.fromisoformat(str(local_day)))
                        )
                fill = row.get("fill")
                if isinstance(fill, Mapping) and fill.get("idempotency_key"):
                    self.paper.idempotency_keys.add(str(fill["idempotency_key"]))
                    city_name = row.get("city")
                    local_day = row.get("local_date")
                    if city_name and local_day and fill.get("status") in {"filled", "partial"}:
                        day_key = (str(city_name), date.fromisoformat(str(local_day)))
                        spent = Decimal(str(fill.get("notional") or "0")) + Decimal(
                            str(fill.get("fee") or "0")
                        )
                        self.paper.used_city_day[day_key] = (
                            self.paper.used_city_day.get(day_key, Decimal("0")) + spent
                        )
                    if event_id and condition_id and city_name and local_day:
                        shares = Decimal(str(fill.get("filled_shares") or "0"))
                        if shares > 0:
                            position_key = (
                                str(event_id), str(condition_id), date.fromisoformat(str(local_day))
                            )
                            self._open_positions[position_key] = OpenPaperPosition(
                                event_id=str(event_id),
                                condition_id=str(condition_id),
                                token_id=str(fill.get("token_id") or row.get("token_id") or ""),
                                city=str(city_name),
                                local_date=date.fromisoformat(str(local_day)),
                                entry_idempotency_key=str(fill["idempotency_key"]),
                                remaining_shares=shares,
                                remaining_cost_basis=spent,
                            )
                exit_payload = row.get("exit")
                if isinstance(exit_payload, Mapping) and event_id and condition_id and local_day:
                    position_key = (
                        str(event_id), str(condition_id), date.fromisoformat(str(local_day))
                    )
                    position = self._open_positions.get(position_key)
                    if position is not None:
                        exited = Decimal(str(exit_payload.get("exited_shares") or "0"))
                        cost = Decimal(str(exit_payload.get("cost_basis") or "0"))
                        position.remaining_shares -= exited
                        position.remaining_cost_basis -= cost
                        if position.remaining_shares <= 0:
                            self._open_positions.pop(position_key, None)
        except Exception as exc:  # a broken audit file must not enable trading
            self.audit_safe = False
            emit(self.logger, logging.ERROR, "audit store could not be read; paper executor starts fail-closed", error=str(exc))

    async def discover_city(self, city: CityConfig, *, now: datetime | None = None) -> CityRuntime:
        day = local_today(city, now)
        source_allow = {
            "wunderground": self.config.sources.allow_wunderground,
            "noaa": self.config.sources.allow_noaa,
            "nws": self.config.sources.allow_noaa,
            "hko": self.config.sources.allow_hko,
        }
        specs = await self.gamma.discover_specs(city.query, day, city.timezone, source_allow=source_allow)
        if not specs:
            raise RuntimeError(f"no eligible active weather markets for {city.name} on {day}")
        self._validate_specs(city, day, specs)
        for spec in specs:
            key = (spec.event_id, spec.condition_id, day)
            if key in self._recorded_rule_token_keys:
                continue
            self.store.append(
                {
                    "event_type": "market_rule",
                    "event_id": spec.event_id,
                    "condition_id": spec.condition_id,
                    "no_token_id": spec.no_token_id,
                    "city": city.name,
                    "local_date": day,
                    "occurred_at": now or datetime.now(timezone.utc),
                    "rule_hash": spec.rule.rule_hash,
                    "resolution_rule": {
                        "source_url": spec.rule.source_url,
                        "source_kind": spec.rule.source_kind.value,
                        "station": spec.rule.station,
                        "timezone": spec.rule.timezone,
                        "unit": spec.rule.unit,
                        "precision": spec.rule.precision,
                        "cutoff_kind": spec.rule.cutoff_kind,
                        "rule_hash": spec.rule.rule_hash,
                    },
                    "bucket": spec.bucket,
                }
            )
            self._recorded_rule_keys.add(key)
            self._recorded_rule_token_keys.add(key)
        runtime = CityRuntime(
            city=city,
            local_date=day,
            specs=tuple(specs),
            by_token={spec.no_token_id: spec for spec in specs},
            threshold_engine=PriceThresholdEngine(
                threshold=self.config.price.threshold,
                increment=self.config.price.increment,
            ),
            completed_conditions={
                spec.condition_id
                for spec in specs
                if (spec.event_id, spec.condition_id, day) in self._completed_keys
            },
        )
        for spec in specs:
            runtime.price_states[spec.condition_id] = PriceState(
                tick_size=spec.tick_size,
                phase=MonitorPhase.SUBSCRIBE,
            )
        emit(
            self.logger,
            logging.INFO,
            "discovered weather event",
            city=city.name,
            local_date=day,
            markets=len(specs),
            event_id=specs[0].event_id,
        )
        return runtime

    def runtime_from_event(
        self,
        city: CityConfig,
        event: Mapping[str, Any],
        *,
        now: datetime | None = None,
        local_date_override: date | None = None,
    ) -> CityRuntime:
        """Build a runtime from a recorded Gamma event for offline replay."""
        day = local_date_override or local_today(city, now)
        source_allow = {
            "wunderground": self.config.sources.allow_wunderground,
            "noaa": self.config.sources.allow_noaa,
            "nws": self.config.sources.allow_noaa,
            "hko": self.config.sources.allow_hko,
        }
        specs = parse_event_specs(event, local_date=day, timezone=city.timezone, source_allow=source_allow)
        if not specs:
            raise RuntimeError(f"recorded event has no eligible markets for {city.name} on {day}")
        self._validate_specs(city, day, specs)
        runtime = CityRuntime(
            city=city,
            local_date=day,
            specs=tuple(specs),
            by_token={spec.no_token_id: spec for spec in specs},
            threshold_engine=PriceThresholdEngine(
                threshold=self.config.price.threshold,
                increment=self.config.price.increment,
            ),
            ready=True,
            completed_conditions={
                spec.condition_id
                for spec in specs
                if (spec.event_id, spec.condition_id, day) in self._completed_keys
            },
        )
        for spec in specs:
            runtime.price_states[spec.condition_id] = PriceState(
                tick_size=spec.tick_size,
                phase=MonitorPhase.PRICE_GATE,
            )
        return runtime

    def _validate_specs(self, city: CityConfig, day: date, specs: list[MarketSpec]) -> None:
        """Reject rule/source drift instead of making a guess across children."""
        source_identity = {
            (
                spec.rule.source_kind,
                spec.rule.source_url,
                spec.rule.station,
                spec.rule.local_date,
                spec.rule.timezone,
                spec.rule.unit,
                spec.rule.precision,
                spec.rule.cutoff_kind,
            )
            for spec in specs
        }
        if len(source_identity) != 1:
            raise MonitorHaltError(f"resolution source/station mismatch for {city.name} on {day}")
        for spec in specs:
            key = (spec.event_id, spec.condition_id, day)
            previous = self._rule_hashes.get(key)
            if previous is not None and previous != spec.rule.rule_hash:
                raise MonitorHaltError(f"resolution rule changed for {spec.condition_id}; monitoring halted")
            identity = (
                spec.rule.source_kind,
                spec.rule.source_url,
                spec.rule.station,
                spec.rule.timezone,
                spec.rule.unit,
                spec.rule.precision,
                spec.rule.cutoff_kind,
                spec.bucket.kind.value,
                str(spec.bucket.lower) if spec.bucket.lower is not None else None,
                str(spec.bucket.upper) if spec.bucket.upper is not None else None,
            )
            previous_identity = self._rule_identities.get(key)
            if previous_identity is not None and previous_identity != identity:
                raise MonitorHaltError(f"resolution source changed for {spec.condition_id}; monitoring halted")
            self._rule_hashes[key] = spec.rule.rule_hash
            self._rule_identities[key] = identity

    async def handle_frame(
        self,
        runtime: CityRuntime,
        frame: Mapping[str, Any],
        *,
        now: datetime | None = None,
    ) -> list[Any]:
        """Process one decoded WSS frame; useful for deterministic replay tests."""
        if runtime.halted or not self.audit_safe:
            return []
        frame_time = now or datetime.now(timezone.utc)
        if self.record_frames:
            recorded_frame = dict(frame)
            recorded_frame["_captured_at"] = frame_time.isoformat()
            self.frames_store.append(recorded_frame)
        event_type = str(frame.get("event_type") or frame.get("type") or "")
        if event_type == "connection":
            status = str(frame.get("status") or "").casefold()
            if status == "connected":
                generation = int(frame.get("generation") or runtime.connection_generation + 1)
                runtime.connection_generation = generation
                # Establish the single allowed temperature bucket before the
                # REST snapshot timestamps any actionable price signal.
                await self._initialize_temperature_lock(runtime)
                runtime.ready = await self._restore_runtime(runtime)
                if runtime.ready:
                    results: list[Any] = []
                    for spec in runtime.specs:
                        ask = runtime.price_states[spec.condition_id].best_ask
                        if ask is not None:
                            results.extend(
                                await self._dispatch_best_ask(
                                    runtime,
                                    spec.no_token_id,
                                    ask,
                                    now=frame_time,
                                )
                            )
                    return results
            else:
                runtime.ready = False
            return []
        if event_type == "market_resolved":
            market = str(
                frame.get("market")
                or frame.get("condition_id")
                or frame.get("asset_id")
                or frame.get("token_id")
                or ""
            )
            for spec in runtime.specs:
                if spec.condition_id == market or spec.no_token_id == market:
                    state = runtime.price_states.setdefault(spec.condition_id, PriceState())
                    state.resolved = True
                    state.phase = MonitorPhase.DONE
            return []
        # A live runtime is deliberately inert until the connection marker's
        # REST recovery has succeeded. Replay runtimes set ready=True above.
        if not runtime.ready:
            return []
        if event_type == "price_change":
            raw_changes = frame.get("price_changes")
            if not isinstance(raw_changes, list) or any(
                not isinstance(item, Mapping) or not item.get("asset_id")
                for item in raw_changes
            ):
                runtime.ready = False
                emit(
                    self.logger,
                    logging.ERROR,
                    "invalid price-change frame; REST resynchronization required",
                )
                return []
        changed = process_market_message(frame, runtime.books)
        touched_assets = set(changed)
        # A take-profit exit is bid-driven. The CLOB may publish a bid-only
        # quote update, which must not be discarded merely because its ask did
        # not change in the same frame.
        if event_type in {"book", "best_bid_ask", "tick_size_change"}:
            asset_id = str(frame.get("asset_id") or "")
            if asset_id:
                touched_assets.add(asset_id)
        elif event_type == "price_change":
            touched_assets.update(
                str(item.get("asset_id") or "")
                for item in frame.get("price_changes") or []
                if isinstance(item, Mapping) and item.get("asset_id")
            )
        if any(
            runtime.books.get(asset) is not None
            and runtime.books[asset].needs_resync
            for asset in touched_assets
        ):
            runtime.ready = False
            emit(
                self.logger,
                logging.ERROR,
                "invalid market frame; REST resynchronization required",
                assets=sorted(touched_assets),
            )
            return []
        if event_type == "tick_size_change":
            token_id = str(frame.get("asset_id") or "")
            spec = runtime.by_token.get(token_id)
            book = runtime.books.get(token_id)
            if spec is not None and book is not None and book.tick_size is not None:
                runtime.price_states[spec.condition_id].tick_size = book.tick_size
        results: list[Any] = []
        for token_id in touched_assets:
            spec = runtime.by_token.get(token_id)
            book = runtime.books.get(token_id)
            if spec is not None and book is not None:
                runtime.price_states.setdefault(spec.condition_id, PriceState()).best_bid = book.best_bid
                exit_fill = await self._try_take_profit_exit(
                    runtime, spec, now=frame_time
                )
                if exit_fill is not None:
                    results.append(exit_fill)
        for token_id, ask in changed.items():
            results.extend(await self._dispatch_best_ask(runtime, token_id, ask, now=frame_time))
        return results

    async def _dispatch_best_ask(
        self,
        runtime: CityRuntime,
        token_id: str,
        ask: Decimal | None,
        *,
        now: datetime | None = None,
    ) -> list[Any]:
        spec = runtime.by_token.get(token_id)
        if spec is None:
            return []
        state = runtime.price_states.setdefault(spec.condition_id, PriceState())
        if spec.condition_id in runtime.completed_conditions:
            state.phase = MonitorPhase.DONE
            return []
        if state.resolved or state.phase is MonitorPhase.HALT:
            return []
        state.phase = MonitorPhase.PRICE_GATE
        state.best_ask = ask
        state.last_update = now or datetime.now(timezone.utc)
        book = runtime.books.get(token_id)
        if book is not None:
            state.asks = [(level.price, level.size) for level in book.asks_sorted()]
            if book.tick_size is not None:
                state.tick_size = book.tick_size
        if ask is None:
            # Explicitly clear the quote/depth view without touching the
            # threshold high-water mark.  A later rise must still be judged
            # against the prior high, while an empty book cannot trigger a
            # weather query or paper fill.
            state.asks = []
            return []
        if (
            runtime.lock_initialized
            and runtime.locked_condition_id != spec.condition_id
        ):
            # Only the exact official-high bucket consumes the 90¢ price
            # gate.  A lower bucket already proved impossible may retry a
            # paper fill when fresh L2 ask depth appears, without another
            # weather query or threshold event.
            movement = self._adjacent_recheck_steps(runtime).get(spec.condition_id)
            if movement is not None:
                results: list[Any] = []
                for trigger in runtime.movement_engine.update(
                    condition_id=spec.condition_id,
                    token_id=token_id,
                    best_ask=ask,
                    movement=movement,
                    observed_at=state.last_update,
                    kind=f"successor_price_movement_{int(movement * 100)}c",
                ):
                    result = await self._handle_trigger(runtime, spec, trigger, state)
                    if result is not None:
                        results.append(result)
                return results
            retry = await self._retry_lower_exclusion_on_depth(
                runtime,
                spec,
                state,
                now=state.last_update,
            )
            # Keep every other non-locked quote visible, but do not consume a
            # high-water slot or query weather for it.
            if retry is not None:
                return [retry]
            return []
        triggers = (
            runtime.movement_engine.update(
                condition_id=spec.condition_id,
                token_id=token_id,
                best_ask=ask,
                movement=Decimal("0.04"),
                observed_at=state.last_update,
                kind="locked_price_movement_4c",
            )
            if ask < self.config.price.threshold
            else runtime.threshold_engine.update(
                condition_id=spec.condition_id,
                token_id=token_id,
                best_ask=ask,
                observed_at=state.last_update,
            )
            if runtime.threshold_engine
            else []
        )
        if runtime.threshold_engine is not None:
            state.last_checked_cent = runtime.threshold_engine.last_checked_cent(spec.condition_id)
        results: list[Any] = []
        for trigger in triggers:
            result = await self._handle_trigger(runtime, spec, trigger, state)
            if result is not None:
                results.append(result)
        return results

    @staticmethod
    def _adjacent_recheck_steps(runtime: CityRuntime) -> dict[str, Decimal]:
        """Price-review steps for the closest lower and two higher buckets."""
        if runtime.locked_condition_id is None:
            return {}

        def position(spec: MarketSpec) -> tuple[Decimal, Decimal]:
            lower = spec.bucket.lower
            upper = spec.bucket.upper
            return (
                lower if lower is not None else upper if upper is not None else Decimal("-1000"),
                upper if upper is not None else lower if lower is not None else Decimal("1000"),
            )

        ordered = sorted(runtime.specs, key=position)
        index = next(
            (item for item, candidate in enumerate(ordered) if candidate.condition_id == runtime.locked_condition_id),
            None,
        )
        if index is None:
            return {}
        steps: dict[str, Decimal] = {}
        if index > 0:
            # "Previous" means the immediately lower temperature bucket when
            # the ladder is read in ascending temperature order.
            steps[ordered[index - 1].condition_id] = Decimal("0.05")
        if index + 1 < len(ordered):
            steps[ordered[index + 1].condition_id] = Decimal("0.05")
        if index + 2 < len(ordered):
            steps[ordered[index + 2].condition_id] = Decimal("0.06")
        return steps

    async def _dispatch_due_rechecks(
        self, runtime: CityRuntime, *, now: datetime
    ) -> list[Any]:
        """Run the 99.9c timed official-source check for the locked bucket."""
        if (
            not runtime.ready
            or runtime.locked_condition_id is None
            or runtime.threshold_engine is None
        ):
            return []
        state = runtime.price_states.get(runtime.locked_condition_id)
        spec = next(
            (item for item in runtime.specs if item.condition_id == runtime.locked_condition_id),
            None,
        )
        if state is None or spec is None or state.best_ask is None:
            return []
        trigger = runtime.threshold_engine.due_recheck(
            condition_id=spec.condition_id,
            token_id=spec.no_token_id,
            best_ask=state.best_ask,
            observed_at=now,
        )
        if trigger is not None:
            result = await self._handle_trigger(runtime, spec, trigger, state)
            return [result] if result is not None else []
        last = runtime.locked_last_recheck_at
        if last is not None and now - last < timedelta(minutes=5):
            return []
        runtime.trigger_sequence += 1
        timed = PriceTrigger(
            condition_id=spec.condition_id,
            token_id=spec.no_token_id,
            price=state.best_ask,
            cent=int((state.best_ask * 100).to_integral_value()),
            observed_at=now,
            sequence=runtime.trigger_sequence,
            kind="locked_five_minute_recheck",
        )
        result = await self._handle_trigger(runtime, spec, timed, state)
        return [result] if result is not None else []

    async def _initialize_temperature_lock(self, runtime: CityRuntime) -> None:
        """Lock the market bucket containing the official running daily high."""
        if runtime.lock_initialized:
            return
        runtime.lock_initialized = True
        spec = runtime.specs[0]
        reason: str | None = None
        evidence: Decimal | None = None
        snapshot: WeatherSnapshot | None = None
        try:
            snapshot = await self.weather.fetch(spec.rule)
            if not isinstance(snapshot, WeatherSnapshot):
                raise TypeError("weather adapter returned an invalid snapshot type")
            if (
                snapshot.source_url != spec.rule.source_url
                or snapshot.source_kind is not spec.rule.source_kind
                or snapshot.station != spec.rule.station
                or snapshot.local_date != spec.rule.local_date
                or snapshot.timezone != spec.rule.timezone
                or snapshot.unit.upper() != spec.rule.unit.upper()
                or snapshot.precision != spec.rule.precision
                or not snapshot.rule_hash
                or snapshot.rule_hash != spec.rule.rule_hash
            ):
                snapshot = replace(
                    snapshot,
                    valid=False,
                    finalized=False,
                    observed_high=None,
                    error="weather snapshot metadata does not match resolution rule",
                )
            elif snapshot.finalized and not self._finalization_allowed(spec, snapshot):
                snapshot = replace(
                    snapshot,
                    valid=False,
                    finalized=False,
                    observed_high=None,
                    error="weather snapshot claims finalization before rule cutoff",
                )
            snapshot = self._validate_weather_evidence(spec, snapshot)
            if not snapshot.valid:
                reason = snapshot.error or "official weather evidence is invalid"
            else:
                evidence = self._remember_official_high(runtime, spec, snapshot)
                runtime.locked_last_recheck_at = snapshot.fetched_at
                if evidence is None:
                    reason = "official weather evidence has no temperature"
        except Exception as exc:
            reason = f"official weather lock fetch failed: {exc}"
        target: Decimal | None = None
        selected: MarketSpec | None = None
        if evidence is not None:
            target = evidence
            selected = self._select_lock_spec(runtime.specs, target)
            if selected is None:
                reason = f"no unique market bucket containing official high {target}"
        runtime.locked_temperature = target
        runtime.locked_condition_id = selected.condition_id if selected else None
        self.store.append(
            {
                "event_type": "temperature_lock",
                "event_id": spec.event_id,
                "condition_id": selected.condition_id if selected else None,
                "city": runtime.city.name,
                "local_date": spec.rule.local_date,
                "occurred_at": datetime.now(timezone.utc),
                "target_temperature": target,
                "evidence_temperature": evidence,
                "evidence_kind": "observed_high"
                if snapshot is not None and snapshot.observed_high is not None
                else "official_running_high"
                if evidence is not None
                else None,
                "rule_hash": spec.rule.rule_hash,
                "resolution_rule": {
                    "source_url": spec.rule.source_url,
                    "source_kind": spec.rule.source_kind.value,
                    "station": spec.rule.station,
                    "timezone": spec.rule.timezone,
                    "unit": spec.rule.unit,
                    "precision": spec.rule.precision,
                    "cutoff_kind": spec.rule.cutoff_kind,
                    "rule_hash": spec.rule.rule_hash,
                },
                "reason": reason,
            }
        )
        emit(
            self.logger,
            logging.INFO if selected else logging.WARNING,
            "temperature lock updated",
            city=runtime.city.name,
            evidence_temperature=evidence,
            target_temperature=target,
            condition_id=selected.condition_id if selected else None,
            reason=reason,
        )

    def _remember_official_high(
        self,
        runtime: CityRuntime,
        spec: MarketSpec,
        snapshot: WeatherSnapshot,
    ) -> Decimal | None:
        """Return the monotonic, officially observed lower bound for today's high."""
        raw_evidence = (
            snapshot.observed_high
            if snapshot.observed_high is not None
            else snapshot.current_temperature
        )
        if raw_evidence is None or not raw_evidence.is_finite():
            return None
        key = (spec.rule.source_url, spec.rule.local_date)
        prior = max(
            value
            for value in (
                runtime.official_running_high,
                self._official_high_bounds.get(key),
            )
            if value is not None
        ) if (runtime.official_running_high is not None or key in self._official_high_bounds) else raw_evidence
        confirmed = max(prior, raw_evidence)
        runtime.official_running_high = confirmed
        runtime.official_snapshot = snapshot
        self._official_high_bounds[key] = confirmed
        return confirmed

    @staticmethod
    def _select_lock_spec(
        specs: tuple[MarketSpec, ...], evidence: Decimal
    ) -> MarketSpec | None:
        """Prefer an exact bucket; otherwise select the one range containing it."""
        exact = [
            candidate
            for candidate in specs
            if candidate.bucket.kind is BucketKind.EXACT
            and candidate.bucket.lower == evidence
        ]
        if len(exact) == 1:
            return exact[0]
        if len(exact) > 1:
            return None
        containing: list[MarketSpec] = []
        for candidate in specs:
            bucket = candidate.bucket
            if bucket.kind is BucketKind.LE:
                matches = bucket.upper is not None and evidence <= bucket.upper
            elif bucket.kind is BucketKind.GE:
                matches = bucket.lower is not None and evidence >= bucket.lower
            elif bucket.kind is BucketKind.RANGE:
                matches = (
                    bucket.lower is not None
                    and bucket.upper is not None
                    and bucket.lower <= evidence <= bucket.upper
                )
            else:
                matches = False
            if matches:
                containing.append(candidate)
        return containing[0] if len(containing) == 1 else None

    def _refresh_temperature_lock(
        self,
        runtime: CityRuntime,
        spec: MarketSpec,
        snapshot: WeatherSnapshot,
    ) -> tuple[MarketSpec | None, bool]:
        """Move the one watched market to a newly confirmed running high."""
        evidence = self._remember_official_high(runtime, spec, snapshot)
        if evidence is None:
            return None, False
        selected = self._select_lock_spec(runtime.specs, evidence)
        reason = (
            None
            if selected
            else f"no unique market bucket containing official high {evidence}"
        )
        changed = (
            runtime.locked_temperature != evidence
            or runtime.locked_condition_id != (selected.condition_id if selected else None)
        )
        runtime.locked_temperature = evidence
        runtime.locked_condition_id = selected.condition_id if selected else None
        if not changed:
            return selected, False
        self.store.append(
            {
                "event_type": "temperature_lock",
                "event_id": spec.event_id,
                "condition_id": selected.condition_id if selected else None,
                "city": runtime.city.name,
                "local_date": spec.rule.local_date,
                "occurred_at": datetime.now(timezone.utc),
                "target_temperature": evidence,
                "evidence_temperature": evidence,
                "evidence_kind": "observed_high"
                if snapshot.observed_high is not None
                else "official_running_high",
                "rule_hash": spec.rule.rule_hash,
                "resolution_rule": {
                    "source_url": spec.rule.source_url,
                    "source_kind": spec.rule.source_kind.value,
                    "station": spec.rule.station,
                    "timezone": spec.rule.timezone,
                    "unit": spec.rule.unit,
                    "precision": spec.rule.precision,
                    "cutoff_kind": spec.rule.cutoff_kind,
                    "rule_hash": spec.rule.rule_hash,
                },
                "reason": reason,
            }
        )
        emit(
            self.logger,
            logging.INFO if selected else logging.WARNING,
            "official running-high lock updated",
            city=runtime.city.name,
            evidence_temperature=evidence,
            condition_id=selected.condition_id if selected else None,
            reason=reason,
        )
        return selected, True

    @staticmethod
    def _running_high_decision(
        spec: MarketSpec,
        snapshot: WeatherSnapshot,
        running_high: Decimal,
    ) -> ExclusionDecision:
        """Evaluate a market using the strongest official intraday evidence."""
        if snapshot.finalized and snapshot.observed_high is not None:
            return evaluate_exclusion(spec.bucket, snapshot)
        if spec.bucket.excludes_from_high(running_high):
            return ExclusionDecision(
                excluded=True,
                final=False,
                reason=f"official running high {running_high} excludes bucket",
                observed_high=running_high,
                snapshot=snapshot,
            )
        return ExclusionDecision(
            excluded=False,
            final=False,
            reason=f"official running high {running_high} does not exclude bucket",
            observed_high=running_high,
            snapshot=snapshot,
        )

    async def _paper_fill_excluded(
        self,
        runtime: CityRuntime,
        spec: MarketSpec,
        state: PriceState,
        decision: ExclusionDecision,
        *,
        now: datetime,
        require_price_gate: bool,
    ) -> Any:
        """Paper-fill an officially excluded market after a fresh CLOB recheck."""
        if spec.condition_id in runtime.completed_conditions:
            return None
        if not runtime.ready or state.resolved or not spec.active or not spec.accepting_orders:
            emit(
                self.logger,
                logging.INFO,
                "excluded but market is not executable",
                condition_id=spec.condition_id,
                ready=runtime.ready,
                resolved=state.resolved,
                active=spec.active,
                accepting_orders=spec.accepting_orders,
            )
            state.phase = MonitorPhase.HALT if state.resolved else MonitorPhase.PRICE_GATE
            return None
        try:
            raw_book = await self.clob.get_book(spec.no_token_id)
            self._validate_book_identity(raw_book, spec.no_token_id)
            from .market import sorted_asks

            asks = sorted_asks(raw_book)
        except Exception as exc:
            emit(self.logger, logging.ERROR, "paper fill blocked: CLOB book refresh failed", condition_id=spec.condition_id, error=str(exc))
            state.phase = MonitorPhase.PRICE_GATE
            return None
        if not asks or (
            require_price_gate and asks[0].price <= self.config.price.threshold
        ):
            emit(self.logger, logging.INFO, "excluded but no qualifying ask", condition_id=spec.condition_id)
            state.phase = MonitorPhase.PRICE_GATE
            return None
        get_price = getattr(self.clob, "get_price", None)
        if callable(get_price):
            try:
                quote = await get_price(spec.no_token_id)
            except Exception as exc:
                emit(self.logger, logging.ERROR, "paper fill blocked: best-ask recheck failed", condition_id=spec.condition_id, error=str(exc))
                state.phase = MonitorPhase.PRICE_GATE
                return None
            try:
                normalized_quote = Decimal(str(quote)) if quote is not None else None
            except Exception:
                normalized_quote = None
            if (
                normalized_quote is None
                or not normalized_quote.is_finite()
                or not (Decimal("0") < normalized_quote <= Decimal("1"))
                or (
                    require_price_gate
                    and normalized_quote <= self.config.price.threshold
                )
            ):
                emit(self.logger, logging.INFO, "excluded but best ask no longer qualifies", condition_id=spec.condition_id, quote=quote)
                state.phase = MonitorPhase.PRICE_GATE
                return None

        market_parameters = await self._read_market_parameters(spec)
        if market_parameters is None:
            emit(self.logger, logging.ERROR, "paper fill blocked: current CLOB parameters unavailable", condition_id=spec.condition_id)
            state.phase = MonitorPhase.PRICE_GATE
            return None
        if market_parameters.get("accepting_orders") is False:
            emit(self.logger, logging.INFO, "excluded but market is paused", condition_id=spec.condition_id)
            state.phase = MonitorPhase.HALT
            return None
        fee_rate = Decimal(str(market_parameters.get("fee_rate") or "0"))
        fee_exponent = Decimal(str(market_parameters.get("fee_exponent") or "1"))
        profitable_asks = self.paper.profitable_asks(
            asks,
            exit_price=TAKE_PROFIT_PRICE,
            fee_rate=fee_rate,
            fee_exponent=fee_exponent,
        )
        if not profitable_asks:
            self.store.append(
                {
                    "event_type": "paper_skip",
                    "event_id": spec.event_id,
                    "condition_id": spec.condition_id,
                    "city": runtime.city.name,
                    "local_date": spec.rule.local_date,
                    "occurred_at": now,
                    "reason": "entry has no positive net exit at 99.9c after both-leg fees",
                    "take_profit_price": TAKE_PROFIT_PRICE,
                    "entry_mode": "officially_excluded",
                }
            )
            emit(self.logger, logging.INFO, "paper entry skipped: 99.9c exit is not profitable", condition_id=spec.condition_id)
            state.phase = MonitorPhase.PRICE_GATE
            return None
        key = f"{spec.event_id}:{spec.condition_id}:{spec.rule.local_date.isoformat()}"
        state.phase = MonitorPhase.PAPER_FILL
        self.store.append(
            {
                "event_type": "paper_attempt",
                "event_id": spec.event_id,
                "condition_id": spec.condition_id,
                "city": runtime.city.name,
                "local_date": spec.rule.local_date,
                "occurred_at": now,
                "idempotency_key": key,
                "entry_mode": "officially_excluded",
                "clob_parameters": market_parameters,
            }
        )
        fill = self.paper.execute(
            spec,
            profitable_asks,
            city=runtime.city.name,
            idempotency_key=key,
            now=now,
            fee_rate=market_parameters.get("fee_rate"),
            fee_exponent=market_parameters.get("fee_exponent"),
            min_order_size=market_parameters.get("min_order_size"),
        )
        runtime.completed_conditions.add(spec.condition_id)
        state.phase = MonitorPhase.DONE
        self.store.append(
            {
                "event_type": "paper_fill",
                "event_id": spec.event_id,
                "condition_id": spec.condition_id,
                "city": runtime.city.name,
                "local_date": spec.rule.local_date,
                "occurred_at": fill.created_at,
                "fill": fill,
                "clob_parameters": market_parameters,
                "weather_decision": decision,
                "entry_mode": "officially_excluded",
            }
        )
        if fill.filled_shares > 0:
            position_key = (spec.event_id, spec.condition_id, spec.rule.local_date)
            self._open_positions[position_key] = OpenPaperPosition(
                event_id=spec.event_id,
                condition_id=spec.condition_id,
                token_id=spec.no_token_id,
                city=runtime.city.name,
                local_date=spec.rule.local_date,
                entry_idempotency_key=fill.idempotency_key,
                remaining_shares=fill.filled_shares,
                remaining_cost_basis=fill.notional + fill.fee,
            )
        emit(
            self.logger,
            logging.INFO,
            "paper fill recorded",
            condition_id=spec.condition_id,
            status=fill.status,
            filled_shares=fill.filled_shares,
            notional=fill.notional,
            fee=fill.fee,
        )
        return fill

    async def _try_take_profit_exit(
        self, runtime: CityRuntime, spec: MarketSpec, *, now: datetime
    ) -> Any:
        """Attempt take-profit when the live NO best bid reaches 99.9c."""
        position_key = (spec.event_id, spec.condition_id, spec.rule.local_date)
        position = self._open_positions.get(position_key)
        if position is None or position.remaining_shares <= 0 or not runtime.ready:
            return None
        book = runtime.books.get(spec.no_token_id)
        if book is None or book.best_bid is None or book.best_bid < TAKE_PROFIT_PRICE:
            return None
        try:
            raw_book = await self.clob.get_book(spec.no_token_id)
            self._validate_book_identity(raw_book, spec.no_token_id)
            bids = sorted_bids(raw_book)
        except Exception as exc:
            emit(self.logger, logging.ERROR, "paper exit blocked: CLOB bid refresh failed", condition_id=spec.condition_id, error=str(exc))
            return None
        if not bids or bids[0].price < TAKE_PROFIT_PRICE:
            return None
        parameters = await self._read_market_parameters(spec)
        if parameters is None or parameters.get("accepting_orders") is False:
            return None
        self.store.append(
            {
                "event_type": "paper_exit_attempt",
                "event_id": spec.event_id,
                "condition_id": spec.condition_id,
                "city": runtime.city.name,
                "local_date": spec.rule.local_date,
                "occurred_at": now,
                "entry_idempotency_key": position.entry_idempotency_key,
                "take_profit_price": TAKE_PROFIT_PRICE,
                "signal_price": book.best_bid,
                "signal_kind": "no_best_bid",
            }
        )
        exit_fill = self.paper.execute_exit(
            position,
            bids,
            minimum_price=TAKE_PROFIT_PRICE,
            now=now,
            fee_rate=parameters.get("fee_rate"),
            fee_exponent=parameters.get("fee_exponent"),
        )
        if exit_fill.exited_shares > 0:
            position.remaining_shares = exit_fill.remaining_shares
            position.remaining_cost_basis -= exit_fill.cost_basis
            if position.remaining_shares <= 0:
                self._open_positions.pop(position_key, None)
        self.store.append(
            {
                "event_type": "paper_exit",
                "event_id": spec.event_id,
                "condition_id": spec.condition_id,
                "city": runtime.city.name,
                "local_date": spec.rule.local_date,
                "occurred_at": now,
                "take_profit_price": TAKE_PROFIT_PRICE,
                "exit": exit_fill,
                "clob_parameters": parameters,
            }
        )
        emit(self.logger, logging.INFO, "paper take-profit exit recorded", condition_id=spec.condition_id, status=exit_fill.status, realized_pnl=exit_fill.realized_pnl)
        return exit_fill

    async def _paper_fill_lower_exclusions(
        self,
        runtime: CityRuntime,
        trigger_spec: MarketSpec,
        trigger: Any,
        snapshot: WeatherSnapshot,
        running_high: Decimal,
    ) -> list[Any]:
        """Immediately paper-fill every lower bucket proved impossible by the high."""
        candidates = [
            candidate
            for candidate in runtime.specs
            if candidate.condition_id != trigger_spec.condition_id
            and candidate.condition_id not in runtime.completed_conditions
            and candidate.bucket.excludes_from_high(running_high)
        ]
        # If the city/day cap can only fund part of the set, prefer the bucket
        # closest to the new high; the executor itself enforces the hard cap.
        candidates.sort(
            key=lambda candidate: candidate.bucket.upper
            if candidate.bucket.upper is not None
            else candidate.bucket.lower
            if candidate.bucket.lower is not None
            else Decimal("-1000"),
            reverse=True,
        )
        fills: list[Any] = []
        for candidate in candidates:
            decision = self._running_high_decision(candidate, snapshot, running_high)
            if not decision.excluded:
                continue
            self.store.append(
                {
                    "event_type": "weather_check",
                    "event_id": candidate.event_id,
                    "condition_id": candidate.condition_id,
                    "city": runtime.city.name,
                    "local_date": candidate.rule.local_date,
                    "occurred_at": trigger.observed_at,
                    "token_id": candidate.no_token_id,
                    "rule_hash": candidate.rule.rule_hash,
                    "automatic_lower_exclusion": True,
                    "trigger_condition_id": trigger_spec.condition_id,
                    "trigger_price": trigger.price,
                    "trigger_cent": trigger.cent,
                    "sequence": trigger.sequence,
                    "resolution_rule": {
                        "source_url": candidate.rule.source_url,
                        "source_kind": candidate.rule.source_kind.value,
                        "station": candidate.rule.station,
                        "timezone": candidate.rule.timezone,
                        "unit": candidate.rule.unit,
                        "precision": candidate.rule.precision,
                        "cutoff_kind": candidate.rule.cutoff_kind,
                        "rule_hash": candidate.rule.rule_hash,
                    },
                    "decision": decision,
                }
            )
            state = runtime.price_states.setdefault(candidate.condition_id, PriceState())
            fill = await self._paper_fill_excluded(
                runtime,
                candidate,
                state,
                decision,
                now=trigger.observed_at,
                require_price_gate=False,
            )
            if fill is not None:
                fills.append(fill)
        return fills

    async def _retry_lower_exclusion_on_depth(
        self,
        runtime: CityRuntime,
        spec: MarketSpec,
        state: PriceState,
        *,
        now: datetime,
    ) -> Any:
        """Retry an already proved lower bucket only when live L2 depth appears."""
        snapshot = runtime.official_snapshot
        running_high = runtime.official_running_high
        if (
            snapshot is None
            or not snapshot.valid
            or running_high is None
            or not runtime.lower_execution_armed
            or not state.asks
            or not spec.bucket.excludes_from_high(running_high)
        ):
            return None
        decision = self._running_high_decision(spec, snapshot, running_high)
        self.store.append(
            {
                "event_type": "weather_check",
                "event_id": spec.event_id,
                "condition_id": spec.condition_id,
                "city": runtime.city.name,
                "local_date": spec.rule.local_date,
                "occurred_at": now,
                "token_id": spec.no_token_id,
                "rule_hash": spec.rule.rule_hash,
                "automatic_lower_exclusion": True,
                "automatic_depth_retry": True,
                "resolution_rule": {
                    "source_url": spec.rule.source_url,
                    "source_kind": spec.rule.source_kind.value,
                    "station": spec.rule.station,
                    "timezone": spec.rule.timezone,
                    "unit": spec.rule.unit,
                    "precision": spec.rule.precision,
                    "cutoff_kind": spec.rule.cutoff_kind,
                    "rule_hash": spec.rule.rule_hash,
                },
                "decision": decision,
            }
        )
        return await self._paper_fill_excluded(
            runtime,
            spec,
            state,
            decision,
            now=now,
            require_price_gate=False,
        )

    async def _restore_runtime(self, runtime: CityRuntime) -> bool:
        """Restore every subscribed book from REST before accepting signals."""
        ok = True
        for spec in runtime.specs:
            try:
                raw_book = await self.clob.get_book(spec.no_token_id)
                self._validate_book_identity(raw_book, spec.no_token_id)
                book = runtime.books.setdefault(spec.no_token_id, LocalBook())
                book.replace(raw_book)
                state = runtime.price_states.setdefault(spec.condition_id, PriceState())
                state.best_ask = book.best_ask
                state.best_bid = book.best_bid
                state.asks = [(level.price, level.size) for level in book.asks_sorted()]
                state.connected = True
                state.phase = MonitorPhase.DONE if state.resolved else MonitorPhase.PRICE_GATE
                state.last_update = datetime.now(timezone.utc)
                # /price?side=SELL is the documented best-ask fallback. It is
                # advisory for an otherwise complete book, but if the book is
                # empty we must not manufacture a signal from stale state.
                get_price = getattr(self.clob, "get_price", None)
                if callable(get_price):
                    quote = await get_price(spec.no_token_id)
                    if quote is None:
                        state.best_ask = None
                    else:
                        normalized_quote = Decimal(str(quote))
                        state.best_ask = (
                            normalized_quote
                            if normalized_quote.is_finite()
                            and Decimal("0") < normalized_quote <= Decimal("1")
                            else None
                        )
            except Exception as exc:
                ok = False
                emit(
                    self.logger,
                    logging.ERROR,
                    "REST book recovery failed; signals paused",
                    condition_id=spec.condition_id,
                    token_id=spec.no_token_id,
                    error=str(exc),
                )
        return ok

    async def _handle_trigger(self, runtime: CityRuntime, spec: MarketSpec, trigger: Any, state: PriceState) -> Any:
        if spec.condition_id in runtime.completed_conditions:
            return None
        if runtime.locked_condition_id == spec.condition_id:
            runtime.locked_last_recheck_at = trigger.observed_at
        state.phase = MonitorPhase.WEATHER_CHECK
        emit(
            self.logger,
            logging.INFO,
            "price threshold crossed",
            event_id=spec.event_id,
            condition_id=spec.condition_id,
            token_id=spec.no_token_id,
            price=trigger.price,
            cent=trigger.cent,
            trigger_kind=trigger.kind,
            price_step=trigger.price_step,
        )
        try:
            snapshot = await self.weather.fetch(spec.rule)
            if not isinstance(snapshot, WeatherSnapshot):
                raise TypeError("weather adapter returned an invalid snapshot type")
        except Exception as exc:
            decision = ExclusionDecision(
                excluded=False,
                final=False,
                reason=f"weather fetch failed: {exc}",
                observed_high=None,
                snapshot=None,
            )
            state.phase = MonitorPhase.PRICE_GATE
            self.store.append(
                {
                    "event_type": "weather_check",
                    "event_id": spec.event_id,
                    "condition_id": spec.condition_id,
                    "city": runtime.city.name,
                    "local_date": spec.rule.local_date,
                    "occurred_at": trigger.observed_at,
                    "trigger_price": trigger.price,
                    "trigger_cent": trigger.cent,
                    "trigger_price_step": trigger.price_step,
                    "trigger_kind": trigger.kind,
                    "token_id": spec.no_token_id,
                    "sequence": trigger.sequence,
                    "rule_hash": spec.rule.rule_hash,
                    "resolution_rule": {
                        "source_url": spec.rule.source_url,
                        "source_kind": spec.rule.source_kind.value,
                        "station": spec.rule.station,
                        "timezone": spec.rule.timezone,
                        "unit": spec.rule.unit,
                        "precision": spec.rule.precision,
                        "cutoff_kind": spec.rule.cutoff_kind,
                        "rule_hash": spec.rule.rule_hash,
                    },
                    "decision": decision,
                }
            )
            emit(self.logger, logging.ERROR, "weather fetch failed; signal recorded without fill", condition_id=spec.condition_id, error=str(exc))
            return decision
        if (
            snapshot.source_url != spec.rule.source_url
            or snapshot.source_kind is not spec.rule.source_kind
            or snapshot.station != spec.rule.station
            or snapshot.local_date != spec.rule.local_date
            or snapshot.timezone != spec.rule.timezone
            or snapshot.unit.upper() != spec.rule.unit.upper()
            or snapshot.precision != spec.rule.precision
            or not snapshot.rule_hash
            or snapshot.rule_hash != spec.rule.rule_hash
        ):
            snapshot = replace(
                snapshot,
                valid=False,
                finalized=False,
                observed_high=None,
                error="weather snapshot metadata does not match resolution rule",
            )
        elif snapshot.finalized and not self._finalization_allowed(spec, snapshot):
            snapshot = replace(
                snapshot,
                valid=False,
                finalized=False,
                observed_high=None,
                error="weather snapshot claims finalization before rule cutoff",
            )
        snapshot = self._validate_weather_evidence(spec, snapshot)
        running_high = self._remember_official_high(runtime, spec, snapshot) if snapshot.valid else None
        newly_locked: MarketSpec | None = None
        lock_changed = False
        if running_high is not None:
            newly_locked, lock_changed = self._refresh_temperature_lock(
                runtime, spec, snapshot
            )
            runtime.lower_execution_armed = True
            decision = self._running_high_decision(spec, snapshot, running_high)
        else:
            decision = evaluate_exclusion(spec.bucket, snapshot)
        state.phase = MonitorPhase.EXCLUSION
        self.store.append(
            {
                "event_type": "weather_check",
                "event_id": spec.event_id,
                "condition_id": spec.condition_id,
                "city": runtime.city.name,
                "local_date": spec.rule.local_date,
                "occurred_at": trigger.observed_at,
                "trigger_price": trigger.price,
                "trigger_cent": trigger.cent,
                "trigger_price_step": trigger.price_step,
                "trigger_kind": trigger.kind,
                "token_id": spec.no_token_id,
                "sequence": trigger.sequence,
                "rule_hash": spec.rule.rule_hash,
                "resolution_rule": {
                    "source_url": spec.rule.source_url,
                    "source_kind": spec.rule.source_kind.value,
                    "station": spec.rule.station,
                    "timezone": spec.rule.timezone,
                    "unit": spec.rule.unit,
                    "precision": spec.rule.precision,
                    "cutoff_kind": spec.rule.cutoff_kind,
                    "rule_hash": spec.rule.rule_hash,
                },
                "decision": decision,
            }
        )
        lower_fills = (
            await self._paper_fill_lower_exclusions(
                runtime,
                spec,
                trigger,
                snapshot,
                running_high,
            )
            if snapshot.valid and running_high is not None
            else []
        )
        if (
            lock_changed
            and newly_locked is not None
            and newly_locked.condition_id != spec.condition_id
        ):
            quote = runtime.price_states[newly_locked.condition_id].best_ask
            if quote is not None:
                # The new exact-high bucket may already be above 90¢. Do not
                # wait for another market frame before applying its price gate.
                await self._dispatch_best_ask(
                    runtime,
                    newly_locked.no_token_id,
                    quote,
                    now=trigger.observed_at,
                )
        if not decision.excluded:
            state.phase = MonitorPhase.PRICE_GATE
            return lower_fills[-1] if lower_fills else decision

        return await self._paper_fill_excluded(
            runtime,
            spec,
            state,
            decision,
            now=trigger.observed_at,
            require_price_gate=True,
        )

    def _validate_weather_evidence(
        self, spec: MarketSpec, snapshot: WeatherSnapshot
    ) -> WeatherSnapshot:
        """Final defense shared by live adapters, fakes and offline replay."""
        if not snapshot.valid:
            return snapshot
        error: str | None = None
        now = datetime.now(timezone.utc)
        if snapshot.fetched_at.tzinfo is None:
            error = "weather fetch timestamp has no timezone"
        elif snapshot.fetched_at > now + timedelta(minutes=5):
            error = "weather fetch timestamp is in the future"
        if error is None and snapshot.published_at is not None:
            if snapshot.published_at.tzinfo is None:
                error = "weather publication timestamp has no timezone"
            elif snapshot.published_at > snapshot.fetched_at + timedelta(minutes=5):
                error = "weather publication timestamp is in the future"
            elif snapshot.fetched_at - snapshot.published_at > timedelta(days=2):
                error = "weather publication timestamp is stale"
        high = snapshot.observed_high
        current = snapshot.current_temperature
        quantum = Decimal(1).scaleb(-spec.rule.precision)
        if error is None:
            low_bound, high_bound = (
                (Decimal("-100"), Decimal("70"))
                if spec.rule.unit.upper() == "C"
                else (Decimal("-148"), Decimal("158"))
            )
            if high is None and current is None:
                error = "weather high and current station temperature are both missing"
            elif high is not None:
                if not high.is_finite():
                    error = "weather high is non-finite"
                elif high < low_bound or high > high_bound:
                    error = "weather high is outside physical sanity bounds"
                elif high != high.quantize(quantum):
                    error = "weather high does not follow market precision"
            if error is None and current is not None:
                if not current.is_finite() or current < low_bound or current > high_bound:
                    error = "current temperature is outside physical sanity bounds"
                elif current != current.quantize(quantum):
                    error = "current temperature does not follow market precision"
                elif high is not None and current > high:
                    error = "current temperature exceeds reported daily high"
        key = (spec.rule.source_url, spec.rule.local_date)
        previous = self._weather_highs.get(key)
        if error is None and high is not None and previous is not None:
            if high < previous:
                error = "reported daily high decreased from prior snapshot"
            elif high - previous > (
                Decimal("15") if spec.rule.unit.upper() == "C" else Decimal("27")
            ):
                error = "reported daily high changed by an implausible jump"
        if error is not None:
            return replace(
                snapshot,
                valid=False,
                finalized=False,
                observed_high=None,
                error=error,
            )
        if high is not None:
            self._weather_highs[key] = high
        return snapshot

    @staticmethod
    def _finalization_allowed(spec: MarketSpec, snapshot: WeatherSnapshot) -> bool:
        """Check that a final flag is compatible with the market cutoff."""
        if not snapshot.finalized:
            return True
        try:
            fetched_local = snapshot.fetched_at.astimezone(
                ZoneInfo(spec.rule.timezone)
            ).date()
        except Exception:
            return False
        if (
            spec.rule.source_kind.value == "hko"
            and spec.rule.cutoff_kind == "daily_extract_publication"
        ):
            return True
        if spec.rule.source_kind.value in {"noaa", "nws"}:
            return False
        if spec.rule.cutoff_kind == "next_day_first_observation":
            return fetched_local > spec.rule.local_date
        if spec.rule.cutoff_kind == "source_finalization":
            return fetched_local > spec.rule.local_date
        return False

    @staticmethod
    def _validate_book_identity(book: Mapping[str, Any], token_id: str) -> None:
        if not isinstance(book, Mapping):
            raise ValueError("CLOB book response is not an object")
        if not isinstance(book.get("asks"), list) or not isinstance(book.get("bids"), list):
            raise ValueError("CLOB book depth arrays are missing or malformed")
        raw_asset = (
            book.get("asset_id")
            or book.get("assetId")
            or book.get("token_id")
            or book.get("tokenId")
        )
        if raw_asset is not None and str(raw_asset) != token_id:
            raise ValueError("CLOB book token id mismatch")

    async def _read_market_parameters(self, spec: MarketSpec) -> dict[str, Any] | None:
        """Read current public CLOB parameters without touching an order API."""
        get_info = getattr(self.clob, "get_market_info", None)
        if callable(get_info):
            try:
                info = await get_info(spec.condition_id)
                if not isinstance(info, Mapping):
                    raise ValueError("CLOB market-info response is not an object")

                def jsonish(value: Any, default: Any) -> Any:
                    if isinstance(value, str):
                        try:
                            return json.loads(value)
                        except (TypeError, json.JSONDecodeError):
                            return default
                    return value if value is not None else default

                def as_bool(value: Any, default: bool = False) -> bool:
                    if value is None:
                        return default
                    if isinstance(value, bool):
                        return value
                    return str(value).strip().casefold() in {"1", "true", "yes", "y"}

                raw_condition = (
                    info.get("c")
                    or info.get("condition_id")
                    or info.get("conditionId")
                )
                if raw_condition is None:
                    raise ValueError("CLOB condition id is missing")
                condition = str(raw_condition)
                if condition != spec.condition_id:
                    raise ValueError("CLOB condition id mismatch")
                tokens = jsonish(info.get("t") or info.get("tokens"), [])
                if not isinstance(tokens, list) or len(tokens) != 2:
                    raise ValueError("CLOB token metadata is missing")
                labels = [
                    str(item.get("o") or item.get("outcome") or "").strip().casefold()
                    for item in tokens
                    if isinstance(item, Mapping)
                ]
                if labels != ["yes", "no"]:
                    raise ValueError("CLOB token outcomes are not [Yes, No]")
                no_tokens = {
                    str(
                        item.get("t")
                        or item.get("token_id")
                        or item.get("tokenId")
                        or ""
                    )
                    for item in tokens
                    if isinstance(item, Mapping)
                    and str(item.get("o") or item.get("outcome") or "").strip().casefold() == "no"
                }
                if len(no_tokens) != 1 or spec.no_token_id not in no_tokens:
                    raise ValueError("CLOB No token mismatch")
                fee_details = jsonish(info.get("fd") or info.get("fee_details"), {})
                fee_rate: Decimal | None = None
                fee_exponent: Decimal | None = None
                raw_fees_enabled = info.get(
                    "feesEnabled", info.get("fees_enabled")
                )
                if raw_fees_enabled is None and isinstance(fee_details, Mapping):
                    raw_fees_enabled = fee_details.get("enabled")
                fees_enabled = (
                    as_bool(raw_fees_enabled, True)
                    if raw_fees_enabled is not None
                    else None
                )
                if isinstance(fee_details, Mapping) and fee_details:
                    raw_rate = fee_details.get("r", fee_details.get("rate"))
                    raw_exponent = fee_details.get("e", fee_details.get("exponent"))
                    if raw_rate is not None:
                        fee_rate = Decimal(str(raw_rate))
                    if raw_exponent is not None:
                        fee_exponent = Decimal(str(raw_exponent))
                if fee_rate is None and info.get("tbf") is not None:
                    fee_rate = Decimal(str(info["tbf"])) / Decimal("10000")
                if fees_enabled is False:
                    fee_rate = Decimal("0")
                    fee_exponent = Decimal("1")
                if fee_rate is None:
                    raise ValueError("CLOB fee curve is missing")
                if fee_rate > Decimal("1"):
                    fee_rate /= Decimal("10000")
                if not fee_rate.is_finite() or fee_rate < 0 or fee_rate > Decimal("1"):
                    raise ValueError("CLOB fee rate is invalid")
                if fee_exponent is None:
                    if fee_rate == 0:
                        fee_exponent = Decimal("1")
                    else:
                        raise ValueError("CLOB fee exponent is missing")
                elif not fee_exponent.is_finite() or fee_exponent <= 0:
                    raise ValueError("CLOB fee exponent is invalid")
                raw_neg_risk = info.get("nr", info.get("neg_risk", info.get("negRisk")))
                if raw_neg_risk is None:
                    raise ValueError("CLOB negative-risk status is missing")
                current_neg_risk = as_bool(raw_neg_risk)
                if current_neg_risk != spec.neg_risk:
                    raise ValueError("CLOB negative-risk parameter mismatch")
                if "ao" not in info and "accepting_orders" not in info and "acceptingOrders" not in info:
                    raise ValueError("CLOB accepting-orders status is missing")
                raw_accepting = info.get(
                    "ao", info.get("accepting_orders", info.get("acceptingOrders"))
                )
                accepting = as_bool(raw_accepting)
                if as_bool(info.get("closed"), False) or (
                    "active" in info and not as_bool(info.get("active"), True)
                ):
                    accepting = False
                raw_min = info.get("mos", info.get("min_order_size"))
                raw_tick = info.get("mts", info.get("tick_size"))
                if raw_min is None or raw_tick is None:
                    raise ValueError("CLOB min-size/tick metadata is missing")
                current_min = Decimal(str(raw_min))
                current_tick = Decimal(str(raw_tick))
                if (
                    not current_min.is_finite()
                    or not current_tick.is_finite()
                    or current_min < 0
                    or current_tick <= 0
                ):
                    raise ValueError("CLOB size/tick parameter is invalid")
                return {
                    "fee_rate": fee_rate,
                    "fee_exponent": fee_exponent,
                    "min_order_size": current_min,
                    "tick_size": current_tick,
                    "accepting_orders": accepting,
                    "neg_risk": current_neg_risk,
                    "fees_enabled": fees_enabled,
                }
            except Exception as exc:
                emit(self.logger, logging.ERROR, "CLOB market-info read failed", condition_id=spec.condition_id, error=str(exc))
                return None

        get_rate = getattr(self.clob, "get_fee_rate", None)
        if callable(get_rate):
            try:
                rate = await get_rate(spec.no_token_id)
                if rate is not None:
                    return {
                        "fee_rate": rate,
                        "fee_exponent": spec.fee_exponent,
                        "min_order_size": spec.min_order_size,
                        "tick_size": spec.tick_size,
                        "accepting_orders": spec.accepting_orders,
                        "neg_risk": spec.neg_risk,
                        "fees_enabled": spec.fees_enabled,
                    }
            except Exception as exc:
                emit(self.logger, logging.ERROR, "CLOB fee-rate read failed", condition_id=spec.condition_id, error=str(exc))
                return None
        # Fixture/replay clients intentionally may not implement the optional
        # endpoint. Their MarketSpec fee is deterministic test data.
        fallback_fee = (
            Decimal("0") if spec.fees_enabled is False else spec.fee_rate
        )
        return {
            "fee_rate": fallback_fee,
            "fee_exponent": spec.fee_exponent,
            "min_order_size": spec.min_order_size,
            "tick_size": spec.tick_size,
            "accepting_orders": spec.accepting_orders,
            "neg_risk": spec.neg_risk,
            "fees_enabled": spec.fees_enabled,
        }

    async def run_city(self, city: CityConfig) -> None:
        """Run one city until cancellation; reconnects through MarketStream."""
        while True:
            try:
                runtime = await self.discover_city(city)
            except MonitorHaltError as exc:
                emit(
                    self.logger,
                    logging.CRITICAL,
                    "city monitor halted on resolution-rule drift",
                    city=city.name,
                    error=str(exc),
                )
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                emit(self.logger, logging.ERROR, "market discovery failed", city=city.name, error=str(exc))
                await asyncio.sleep(max(1.0, self.config.price.discovery_seconds))
                continue
            stream = MarketStream(
                [spec.no_token_id for spec in runtime.specs],
                ping_seconds=self.config.price.websocket_ping_seconds,
            )
            frames = None
            next_frame = None
            try:
                frames = stream.frames().__aiter__()
                next_frame = asyncio.create_task(frames.__anext__())
                last_discovery_check = asyncio.get_running_loop().time()
                while True:
                    if city.market_date is None and local_today(city) != runtime.local_date:
                        next_frame.cancel()
                        await asyncio.gather(next_frame, return_exceptions=True)
                        break
                    loop_time = asyncio.get_running_loop().time()
                    if (
                        loop_time - last_discovery_check
                        >= self.config.price.discovery_seconds
                    ):
                        try:
                            candidate = await self.discover_city(city)
                        except MonitorHaltError as exc:
                            runtime.ready = False
                            emit(
                                self.logger,
                                logging.CRITICAL,
                                "city monitor halted on live rule drift",
                                city=city.name,
                                error=str(exc),
                            )
                            return
                        except Exception as exc:
                            runtime.ready = False
                            emit(
                                self.logger,
                                logging.ERROR,
                                "periodic market revalidation failed; signals paused",
                                city=city.name,
                                error=str(exc),
                            )
                            break
                        old_identity = {
                            (
                                spec.event_id,
                                spec.condition_id,
                                spec.no_token_id,
                                spec.bucket.kind.value,
                                spec.bucket.lower,
                                spec.bucket.upper,
                                spec.group_item_title,
                                spec.question,
                            )
                            for spec in runtime.specs
                        }
                        new_identity = {
                            (
                                spec.event_id,
                                spec.condition_id,
                                spec.no_token_id,
                                spec.bucket.kind.value,
                                spec.bucket.lower,
                                spec.bucket.upper,
                                spec.group_item_title,
                                spec.question,
                            )
                            for spec in candidate.specs
                        }
                        if old_identity != new_identity:
                            runtime.ready = False
                            emit(
                                self.logger,
                                logging.WARNING,
                                "market set changed; resubscribing from discovery",
                                city=city.name,
                            )
                            break
                        last_discovery_check = loop_time
                    done, _ = await asyncio.wait({next_frame}, timeout=1.0)
                    if not done:
                        await self._dispatch_due_rechecks(
                            runtime, now=datetime.now(timezone.utc)
                        )
                        continue
                    try:
                        frame = next_frame.result()
                    except StopAsyncIteration:
                        break
                    await self.handle_frame(runtime, frame)
                    # A busy feed must not starve the 99.9c periodic source
                    # recheck; ``due_recheck`` itself enforces the interval.
                    await self._dispatch_due_rechecks(
                        runtime, now=datetime.now(timezone.utc)
                    )
                    next_frame = asyncio.create_task(frames.__anext__())
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                emit(self.logger, logging.ERROR, "city monitor halted", city=city.name, error=str(exc))
                await asyncio.sleep(1)
            finally:
                if next_frame is not None and not next_frame.done():
                    next_frame.cancel()
                    await asyncio.gather(next_frame, return_exceptions=True)
                if frames is not None:
                    await frames.aclose()

    async def run(self) -> None:
        if not self.config.cities:
            raise RuntimeError("config must define at least one city")
        tasks = [asyncio.create_task(self.run_city(city), name=f"weatherbot:{city.name}") for city in self.config.cities]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
