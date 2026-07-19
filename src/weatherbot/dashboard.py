"""Read-only local dashboard server for the paper monitor.

It serves the static frontend and a deliberately small `/api/state` projection
of the JSONL audit stream. Raw weather pages, order books and any incidental
third-party page data are never exposed to the browser.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import threading
import time
from datetime import datetime
from http import HTTPStatus
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import parse_qs, unquote, urlparse
from zoneinfo import ZoneInfo

import yaml

from .config import load_config
from .market import LocalBook, process_market_message


ROOT = Path(__file__).resolve().parents[2]
INITIAL_FRAME_TAIL_BYTES = 8_000_000


def _read_json_lines(path: Path) -> list[dict[str, Any]]:
    """Read the audit stream without dropping older market-discovery rows.

    Market rules are emitted only when a condition is discovered.  Keeping a
    head/tail sample caused a city added later to lose all of its rule rows
    once large raw weather snapshots filled the middle of the file, which in
    turn made its live books disappear from the dashboard.  The dashboard
    caches this result by file mtime, and a local daily audit file is small
    enough to scan safely on a change.
    """
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    with path.open("rb") as fh:
        for raw in fh:
            try:
                value = json.loads(raw)
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(value, dict):
                continue
            rows.append(value)
    return rows


def _timestamp(row: dict[str, Any]) -> str:
    return str(row.get("occurred_at") or row.get("_captured_at") or "")


def _latest(rows: Iterable[dict[str, Any]], key: str = "condition_id") -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        identifier = row.get(key)
        if not identifier:
            continue
        identifier = str(identifier)
        if identifier not in result or _timestamp(row) > _timestamp(result[identifier]):
            result[identifier] = row
    return result


def _short_time(value: str | None) -> str:
    if not value:
        return "—"
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.astimezone().strftime("%H:%M:%S")
    except ValueError:
        return value[-8:]


def _local_timestamp(value: Any, timezone_name: str) -> str:
    """Format an auditable source/fetch time in the market's local zone."""
    if not value:
        return "—"
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return "—"
        return parsed.astimezone(ZoneInfo(timezone_name)).strftime("%H:%M:%S")
    except (TypeError, ValueError):
        return "—"


def _bucket_label(bucket: Any) -> str:
    if not isinstance(bucket, dict):
        return "未知区间"
    return str(bucket.get("label") or "未知区间").replace("°", "°")


def _display_number(value: Any) -> float | None:
    """Finite conversion used only for a visual temperature scale."""
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


class DashboardState:
    def __init__(self, config_path: Path) -> None:
        self.config_path = config_path.resolve()
        self.config = load_config(self.config_path)
        self._config_mtime_ns = self.config_path.stat().st_mtime_ns
        self._frame_lock = threading.Lock()
        self._frame_path: Path | None = None
        self._frame_offset = 0
        self._quotes: dict[tuple[str, str], tuple[float, str]] = {}
        self._depths: dict[tuple[str, str], tuple[float, float, str]] = {}
        self._live_books: dict[str, LocalBook] = {}
        self._book_tokens: set[str] = set()
        self._record_lock = threading.Lock()
        self._records_path: Path | None = None
        self._records_mtime_ns = -1
        self._records: list[dict[str, Any]] = []

    def _reload_config(self, *, force: bool = False) -> None:
        mtime_ns = self.config_path.stat().st_mtime_ns
        if force or mtime_ns != self._config_mtime_ns:
            self.config = load_config(self.config_path)
            self._config_mtime_ns = mtime_ns

    def cities(self) -> list[dict[str, str]]:
        self._reload_config()
        return [
            {
                "name": city.name,
                "timezone": city.timezone,
                "query": city.query,
                "marketDate": city.market_date.isoformat()
                if city.market_date is not None
                else "",
            }
            for city in self.config.cities
        ]

    def add_city(self, payload: dict[str, Any]) -> list[dict[str, str]]:
        name = str(payload.get("name") or "").strip()
        timezone_name = str(payload.get("timezone") or "").strip()
        query = str(payload.get("query") or name).strip()
        if not name or not query or len(name) > 80 or len(query) > 120:
            raise ValueError("城市名称和查询词不能为空，且长度不能过长")
        try:
            ZoneInfo(timezone_name)
        except Exception as exc:
            raise ValueError("必须提供有效的 IANA 时区") from exc
        document = self._config_document()
        cities = document.setdefault("cities", [])
        if not isinstance(cities, list):
            raise ValueError("config.yaml 的 cities 必须是列表")
        if any(str(item.get("name") or "").casefold() == name.casefold() for item in cities if isinstance(item, dict)):
            raise ValueError("该城市已配置")
        cities.append({"name": name, "timezone": timezone_name, "query": query})
        self._write_config(document)
        return self.cities()

    def delete_city(self, city_name: str) -> list[dict[str, str]]:
        document = self._config_document()
        cities = document.get("cities")
        if not isinstance(cities, list):
            raise ValueError("config.yaml 的 cities 必须是列表")
        remaining = [item for item in cities if not (isinstance(item, dict) and str(item.get("name") or "").casefold() == city_name.casefold())]
        if len(remaining) == len(cities):
            raise ValueError("未找到该城市")
        if not remaining:
            raise ValueError("至少保留一个城市")
        document["cities"] = remaining
        self._write_config(document)
        return self.cities()

    def _config_document(self) -> dict[str, Any]:
        loaded = yaml.safe_load(self.config_path.read_text(encoding="utf-8")) or {}
        if not isinstance(loaded, dict):
            raise ValueError("config.yaml 根节点必须是对象")
        return loaded

    def _write_config(self, document: dict[str, Any]) -> None:
        temporary = self.config_path.with_suffix(self.config_path.suffix + ".tmp")
        temporary.write_text(yaml.safe_dump(document, allow_unicode=True, sort_keys=False), encoding="utf-8")
        try:
            load_config(temporary)
            temporary.replace(self.config_path)
        finally:
            if temporary.exists():
                temporary.unlink()
        self._reload_config(force=True)

    def build(self, city_query: str | None) -> dict[str, Any]:
        self._reload_config()
        city = next((item for item in self.config.cities if item.name.lower() == (city_query or "").lower()), self.config.cities[0])
        records = [row for row in self._audit_records() if row.get("city") == city.name]
        if city.market_date is not None:
            # An explicitly selected future event replaces the prior local
            # day in the UI as well as in the monitor process.
            target_day = city.market_date.isoformat()
            records = [row for row in records if str(row.get("local_date") or "") == target_day]
        rules = _latest((row for row in records if row.get("event_type") == "market_rule"))
        checks = _latest((row for row in records if row.get("event_type") == "weather_check"))
        fills = [row for row in records if row.get("event_type") == "paper_fill"]
        exits = [row for row in records if row.get("event_type") == "paper_exit"]
        lock_positions = [
            index
            for index, row in enumerate(records)
            if row.get("event_type") == "temperature_lock"
        ]
        latest_lock_position = lock_positions[-1] if lock_positions else -1
        latest_lock = records[latest_lock_position] if latest_lock_position >= 0 else None
        locked_condition = str((latest_lock or {}).get("condition_id") or "")
        current_checks = _latest(
            row
            for row in records[latest_lock_position + 1 :]
            if row.get("event_type") == "weather_check"
        )
        latest_rule = next(iter(rules.values()), None)
        latest_check = max(checks.values(), key=_timestamp) if checks else None
        # The bounded audit reader can retain a fresh weather check after its
        # discovery row has aged out.  The check repeats the exact parsed
        # rule, so use it rather than displaying an invented source label.
        resolution = (
            latest_rule.get("resolution_rule", {})
            if latest_rule
            else (latest_check or {}).get("resolution_rule", {})
        )
        tokens = {
            condition: str(rule.get("no_token_id"))
            for condition, rule in rules.items()
            if rule.get("no_token_id")
        }
        tokens.update(
            {
                condition: str(check.get("token_id"))
                for condition, check in checks.items()
                if check.get("token_id")
            }
        )
        prices = self._latest_prices(set(rules), tokens)

        markets: list[dict[str, Any]] = []
        for condition, rule in sorted(rules.items(), key=lambda item: _bucket_label(item[1].get("bucket"))):
            check = current_checks.get(condition, {})
            fill = next((item for item in reversed(fills) if item.get("condition_id") == condition), None)
            price = prices.get(condition, {})
            ask = price.get("best_ask")
            check_is_current = bool(check)
            decision = check.get("decision") or {}
            snapshot = decision.get("snapshot") or {}
            source_valid = bool(snapshot.get("valid"))
            excluded = check_is_current and bool(decision.get("excluded"))
            status, css = ("观察中", "")
            if fill:
                status, css = "已模拟", "filled"
            elif check_is_current:
                if not source_valid:
                    status, css = "核验来源异常", "near"
                elif excluded:
                    status, css = "已核验，已排除", "near"
                else:
                    # A valid official reading below the target is not an
                    # error: the local-day high can still rise later.
                    status, css = "已核验，未排除", ""
            elif latest_lock is not None and condition != locked_condition:
                status, css = "非锁定档（忽略）", ""
            elif latest_lock is not None and not locked_condition:
                status, css = "锁定失败（停用）", "near"
            elif ask is not None and ask > 0.90:
                status, css = ("锁定档待核验", "near")
            markets.append({
                "bucket": _bucket_label(rule.get("bucket")), "price": f"{ask:.3f}" if ask is not None else "—",
                "change": "", "hwm": str(check.get("trigger_price") or "—"), "depth": price.get("depth", 0),
                "status": status, "cls": css,
                # Public CLOB asset id, exposed only to let the browser join
                # the same documented public market channel for low-latency
                # display. It is not a credential or an order capability.
                "tokenId": tokens.get(condition, ""),
            })

        decision = latest_check.get("decision", {}) if latest_check else {}
        snapshot = decision.get("snapshot") or {}
        valid_weather = bool(snapshot.get("valid"))
        observed_high = snapshot.get("observed_high") if valid_weather else None
        current_temp = snapshot.get("current_temperature") if valid_weather else None
        lock_evidence = (latest_lock or {}).get("evidence_temperature")
        lock_evidence_kind = str((latest_lock or {}).get("evidence_kind") or "")
        running_high = (
            observed_high
            if observed_high is not None
            else lock_evidence
            if lock_evidence_kind in {"observed_high", "official_running_high"}
            else current_temp
        )
        weather_evidence = running_high
        weather_evidence_label = (
            "官方已公布日最高温"
            if observed_high is not None
            else "官方当日最高温下界（已观测最高站温）"
            if running_high is not None
            else "等待官方日摘要"
        )
        weather_status = (
            f"官方当前站温 {current_temp}°C 已核验；当日最高温下界为 {running_high}°C"
            if valid_weather and current_temp is not None and observed_high is None and running_high is not None
            else "官方快照有效"
            if valid_weather
            else str(decision.get("reason") or "等待官方气象快照")
        )
        # The Wunderground page does not reliably expose an hourly history
        # payload. Display only values saved by our own valid rule-matched
        # snapshots, rather than attempting to scrape unsupported page text.
        observations: list[dict[str, str]] = []
        seen_observations: set[tuple[str, str, str]] = set()
        source_url = str(resolution.get("source_url") or "")
        station = str(resolution.get("station") or "")
        observation_day = str(city.market_date or "")
        candidates: list[tuple[str, dict[str, Any]]] = []
        for row in records:
            if row.get("event_type") != "weather_check":
                continue
            candidate = (row.get("decision") or {}).get("snapshot") or {}
            if not isinstance(candidate, dict) or candidate.get("valid") is not True:
                continue
            if (
                str(candidate.get("source_url") or "") != source_url
                or str(candidate.get("station") or "") != station
                or (observation_day and str(candidate.get("local_date") or "") != observation_day)
                or candidate.get("current_temperature") is None
            ):
                continue
            candidates.append((str(candidate.get("fetched_at") or ""), candidate))
        running_station_high: float | None = None
        for _, candidate in sorted(candidates, key=lambda item: item[0]):
            try:
                current_value = float(candidate["current_temperature"])
            except (TypeError, ValueError):
                continue
            if not math.isfinite(current_value):
                continue
            running_station_high = max(running_station_high, current_value) if running_station_high is not None else current_value
            fetched_at = str(candidate.get("fetched_at") or "")
            published_at = str(candidate.get("published_at") or "")
            key = (fetched_at, published_at, str(candidate.get("current_temperature")))
            if key in seen_observations:
                continue
            seen_observations.add(key)
            observations.append(
                {
                    "sourceTime": _local_timestamp(published_at, city.timezone),
                    "fetchedTime": _local_timestamp(fetched_at, city.timezone),
                    "temperature": f"{current_value:g}",
                    "runningHigh": f"{running_station_high:g}",
                }
            )
        observations = list(reversed(observations[-48:]))
        bucket_bounds = [
            number
            for rule in rules.values()
            if isinstance(rule.get("bucket"), dict)
            for number in (
                _display_number(rule["bucket"].get("lower")),
                _display_number(rule["bucket"].get("upper")),
            )
            if number is not None
        ]
        evidence_number = _display_number(weather_evidence)
        target_number = _display_number((latest_lock or {}).get("target_temperature"))
        meter_min = min(bucket_bounds) if bucket_bounds else None
        meter_max = max(bucket_bounds) if bucket_bounds else None
        meter_fill = meter_marker = 0.0
        if meter_min is not None and meter_max is not None and meter_max > meter_min:
            def percent(value: float | None) -> float:
                if value is None:
                    return 0.0
                return max(0.0, min(100.0, (value - meter_min) * 100 / (meter_max - meter_min)))
            meter_fill = percent(evidence_number)
            meter_marker = percent(target_number)
        meter_value = (
            f"{weather_evidence}°C → 锁定 {target_number:g}°C"
            if weather_evidence is not None and target_number is not None
            else f"{weather_evidence}°C"
            if weather_evidence is not None
            else "—"
        )
        positions: dict[str, dict[str, Any]] = {}
        ledger_items: list[dict[str, str]] = []
        realized_pnl = 0.0
        realized_cost = 0.0
        for row in sorted(records, key=_timestamp):
            event = str(row.get("event_type") or "")
            if event == "paper_fill":
                fill = row.get("fill") or {}
                try:
                    shares = float(fill.get("filled_shares") or 0)
                    cost = float(fill.get("notional") or 0) + float(fill.get("fee") or 0)
                except (TypeError, ValueError):
                    continue
                key = str(fill.get("idempotency_key") or "")
                if shares > 0 and cost >= 0 and key:
                    positions[key] = {
                        "condition_id": str(row.get("condition_id") or ""),
                        "remaining_shares": shares,
                        "remaining_cost": cost,
                        "opened_at": _timestamp(row),
                    }
            elif event == "paper_exit":
                exit_fill = row.get("exit") or {}
                try:
                    exited = float(exit_fill.get("exited_shares") or 0)
                    cost_basis = float(exit_fill.get("cost_basis") or 0)
                    pnl = float(exit_fill.get("realized_pnl") or 0)
                except (TypeError, ValueError):
                    continue
                if exited <= 0:
                    continue
                realized_pnl += pnl
                realized_cost += cost_basis
                ledger_items.append(self._exit_ledger_row(row, rules))
                position = positions.get(str(exit_fill.get("entry_idempotency_key") or ""))
                if position is not None:
                    position["remaining_shares"] -= exited
                    position["remaining_cost"] -= cost_basis
                    if position["remaining_shares"] <= 0:
                        positions.pop(str(exit_fill.get("entry_idempotency_key") or ""), None)
        open_cost = sum(max(0.0, float(item["remaining_cost"])) for item in positions.values())
        for item in positions.values():
            if item["remaining_shares"] > 0:
                ledger_items.append(self._holding_ledger_row(item, rules))
        ledger = sorted(ledger_items, key=lambda item: item["sort_time"], reverse=True)[:8]
        profit_value = f"{realized_pnl:+.2f}" if exits else "0.00"
        profit_roi = f"{realized_pnl * 100 / realized_cost:+.1f}%" if realized_cost > 0 else "0.0%"

        local_date = str(
            (latest_rule or {}).get("local_date")
            or (latest_check or {}).get("local_date")
            or "—"
        )
        city_local_now = datetime.now(ZoneInfo(city.timezone)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        event_id = str(
            (latest_rule or {}).get("event_id")
            or (latest_check or {}).get("event_id")
            or "—"
        )
        timeline = self._timeline(records)
        return {
            "city": city.name, "timezone": city.timezone, "date": local_date,
            "localNow": city_local_now, "eventId": event_id,
            "title": f"{city.name} · 今日最高温" if latest_rule else "等待活动事件",
            "source": f"{resolution.get('source_kind', '未知')} · {resolution.get('station', '—')}",
            "sourceUrl": str(resolution.get("source_url") or ""), "ruleHash": str(resolution.get("rule_hash") or "—")[:12],
            "cutoff": str(resolution.get("cutoff_kind") or "—"), "current": str(current_temp if current_temp is not None else "—"),
            "weather": weather_status,
            "lockedBucket": _bucket_label(rules.get(locked_condition, {}).get("bucket")) if locked_condition else "—",
            "high": str(observed_high if observed_high is not None else "—"), "station": str(resolution.get("station") or "等待结算来源"),
            "weatherEvidence": str(weather_evidence if weather_evidence is not None else "—"),
            "weatherEvidenceLabel": weather_evidence_label,
            "weatherIcon": "☀" if weather_evidence is not None else "○",
            "published": str(snapshot.get("published_at") or "—"), "fetched": _short_time(str(snapshot.get("fetched_at") or "")),
            "unitPrecision": f"°{resolution.get('unit', '—')} / {resolution.get('precision', '—')} 位",
            "meter": meter_value, "meterFill": meter_fill, "meterMarker": meter_marker,
            "meterMin": f"{meter_min:g}°C" if meter_min is not None else "—",
            "meterMax": f"{meter_max:g}°C" if meter_max is not None else "等待规则区间",
            "metrics": {"markets": str(len(markets)), "signals": str(len(current_checks)), "exposure": f"{open_cost:.2f}", "profit": {"value": profit_value, "roi": profit_roi}, "freshness": self._freshness(prices), "frame": f"{len(prices)} 个盘口"},
            "trend": [], "markets": markets, "timeline": timeline, "ledger": ledger,
            "stationObservations": observations,
        }

    def _audit_records(self) -> list[dict[str, Any]]:
        path = self.config.storage.records_path
        if not path.exists():
            return []
        with self._record_lock:
            mtime_ns = path.stat().st_mtime_ns
            if self._records_path != path or self._records_mtime_ns != mtime_ns:
                self._records = _read_json_lines(path)
                self._records_path = path
                self._records_mtime_ns = mtime_ns
            return list(self._records)

    def _latest_prices(self, conditions: set[str], tokens: dict[str, str]) -> dict[str, dict[str, Any]]:
        self._update_frame_cache({token: condition for condition, token in tokens.items()})
        latest: dict[str, dict[str, Any]] = {}
        for condition in conditions:
            token = tokens.get(condition)
            quote = self._quotes.get((condition, token)) if token else None
            if quote is not None:
                depth = self._depths.get((condition, token))
                latest[condition] = {
                    "best_ask": quote[0],
                    "depth": depth[1] if depth and abs(depth[0] - quote[0]) < 0.0000001 else 0,
                    "captured_at": quote[1],
                }
        return latest

    def _update_frame_cache(self, token_conditions: dict[str, str]) -> None:
        """Replay the official CLOB L2 sequence for the tracked NO tokens.

        Per Polymarket's market-channel contract, `book` replaces the full
        snapshot and `price_change` mutates individual levels (size zero
        deletes the level). `best_bid_ask` supplies the newest quote but no
        level size, so its depth is intentionally shown as unknown until a
        subsequent L2 book/update establishes it again.
        """
        active_tokens = set(token_conditions)
        path = self.config.storage.frames_path
        if not path.exists():
            return
        with self._frame_lock:
            size = path.stat().st_size
            if self._frame_path != path or size < self._frame_offset:
                # The frame audit can be hundreds of MB. The browser now joins
                # the official market socket itself for its canonical L2
                # snapshot, so the dashboard fallback must not block page load
                # by replaying an entire historical session.
                self._frame_path = path
                self._frame_offset = max(0, size - INITIAL_FRAME_TAIL_BYTES)
                self._quotes, self._depths = {}, {}
                self._live_books = {}
                self._book_tokens = set()
            if not active_tokens.issubset(self._book_tokens):
                # Use a recent bounded fallback while the browser's official
                # WSS subscription obtains its full initial `book` snapshot.
                self._frame_offset = max(0, size - INITIAL_FRAME_TAIL_BYTES)
                self._quotes, self._depths = {}, {}
                self._live_books = {}
                self._book_tokens.update(active_tokens)
            asset_markers = tuple(f'"asset_id": "{token}"'.encode("utf-8") for token in self._book_tokens)
            with path.open("rb") as fh:
                fh.seek(self._frame_offset)
                if self._frame_offset:
                    fh.readline()  # discard a partial JSONL record at the tail boundary
                for raw_line in fh:
                    is_price_change = b'"event_type": "price_change"' in raw_line
                    is_best_bid_ask = b'"event_type": "best_bid_ask"' in raw_line
                    is_book = b'"event_type": "book"' in raw_line
                    if not is_price_change and not is_best_bid_ask and not is_book:
                        continue
                    if is_book and not any(marker in raw_line for marker in asset_markers):
                        continue
                    try:
                        row = json.loads(raw_line)
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        continue
                    captured_at = str(row.get("_captured_at") or "")
                    changed = process_market_message(row, self._live_books)
                    event = str(row.get("event_type") or "")
                    parent_condition = str(row.get("market") or "")
                    for token, ask in changed.items():
                        if token not in active_tokens:
                            continue
                        condition = parent_condition or token_conditions.get(token, "")
                        if not condition:
                            continue
                        if ask is None:
                            self._clear_quote(condition, token)
                            continue
                        self._store_quote(condition, token, ask, captured_at)
                        if event == "best_bid_ask":
                            # This event is price-only; preserving old size
                            # would make the UI display stale executable depth.
                            self._depths.pop((condition, token), None)
                        else:
                            self._store_depth_from_book(
                                condition, token, ask, captured_at
                            )
                # Use the snapshot size: frames appended during this scan are
                # safely picked up on the next refresh.
                self._frame_offset = size

    def _store_quote(self, condition: str, token: Any, ask: Any, captured_at: str) -> None:
        try:
            value = float(ask)
        except (TypeError, ValueError):
            return
        if condition and token and 0 < value <= 1:
            self._quotes[(condition, str(token))] = (value, captured_at)

    def _clear_quote(self, condition: str, token: str) -> None:
        key = (condition, token)
        self._quotes.pop(key, None)
        self._depths.pop(key, None)

    def _store_depth_from_book(
        self, condition: str, token: str, ask: Any, captured_at: str
    ) -> None:
        book = self._live_books.get(token)
        if book is None or book.best_ask is None:
            self._depths.pop((condition, token), None)
            return
        try:
            authoritative = float(ask)
            best = float(book.best_ask)
        except (TypeError, ValueError):
            self._depths.pop((condition, token), None)
            return
        if abs(best - authoritative) >= 0.0000001:
            self._depths.pop((condition, token), None)
            return
        depth = float(book.asks.get(book.best_ask, 0))
        if depth <= 0:
            self._depths.pop((condition, token), None)
            return
        key = (condition, token)
        self._depths[key] = (best, depth, captured_at)

    @staticmethod
    def _freshness(prices: dict[str, dict[str, Any]]) -> str:
        stamps = [str(row.get("captured_at") or "") for row in prices.values()]
        latest = max(stamps, default="")
        if not latest:
            return "—"
        try:
            observed = datetime.fromisoformat(latest.replace("Z", "+00:00"))
            if observed.tzinfo is None:
                return "—"
            age = max(0.0, (datetime.now(observed.tzinfo) - observed).total_seconds())
            return f"{age:.1f}"
        except ValueError:
            return "—"

    @staticmethod
    def _holding_ledger_row(position: dict[str, Any], rules: dict[str, dict[str, Any]]) -> dict[str, str]:
        rule = rules.get(str(position.get("condition_id") or ""), {})
        shares = float(position["remaining_shares"])
        cost = float(position["remaining_cost"])
        return {
            "time": _short_time(str(position.get("opened_at") or "")),
            "market": f"{_bucket_label(rule.get('bucket'))} · NO",
            "shares": f"{shares:.2f}",
            "avg": f"{cost / shares:.4f}" if shares > 0 else "—",
            "fee": "—",
            "status": "持有中",
            "cls": "holding",
            "sort_time": str(position.get("opened_at") or ""),
        }

    @staticmethod
    def _exit_ledger_row(row: dict[str, Any], rules: dict[str, dict[str, Any]]) -> dict[str, str]:
        exit_fill = row.get("exit") or {}
        rule = rules.get(str(row.get("condition_id") or ""), {})
        try:
            pnl = float(exit_fill.get("realized_pnl") or 0)
        except (TypeError, ValueError):
            pnl = 0.0
        return {
            "time": _short_time(_timestamp(row)),
            "market": f"{_bucket_label(rule.get('bucket'))} · NO",
            "shares": str(exit_fill.get("exited_shares") or "0"),
            "avg": str(exit_fill.get("average_price") or "—"),
            "fee": str(exit_fill.get("fee") or "0"),
            "status": f"已卖出 {pnl:+.2f}",
            "cls": "sold" if pnl >= 0 else "sold loss",
            "sort_time": _timestamp(row),
        }

    @staticmethod
    def _ledger_row(row: dict[str, Any], rules: dict[str, dict[str, Any]]) -> dict[str, str]:
        fill = row.get("fill") or {}
        rule = rules.get(str(row.get("condition_id")), {})
        return {"time": _short_time(_timestamp(row)), "market": f"{_bucket_label(rule.get('bucket'))} · NO", "shares": str(fill.get("filled_shares") or "0"), "avg": str(fill.get("average_price") or "—"), "fee": str(fill.get("fee") or "0"), "status": str(fill.get("status") or "—"), "cls": ""}

    @staticmethod
    def _timeline(records: list[dict[str, Any]]) -> list[dict[str, str]]:
        items: list[dict[str, str]] = []
        for row in sorted(records, key=_timestamp, reverse=True)[:8]:
            event = str(row.get("event_type") or "")
            if event == "weather_check":
                decision = row.get("decision") or {}
                snapshot = decision.get("snapshot") or {}
                source_valid = bool(snapshot.get("valid"))
                observed = snapshot.get("observed_high")
                current = snapshot.get("current_temperature")
                reading = observed if observed is not None else current
                if not source_valid:
                    title = "官方气象核验异常"
                    description = str(snapshot.get("error") or decision.get("reason") or "官方来源未提供有效数据")[:120]
                    tone = "orange"
                elif decision.get("excluded"):
                    title = "官方气象核验：已排除"
                    description = f"官方温度 {reading}° 已越过目标档位" if reading is not None else "官方温度已确认越界"
                    tone = "green"
                else:
                    title = "官方气象核验：未排除"
                    description = f"已核验官方温度 {reading}°；尚未越过目标档位" if reading is not None else "官方来源有效，但尚无可用于排除的温度"
                    tone = "gray"
            elif event == "paper_fill":
                title, description, tone = "纸面成交记录", str((row.get("fill") or {}).get("status") or "—"), "green"
            elif event == "market_rule":
                title, description, tone = "市场规则已发现", _bucket_label(row.get("bucket")), "gray"
            elif event == "temperature_lock":
                target = row.get("target_temperature")
                evidence = row.get("evidence_temperature")
                title = "锁定监控档位"
                description = (
                    f"官方温度 {evidence}° → 仅监控 {target}°"
                    if target is not None and evidence is not None
                    else str(row.get("reason") or "未能确定下一温度档")
                )
                tone = "green" if row.get("condition_id") else "orange"
            else:
                continue
            items.append({"title": title, "desc": description, "time": _short_time(_timestamp(row)), "tone": tone})
        return items


def make_handler(state: DashboardState, directory: Path):
    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, directory=str(directory), **kwargs)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/api/state":
                city = parse_qs(parsed.query).get("city", [None])[0]
                self._send_json(HTTPStatus.OK, state.build(city))
                return
            if parsed.path == "/api/cities":
                self._send_json(HTTPStatus.OK, {"cities": state.cities()})
                return
            if parsed.path == "/api/stream":
                self._stream_state(parse_qs(parsed.query).get("city", [None])[0])
                return
            super().do_GET()

        def do_POST(self) -> None:  # noqa: N802
            if urlparse(self.path).path != "/api/cities":
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 4096:
                    raise ValueError("请求体无效")
                payload = json.loads(self.rfile.read(length))
                if not isinstance(payload, dict):
                    raise ValueError("请求体必须是 JSON 对象")
                self._send_json(HTTPStatus.CREATED, {"cities": state.add_city(payload), "restart_required": True})
            except (ValueError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

        def do_DELETE(self) -> None:  # noqa: N802
            prefix = "/api/cities/"
            path = urlparse(self.path).path
            if not path.startswith(prefix):
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            try:
                city_name = unquote(path[len(prefix) :]).strip()
                if not city_name:
                    raise ValueError("缺少城市名称")
                self._send_json(HTTPStatus.OK, {"cities": state.delete_city(city_name), "restart_required": True})
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

        def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _stream_state(self, city: str | None) -> None:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, no-store")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            try:
                while True:
                    payload = json.dumps(state.build(city), ensure_ascii=False)
                    self.wfile.write(f"data: {payload}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    # Direct browser WSS owns sub-second book rendering. Keep
                    # the local read-only SSE fallback reasonably responsive
                    # for weather/audit state without pretending it is the
                    # primary quote feed.
                    time.sleep(0.25)
            except (BrokenPipeError, ConnectionResetError):
                return

        def log_message(self, fmt: str, *args: Any) -> None:
            logging.getLogger("weatherbot.dashboard").info(fmt, *args)

    return Handler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="serve the local paper-monitor dashboard")
    parser.add_argument("--config", default="config.yaml")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=5174, type=int)
    args = parser.parse_args(argv)
    config_path = Path(args.config).resolve()
    server = ThreadingHTTPServer((args.host, args.port), make_handler(DashboardState(config_path), ROOT / "frontend"))
    print(f"dashboard listening on http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
