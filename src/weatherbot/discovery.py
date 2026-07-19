"""Gamma API discovery and conversion of child markets into ``MarketSpec``."""

from __future__ import annotations

import json
import logging
import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

import httpx

from .models import MarketSpec
from .weather import parse_resolution_rule, parse_temperature_bucket

LOG = logging.getLogger("weatherbot.discovery")


def _json_value(value: Any, default: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, json.JSONDecodeError):
            # Do not let a malformed JSON string be treated as a Sequence
            # (a two-character string could otherwise look like ["Yes",
            # "No"] and bind the wrong token).
            return default
    return value if value is not None else default


def _as_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "y"}


def _date_from_value(value: Any, timezone_name: str | None = None) -> date | None:
    if not value:
        return None
    text = str(value)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if parsed.tzinfo is not None and timezone_name:
            parsed = parsed.astimezone(ZoneInfo(timezone_name))
        return parsed.date()
    except ValueError:
        match = re.search(r"(20\d{2})[-_/](\d{1,2})[-_/](\d{1,2})", text)
        if match:
            return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
        for fmt in (
            "%B %d, %Y",
            "%b %d, %Y",
            "%B %d %Y",
            "%b %d %Y",
            "%d %B %Y",
            "%d %b %Y",
        ):
            try:
                return datetime.strptime(text.strip(), fmt).date()
            except ValueError:
                continue
        month_match = re.search(
            r"(?:January|February|March|April|May|June|July|August|September|October|November|December|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)\s+\d{1,2},?\s+20\d{2}",
            text,
            re.I,
        )
        day_first_match = re.search(
            r"\d{1,2}\s+(?:January|February|March|April|May|June|July|August|September|October|November|December|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)\s+20\d{2}",
            text,
            re.I,
        )
        for candidate in (month_match, day_first_match):
            if candidate:
                normalized = candidate.group(0)
                if re.search(r"\bSept\b", normalized, re.I):
                    normalized = re.sub(r"\bSept\b", "Sep", normalized, flags=re.I)
                for fmt in ("%B %d, %Y", "%B %d %Y", "%b %d, %Y", "%b %d %Y", "%d %B %Y", "%d %b %Y"):
                    try:
                        return datetime.strptime(normalized, fmt).date()
                    except ValueError:
                        continue
    return None


def _contains_query(event: Mapping[str, Any], query: str) -> bool:
    needle = re.sub(r"\s+", " ", query.casefold()).strip()
    if not needle:
        return True
    hay = " ".join(
        str(event.get(key, ""))
        for key in ("title", "slug", "ticker", "description")
    )
    return needle in re.sub(r"\s+", " ", hay.casefold())


def _event_markets(event: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    raw = event.get("markets")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            raw = None
    if isinstance(raw, list):
        return [item for item in raw if isinstance(item, Mapping)]
    if isinstance(raw, dict):
        for key in ("markets", "data", "items"):
            nested = raw.get(key)
            if isinstance(nested, list):
                return [item for item in nested if isinstance(item, Mapping)]
        return [raw]
    return []


def _event_list(payload: Any) -> list[Mapping[str, Any]]:
    """Normalize the several Gamma list/search response envelopes."""
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, Mapping)]
    if not isinstance(payload, Mapping):
        return []
    for key in ("events", "data", "results", "items"):
        value = payload.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, Mapping)]
        if isinstance(value, Mapping):
            nested = _event_list(value)
            if nested:
                return nested
    return []


class GammaClient:
    """Small async Gamma client. All methods are read-only."""

    def __init__(
        self,
        base_url: str = "https://gamma-api.polymarket.com",
        client: httpx.AsyncClient | None = None,
        timeout: float = 15.0,
    ):
        self.base_url = base_url.rstrip("/")
        self._client = client
        self.timeout = timeout

    async def _get(self, path: str, params: Mapping[str, Any]) -> Any:
        if self._client is None:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                response = await client.get(f"{self.base_url}{path}", params=params)
                response.raise_for_status()
                return response.json()
        response = await self._client.get(f"{self.base_url}{path}", params=params)
        response.raise_for_status()
        return response.json()

    async def search_events(self, query: str, *, limit: int = 100) -> list[Mapping[str, Any]]:
        """Search active weather events, with a public-search fallback."""
        try:
            params = {
                "active": "true",
                "closed": "false",
                "tag_id": "84",
                "limit": limit,
                "order": "endDate",
                "ascending": "true",
            }
            events: list[Mapping[str, Any]] = []
            seen: set[str] = set()
            # Gamma's public list endpoint is paginated by offset.  Continue
            # only while a full page is returned, and stop if an endpoint
            # ignores offset and repeats the same IDs.
            for page in range(10):
                page_params = dict(params)
                if page:
                    page_params["offset"] = page * limit
                payload = await self._get("/events", page_params)
                page_events = _event_list(payload)
                new_count = 0
                for event in page_events:
                    key = str(event.get("id") or event.get("slug") or id(event))
                    if key not in seen:
                        seen.add(key)
                        events.append(event)
                        new_count += 1
                if len(page_events) < limit or new_count == 0:
                    break
            matches = [e for e in events if isinstance(e, Mapping) and _contains_query(e, query)]
            if matches:
                return matches
        except (httpx.HTTPError, ValueError, AttributeError) as exc:
            LOG.warning("Gamma /events failed; trying public-search: %s", exc)

        payload = await self._get("/public-search", {"q": query, "limit": limit})
        events = _event_list(payload)
        return [e for e in events if isinstance(e, Mapping) and _contains_query(e, query)]

    async def discover_current_event(
        self, query: str, local_date: date, timezone: str | None = None
    ) -> Mapping[str, Any] | None:
        candidates: list[Mapping[str, Any]] = []
        seen: set[str] = set()
        for event in await self.search_events(query):
            # Weather series also expose a lowest-temperature sibling. The
            # strategy is explicitly for highest-temperature markets.
            title_slug = f"{event.get('title', '')} {event.get('slug', '')}".casefold()
            if not re.search(r"highest[ -]+temperature", title_slug):
                continue
            event_date = _date_from_value(event.get("eventDate"), timezone)
            if event_date is None:
                # Some historical/search envelopes omit eventDate but retain
                # the ISO date in the title or slug.  This is still a direct
                # market identifier, not a host-clock guess.
                event_date = _date_from_value(
                    f"{event.get('title', '')} {event.get('slug', '')}", timezone
                )
            if event_date is None:
                event_date = _date_from_value(event.get("endDate"), timezone)
            if (
                event_date == local_date
                and "active" in event
                and "closed" in event
                and _as_bool(event.get("active"), False)
                and not _as_bool(event.get("closed"), True)
            ):
                key = str(event.get("id") or event.get("slug") or id(event))
                if key not in seen:
                    seen.add(key)
                    candidates.append(event)
        if len(candidates) > 1:
            # Never guess between similarly named markets.
            raise RuntimeError(
                f"ambiguous Gamma events for {query} on {local_date}: "
                + ", ".join(str(e.get("slug") or e.get("id")) for e in candidates)
            )
        return candidates[0] if candidates else None

    async def discover_specs(
        self, query: str, local_date: date, timezone: str, *, source_allow: Mapping[str, bool] | None = None
    ) -> list[MarketSpec]:
        event = await self.discover_current_event(query, local_date, timezone)
        if event is None:
            return []
        return parse_event_specs(event, local_date=local_date, timezone=timezone, source_allow=source_allow)


def parse_event_specs(
    event: Mapping[str, Any],
    *,
    local_date: date,
    timezone: str,
    source_allow: Mapping[str, bool] | None = None,
) -> list[MarketSpec]:
    """Convert all eligible child markets in an event into typed specs."""
    source_allow = source_allow or {}
    event_id = str(event.get("id") or event.get("eventId") or "")
    event_slug = str(event.get("slug") or "")
    event_title = str(event.get("title") or "")
    event_description = str(event.get("description") or "")
    event_source = str(event.get("resolutionSource") or event.get("resolution_source") or "")
    if not event_id:
        raise ValueError("Gamma weather event has no stable id")
    specs: list[MarketSpec] = []
    seen_conditions: set[str] = set()
    seen_no_tokens: set[str] = set()

    for child in _event_markets(event):
        if (
            "active" not in child
            or "closed" not in child
        ):
            continue
        if _as_bool(child.get("closed"), True) or not _as_bool(child.get("active"), False):
            continue
        if "enableOrderBook" in child and not _as_bool(child.get("enableOrderBook"), False):
            continue
        # acceptingOrders may be absent in older Gamma payloads; absence is
        # treated as unknown/usable until the CLOB check says otherwise.
        if "acceptingOrders" in child and not _as_bool(child.get("acceptingOrders"), False):
            continue

        outcomes = _json_value(child.get("outcomes"), None)
        raw_tokens = (
            child.get("clobTokenIds")
            or child.get("clobTokenIDs")
            or child.get("clob_token_ids")
        )
        tokens = _json_value(raw_tokens, None)
        if (
            not isinstance(outcomes, Sequence)
            or isinstance(outcomes, (str, bytes))
            or not isinstance(tokens, Sequence)
            or isinstance(tokens, (str, bytes))
            or len(outcomes) != 2
            or len(tokens) != 2
        ):
            continue
        labels = [str(x).strip().casefold() for x in outcomes]
        # Polymarket's binary CLOB convention is [Yes, No].  We deliberately
        # require the second outcome/token to be No instead of guessing from
        # positional order or accepting an unfamiliar outcome vocabulary.
        if labels != ["yes", "no"]:
            continue
        if not str(tokens[0]).strip() or not str(tokens[1]).strip():
            continue
        yes_index, no_index = 0, 1

        question = str(child.get("question") or "")
        group_title = str(child.get("groupItemTitle") or question)
        child_description = str(child.get("description") or "")
        description = (
            f"{event_description} {child_description}".strip()
            if event_description and child_description and event_description not in child_description
            else (child_description or event_description)
        )
        source_url = str(
            child.get("resolutionSource")
            or child.get("resolution_source")
            or event_source
        ).strip()
        # A few Gamma historical payloads put a prose label in
        # ``resolutionSource`` and the actual official URL in the rule text.
        # Recover only an explicit HTTPS URL; never invent or substitute a
        # station/source.
        if not source_url.startswith(("https://", "HTTPS://")):
            url_match = re.search(r"https://[^\s<>'\"]+", description)
            if url_match:
                source_url = url_match.group(0).rstrip(".,);]")
        if not source_url:
            continue
        try:
            rule = parse_resolution_rule(
                description=description,
                source_url=source_url,
                local_date=local_date,
                timezone=timezone,
            )
            if rule.station is None:
                raise ValueError("resolution rule does not identify a station")
            bucket = parse_temperature_bucket(
                group_title, question, unit=rule.unit, precision=rule.precision
            )
        except (ValueError, RuntimeError) as exc:
            LOG.warning("Skipping unparseable child %s: %s", child.get("id"), exc)
            continue

        source_key = rule.source_kind.value
        if source_allow and source_key in source_allow and not source_allow[source_key]:
            continue
        condition_id = str(child.get("conditionId") or child.get("condition_id") or "")
        no_token = str(tokens[no_index]).strip()
        yes_token = str(tokens[yes_index]).strip()
        if not condition_id or condition_id in seen_conditions or no_token in seen_no_tokens:
            continue
        seen_conditions.add(condition_id)
        seen_no_tokens.add(no_token)
        fee_schedule = child.get("feeSchedule") or child.get("fee_schedule") or {}
        if isinstance(fee_schedule, str):
            fee_schedule = _json_value(fee_schedule, {})
        if not isinstance(fee_schedule, Mapping):
            fee_schedule = {}
        raw_fee_rate = None
        for candidate in (
            fee_schedule.get("rate"),
            fee_schedule.get("r"),
            child.get("takerFeeRate"),
            child.get("takerBaseFee"),
            child.get("taker_base_fee"),
        ):
            if candidate is not None:
                raw_fee_rate = candidate
                break
        # Gamma/CLOB values can be basis points (integers) or decimal rates.
        try:
            fee_rate = Decimal(str(raw_fee_rate)) if raw_fee_rate is not None else Decimal("0.05")
            if raw_fee_rate is not None and fee_rate > Decimal("1"):
                fee_rate /= Decimal("10000")
            if not fee_rate.is_finite() or fee_rate < 0 or fee_rate > Decimal("1"):
                raise ValueError("invalid fee rate")
        except Exception as exc:
            LOG.warning("Skipping child %s with invalid fee rate: %s", child.get("id"), exc)
            continue
        raw_exponent = fee_schedule.get("exponent") or fee_schedule.get("e") or "1"
        try:
            fee_exponent = Decimal(str(raw_exponent))
            if not fee_exponent.is_finite() or fee_exponent <= 0:
                raise ValueError("invalid fee exponent")
        except Exception as exc:
            LOG.warning("Skipping child %s with invalid fee exponent: %s", child.get("id"), exc)
            continue
        fees_enabled = child.get("feesEnabled", child.get("fees_enabled"))
        if fees_enabled is None:
            fees_enabled = fee_schedule.get("enabled")
        if fees_enabled is not None:
            fees_enabled = _as_bool(fees_enabled, False)
            if not fees_enabled:
                fee_rate = Decimal("0")
        try:
            min_order_size = Decimal(str(child.get("orderMinSize") or "0"))
            tick_size = Decimal(str(child.get("orderPriceMinTickSize") or "0.01"))
            if (
                not min_order_size.is_finite()
                or min_order_size < 0
                or not tick_size.is_finite()
                or tick_size <= 0
            ):
                raise ValueError("invalid order size/tick")
        except Exception as exc:
            LOG.warning("Skipping child %s with invalid CLOB parameters: %s", child.get("id"), exc)
            continue
        specs.append(
            MarketSpec(
                event_id=event_id,
                event_slug=event_slug,
                event_title=event_title,
                condition_id=condition_id,
                question=question,
                group_item_title=group_title,
                yes_token_id=yes_token,
                no_token_id=no_token,
                bucket=bucket,
                rule=rule,
                neg_risk=_as_bool(child.get("negRisk", event.get("negRisk")), False),
                active=_as_bool(child.get("active"), True),
                accepting_orders=_as_bool(child.get("acceptingOrders"), True),
                min_order_size=min_order_size,
                tick_size=tick_size,
                fee_rate=fee_rate,
                fee_exponent=fee_exponent,
                fees_enabled=fees_enabled,
                raw=dict(child),
            )
        )
    return specs
