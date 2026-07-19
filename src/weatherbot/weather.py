"""Resolution-rule parsing and fail-closed weather source adapters.

The adapters deliberately use the URL/source named by a market's resolution
rules.  A nearby station or a consumer-weather forecast is never substituted.
"""

from __future__ import annotations

import hashlib
import csv
import io
import json
import logging
import re
import asyncio
import unicodedata
from dataclasses import replace
from abc import ABC, abstractmethod
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional, Sequence
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

import httpx
from bs4 import BeautifulSoup

from .models import (
    BucketKind,
    ExclusionDecision,
    ResolutionRule,
    SourceKind,
    TemperatureBucket,
    WeatherSnapshot,
)

LOG = logging.getLogger("weatherbot.weather")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _clean_text(value: str) -> str:
    value = unicodedata.normalize("NFKC", value or "")
    # Common UTF-8-as-Latin-1 artifacts seen in copied Gamma descriptions.
    value = value.replace("Â", "").replace("â€“", "–").replace("â€”", "—")
    value = value.replace("â€", "").replace("Â°", "°")
    value = value.replace("−", "-").replace("﹣", "-").replace("－", "-")
    return re.sub(r"\s+", " ", value).strip()


def _source_kind(source_url: str, description: str = "") -> SourceKind:
    text = f"{source_url} {description}".casefold()
    if "wunderground.com" in text:
        return SourceKind.WUNDERGROUND
    if "weather.gov.hk" in text or "hko.gov.hk" in text or "hong kong observatory" in text:
        return SourceKind.HKO
    if "aviationweather.gov" in text:
        return SourceKind.NOAA
    if "weather.gov" in text or "noaa.gov" in text:
        return SourceKind.NWS
    return SourceKind.UNKNOWN


def _validate_source_url(source_url: str, kind: SourceKind) -> None:
    parsed = urlparse(source_url)
    host = (parsed.hostname or "").casefold()
    if parsed.scheme.casefold() != "https" or not host:
        raise ValueError("resolution source must be an HTTPS URL")
    def host_is(base: str) -> bool:
        return host == base or host.endswith("." + base)

    allowed = {
        SourceKind.WUNDERGROUND: host_is("wunderground.com"),
        SourceKind.HKO: host_is("weather.gov.hk") or host_is("hko.gov.hk"),
        SourceKind.NOAA: host_is("aviationweather.gov"),
        SourceKind.NWS: host_is("weather.gov") or host_is("noaa.gov"),
    }
    if not allowed.get(kind, False):
        raise ValueError(f"resolution URL host does not match {kind.value}: {host}")


def _extract_station(source_url: str, description: str) -> Optional[str]:
    parsed = urlparse(source_url)
    query = parse_qs(parsed.query)
    for key in ("site", "station", "ids", "id"):
        values = query.get(key)
        if values and re.fullmatch(r"[A-Za-z0-9_-]{3,12}", values[0]):
            return values[0].upper()
    path_parts = [p for p in parsed.path.split("/") if p]
    for index, part in reversed(list(enumerate(path_parts))):
        match = re.fullmatch(r"[A-Za-z0-9]{3,8}", part)
        previous = path_parts[index - 1].casefold() if index else ""
        if match and (
            any(ch.isdigit() for ch in part)
            or part.upper() == part
            or previous in {"stations", "station", "metar", "site", "sites"}
        ):
            return part.upper()
    match = re.search(
        r"(?:station|site|airport)\s*(?:is|=|:)?\s*([A-Z0-9]{3,8})\b",
        description,
        flags=re.IGNORECASE,
    )
    return match.group(1).upper() if match else None


def _extract_unit(
    description: str, source_url: str, source_kind: SourceKind
) -> str | None:
    text = _clean_text(description)
    # The rules usually mention the settlement unit first and then include a
    # UI instruction saying “toggle between Fahrenheit and Celsius”. Choose the
    # first explicit unit mention rather than whichever word happens to be
    # checked first.
    unit_pattern = r"degrees?\s*(Celsius|Fahrenheit|[CF])\b|°\s*([CF])\b|\bdeg\.?\s*([CF])\b"
    # Prefer the unit attached to the settlement/high-temperature clause over
    # a UI instruction such as "toggle between Fahrenheit and Celsius".
    contextual = re.search(
        rf"(?:highest|maximum|recorded|settlement|resolution|measured|temperature)\b.{{0,100}}?(?:{unit_pattern})",
        text,
        re.I,
    )
    all_units = list(re.finditer(unit_pattern, text, re.I))
    first = contextual or (all_units[-1] if all_units else None)
    if first:
        value = next((group for group in first.groups() if group), "C").upper()
        return "F" if value.startswith("F") else "C"
    # HKO, AviationWeather and NWS official observation APIs expose Celsius by
    # protocol. Wunderground can display either unit, so missing rule metadata
    # there is ambiguous and must fail closed.
    if source_kind in {SourceKind.HKO, SourceKind.NOAA, SourceKind.NWS}:
        return "C"
    return None


def parse_resolution_rule(
    *, description: str, source_url: str, local_date: date, timezone: str
) -> ResolutionRule:
    """Parse only the rule metadata needed for a safe observation comparison."""
    text = _clean_text(description)
    kind = _source_kind(source_url, text)
    if kind is SourceKind.UNKNOWN:
        raise ValueError(f"unsupported resolution source: {source_url}")
    _validate_source_url(source_url, kind)
    try:
        ZoneInfo(timezone)
    except Exception as exc:
        raise ValueError(f"invalid IANA timezone: {timezone}") from exc
    precision = 0
    if re.search(
        r"two\s+decimal(?:\s+places?)?|nearest\s+(?:one\s+)?hundredth|(?<![\d.])0\.01\s*degrees?",
        text,
        re.I,
    ):
        precision = 2
    elif re.search(
        r"one\s+decimal(?:\s+place)?|nearest\s+(?:one\s+)?tenth|(?<![\d.])0\.1\s*degrees?",
        text,
        re.I,
    ):
        precision = 1
    if re.search(r"following date|next day|next-day|翌|次日|翌日|第二天", text, re.I):
        cutoff = "next_day_first_observation"
    elif kind is SourceKind.HKO:
        cutoff = "daily_extract_publication"
    else:
        cutoff = "source_finalization"
    rule_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()
    unit = _extract_unit(text, source_url, kind)
    if unit is None:
        raise ValueError("resolution rule does not specify a temperature unit")
    return ResolutionRule(
        source_url=source_url,
        source_kind=kind,
        station=_extract_station(source_url, text),
        local_date=local_date,
        timezone=timezone,
        unit=unit,
        precision=precision,
        cutoff_kind=cutoff,
        rule_text=text,
        rule_hash=rule_hash,
    )


_NUMBER = r"-?\d+(?:\.\d+)?"


def _decimal(value: str) -> Decimal:
    try:
        return Decimal(value.replace("−", "-"))
    except (InvalidOperation, AttributeError) as exc:
        raise ValueError(f"invalid temperature: {value}") from exc


def parse_temperature_bucket(
    group_item_title: str,
    question: str = "",
    *,
    unit: str = "C",
    precision: int | None = None,
) -> TemperatureBucket:
    """Parse a child market's displayed temperature bucket.

    ``groupItemThreshold`` is intentionally not accepted: it is only a sort
    index in Gamma payloads, not the actual temperature.
    """
    label = _clean_text(group_item_title or question)
    fallback = _clean_text(question)
    unit_match = re.search(
        r"°\s*([CF])\b|degrees?\s*(Celsius|Fahrenheit|[CF])\b|\b([CF])\b",
        f"{label} {fallback}",
        re.I,
    )
    source_unit: str | None = None
    if unit_match:
        raw_unit = next((part for part in unit_match.groups() if part), "").upper()
        source_unit = "F" if raw_unit.startswith("F") else "C"

    def bucket_value(raw: str) -> Decimal:
        value = _decimal(raw)
        converted = _convert(value, source_unit, unit) if source_unit else value
        if precision is not None:
            if precision < 0:
                raise ValueError("temperature precision cannot be negative")
            converted = converted.quantize(
                Decimal(1).scaleb(-precision), rounding=ROUND_HALF_UP
            )
        return converted

    unit_re = r"(?:°\s*[CF]|\b[CF]\b|degrees?\s*(?:Celsius|Fahrenheit|[CF]))?"
    lower_match = re.search(
        rf"(?:<=|≤|(?:at\s+most|up\s+to|below|under|less\s+than(?:\s+or\s+equal\s+to)?|no\s+more\s+than))\s*({_NUMBER})\s*{unit_re}",
        label,
        re.I,
    )
    if lower_match is None:
        lower_match = re.search(
        rf"({_NUMBER})\s*{unit_re}\s*(?:(?:or|and)\s*(?:below|under|less|lower)|<=|≤)",
        label,
        re.I,
        )
    if lower_match is None:
        lower_match = re.search(rf"(?:<=|≤)\s*({_NUMBER})", label, re.I)
    if lower_match:
        upper = bucket_value(lower_match.group(1))
        return TemperatureBucket(BucketKind.LE, label, upper=upper)
    upper_match = re.search(
        rf"(?:>=|≥|(?:at\s+least|above|over|more\s+than|greater\s+than(?:\s+or\s+equal\s+to)?))\s*({_NUMBER})\s*{unit_re}",
        label,
        re.I,
    )
    if upper_match is None:
        upper_match = re.search(
        rf"({_NUMBER})\s*{unit_re}\s*(?:(?:or|and)\s*(?:higher|above|more|greater)|>=|≥)",
        label,
        re.I,
        )
    if upper_match is None:
        upper_match = re.search(rf"(?:>=|≥)\s*({_NUMBER})", label, re.I)
    if upper_match:
        lower = bucket_value(upper_match.group(1))
        return TemperatureBucket(BucketKind.GE, label, lower=lower)
    range_match = re.search(
        rf"(?:between\s+)?({_NUMBER})\s*(?:°\s*[CF])?\s*(?:-|–|—|to|and)\s*({_NUMBER})",
        label,
        re.I,
    )
    if range_match:
        low = bucket_value(range_match.group(1))
        high = bucket_value(range_match.group(2))
        if high < low:
            low, high = high, low
        return TemperatureBucket(BucketKind.RANGE, label, lower=low, upper=high)

    # Prefer a number carrying a temperature unit. This avoids accidentally
    # selecting the calendar day from a question such as "... on July 18".
    exact_match = re.search(rf"({_NUMBER})\s*(?:°\s*|\b)[CF]\b", label, re.I)
    if exact_match is None:
        exact_match = re.search(rf"({_NUMBER})\s*degrees?\s*(?:Celsius|Fahrenheit|[CF])", label, re.I)
    if exact_match is None and fallback:
        exact_match = re.search(rf"({_NUMBER})\s*(?:°\s*|\b)[CF]\b", fallback, re.I)
    if exact_match is None:
        # A group title such as "21" is still unambiguous in a Gamma child;
        # reject multi-number questions rather than guessing.
        numbers = re.findall(_NUMBER, label)
        if len(numbers) == 1:
            exact_match = re.match(rf"({_NUMBER})", numbers[0])
    if exact_match is None:
        raise ValueError(f"cannot parse temperature bucket: {group_item_title!r}")
    value = bucket_value(exact_match.group(1))
    return TemperatureBucket(BucketKind.EXACT, label, lower=value, upper=value)


def _convert(value: Decimal, from_unit: str, to_unit: str) -> Decimal:
    if from_unit.upper() == to_unit.upper():
        return value
    if from_unit.upper() == "F" and to_unit.upper() == "C":
        return (value - Decimal("32")) * Decimal("5") / Decimal("9")
    if from_unit.upper() == "C" and to_unit.upper() == "F":
        return value * Decimal("9") / Decimal("5") + Decimal("32")
    raise ValueError(f"unsupported unit conversion {from_unit}->{to_unit}")


def _parse_number(value: Any) -> Optional[Decimal]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Mapping):
        for key in ("value", "val", "temperature", "temp", "maxTemp", "maximum", "high"):
            if key in value:
                parsed = _parse_number(value[key])
                if parsed is not None:
                    return parsed
        return None
    text = str(value).strip().replace("°", "")
    match = re.search(_NUMBER, text)
    return _decimal(match.group(0)) if match else None


def _json_numbers(payload: Any) -> list[Decimal]:
    values: list[Decimal] = []
    if isinstance(payload, Mapping):
        for key, value in payload.items():
            key_text = str(key).casefold()
            if any(word in key_text for word in ("temp", "high", "max", "maximum")):
                parsed = _parse_number(value)
                if parsed is not None:
                    values.append(parsed)
            values.extend(_json_numbers(value))
    elif isinstance(payload, list):
        for item in payload:
            values.extend(_json_numbers(item))
    return values


def _explicit_daily_high(payload: Any) -> list[Decimal]:
    """Extract only unambiguous daily-high keys, never forecast ``temperatureMax``."""
    allowed = {
        "dailyhigh",
        "daily_high",
        "dailymax",
        "daily_max",
        "observedhigh",
        "observed_high",
        "recordedhigh",
        "recorded_high",
        "dayhigh",
        "day_high",
    }
    values: list[Decimal] = []
    if isinstance(payload, Mapping):
        for key, value in payload.items():
            normalized = re.sub(r"[^a-z]", "", str(key).casefold())
            if normalized in {re.sub(r"[^a-z]", "", item) for item in allowed}:
                parsed = _parse_number(value)
                if parsed is not None:
                    values.append(parsed)
            values.extend(_explicit_daily_high(value))
    elif isinstance(payload, list):
        for item in payload:
            values.extend(_explicit_daily_high(item))
    return values


def _extract_high_from_html(html: str) -> Optional[Decimal]:
    soup = BeautifulSoup(html, "html.parser")
    script_texts = [script.string or script.get_text() for script in soup.find_all("script")]
    for tag in soup(["script", "style", "noscript"]):
        tag.extract()
    text = soup.get_text(" ", strip=True)
    # Prefer explicit summary labels to avoid taking the date as temperature.
    patterns = [
        rf"high(?:est)?\s*(?:temperature|temp)?\s*[:=]?\s*({_NUMBER})",
    ]
    if re.search(r"daily|observation|recorded|history", text, re.I):
        patterns.append(rf"maximum\s*(?:temperature|temp)?\s*[:=]?\s*({_NUMBER})")
        patterns.append(rf"(?:temp(?:erature)?\s*max)\s*[:=]?\s*({_NUMBER})")
    for pattern in patterns:
        match = re.search(pattern, text, re.I)
        if match:
            return _decimal(match.group(1))
    # Some sources embed a JSON state object. Inspect only explicitly named
    # *daily* high fields; generic ``temperatureMax`` fields are forecasts and
    # can silently turn into a wrong settlement signal.
    for raw in script_texts:
        if not raw or not raw.strip().startswith(("{", "[")):
            continue
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            continue
        numbers = _explicit_daily_high(payload)
        if numbers:
            return max(numbers)
    return None


def _extract_wunderground_current(
    html: str, rule: ResolutionRule
) -> tuple[Decimal, datetime] | None:
    """Read a station-specific current observation embedded in the rule page.

    Wunderground's daily-history document sometimes has no rendered daily
    maximum while its page state includes the response for its own
    ``observations/current`` request.  That current reading is useful only as
    a lower bound on today's maximum.  Keep the parser deliberately narrow:
    it requires the exact ICAO station, a declared units parameter, and an
    offset-bearing timestamp on the market's local day.  In particular, do
    not use rolling ``temperatureMax24Hour`` or forecast maxima.
    """
    if not rule.station:
        return None
    station = re.escape(rule.station.upper())
    marker_pattern = re.compile(
        rf"icaoCode(?:=|%3[Dd]|\\u003[dD]){station}(?:\b|[&\\\"'])",
        re.IGNORECASE,
    )
    matches = list(marker_pattern.finditer(html))
    if not matches:
        return None
    # The payload fields precede the station-specific request URL in the
    # serialized page state.  A small backward window prevents a reading for
    # another station elsewhere in the page being associated accidentally.
    marker = matches[-1]
    window = html[max(0, marker.start() - 8192) : marker.start()]
    number_pattern = re.compile(
        rf"(?:\\\"|\")temperature(?:\\\"|\")\s*:\s*({_NUMBER})",
        re.IGNORECASE,
    )
    time_pattern = re.compile(
        r"(?:\\\"|\")validTimeLocal(?:\\\"|\")\s*:\s*"
        r"(?:\\\"|\")([^\\\"]+)(?:\\\"|\")",
        re.IGNORECASE,
    )
    temperatures = list(number_pattern.finditer(window))
    timestamps = list(time_pattern.finditer(window))
    if not temperatures or not timestamps:
        return None
    temperature = _decimal(temperatures[-1].group(1))
    observed = _observation_datetime(timestamps[-1].group(1), rule)
    if temperature is None or observed is None or not _observation_is_on_rule_day(
        timestamps[-1].group(1), rule
    ):
        return None
    url_window = html[max(0, marker.start() - 1024) : marker.end()]
    units = re.search(r"units(?:=|%3[Dd]|\\u003[dD])([em])\b", url_window, re.I)
    if units is None:
        return None
    source_unit = "F" if units.group(1).casefold() == "e" else "C"
    converted = _convert(temperature, source_unit, rule.unit)
    quantum = Decimal(1).scaleb(-rule.precision)
    return converted.quantize(quantum, rounding=ROUND_HALF_UP), observed


def _explicit_high_unit(html: str) -> str | None:
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.extract()
    text = soup.get_text(" ", strip=True)
    match = re.search(
        rf"(?:high(?:est)?\s*(?:temperature|temp)?|maximum)\s*[:=]?\s*{_NUMBER}\s*°?\s*([CF])\b",
        text,
        re.I,
    )
    return match.group(1).upper() if match else None


def _extract_high_from_json(payload: Any) -> Optional[Decimal]:
    numbers = _json_numbers(payload)
    return max(numbers) if numbers else None


def _hko_daily_high(payload: Any, rule: ResolutionRule) -> Decimal | None:
    """Read HKO's CLMMAXT ``fields``/``data`` shape for one local date."""
    if isinstance(payload, Mapping) and isinstance(payload.get("fields"), list) and isinstance(payload.get("data"), list):
        fields = [str(item).casefold() for item in payload["fields"]]
        def column(*names: str) -> int | None:
            for index, field in enumerate(fields):
                if any(name in field for name in names):
                    return index
            return None
        date_i = column("date", "日期")
        year_i = column("year", "年")
        month_i = column("month", "月")
        day_i = column("day", "日")
        value_i = column("value", "數值", "值", "max", "temperature", "溫度")
        complete_i = column("completeness", "完整")
        if value_i is not None and (
            date_i is not None or None not in (year_i, month_i, day_i)
        ):
            matches: list[Decimal] = []
            for row in payload["data"]:
                if not isinstance(row, (list, tuple)):
                    continue
                try:
                    if date_i is not None and date_i < len(row):
                        raw_date = str(row[date_i]).strip()
                        row_date = date.fromisoformat(raw_date[:10].replace("/", "-"))
                    else:
                        row_date = date(
                            int(str(row[year_i]).strip()),
                            int(str(row[month_i]).strip()),
                            int(str(row[day_i]).strip()),
                        )
                except (ValueError, TypeError, IndexError):
                    continue
                if row_date != rule.local_date:
                    continue
                if complete_i is not None and complete_i < len(row):
                    marker = str(row[complete_i]).strip().casefold()
                    if marker not in {"c", "complete", "completed", "final", "完整", "已完成"}:
                        return None
                value = _parse_number(row[value_i]) if value_i < len(row) else None
                if value is not None:
                    matches.append(value)
            if not matches:
                return None
            if any(value != matches[0] for value in matches[1:]):
                return None
            return matches[0]
    # Keep a narrow compatibility path for small fixture/API variants that
    # expose an explicit maxTemp field, never a generic forecast maximum.
    if _payload_contains_explicit_date(payload):
        return _dated_hko_fallback_high(payload, rule)
    explicit = _explicit_daily_high(payload)
    if len(explicit) == 1:
        return explicit[0]
    max_values: list[Decimal] = []
    for record, _ in _iter_mapping_records(payload):
        if "maxTemp" in record:
            value = _nested_number(record["maxTemp"])
            if value is not None:
                max_values.append(value)
    if len(max_values) == 1:
        return max_values[0]
    return None


def _hko_csv_high(text: str, rule: ResolutionRule) -> Decimal | None:
    rows = list(csv.reader(io.StringIO(text.lstrip("\ufeff"))))
    for row in rows:
        if len(row) < 2:
            continue
        try:
            if re.fullmatch(r"20\d{2}[-/]\d{1,2}[-/]\d{1,2}", row[0].strip()):
                row_date = date.fromisoformat(row[0].strip().replace("/", "-")[:10])
                value_index = 1
            elif len(row) >= 4:
                row_date = date(int(row[0]), int(row[1]), int(row[2]))
                value_index = 3
            else:
                continue
        except (ValueError, TypeError):
            continue
        if row_date != rule.local_date:
            continue
        if len(row) > value_index + 1 and str(row[value_index + 1]).strip() in {"", "***", "#"}:
            return None
        return _parse_number(row[value_index])
    return None


def _mapping_date(record: Mapping[str, Any]) -> date | None:
    """Extract a date from common HKO record shapes, if one is explicit."""
    for key in ("date", "dayDate", "obsDate", "observationDate"):
        value = record.get(key)
        if value:
            text = str(value).strip().replace("/", "-")
            try:
                return date.fromisoformat(text[:10])
            except ValueError:
                pass
    year = next((record.get(key) for key in ("year", "Year", "年") if key in record), None)
    month = next((record.get(key) for key in ("month", "Month", "月") if key in record), None)
    day = next((record.get(key) for key in ("day", "Day", "日") if key in record), None)
    if year is not None and month is not None and day is not None:
        try:
            return date(int(str(year)), int(str(month)), int(str(day)))
        except (ValueError, TypeError):
            return None
    return None


def _payload_contains_explicit_date(payload: Any) -> bool:
    for record, _ in _iter_mapping_records(payload):
        if _mapping_date(record) is not None:
            return True
    return False


def _dated_hko_fallback_high(payload: Any, rule: ResolutionRule) -> Decimal | None:
    values: list[Decimal] = []
    for record, _ in _iter_mapping_records(payload):
        if _mapping_date(record) != rule.local_date:
            continue
        found: list[Decimal] = []
        for key in (
            "dailyHigh",
            "daily_high",
            "dailyMax",
            "daily_max",
            "observedHigh",
            "observed_high",
            "recordedHigh",
            "recorded_high",
            "dayHigh",
            "day_high",
            "maxTemp",
        ):
            if key in record:
                parsed = _parse_number(record[key])
                if parsed is not None:
                    found.append(parsed)
        values.extend(found)
    if not values or any(value != values[0] for value in values[1:]):
        return None
    return values[0]


def _explicit_payload_stations(payload: Any) -> set[str]:
    stations: set[str] = set()
    for record, inherited in _iter_mapping_records(payload):
        value = _record_station(record) or inherited
        if value:
            stations.add(value.upper())
    return stations


def _record_timestamp(record: Mapping[str, Any]) -> Any:
    """Return the timestamp field used by common METAR/NWS payloads."""
    for key in (
        "obsTime",
        "obsTimeISO",
        "observationTime",
        "observation_time",
        "validTime",
        "valid_time",
        "timestamp",
        "time",
        "dateTime",
        "datetime",
    ):
        if key in record:
            return record[key]
    return None


def _observation_datetime(value: Any, rule: ResolutionRule) -> datetime | None:
    """Parse an observation timestamp and normalize it to UTC.

    AviationWeather often returns Unix seconds while NWS uses ISO-8601.  A
    naive timestamp is treated as UTC only when the source gives no offset;
    the *date comparison* below always happens after conversion to the rule's
    IANA timezone.
    """
    if value is None:
        return None
    try:
        if isinstance(value, datetime):
            parsed = value
        elif isinstance(value, (int, float, Decimal)):
            seconds = Decimal(str(value))
            if abs(seconds) > Decimal("100000000000"):
                seconds /= Decimal("1000")
            parsed = datetime.fromtimestamp(float(seconds), timezone.utc)
        else:
            text = str(value).strip()
            if re.fullmatch(r"\d+(?:\.\d+)?", text):
                seconds = Decimal(text)
                if abs(seconds) > Decimal("100000000000"):
                    seconds /= Decimal("1000")
                parsed = datetime.fromtimestamp(float(seconds), timezone.utc)
            else:
                parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except (TypeError, ValueError, OverflowError, InvalidOperation):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _observation_is_on_rule_day(value: Any, rule: ResolutionRule) -> bool:
    """Check a source timestamp against the market's local calendar day."""
    observed = _observation_datetime(value, rule)
    if observed is None:
        return False
    return observed.astimezone(ZoneInfo(rule.timezone)).date() == rule.local_date


def _nested_number(value: Any) -> Decimal | None:
    if isinstance(value, Mapping):
        for key in ("value", "val", "temperature", "temp", "max", "maximum"):
            if key in value:
                found = _nested_number(value[key])
                if found is not None:
                    return found
        return None
    return _parse_number(value)


def _record_number(record: Mapping[str, Any], keys: Sequence[str]) -> Decimal | None:
    for key in keys:
        if key in record:
            found = _nested_number(record[key])
            if found is not None:
                return found
    return None


def _record_station(record: Mapping[str, Any]) -> str | None:
    for key in ("icaoId", "station", "stationId", "station_id", "site"):
        value = record.get(key)
        if value is None:
            continue
        text = str(value).strip().rstrip("/").split("/")[-1]
        if text:
            return text.upper()
    for key in ("@id", "id"):
        value = record.get(key)
        if value is None:
            continue
        match = re.search(r"/stations/([A-Za-z0-9_-]{3,12})(?:/|$)", str(value))
        if match:
            return match.group(1).upper()
    return None


def _station_matches(record: Mapping[str, Any], rule: ResolutionRule) -> bool:
    if not rule.station:
        return True
    found = _record_station(record)
    # A source response without a station identifier is ambiguous.  Do not
    # silently accept a nearby/aggregate station.
    return found is not None and found == rule.station.upper()


def _iter_mapping_records(
    payload: Any, inherited_station: str | None = None
) -> Iterable[tuple[Mapping[str, Any], str | None]]:
    """Yield nested records together with an inherited station identifier."""
    if isinstance(payload, Mapping):
        station = _record_station(payload) or inherited_station
        yield payload, station
        for value in payload.values():
            yield from _iter_mapping_records(value, station)
    elif isinstance(payload, list):
        for value in payload:
            yield from _iter_mapping_records(value, inherited_station)


def _filtered_noaa_values(
    payload: Any, rule: ResolutionRule
) -> tuple[list[tuple[Decimal, datetime | None]], tuple[Decimal, datetime | None] | None]:
    """Extract NOAA METAR values only from observations on ``rule.local_date``.

    AWC's 24/48-hour response routinely contains observations from two local
    dates.  Records without a timestamp are ignored rather than guessed, so a
    malformed response cannot cause a cross-day false exclusion.
    """
    values: list[tuple[Decimal, datetime | None]] = []
    latest_current: tuple[Decimal, datetime | None] | None = None
    station_seen = False
    for record, inherited_station in _iter_mapping_records(payload):
        if rule.station and inherited_station is not None:
            station_seen = True
            if inherited_station.upper() != rule.station.upper():
                continue
        elif rule.station and inherited_station is None:
            continue
        stamp_value = _record_timestamp(record)
        if stamp_value is None or not _observation_is_on_rule_day(stamp_value, rule):
            continue
        stamp = _observation_datetime(stamp_value, rule)
        # AWC METAR JSON uses Celsius ``temp``. Period maxima such as maxT24
        # can straddle local midnight, so they are deliberately not used.
        found = _nested_number(record.get("temp"))
        if found is not None:
            values.append((found, stamp))
        current = _nested_number(record.get("temp"))
        if current is not None and (
            latest_current is None
            or (
                stamp is not None
                and latest_current[1] is not None
                and stamp > latest_current[1]
            )
        ):
            latest_current = (current, stamp)
    if rule.station and not station_seen:
        return [], None
    return values, latest_current


def _filtered_nws_values(
    payload: Any, rule: ResolutionRule
) -> tuple[list[tuple[Decimal, datetime | None]], tuple[Decimal, datetime | None] | None]:
    """Extract NWS observation temperatures on the rule's local date only."""
    values: list[tuple[Decimal, datetime | None]] = []
    latest: tuple[Decimal, datetime | None] | None = None
    station_seen = False
    for record, inherited_station in _iter_mapping_records(payload):
        if rule.station and inherited_station is not None:
            station_seen = True
            if inherited_station.upper() != rule.station.upper():
                continue
        elif rule.station and inherited_station is None:
            continue
        stamp_value = _record_timestamp(record)
        if stamp_value is None or not _observation_is_on_rule_day(stamp_value, rule):
            continue
        stamp = _observation_datetime(stamp_value, rule)
        # GeoJSON properties use ``temperature: {value: ...}``. Period maxima
        # without explicit interval bounds are not safe at local midnight.
        found = _nested_number(record.get("temperature"))
        if found is not None:
            values.append((found, stamp))
        current = _nested_number(record.get("temperature"))
        if current is not None and (
            latest is None
            or (stamp is not None and latest[1] is not None and stamp > latest[1])
        ):
            latest = (current, stamp)
    if rule.station and not station_seen:
        return [], None
    return values, latest


class WeatherSourceAdapter(ABC):
    kind: SourceKind

    @abstractmethod
    async def fetch(self, rule: ResolutionRule) -> WeatherSnapshot:
        raise NotImplementedError


class WundergroundAdapter(WeatherSourceAdapter):
    kind = SourceKind.WUNDERGROUND

    def __init__(self, client: httpx.AsyncClient | None = None, timeout: float = 15.0):
        self.client = client
        self.timeout = timeout

    async def fetch(self, rule: ResolutionRule) -> WeatherSnapshot:
        fetched = _now()
        raw_text = ""
        try:
            if self.client is None:
                async with httpx.AsyncClient(timeout=self.timeout, follow_redirects=True) as client:
                    response = await client.get(
                        rule.source_url,
                        headers={"User-Agent": "polymarket-weatherbot/0.1 (paper-only)"},
                    )
            else:
                response = await self.client.get(
                    rule.source_url,
                    headers={"User-Agent": "polymarket-weatherbot/0.1 (paper-only)"},
                )
            raw_text = response.text
            response.raise_for_status()
            try:
                final_url = str(response.url or rule.source_url)
            except Exception:
                final_url = rule.source_url
            _validate_source_url(final_url, SourceKind.WUNDERGROUND)
            if (urlparse(final_url).hostname or "").casefold() != (
                urlparse(rule.source_url).hostname or ""
            ).casefold():
                raise ValueError("resolution page redirected to a different host")
            html = raw_text
            # If the page exposes an explicit selected date/station, reject a
            # mismatch.  Minimal authorized fixtures may omit these labels, so
            # absence alone is not treated as proof of mismatch.
            date_strings = re.findall(r"(20\d{2})[-/](\d{1,2})[-/](\d{1,2})", html)
            page_dates = {
                date(int(year), int(month), int(day))
                for year, month, day in date_strings
            }
            if page_dates and rule.local_date not in page_dates:
                raise ValueError("resolution page date does not match market local date")
            if rule.station:
                explicit_stations = {
                    item.upper()
                    for item in re.findall(r"\(([A-Z0-9]{3,8})\)", html)
                }
                explicit_stations.update(
                    item.upper()
                    for item in re.findall(
                        r"(?:station|site|airport)\s*(?:is|=|:)\s*([A-Z0-9]{3,8})\b",
                        html,
                        flags=re.IGNORECASE,
                    )
                )
                if explicit_stations and rule.station.upper() not in explicit_stations:
                    raise ValueError("resolution page station does not match market station")
            high = _extract_high_from_html(html)
            current = _extract_wunderground_current(html, rule)
            if high is None and current is None:
                raise ValueError(
                    "daily high and station-specific current temperature were not present in the resolution page"
                )
            displayed_unit = _explicit_high_unit(html)
            if displayed_unit is not None:
                if high is not None:
                    high = _convert(high, displayed_unit, rule.unit)
            fetched_local_day = fetched.astimezone(ZoneInfo(rule.timezone)).date()
            next_local_day = rule.local_date + timedelta(days=1)
            finalized = (
                rule.cutoff_kind in {
                    "next_day_first_observation",
                    "daily_extract_publication",
                }
                and fetched_local_day > rule.local_date
                and (
                    rule.cutoff_kind != "next_day_first_observation"
                    or next_local_day in page_dates
                )
            )
            if high is not None:
                high = high.quantize(
                    Decimal(1).scaleb(-rule.precision), rounding=ROUND_HALF_UP
                )
            return WeatherSnapshot(
                source_url=rule.source_url,
                source_kind=rule.source_kind,
                station=rule.station,
                local_date=rule.local_date,
                observed_high=high,
                current_temperature=current[0] if current is not None else None,
                published_at=current[1] if current is not None else None,
                fetched_at=fetched,
                finalized=finalized,
                valid=True,
                unit=rule.unit,
                precision=rule.precision,
                raw_text=html,
                raw_payload=None,
                timezone=rule.timezone,
                rule_hash=rule.rule_hash,
            )
        except Exception as exc:
            return _invalid_snapshot(rule, fetched, str(exc), raw_text=raw_text)


class NoaaAdapter(WeatherSourceAdapter):
    kind = SourceKind.NOAA

    def __init__(self, client: httpx.AsyncClient | None = None, timeout: float = 15.0):
        self.client = client
        self.timeout = timeout

    async def fetch(self, rule: ResolutionRule) -> WeatherSnapshot:
        fetched = _now()
        raw_text = ""
        raw_payload: Any = None
        try:
            if not rule.station:
                raise ValueError("NOAA source has no station code")
            _validate_source_url(rule.source_url, SourceKind.NOAA)
            parsed_source = urlparse(rule.source_url)
            source_host = (parsed_source.hostname or "").casefold()
            if (
                parsed_source.scheme.casefold() != "https"
                or not (source_host == "aviationweather.gov" or source_host.endswith(".aviationweather.gov"))
                or not parsed_source.path.casefold().startswith("/api/")
            ):
                raise ValueError("NOAA source URL is not a supported exact AviationWeather API endpoint")
            url = rule.source_url
            source_query = parse_qs(parsed_source.query)
            source_ids = source_query.get("ids") or source_query.get("id")
            if source_ids:
                requested_stations = {
                    item.strip().upper()
                    for value in source_ids
                    for item in value.split(",")
                    if item.strip()
                }
                if requested_stations != {rule.station.upper()}:
                    raise ValueError(
                        "AviationWeather query station does not uniquely match market station"
                    )
            params = {"format": "json", "hours": "24"}
            if not source_ids:
                params["ids"] = rule.station
            if self.client is None:
                async with httpx.AsyncClient(timeout=self.timeout) as client:
                    response = await client.get(url, params=params)
            else:
                response = await self.client.get(url, params=params)
            raw_text = response.text
            response.raise_for_status()
            payload = response.json()
            raw_payload = payload
            values, latest = _filtered_noaa_values(payload, rule)
            if not values:
                raise ValueError(
                    f"NOAA observations contain no timestamped record on "
                    f"{rule.local_date} in {rule.timezone}"
                )
            # AviationWeather METAR temperatures are normally Celsius.
            high_c = max(values, key=lambda item: item[0])[0]
            high = _convert(high_c, "C", rule.unit)
            high = high.quantize(Decimal(1).scaleb(-rule.precision), rounding=ROUND_HALF_UP)
            current = None
            if latest is not None:
                current = _convert(latest[0], "C", rule.unit).quantize(
                    Decimal(1).scaleb(-rule.precision), rounding=ROUND_HALF_UP
                )
            published_at = max(
                (stamp for _, stamp in values if stamp is not None),
                default=None,
            )
            return WeatherSnapshot(
                source_url=rule.source_url,
                source_kind=rule.source_kind,
                station=rule.station,
                local_date=rule.local_date,
                observed_high=high,
                current_temperature=current,
                published_at=published_at,
                fetched_at=fetched,
                # METAR/NWS point observations are useful for the high-side
                # proof, but are not a settlement-final daily extract.
                finalized=False,
                valid=True,
                unit=rule.unit,
                precision=rule.precision,
                raw_text=response.text,
                raw_payload=payload,
                timezone=rule.timezone,
                rule_hash=rule.rule_hash,
            )
        except Exception as exc:
            return _invalid_snapshot(rule, fetched, str(exc), raw_text=raw_text, raw_payload=raw_payload)


class NwsAdapter(WeatherSourceAdapter):
    kind = SourceKind.NWS

    def __init__(self, client: httpx.AsyncClient | None = None, timeout: float = 15.0):
        self.client = client
        self.timeout = timeout

    async def fetch(self, rule: ResolutionRule) -> WeatherSnapshot:
        fetched = _now()
        raw_text = ""
        raw_payload: Any = None
        try:
            if not rule.station:
                raise ValueError("NWS source has no station code")
            url = rule.source_url
            parsed_source = urlparse(url)
            if (
                parsed_source.scheme.casefold() != "https"
                or (parsed_source.hostname or "").casefold() != "api.weather.gov"
            ):
                raise ValueError("NWS source URL is not an exact api.weather.gov endpoint")
            headers = {"User-Agent": "polymarket-weatherbot/0.1 (paper-only)"}
            if self.client is None:
                async with httpx.AsyncClient(timeout=self.timeout) as client:
                    response = await client.get(url, headers=headers, params={"limit": 100})
            else:
                response = await self.client.get(url, headers=headers, params={"limit": 100})
            raw_text = response.text
            response.raise_for_status()
            payload = response.json()
            raw_payload = payload
            values, latest = _filtered_nws_values(payload, rule)
            if not values:
                raise ValueError(
                    f"NWS observations contain no timestamped record on "
                    f"{rule.local_date} in {rule.timezone}"
                )
            high_c = max(values, key=lambda item: item[0])[0]
            high = _convert(high_c, "C", rule.unit).quantize(
                Decimal(1).scaleb(-rule.precision), rounding=ROUND_HALF_UP
            )
            current = None
            if latest is not None:
                current = _convert(latest[0], "C", rule.unit).quantize(
                    Decimal(1).scaleb(-rule.precision), rounding=ROUND_HALF_UP
                )
            published_at = max(
                (stamp for _, stamp in values if stamp is not None),
                default=None,
            )
            return WeatherSnapshot(
                source_url=rule.source_url,
                source_kind=rule.source_kind,
                station=rule.station,
                local_date=rule.local_date,
                observed_high=high,
                current_temperature=current,
                published_at=published_at,
                fetched_at=fetched,
                finalized=False,
                valid=True,
                unit=rule.unit,
                precision=rule.precision,
                raw_text=response.text,
                raw_payload=payload,
                timezone=rule.timezone,
                rule_hash=rule.rule_hash,
            )
        except Exception as exc:
            return _invalid_snapshot(rule, fetched, str(exc), raw_text=raw_text, raw_payload=raw_payload)


class HkoAdapter(WeatherSourceAdapter):
    kind = SourceKind.HKO

    def __init__(self, client: httpx.AsyncClient | None = None, timeout: float = 15.0):
        self.client = client
        self.timeout = timeout

    async def fetch(self, rule: ResolutionRule) -> WeatherSnapshot:
        fetched = _now()
        raw_text = ""
        raw_payload: Any = None
        try:
            _validate_source_url(rule.source_url, SourceKind.HKO)
            query_station = parse_qs(urlparse(rule.source_url).query).get("station")
            if query_station:
                requested = {item.strip().upper() for value in query_station for item in value.split(",") if item.strip()}
                if rule.station is None or requested != {rule.station.upper()}:
                    raise ValueError("HKO query station does not uniquely match market station")
            if self.client is None:
                async with httpx.AsyncClient(timeout=self.timeout) as client:
                    response = await client.get(rule.source_url)
            else:
                response = await self.client.get(rule.source_url)
            raw_text = response.text
            response.raise_for_status()
            try:
                payload = response.json()
            except (ValueError, json.JSONDecodeError):
                payload = None
            if payload is not None:
                raw_payload = payload
                if rule.station:
                    explicit_stations = _explicit_payload_stations(payload)
                    if explicit_stations and explicit_stations != {rule.station.upper()}:
                        raise ValueError(
                            "HKO payload contains a different or mixed station"
                        )
                high = _hko_daily_high(payload, rule)
            else:
                high = _hko_csv_high(raw_text, rule)
            if high is None:
                raise ValueError("HKO daily extract contains no maximum temperature")
            high = _convert(high, "C", rule.unit).quantize(
                Decimal(1).scaleb(-rule.precision), rounding=ROUND_HALF_UP
            )
            return WeatherSnapshot(
                source_url=rule.source_url,
                source_kind=rule.source_kind,
                station=rule.station,
                local_date=rule.local_date,
                observed_high=high,
                current_temperature=None,
                published_at=None,
                fetched_at=fetched,
                finalized=True,
                valid=True,
                unit=rule.unit,
                precision=rule.precision,
                raw_text=response.text,
                raw_payload=payload,
                timezone=rule.timezone,
                rule_hash=rule.rule_hash,
            )
        except Exception as exc:
            return _invalid_snapshot(rule, fetched, str(exc), raw_text=raw_text, raw_payload=raw_payload)


def _invalid_snapshot(
    rule: ResolutionRule,
    fetched: datetime,
    error: str,
    *,
    raw_text: str = "",
    raw_payload: Any = None,
) -> WeatherSnapshot:
    return WeatherSnapshot(
        source_url=rule.source_url,
        source_kind=rule.source_kind,
        station=rule.station,
        local_date=rule.local_date,
        observed_high=None,
        current_temperature=None,
        published_at=None,
        fetched_at=fetched,
        finalized=False,
        valid=False,
        unit=rule.unit,
        precision=rule.precision,
        raw_text=raw_text,
        raw_payload=raw_payload,
        error=error,
        timezone=rule.timezone,
        rule_hash=rule.rule_hash,
    )


def evaluate_exclusion(
    bucket: TemperatureBucket, snapshot: WeatherSnapshot
) -> ExclusionDecision:
    if not snapshot.valid:
        return ExclusionDecision(False, False, snapshot.error or "invalid weather snapshot", None, snapshot)
    # A current station reading proves only that the daily maximum is at least
    # that value.  It can therefore exclude a bucket whose upper boundary was
    # strictly exceeded, but can never exclude a >= bucket for being too low.
    evidence = snapshot.observed_high or snapshot.current_temperature
    if evidence is None or not evidence.is_finite():
        return ExclusionDecision(False, False, "weather evidence is missing or non-finite", None, snapshot)
    if bucket.excludes_from_high(evidence):
        label = "observed high" if snapshot.observed_high is not None else "current station temperature"
        return ExclusionDecision(
            True,
            snapshot.finalized and snapshot.observed_high is not None,
            f"{label} {evidence} exceeds bucket",
            evidence,
            snapshot,
        )
    # A final low-side decision requires an actual finalized daily maximum;
    # current observations are not a substitute for that settlement record.
    if (
        snapshot.finalized
        and snapshot.observed_high is not None
        and bucket.excludes_from_final_high(snapshot.observed_high)
    ):
        return ExclusionDecision(
            True,
            True,
            f"final high {snapshot.observed_high} is outside bucket",
            snapshot.observed_high,
            snapshot,
        )
    label = "high" if snapshot.observed_high is not None else "current station temperature"
    return ExclusionDecision(
        False,
        snapshot.finalized and snapshot.observed_high is not None,
        f"{label} {evidence} does not exclude bucket",
        evidence,
        snapshot,
    )


class WeatherService:
    """Adapter registry plus source-rate limiting and optional raw snapshots."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient | None = None,
        snapshots_dir: str | Path | None = None,
        min_interval_seconds: float = 1.0,
        adapters: Mapping[SourceKind, WeatherSourceAdapter] | None = None,
    ):
        self.client = client
        self.snapshots_dir = Path(snapshots_dir) if snapshots_dir else None
        if self.snapshots_dir:
            self.snapshots_dir.mkdir(parents=True, exist_ok=True)
        self.min_interval_seconds = max(0.0, min_interval_seconds)
        self._last_fetch: dict[str, datetime] = {}
        self._last_valid: dict[tuple[str, date], WeatherSnapshot] = {}
        self._fetch_locks: dict[str, asyncio.Lock] = {}
        self.adapters = dict(
            adapters
            or {
                SourceKind.WUNDERGROUND: WundergroundAdapter(client),
                SourceKind.NOAA: NoaaAdapter(client),
                SourceKind.NWS: NwsAdapter(client),
                SourceKind.HKO: HkoAdapter(client),
            }
        )
        # Restore the latest valid evidence so monotonic/jump checks survive a
        # process restart.  Malformed files are ignored here; the live fetch
        # path remains fail-closed and writes a new invalid audit snapshot.
        if self.snapshots_dir:
            for path in sorted(self.snapshots_dir.glob("*.json")):
                try:
                    candidate = _saved_snapshot(
                        json.loads(path.read_text(encoding="utf-8"))
                    )
                except Exception:
                    candidate = None
                if candidate is None or not candidate.valid:
                    continue
                key = (candidate.source_url, candidate.local_date)
                previous = self._last_valid.get(key)
                if previous is None or candidate.fetched_at >= previous.fetched_at:
                    self._last_valid[key] = candidate

    async def fetch(self, rule: ResolutionRule) -> WeatherSnapshot:
        adapter = self.adapters.get(rule.source_kind)
        if adapter is None:
            snapshot = _invalid_snapshot(rule, _now(), "unsupported resolution source")
            self._save_snapshot(snapshot)
            return snapshot
        lock = self._fetch_locks.setdefault(rule.source_url, asyncio.Lock())
        async with lock:
            previous = self._last_fetch.get(rule.source_url)
            now = _now()
            if previous is not None:
                delay = self.min_interval_seconds - (now - previous).total_seconds()
                if delay > 0:
                    await asyncio.sleep(delay)
            self._last_fetch[rule.source_url] = _now()
            snapshot = await adapter.fetch(rule)
            snapshot = self._validate_snapshot(rule, snapshot)
        self._save_snapshot(snapshot)
        return snapshot

    def _validate_snapshot(
        self, rule: ResolutionRule, snapshot: WeatherSnapshot
    ) -> WeatherSnapshot:
        """Apply source-independent fail-closed sanity and monotonicity checks."""
        metadata_missing = not snapshot.timezone or not snapshot.rule_hash
        if metadata_missing:
            # Preserve the expected metadata in the saved invalid audit file,
            # but do not treat an adapter omission as verified evidence.
            snapshot = replace(
                snapshot,
                timezone=snapshot.timezone or rule.timezone,
                rule_hash=snapshot.rule_hash or rule.rule_hash,
            )
        error: str | None = (
            "weather snapshot is missing timezone/rule hash"
            if metadata_missing
            else None
        )
        if error is None and (
            snapshot.source_url != rule.source_url
            or snapshot.source_kind is not rule.source_kind
        ):
            error = "weather source identity does not match resolution rule"
        elif error is None and snapshot.station != rule.station:
            error = "weather station does not match resolution rule"
        elif error is None and snapshot.local_date != rule.local_date:
            error = "weather local date does not match resolution rule"
        elif error is None and (
            snapshot.timezone != rule.timezone
            or snapshot.rule_hash != rule.rule_hash
        ):
            error = "weather timezone/rule hash does not match resolution rule"
        elif error is None and (
            snapshot.unit.upper() != rule.unit.upper()
            or snapshot.precision != rule.precision
        ):
            error = "weather unit/precision does not match resolution rule"
        # Publication time is metadata about when the source released the
        # observation.  It may legitimately be on the following local day
        # (for example, Wunderground's first datapoint finalization), so only
        # future and excessively stale timestamps are rejected here.
        if error is None and snapshot.published_at is not None:
            published = snapshot.published_at
            if published.tzinfo is None:
                error = "weather publication timestamp has no timezone"
            elif snapshot.fetched_at.tzinfo is None:
                error = "weather fetch timestamp has no timezone"
            elif published > snapshot.fetched_at + timedelta(minutes=5):
                error = "weather publication timestamp is in the future"
            elif snapshot.fetched_at - published > timedelta(days=2):
                error = "weather publication is stale"
        if error is None and snapshot.fetched_at.tzinfo is None:
            error = "weather fetch timestamp has no timezone"
        if error is None and snapshot.valid and snapshot.finalized:
            try:
                fetched_local = snapshot.fetched_at.astimezone(
                    ZoneInfo(rule.timezone)
                ).date()
            except Exception:
                error = "weather finalization timestamp is invalid"
            else:
                if rule.source_kind in {SourceKind.NOAA, SourceKind.NWS}:
                    error = "point-observation source cannot finalize a daily high"
                elif (
                    rule.source_kind is SourceKind.HKO
                    and rule.cutoff_kind == "daily_extract_publication"
                ):
                    pass
                elif rule.cutoff_kind in {
                    "next_day_first_observation",
                    "source_finalization",
                } and fetched_local <= rule.local_date:
                    error = "weather snapshot claims finalization before rule cutoff"
                elif rule.cutoff_kind not in {
                    "next_day_first_observation",
                    "source_finalization",
                }:
                    error = "weather snapshot has an unknown finalization cutoff"
        if (
            error is None
            and snapshot.valid
            and snapshot.observed_high is None
            and snapshot.current_temperature is None
        ):
            error = "valid weather snapshot has no high or current station temperature"
        if error is None and snapshot.valid:
            low_bound, high_bound = (
                (Decimal("-100"), Decimal("70"))
                if rule.unit.upper() == "C"
                else (Decimal("-148"), Decimal("158"))
            )
            quantum = Decimal(1).scaleb(-rule.precision)
            high = snapshot.observed_high
            current = snapshot.current_temperature
            if high is not None:
                if not high.is_finite():
                    error = "weather high is not finite"
                elif high < low_bound or high > high_bound:
                    error = "weather high is outside physical sanity bounds"
                elif high != high.quantize(quantum):
                    error = "weather high does not follow market precision"
            if error is None and current is not None:
                if not current.is_finite():
                    error = "current temperature is not finite"
                elif current < low_bound or current > high_bound:
                    error = "current temperature is outside physical sanity bounds"
                elif current != current.quantize(quantum):
                    error = "current temperature does not follow market precision"
                elif high is not None and current > high:
                    error = "current temperature exceeds reported daily high"
        if error is None and snapshot.valid:
            previous = self._last_valid.get((rule.source_url, rule.local_date))
            if (
                previous is not None
                and previous.observed_high is not None
                and snapshot.observed_high is not None
                and snapshot.observed_high < previous.observed_high
            ):
                error = "reported daily high decreased from prior official snapshot"
            elif (
                previous is not None
                and previous.observed_high is not None
                and snapshot.observed_high is not None
                and snapshot.observed_high - previous.observed_high
                > (Decimal("15") if rule.unit.upper() == "C" else Decimal("27"))
            ):
                error = "reported daily high changed by an implausible jump"
        if error is not None:
            return replace(snapshot, valid=False, finalized=False, observed_high=None, error=error)
        if snapshot.valid:
            self._last_valid[(rule.source_url, rule.local_date)] = snapshot
        return snapshot

    def _save_snapshot(self, snapshot: WeatherSnapshot) -> None:
        if not self.snapshots_dir:
            return
        safe = hashlib.sha256(snapshot.source_url.encode("utf-8")).hexdigest()[:16]
        stamp = snapshot.fetched_at.strftime("%Y%m%dT%H%M%S%fZ")
        path = self.snapshots_dir / f"{snapshot.local_date.isoformat()}_{safe}_{stamp}.json"
        suffix = 1
        while path.exists():
            path = self.snapshots_dir / (
                f"{snapshot.local_date.isoformat()}_{safe}_{stamp}_{suffix}.json"
            )
            suffix += 1
        payload = {
            "source_url": snapshot.source_url,
            "source_kind": snapshot.source_kind.value,
            "station": snapshot.station,
            "local_date": snapshot.local_date.isoformat(),
            "timezone": snapshot.timezone,
            "rule_hash": snapshot.rule_hash,
            "observed_high": str(snapshot.observed_high) if snapshot.observed_high is not None else None,
            "current_temperature": str(snapshot.current_temperature) if snapshot.current_temperature is not None else None,
            "published_at": snapshot.published_at.isoformat() if snapshot.published_at else None,
            "valid": snapshot.valid,
            "finalized": snapshot.finalized,
            "unit": snapshot.unit,
            "precision": snapshot.precision,
            "fetched_at": snapshot.fetched_at.isoformat(),
            "error": snapshot.error,
            "raw_text": snapshot.raw_text,
            "raw_payload": snapshot.raw_payload,
        }
        path.write_text(json.dumps(payload, ensure_ascii=False, default=str), encoding="utf-8")


def _parse_saved_datetime(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


def _parse_saved_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, str)):
        normalized = str(value).strip().casefold()
        if normalized in {"1", "true", "yes"}:
            return True
        if normalized in {"0", "false", "no"}:
            return False
    return None


def _saved_snapshot(payload: Mapping[str, Any]) -> WeatherSnapshot | None:
    """Deserialize a raw snapshot file or a nested JSONL audit snapshot."""
    candidate: Any = payload
    for path in (
        ("snapshot",),
        ("decision", "snapshot"),
        ("weather_decision", "snapshot"),
    ):
        value: Any = payload
        for key in path:
            value = value.get(key) if isinstance(value, Mapping) else None
        if isinstance(value, Mapping):
            candidate = value
            break
    if not isinstance(candidate, Mapping) or not candidate.get("source_url"):
        return None
    try:
        source_kind = SourceKind(str(candidate.get("source_kind")))
        local_day = date.fromisoformat(str(candidate.get("local_date")))
        fetched = _parse_saved_datetime(candidate.get("fetched_at"))
        if fetched is None:
            return None
        high = candidate.get("observed_high")
        current = candidate.get("current_temperature")
        finalized = _parse_saved_bool(candidate.get("finalized", False))
        valid = _parse_saved_bool(candidate.get("valid", False))
        if finalized is None or valid is None:
            return None
        return WeatherSnapshot(
            source_url=str(candidate["source_url"]),
            source_kind=source_kind,
            station=str(candidate["station"]) if candidate.get("station") is not None else None,
            local_date=local_day,
            observed_high=Decimal(str(high)) if high is not None else None,
            current_temperature=Decimal(str(current)) if current is not None else None,
            published_at=_parse_saved_datetime(candidate.get("published_at")),
            fetched_at=fetched,
            finalized=finalized,
            valid=valid,
            unit=str(candidate.get("unit") or "C"),
            precision=int(candidate.get("precision", 0)),
            raw_text=str(candidate.get("raw_text") or ""),
            raw_payload=candidate.get("raw_payload"),
            error=str(candidate["error"]) if candidate.get("error") else None,
            timezone=str(candidate.get("timezone") or ""),
            rule_hash=str(candidate.get("rule_hash") or ""),
        )
    except (ValueError, TypeError):
        return None


class ReplayWeatherService:
    """Offline-only weather source backed by saved snapshot JSON/JSONL files."""

    def __init__(self, path: str | Path):
        root = Path(path)
        rows: list[Mapping[str, Any]] = []
        files = sorted(root.glob("*.json")) if root.is_dir() else [root]
        for file in files:
            if not file.exists():
                continue
            if file.suffix.casefold() == ".jsonl":
                for line in file.read_text(encoding="utf-8").splitlines():
                    if line.strip():
                        value = json.loads(line)
                        if isinstance(value, Mapping):
                            rows.append(value)
            else:
                value = json.loads(file.read_text(encoding="utf-8"))
                if isinstance(value, Mapping):
                    rows.append(value)
                elif isinstance(value, list):
                    rows.extend(item for item in value if isinstance(item, Mapping))
        self._snapshots = [snapshot for row in rows if (snapshot := _saved_snapshot(row))]

    async def fetch(self, rule: ResolutionRule) -> WeatherSnapshot:
        # A weather observation is shared evidence for every child bucket in
        # the same event.  Do not consume it after the first token asks for a
        # check; replaying a multi-bucket event must be deterministic and
        # offline.  Prefer the newest matching saved snapshot so a directory
        # containing successive captures reproduces the latest state.
        matches: list[WeatherSnapshot] = []
        for snapshot in self._snapshots:
            if (
                snapshot.source_url != rule.source_url
                or snapshot.source_kind is not rule.source_kind
                or snapshot.station != rule.station
                or snapshot.local_date != rule.local_date
                or snapshot.timezone != rule.timezone
                or snapshot.unit.upper() != rule.unit.upper()
                or snapshot.precision != rule.precision
            ):
                continue
            if not snapshot.rule_hash or snapshot.rule_hash != rule.rule_hash:
                continue
            matches.append(snapshot)
        if matches:
            return max(matches, key=lambda item: item.fetched_at)
        return _invalid_snapshot(
            rule,
            _now(),
            "replay has no matching saved weather snapshot; live fetch is disabled",
        )
