"""Command-line entry points for discovery, live paper monitoring and replay."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import asdict, is_dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from .config import load_config
from .discovery import _date_from_value
from .logging_utils import configure_logging
from .market import ReplayClobClient
from .service import MonitorService
from .weather import ReplayWeatherService


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if is_dataclass(value):
        return asdict(value)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if hasattr(value, "value"):
        return value.value
    return str(value)


async def _discover(config_path: str, verbose: bool) -> int:
    config = load_config(config_path)
    logger = configure_logging(verbose)
    service = MonitorService(config, logger=logger)
    failures = 0
    for city in config.cities:
        try:
            runtime = await service.discover_city(city)
        except Exception as exc:
            failures += 1
            print(json.dumps({"city": city.name, "error": str(exc)}, ensure_ascii=False))
            continue
        payload = {
            "city": city.name,
            "local_date": runtime.local_date,
            "markets": [
                {
                    "event_id": spec.event_id,
                    "condition_id": spec.condition_id,
                    "question": spec.question,
                    "bucket": spec.bucket,
                    "no_token_id": spec.no_token_id,
                    "source_url": spec.rule.source_url,
                    "source_kind": spec.rule.source_kind,
                    "station": spec.rule.station,
                    "timezone": spec.rule.timezone,
                    "unit": spec.rule.unit,
                    "precision": spec.rule.precision,
                    "cutoff_kind": spec.rule.cutoff_kind,
                    "rule_text": spec.rule.rule_text,
                    "rule_hash": spec.rule.rule_hash,
                    "min_order_size": spec.min_order_size,
                    "tick_size": spec.tick_size,
                }
                for spec in runtime.specs
            ],
        }
        print(json.dumps(payload, ensure_ascii=False, default=_json_default, indent=2))
    return 1 if failures else 0


async def _run(config_path: str, verbose: bool) -> int:
    config = load_config(config_path)
    logger = configure_logging(verbose)
    service = MonitorService(config, logger=logger)
    await service.run()
    return 0


async def _replay(
    config_path: str,
    frames_path: str,
    verbose: bool,
    event_json: str | None = None,
    weather_snapshots: str | None = None,
    local_date_text: str | None = None,
) -> int:
    config = load_config(config_path)
    logger = configure_logging(verbose)
    replay_clob = ReplayClobClient()
    replay_weather = ReplayWeatherService(weather_snapshots or config.storage.snapshots_dir)
    service = MonitorService(
        config,
        logger=logger,
        clob=replay_clob,
        weather=replay_weather,
        record_frames=False,
    )
    if len(config.cities) != 1:
        raise ValueError("replay currently requires exactly one configured city")
    if event_json:
        event = json.loads(Path(event_json).read_text(encoding="utf-8"))
        if not isinstance(event, dict):
            raise ValueError("--event-json must contain one Gamma event object")
        replay_date: date | None = date.fromisoformat(local_date_text) if local_date_text else None
        if replay_date is None:
            raw_date = event.get("eventDate") or event.get("endDate")
            if raw_date:
                replay_date = _date_from_value(
                    raw_date, config.cities[0].timezone
                )
        if replay_date is None:
            replay_date = _date_from_value(
                f"{event.get('title', '')} {event.get('slug', '')}",
                config.cities[0].timezone,
            )
        if replay_date is None:
            raise ValueError(
                "replay event has no local date; pass --local-date explicitly"
            )
        runtime = service.runtime_from_event(
            config.cities[0],
            event,
            local_date_override=replay_date,
        )
    else:
        runtime = await service.discover_city(config.cities[0])
        runtime.ready = True
    replay_clob.set_specs(runtime.specs)
    with Path(frames_path).open("r", encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            frame = json.loads(line)
            if not isinstance(frame, dict):
                continue
            replay_now: datetime | None = None
            captured_at = frame.get("_captured_at")
            if captured_at:
                try:
                    replay_now = datetime.fromisoformat(
                        str(captured_at).replace("Z", "+00:00")
                    )
                    if replay_now.tzinfo is None:
                        replay_now = replay_now.replace(tzinfo=timezone.utc)
                except ValueError:
                    replay_now = None
            replay_clob.apply_frame(frame)
            await service.handle_frame(runtime, frame, now=replay_now)
    print(json.dumps({"replayed": frames_path, "records": len(service.store.read_all())}))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="weatherbot", description="Paper-only Polymarket weather monitor")
    parser.add_argument("--config", default="config.yaml", help="YAML configuration path")
    parser.add_argument("--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    # Accept the natural ``weatherbot discover --config config.yaml`` form as
    # well as argparse's traditional global-before-subcommand form.  The
    # subparser defaults are suppressed so an option supplied before the
    # command is not overwritten by an absent option after it.
    def command_parser(name: str, help_text: str) -> argparse.ArgumentParser:
        command = sub.add_parser(name, help=help_text)
        command.add_argument("--config", default=argparse.SUPPRESS, help=argparse.SUPPRESS)
        command.add_argument("--verbose", action="store_true", default=argparse.SUPPRESS, help=argparse.SUPPRESS)
        return command

    command_parser("discover", "discover and print current markets")
    command_parser("run", "run the real-time paper monitor")
    replay = command_parser("replay", "replay newline-delimited WebSocket frames")
    replay.add_argument("--frames", required=True)
    replay.add_argument("--event-json", help="recorded Gamma event JSON; avoids a live discovery call")
    replay.add_argument(
        "--weather-snapshots",
        help="saved snapshot directory or JSON/JSONL file; defaults to storage.snapshots_dir",
    )
    replay.add_argument(
        "--local-date",
        help="YYYY-MM-DD replay date; otherwise eventDate/endDate is used",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "discover":
            return asyncio.run(_discover(args.config, args.verbose))
        if args.command == "run":
            return asyncio.run(_run(args.config, args.verbose))
        if args.command == "replay":
            return asyncio.run(
                _replay(
                    args.config,
                    args.frames,
                    args.verbose,
                    args.event_json,
                    args.weather_snapshots,
                    args.local_date,
                )
            )
        return 2
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        print(f"weatherbot: {exc}", file=sys.stderr)
        return 1
