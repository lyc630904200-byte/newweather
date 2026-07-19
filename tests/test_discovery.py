from datetime import date
from decimal import Decimal

from weatherbot.discovery import parse_event_specs
from weatherbot.models import BucketKind, SourceKind


def test_parse_event_specs_uses_no_token_and_ignores_sort_threshold():
    event = {
        "id": "e1",
        "slug": "highest-temperature-in-test-on-july-19-2026",
        "title": "Highest temperature in Test on July 19?",
        "description": "The source is Wunderground; highest temperature in degrees Celsius; following date first datapoint finalizes.",
        "resolutionSource": "https://www.wunderground.com/history/daily/gb/london/EGLC",
        "negRisk": True,
        "markets": [
            {
                "id": "m1",
                "conditionId": "c1",
                "question": "Will the highest temperature be 24 degrees C or below?",
                "description": "Highest temperature in degrees Celsius; following date first datapoint finalizes.",
                "resolutionSource": "https://www.wunderground.com/history/daily/gb/london/EGLC",
                "groupItemTitle": "24 degrees C or below",
                "groupItemThreshold": "999",
                "outcomes": '["Yes", "No"]',
                "clobTokenIds": '["yes-token", "no-token"]',
                "active": True,
                "closed": False,
                "enableOrderBook": True,
                "acceptingOrders": True,
                "negRisk": True,
                "orderMinSize": 5,
                "orderPriceMinTickSize": 0.001,
            }
        ],
    }
    specs = parse_event_specs(event, local_date=date(2026, 7, 19), timezone="Europe/London")
    assert len(specs) == 1
    assert specs[0].no_token_id == "no-token"
    assert specs[0].bucket.kind is BucketKind.LE
    assert specs[0].bucket.upper == Decimal("24")
    assert specs[0].rule.source_kind is SourceKind.WUNDERGROUND


def test_parse_event_specs_fails_closed_for_reversed_outcomes_or_bad_json():
    event = {
        "id": "e1",
        "title": "Highest temperature in Test",
        "description": "highest temperature in degrees Celsius",
        "resolutionSource": "https://www.wunderground.com/history/daily/gb/london/EGLC",
        "markets": [
            {
                "conditionId": "reversed",
                "question": "24 degrees C",
                "groupItemTitle": "24 degrees C",
                "outcomes": '["No", "Yes"]',
                "clobTokenIds": '["no", "yes"]',
                "active": True,
                "closed": False,
            },
            {
                "conditionId": "malformed",
                "question": "24 degrees C",
                "groupItemTitle": "24 degrees C",
                "outcomes": "not-json",
                "clobTokenIds": '["yes", "no"]',
                "active": True,
                "closed": False,
            },
        ],
    }
    assert parse_event_specs(event, local_date=date(2026, 7, 19), timezone="Europe/London") == []
