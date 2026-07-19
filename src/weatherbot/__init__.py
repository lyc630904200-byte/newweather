"""Paper-only Polymarket weather monitor."""

__version__ = "0.1.0"

from .config import CityConfig, CityProfile
from .models import (
    BucketKind,
    CityProfile as ModelCityProfile,
    ExclusionDecision,
    MarketSpec,
    MonitorPhase,
    OrderBookLevel,
    PaperFill,
    PriceTrigger,
    PaperExit,
    OpenPaperPosition,
    PriceState,
    ResolutionRule,
    SignalRecord,
    SourceKind,
    TemperatureBucket,
    WeatherSnapshot,
)

__all__ = [
    "CityConfig",
    "CityProfile",
    "ModelCityProfile",
    "SourceKind",
    "BucketKind",
    "TemperatureBucket",
    "MarketSpec",
    "ResolutionRule",
    "PriceState",
    "WeatherSnapshot",
    "ExclusionDecision",
    "PaperFill",
    "SignalRecord",
    "MonitorPhase",
    "PriceTrigger",
    "PaperExit",
    "OpenPaperPosition",
    "OrderBookLevel",
]
