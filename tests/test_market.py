from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from weatherbot.market import (
    PaperExecutor,
    PriceMovementEngine,
    PriceThresholdEngine,
    normalize_best_ask,
    process_market_message,
    sorted_asks,
    taker_fee,
)
from weatherbot.models import (
    BucketKind,
    MarketSpec,
    OrderBookLevel,
    ResolutionRule,
    SourceKind,
    TemperatureBucket,
    OpenPaperPosition,
)


def _spec(condition="c1"):
    rule = ResolutionRule(
        source_url="https://www.wunderground.com/history/daily/x/test/TEST",
        source_kind=SourceKind.WUNDERGROUND,
        station="TEST",
        local_date=date(2026, 7, 19),
        timezone="UTC",
        unit="C",
        precision=0,
        cutoff_kind="next_day_first_observation",
        rule_text="rule",
        rule_hash="hash",
    )
    return MarketSpec(
        event_id="e1",
        event_slug="event",
        event_title="Weather",
        condition_id=condition,
        question="Will high be 24 C?",
        group_item_title="24 degrees C",
        yes_token_id="yes",
        no_token_id="no-" + condition,
        bucket=TemperatureBucket(BucketKind.EXACT, "24", Decimal("24"), Decimal("24")),
        rule=rule,
        fee_rate=Decimal("0.05"),
    )


def test_best_ask_ignores_feed_order():
    book = {"asks": [{"price": "0.99", "size": "1"}, {"price": "0.91", "size": "2"}]}
    assert normalize_best_ask(book) == Decimal("0.91")
    assert sorted_asks(book)[0].price == Decimal("0.91")


def test_threshold_engine_crosses_each_new_cent_and_does_not_reset_on_drop():
    engine = PriceThresholdEngine()
    assert [t.cent for t in engine.update(condition_id="c", token_id="n", best_ask="0.901")] == [90]
    assert engine.update(condition_id="c", token_id="n", best_ask="0.909") == []
    assert [t.cent for t in engine.update(condition_id="c", token_id="n", best_ask="0.923")] == [91, 92]
    assert engine.update(condition_id="c", token_id="n", best_ask="0.905") == []


def test_threshold_engine_uses_tenth_cent_steps_from_99c_and_two_minute_recheck():
    engine = PriceThresholdEngine()
    now = datetime(2026, 7, 19, tzinfo=timezone.utc)
    assert [str(item.price_step) for item in engine.update(
        condition_id="c", token_id="n", best_ask="0.990", observed_at=now
    )][-1] == "0.99"
    assert [str(item.price_step) for item in engine.update(
        condition_id="c", token_id="n", best_ask="0.993", observed_at=now
    )] == ["0.991", "0.992", "0.993"]
    assert engine.due_recheck(
        condition_id="c", token_id="n", best_ask="0.999", observed_at=now
    ) is None
    timed = engine.due_recheck(
        condition_id="c", token_id="n", best_ask="0.999", observed_at=now + timedelta(minutes=2)
    )
    assert timed is not None and timed.kind == "two_minute_recheck"


def test_movement_engine_triggers_on_absolute_four_cent_moves_in_both_directions():
    engine = PriceMovementEngine()
    assert engine.update(
        condition_id="c", token_id="n", best_ask="0.70", movement=Decimal("0.04"), kind="test"
    ) == []
    upward = engine.update(
        condition_id="c", token_id="n", best_ask="0.79", movement=Decimal("0.04"), kind="test"
    )
    assert len(upward) == 2
    downward = engine.update(
        condition_id="c", token_id="n", best_ask="0.69", movement=Decimal("0.04"), kind="test"
    )
    assert len(downward) == 2


def test_paper_profit_gate_and_999_take_profit_exit():
    executor = PaperExecutor(target_shares=Decimal("10"), default_fee_rate=Decimal("0.05"))
    safe = executor.profitable_asks(
        [
            OrderBookLevel(Decimal("0.995"), Decimal("10")),
            OrderBookLevel(Decimal("0.999"), Decimal("10")),
        ],
        exit_price=Decimal("0.999"),
        fee_rate=Decimal("0.05"),
        fee_exponent=Decimal("1"),
    )
    assert safe == [OrderBookLevel(Decimal("0.995"), Decimal("10"))]
    entry_cost = Decimal("10") * Decimal("0.995") + taker_fee(
        Decimal("10"), Decimal("0.995"), Decimal("0.05")
    )
    position = OpenPaperPosition(
        event_id="e", condition_id="c", token_id="n", city="Test",
        local_date=date(2026, 7, 19), entry_idempotency_key="entry",
        remaining_shares=Decimal("10"), remaining_cost_basis=entry_cost,
    )
    exit_fill = executor.execute_exit(
        position,
        [OrderBookLevel(Decimal("0.999"), Decimal("10"))],
        minimum_price=Decimal("0.999"),
        fee_rate=Decimal("0.05"),
        fee_exponent=Decimal("1"),
    )
    assert exit_fill.status == "filled"
    assert exit_fill.realized_pnl > 0


def test_local_book_processes_book_and_price_change():
    books = {}
    process_market_message(
        {"event_type": "book", "asset_id": "n", "bids": [{"price": "0.8", "size": "5"}], "asks": [{"price": "0.95", "size": "5"}, {"price": "0.91", "size": "2"}]},
        books,
    )
    assert books["n"].best_ask == Decimal("0.91")
    process_market_message(
        {"event_type": "price_change", "price_changes": [{"asset_id": "n", "side": "SELL", "price": "0.91", "size": "0"}]},
        books,
    )
    assert books["n"].best_ask == Decimal("0.95")


def test_tick_size_change_is_recorded_and_price_change_quote_is_used():
    books = {}
    assert process_market_message(
        {
            "event_type": "tick_size_change",
            "asset_id": "n",
            "new_tick_size": "0.001",
        },
        books,
    ) == {}
    assert books["n"].tick_size == Decimal("0.001")
    changed = process_market_message(
        {
            "event_type": "price_change",
            "price_changes": [
                {
                    "asset_id": "n",
                    "side": "SELL",
                    "price": "0.92",
                    "size": "2",
                    "best_ask": "0.92",
                }
            ],
        },
        books,
    )
    assert changed["n"] == Decimal("0.92")


def test_empty_quote_clears_stale_ask_without_resetting_engine_state():
    books = {}
    process_market_message(
        {
            "event_type": "book",
            "asset_id": "n",
            "bids": [],
            "asks": [{"price": "0.95", "size": "2"}],
        },
        books,
    )
    changed = process_market_message(
        {"event_type": "best_bid_ask", "asset_id": "n", "best_ask": "0"},
        books,
    )
    assert changed == {"n": None}
    assert books["n"].best_ask is None


def test_invalid_price_change_cannot_enter_local_book():
    books = {}
    changed = process_market_message(
        {
            "event_type": "price_change",
            "price_changes": [
                {"asset_id": "n", "side": "SELL", "price": "1.2", "size": "4"},
                {"asset_id": "n", "side": "SELL", "price": "-0.1", "size": "4"},
            ],
        },
        books,
    )
    assert changed == {"n": None}
    assert books["n"].best_ask is None


def test_paper_executor_walks_asks_and_applies_caps():
    executor = PaperExecutor(target_shares=Decimal("100"), per_market_budget=Decimal("100"), per_city_day_budget=Decimal("500"))
    fill = executor.execute(_spec(), [("0.90", "30"), ("0.92", "100")], city="X", idempotency_key="k1")
    assert fill.status == "filled"
    assert fill.filled_shares == Decimal("100")
    assert fill.notional > Decimal("0")
    assert fill.fee == taker_fee(Decimal("30"), Decimal("0.90"), Decimal("0.05")) + taker_fee(Decimal("70"), Decimal("0.92"), Decimal("0.05"))
    duplicate = executor.execute(_spec(), [("0.90", "100")], city="X", idempotency_key="k1")
    assert duplicate.status == "duplicate"


def test_paper_executor_city_budget_stops_after_five_markets():
    executor = PaperExecutor(target_shares=Decimal("100"), per_market_budget=Decimal("100"), per_city_day_budget=Decimal("100"))
    first = executor.execute(_spec("a"), [("1.00", "100")], city="X", idempotency_key="a")
    second = executor.execute(_spec("b"), [("1.00", "100")], city="X", idempotency_key="b")
    assert first.status == "filled"
    assert second.status == "skipped"


def test_paper_executor_uses_fee_exponent_and_rounds_fee():
    executor = PaperExecutor(
        target_shares=Decimal("10"),
        per_market_budget=Decimal("100"),
        per_city_day_budget=Decimal("100"),
    )
    fill = executor.execute(
        _spec("exp"),
        [("0.50", "10")],
        city="X",
        idempotency_key="exp",
        fee_rate=Decimal("0.05"),
        fee_exponent=Decimal("2"),
    )
    assert fill.filled_shares == Decimal("10")
    assert fill.fee == Decimal("0.03125")
