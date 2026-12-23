import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from payments_lakehouse.config import config_from_dict, load_config
from payments_lakehouse.generator import (
    TS_FMT,
    IssueRates,
    evolve_customers,
    make_customers,
    make_merchants,
    make_transactions,
    run_batch,
)

NOW = datetime(2026, 10, 30, 12, 0, tzinfo=timezone.utc)


def _parse(ts: str) -> datetime:
    return datetime.strptime(ts, TS_FMT).replace(tzinfo=timezone.utc)


def _fixtures(seed=7):
    rng = random.Random(seed)
    return rng, make_customers(50, rng, NOW - timedelta(days=100)), make_merchants(10, rng, NOW)


def test_generator_is_deterministic_with_seed():
    a = make_transactions(1, 200, *_fixtures()[1:], random.Random(1), NOW, 90, IssueRates())
    b = make_transactions(1, 200, *_fixtures()[1:], random.Random(1), NOW, 90, IssueRates())
    assert a == b


def test_injects_duplicates_and_status_updates():
    rng, customers, merchants = _fixtures()
    rates = IssueRates(exact_duplicate=0.2, status_update=0.2)
    records, stats = make_transactions(2, 500, customers, merchants, rng, NOW, 90, rates)
    ids = [r["txn_id"] for r in records]
    assert len(ids) == 500 + stats["exact_duplicate"] + stats["status_update"]
    assert len(set(ids)) == 500
    assert stats["exact_duplicate"] > 0 and stats["status_update"] > 0


def test_late_arrivals_are_older_than_batch_window():
    rng, customers, merchants = _fixtures()
    records, stats = make_transactions(3, 500, customers, merchants, rng, NOW, 90,
                                       IssueRates(late_arrival=0.3), backfill=False)
    late = [r for r in records if _parse(r["event_ts"]) < NOW - timedelta(days=3)]
    assert stats["late_arrival"] > 0
    assert len({r["txn_id"] for r in late}) == stats["late_arrival"]


def test_schema_drift_adds_channel_and_string_amount():
    rng, customers, merchants = _fixtures()
    records, _ = make_transactions(2, 100, customers, merchants, rng, NOW, 90, IssueRates(), drift=True)
    assert all("channel" in r for r in records)
    assert any(isinstance(r["amount"], str) for r in records)


def test_nulls_and_invalid_values_injected():
    rng, customers, merchants = _fixtures()
    rates = IssueRates(null_field=0.1, invalid_amount=0.1, unknown_currency=0.1)
    records, stats = make_transactions(2, 1000, customers, merchants, rng, NOW, 90, rates)
    assert stats["null_field"] > 0 and stats["invalid_amount"] > 0 and stats["unknown_currency"] > 0
    assert any(r["customer_id"] is None or r["amount"] is None or r["currency"] is None for r in records)


def test_evolve_customers_changes_and_adds():
    rng = random.Random(3)
    customers = make_customers(100, rng, NOW - timedelta(days=100))
    all_c, changed = evolve_customers(customers, rng, change_rate=0.2, new_count=5, as_of=NOW)
    assert len(all_c) == 105
    assert 5 < len(changed) <= 105
    assert all_c[-1]["customer_id"] == "C000105"


def test_run_batch_persists_state_and_writes_files(tmp_path):
    gen_cfg = {"customers": 20, "merchants": 5, "txns_per_batch": 50, "days_back": 10, "seed": 42,
               "drift_from_batch": 2}
    first = run_batch(str(tmp_path), gen_cfg, now=NOW)
    second = run_batch(str(tmp_path), gen_cfg, now=NOW + timedelta(days=1))
    assert (first["batch_id"], second["batch_id"]) == (1, 2)
    assert len(list((tmp_path / "transactions").glob("*.json"))) == 2
    assert len(list((tmp_path / "merchants").glob("*.csv"))) == 1
    drifted = [json.loads(line) for line in next((tmp_path / "transactions").glob("txn_batch_0002_*.json"))
               .read_text(encoding="utf-8").splitlines()]
    assert all("channel" in r for r in drifted)


def test_config_override_and_validation(tmp_path):
    raw = json.loads((Path(__file__).parents[1] / "conf" / "config.json").read_text(encoding="utf-8"))
    cfg = config_from_dict(raw, catalog_override="dev_cat")
    assert cfg.table("gold", "fact_payments") == "dev_cat.payments_gold.fact_payments"
    assert cfg.landing_root == "/Volumes/dev_cat/payments_landing/raw"
    with pytest.raises(ValueError):
        config_from_dict(raw, catalog_override="bad-name; DROP")
    path = tmp_path / "c.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    assert load_config(str(path)).catalog == "workspace"
