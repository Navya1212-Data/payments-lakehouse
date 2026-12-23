"""Synthetic multi-currency payments generator with deliberate data-quality issues.

Issues injected on purpose (to be handled downstream):
  exact duplicates, later status updates (CDC-style re-sends), NULL keys/amounts,
  invalid amounts, unknown currencies, cosmetic noise (case/whitespace),
  late-arriving events, and schema drift (new `channel` field + `amount` sent as string).
Pure Python (stdlib only) so it runs on serverless and in CI without Spark.
"""

from __future__ import annotations

import csv
import json
import os
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

TS_FMT = "%Y-%m-%dT%H:%M:%SZ"
CURRENCY_WEIGHTS = {
    "USD": 0.34, "EUR": 0.20, "GBP": 0.12, "INR": 0.12, "JPY": 0.05,
    "SGD": 0.05, "AUD": 0.04, "CAD": 0.05, "CHF": 0.03,
}
# Rough local units per 1 USD -- only used to make amounts look realistic per currency.
LOCAL_PER_USD = {
    "USD": 1.0, "EUR": 0.9, "GBP": 0.75, "INR": 95.0, "JPY": 150.0,
    "SGD": 1.3, "AUD": 1.5, "CAD": 1.4, "CHF": 0.8,
}
COUNTRY_CCY = {
    "US": "USD", "DE": "EUR", "FR": "EUR", "GB": "GBP", "IN": "INR",
    "JP": "JPY", "SG": "SGD", "AU": "AUD", "CA": "CAD", "CH": "CHF",
}
SEGMENTS = ["RETAIL", "SME", "CORPORATE"]
RISK_TIERS = ["LOW", "MEDIUM", "HIGH"]
PAYMENT_METHODS = ["CARD", "BANK_TRANSFER", "WALLET", "SEPA", "UPI"]
CHANNELS = ["MOBILE", "WEB", "POS", "API"]
MCC = {"5411": "Grocery", "5812": "Dining", "4111": "Transit", "5732": "Electronics",
       "4900": "Utilities", "7011": "Hotels", "5999": "Retail"}
FIRST = ["Aarav", "Emma", "Liam", "Priya", "Noah", "Mia", "Kenji", "Sofia", "Lucas", "Ananya",
         "Oliver", "Chloe", "Ravi", "Hannah", "Mateo", "Yuki", "Ethan", "Zara", "Arjun", "Lena"]
LAST = ["Sharma", "Smith", "Müller", "Tanaka", "Brown", "Rossi", "Patel", "Martin", "Lee", "Wilson",
        "Dubois", "Kumar", "Garcia", "Schmidt", "Nguyen", "Taylor", "Iyer", "Fischer", "Chen", "Clark"]
MERCHANT_PREFIX = ["Blue", "Prime", "Urban", "Nova", "Metro", "Green", "Swift", "Royal"]

CUSTOMER_FIELDS = ["customer_id", "full_name", "email", "country", "segment", "risk_tier", "updated_at"]
MERCHANT_FIELDS = ["merchant_id", "merchant_name", "mcc", "merchant_category", "merchant_country", "updated_at"]


def ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime(TS_FMT)


@dataclass(frozen=True)
class IssueRates:
    exact_duplicate: float = 0.03
    status_update: float = 0.05
    null_field: float = 0.02
    invalid_amount: float = 0.01
    unknown_currency: float = 0.01
    late_arrival: float = 0.04

    @classmethod
    def from_dict(cls, raw: dict[str, float] | None) -> IssueRates:
        return cls(**(raw or {}))


def make_customers(n: int, rng: random.Random, as_of: datetime, start_index: int = 1) -> list[dict[str, Any]]:
    customers = []
    for i in range(start_index, start_index + n):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        customers.append({
            "customer_id": f"C{i:06d}",
            "full_name": f"{first} {last}",
            "email": f"{first}.{last}{i}@example.com".lower(),
            "country": rng.choice(list(COUNTRY_CCY)),
            "segment": rng.choices(SEGMENTS, weights=[0.70, 0.22, 0.08])[0],
            "risk_tier": rng.choices(RISK_TIERS, weights=[0.70, 0.22, 0.08])[0],
            "updated_at": ts(as_of),
        })
    return customers


def make_merchants(n: int, rng: random.Random, as_of: datetime) -> list[dict[str, Any]]:
    merchants = []
    for i in range(1, n + 1):
        mcc = rng.choice(list(MCC))
        merchants.append({
            "merchant_id": f"M{i:05d}",
            "merchant_name": f"{rng.choice(MERCHANT_PREFIX)} {MCC[mcc]} {i}",
            "mcc": mcc,
            "merchant_category": MCC[mcc],
            "merchant_country": rng.choice(list(COUNTRY_CCY)),
            "updated_at": ts(as_of),
        })
    return merchants


def evolve_customers(
    customers: list[dict[str, Any]], rng: random.Random, change_rate: float, new_count: int, as_of: datetime
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Apply attribute changes (feeds SCD2) and add new customers. Returns (all, changed_or_new)."""
    all_customers, changed = [], []
    for cust in customers:
        if rng.random() >= change_rate:
            all_customers.append(cust)
            continue
        new = dict(cust)
        attr = rng.choice(["risk_tier", "segment", "country", "email"])
        if attr == "risk_tier":
            new["risk_tier"] = rng.choice([t for t in RISK_TIERS if t != cust["risk_tier"]])
        elif attr == "segment":
            new["segment"] = rng.choice([s for s in SEGMENTS if s != cust["segment"]])
        elif attr == "country":
            new["country"] = rng.choice([c for c in COUNTRY_CCY if c != cust["country"]])
        else:
            local, domain = cust["email"].split("@", 1)
            new["email"] = f"{local.split('+')[0]}+{rng.randint(1, 999)}@{domain}"
        new["updated_at"] = ts(as_of)
        all_customers.append(new)
        changed.append(new)
    next_index = max((int(c["customer_id"][1:]) for c in customers), default=0) + 1
    # New customers "signed up" 30 days ago so their recent transactions map to a valid SCD2 version.
    added = make_customers(new_count, rng, as_of - timedelta(days=30), next_index)
    return all_customers + added, changed + added


def _dirty_customer(cust: dict[str, Any], rng: random.Random) -> dict[str, Any]:
    out = dict(cust)
    if rng.random() < 0.05:
        out["country"] = f" {out['country'].lower()} "
    if rng.random() < 0.05:
        out["email"] = f"  {out['email'].upper()}"
    return out


def make_transactions(
    batch_id: int,
    n: int,
    customers: list[dict[str, Any]],
    merchants: list[dict[str, Any]],
    rng: random.Random,
    batch_ts: datetime,
    days_back: int,
    rates: IssueRates,
    drift: bool = False,
    backfill: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    stats = {k: 0 for k in ("null_field", "invalid_amount", "unknown_currency", "late_arrival",
                            "exact_duplicate", "status_update", "noisy_currency")}
    window_start = batch_ts - (timedelta(days=days_back) if backfill else timedelta(hours=24))
    window_seconds = (batch_ts - window_start).total_seconds()
    ccys, weights = list(CURRENCY_WEIGHTS), list(CURRENCY_WEIGHTS.values())
    records: list[dict[str, Any]] = []

    for i in range(n):
        cust, merch = rng.choice(customers), rng.choice(merchants)
        home_ccy = COUNTRY_CCY.get(cust["country"], "USD")
        currency = home_ccy if rng.random() < 0.7 else rng.choices(ccys, weights=weights)[0]
        usd_amount = rng.lognormvariate(3.6, 1.0)
        decimals = 0 if currency == "JPY" else 2
        amount: Any = round(usd_amount * LOCAL_PER_USD[currency], decimals)

        event_ts = window_start + timedelta(seconds=rng.uniform(0, window_seconds))
        if not backfill and rng.random() < rates.late_arrival:
            event_ts = window_start - timedelta(days=rng.uniform(3, 20))
            stats["late_arrival"] += 1

        rec: dict[str, Any] = {
            "txn_id": f"T{batch_id:04d}{i:07d}",
            "customer_id": cust["customer_id"],
            "merchant_id": merch["merchant_id"],
            "amount": amount,
            "currency": currency,
            "txn_type": rng.choices(["PURCHASE", "REFUND", "TRANSFER"], weights=[0.85, 0.05, 0.10])[0],
            "status": rng.choices(["SETTLED", "AUTHORIZED", "DECLINED"], weights=[0.82, 0.08, 0.10])[0],
            "payment_method": rng.choice(PAYMENT_METHODS),
            "event_ts": ts(event_ts),
            "updated_at": ts(event_ts + timedelta(seconds=rng.randint(0, 300))),
        }

        r = rng.random()
        if r < rates.null_field:
            rec[rng.choice(["amount", "currency", "customer_id"])] = None
            stats["null_field"] += 1
        elif r < rates.null_field + rates.invalid_amount:
            rec["amount"] = rng.choice([-abs(amount), 0, "N/A", "12,50"])
            stats["invalid_amount"] += 1
        elif r < rates.null_field + rates.invalid_amount + rates.unknown_currency:
            rec["currency"] = rng.choice(["XXX", "BTC", "EURO"])
            stats["unknown_currency"] += 1
        elif r < rates.null_field + rates.invalid_amount + rates.unknown_currency + 0.03:
            rec["currency"] = f" {currency.lower()} "  # fixable by cleansing
            stats["noisy_currency"] += 1

        if drift:  # schema drift: new column + amount type changes number -> string
            rec["channel"] = rng.choice(CHANNELS)
            if isinstance(rec["amount"], (int, float)):
                rec["amount"] = f"{rec['amount']:.2f}"
        records.append(rec)

    extras = []
    for rec in records:
        if rng.random() < rates.exact_duplicate:
            extras.append(dict(rec))
            stats["exact_duplicate"] += 1
        if rec["status"] in ("AUTHORIZED", "SETTLED") and rng.random() < rates.status_update:
            upd = dict(rec)
            upd["status"] = "SETTLED" if rec["status"] == "AUTHORIZED" else "REVERSED"
            prev = datetime.strptime(rec["updated_at"], TS_FMT).replace(tzinfo=timezone.utc)
            upd["updated_at"] = ts(prev + timedelta(hours=rng.randint(1, 6)))
            extras.append(upd)
            stats["status_update"] += 1

    records.extend(extras)
    rng.shuffle(records)  # newer versions may arrive before older ones
    return records, stats


def write_jsonl(path: str, records: list[dict[str, Any]]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def write_csv(path: str, records: list[dict[str, Any]], fields: list[str]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)


def _load_state(path: str) -> dict[str, Any]:
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    return {"batch_id": 0, "customers": [], "merchants": []}


def _save_state(path: str, state: dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(state, fh)


def run_batch(landing_root: str, gen_cfg: dict[str, Any], now: datetime | None = None) -> dict[str, Any]:
    """Generate one batch into the landing zone. State (customers/merchants/batch id) persists between runs."""
    state_path = os.path.join(landing_root, "_generator_state", "state.json")
    state = _load_state(state_path)
    batch_id = state["batch_id"] + 1
    seed = gen_cfg.get("seed")
    rng = random.Random(None if seed is None else int(seed) * 1000 + batch_id)
    now = (now or datetime.now(timezone.utc)).replace(microsecond=0)
    days_back = int(gen_cfg.get("days_back", 90))
    stamp = now.strftime("%Y%m%dT%H%M%S")

    if batch_id == 1:
        history_start = (now - timedelta(days=days_back + 1)).replace(hour=0, minute=0, second=0)
        customers = make_customers(int(gen_cfg.get("customers", 500)), rng, history_start)
        changed = customers
        merchants = make_merchants(int(gen_cfg.get("merchants", 80)), rng, history_start)
        write_csv(os.path.join(landing_root, "merchants", f"merchants_{stamp}.csv"), merchants, MERCHANT_FIELDS)
    else:
        customers, changed = evolve_customers(
            state["customers"], rng, float(gen_cfg.get("customer_change_rate", 0.05)),
            int(gen_cfg.get("new_customers_per_batch", 10)), now,
        )
        merchants = state["merchants"]

    txns, stats = make_transactions(
        batch_id=batch_id,
        n=int(gen_cfg.get("txns_per_batch", 5000)),
        customers=customers,
        merchants=merchants,
        rng=rng,
        batch_ts=now,
        days_back=days_back,
        rates=IssueRates.from_dict(gen_cfg.get("issue_rates")),
        drift=batch_id >= int(gen_cfg.get("drift_from_batch", 2)),
        backfill=batch_id == 1,
    )
    write_jsonl(os.path.join(landing_root, "transactions", f"txn_batch_{batch_id:04d}_{stamp}.json"), txns)
    write_csv(
        os.path.join(landing_root, "customers", f"customers_{batch_id:04d}_{stamp}.csv"),
        [_dirty_customer(c, rng) for c in changed],
        CUSTOMER_FIELDS,
    )
    _save_state(state_path, {"batch_id": batch_id, "customers": customers, "merchants": merchants})
    return {"batch_id": batch_id, "transactions": len(txns), "customer_changes": len(changed), **stats}
