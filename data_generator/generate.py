"""Synthetic e-commerce data generator for the Snowflake medallion project.

Produces newline-delimited JSON (NDJSON) for four entities:
customers, products, orders, events.

Batch 1  -> initial history (~150 days).
Batch 2  -> incremental delta: new rows, UPDATED versions of existing rows
            (CDC-style), exact replays of batch-1 rows (at-least-once delivery),
            plus deliberately dirty rows.

Dirty data is injected on purpose so the Silver layer has real work to do
(dedup, cleaning, quarantine). Output is deterministic for a given
--seed and --as-of.

Usage:
    python -m data_generator.generate --batch 1 --out data/batch_1 --as-of "2026-01-01 00:00:00"
    python -m data_generator.generate --batch 2 --out data/batch_2 --as-of "2026-01-01 00:00:00"
"""
import argparse
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

FMT = "%Y-%m-%d %H:%M:%S"
COUNTRIES = ["IN", "US", "GB", "DE", "SG", "AE", "AU", "CA"]
CATEGORIES = ["electronics", "books", "home", "fashion", "sports", "beauty"]
FIRST = ["aarav", "maya", "liam", "emma", "noah", "zoya", "arjun", "olivia", "ethan", "isha", "kabir", "sofia"]
LAST = ["sharma", "patel", "smith", "khan", "garcia", "singh", "brown", "verma", "miller", "gupta", "lee", "rao"]
DEVICES = ["ios", "android", "web", "tablet"]
NEXT_STATUS = {"PLACED": "SHIPPED", "SHIPPED": "DELIVERED"}


def ts(dt):
    return dt.strftime(FMT)


def parse(s):
    return datetime.strptime(s, FMT)


def make_products(rng, n, as_of):
    rows = []
    for pid in range(1, n + 1):
        cat = rng.choice(CATEGORIES)
        rows.append({
            "product_id": pid,
            "name": f"{cat} item {pid}",
            "category": cat,
            "price": round(rng.uniform(5, 500), 2),
            "updated_at": ts(as_of - timedelta(days=150)),
        })
    return rows


def make_customers(rng, n, as_of, start_id, min_h, max_h):
    rows = []
    for cid in range(start_id, start_id + n):
        signup = as_of - timedelta(hours=rng.randint(min_h, max_h), minutes=rng.randint(0, 59))
        first, last = rng.choice(FIRST), rng.choice(LAST)
        rows.append({
            "customer_id": cid,
            "email": f"{first}.{last}{cid}@example.com",
            "first_name": first,
            "last_name": last,
            "country": rng.choice(COUNTRIES),
            "signup_date": signup.strftime("%Y-%m-%d"),
            "marketing_opt_in": rng.random() < 0.6,
            "updated_at": ts(signup),  # for original rows updated_at == signup time
        })
    return rows


def make_orders(rng, customers, products, start_id, as_of, min_h, max_h, per_customer):
    """Orders land in the window [as_of - max_h, as_of - min_h] and never before signup."""
    orders, oid = [], start_id
    hi = as_of - timedelta(hours=min_h)
    for c in customers:
        lo = max(parse(c["updated_at"]), as_of - timedelta(hours=max_h))
        if lo >= hi:
            continue
        span = int((hi - lo).total_seconds())
        for _ in range(per_customer(rng)):
            t = lo + timedelta(seconds=rng.randint(0, span))
            p = rng.choice(products)
            if (as_of - t).days >= 7:
                status = rng.choices(["DELIVERED", "RETURNED", "CANCELLED", "SHIPPED"], [80, 7, 8, 5])[0]
            else:
                status = rng.choices(["PLACED", "SHIPPED"], [60, 40])[0]
            updated = t if status == "PLACED" else min(hi, t + timedelta(hours=rng.randint(1, 96)))
            orders.append({
                "order_id": oid,
                "customer_id": c["customer_id"],
                "product_id": p["product_id"],
                "quantity": rng.randint(1, 4),
                "unit_price": p["price"],
                "status": status,
                "order_ts": ts(t),
                "updated_at": ts(updated),
            })
            oid += 1
    return orders


def _event(rng, cid, etype, pid, t):
    return {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "customer_id": cid,
        "event_type": etype,
        "product_id": pid,
        "event_ts": ts(t),
        "session_id": f"s-{rng.getrandbits(40):010x}",
        "device": rng.choice(DEVICES),
    }


def make_events(rng, orders, customers, n_products, as_of, min_h, max_h, noise):
    """Funnel events derived from orders (view -> cart -> purchase) plus browsing noise."""
    events = []
    for o in orders:
        t = parse(o["order_ts"])
        cid, pid = o["customer_id"], o["product_id"]
        events.append(_event(rng, cid, "product_view", pid, t - timedelta(minutes=rng.randint(10, 30))))
        events.append(_event(rng, cid, "add_to_cart", pid, t - timedelta(minutes=rng.randint(2, 9))))
        events.append(_event(rng, cid, "purchase", pid, t))
    hi = as_of - timedelta(hours=min_h)
    for c in customers:
        lo = max(parse(c["updated_at"]), as_of - timedelta(hours=max_h))
        if lo >= hi:
            continue
        span = int((hi - lo).total_seconds())
        for _ in range(rng.randint(*noise)):
            t = lo + timedelta(seconds=rng.randint(0, span))
            if rng.random() < 0.5:
                events.append(_event(rng, c["customer_id"], "page_view", None, t))
            else:
                events.append(_event(rng, c["customer_id"], "product_view", rng.randint(1, n_products), t))
    return events


# ---------------------------------------------------------------- dirty data

def _dirty_customer(rng, r):
    r = dict(r)
    m = rng.choice(["bad_email", "null_id", "messy_email"])
    if m == "bad_email":
        r["email"] = "not-an-email"
    elif m == "null_id":
        r["customer_id"] = None
    else:  # valid after cleaning: trimmed + lowercased in Silver
        r["email"] = f"  {r['email'].upper()} "
    return r


def _dirty_order(rng, r):
    r = dict(r)
    m = rng.choice(["neg_qty", "bad_status", "neg_price", "null_id"])
    if m == "neg_qty":
        r["quantity"] = -1
    elif m == "bad_status":
        r["status"] = "UNKNOWN"
    elif m == "neg_price":
        r["unit_price"] = -9.99
    else:
        r["order_id"] = None
    return r


def _dirty_event(rng, r):
    r = dict(r)
    if rng.random() < 0.5:
        r["event_type"] = "teleport"
    else:
        r["event_id"] = None
    return r


def _dirty_product(rng, r):
    r = dict(r)
    r["price"] = -1.0
    return r


DIRTY = {"customers": _dirty_customer, "orders": _dirty_order, "events": _dirty_event, "products": _dirty_product}


def finalize(rng, rows, dup_rate=0.01, dirty_rate=0.005, replay=None):
    """Add dirty rows, in-batch duplicates and (optionally) replays of earlier rows."""
    out = {}
    for entity, data in rows.items():
        data = list(data)
        if data:
            k = max(1, int(len(data) * dirty_rate))
            data += [DIRTY[entity](rng, r) for r in rng.sample(data, min(k, len(data)))]
            kd = max(1, int(len(data) * dup_rate))
            data += [dict(r) for r in rng.sample(data, min(kd, len(data)))]
        if replay and replay.get(entity):
            data += [dict(r) for r in replay[entity]]
        rng.shuffle(data)
        out[entity] = data
    return out


# ---------------------------------------------------------------- batches

def build_base(cfg, as_of):
    rng = random.Random(cfg.seed)
    products = make_products(rng, cfg.products, as_of)
    customers = make_customers(rng, cfg.customers, as_of, 1, 24, 150 * 24)
    orders = make_orders(rng, customers, products, 1, as_of, 24, 150 * 24,
                         lambda r: r.choices([0, 1, 2, 3, 5, 8], [25, 25, 20, 15, 10, 5])[0])
    events = make_events(rng, orders, customers, cfg.products, as_of, 24, 150 * 24, noise=(2, 12))
    return {"customers": customers, "products": products, "orders": orders, "events": events}


def build_batch1(cfg, as_of):
    base = build_base(cfg, as_of)
    return finalize(random.Random(cfg.seed + 100), base)


def build_batch2(cfg, as_of):
    base = build_base(cfg, as_of)
    rng = random.Random(cfg.seed + 1)
    customers, products, orders = base["customers"], base["products"], base["orders"]

    new_c = make_customers(rng, max(1, int(len(customers) * 0.03)), as_of,
                           max(c["customer_id"] for c in customers) + 1, 0, 23)
    all_c = customers + new_c

    # CDC-style updates: same key, newer updated_at
    upd_c = []
    for c in rng.sample(customers, int(len(customers) * 0.08)):
        u = dict(c)
        if rng.random() < 0.5:
            u["country"] = rng.choice(COUNTRIES)
        else:
            u["email"] = c["email"].replace("@", "+u@")
        u["updated_at"] = ts(as_of - timedelta(minutes=rng.randint(1, 1400)))
        upd_c.append(u)

    upd_p = []
    for p in rng.sample(products, max(1, len(products) // 10)):
        u = dict(p)
        u["price"] = round(p["price"] * rng.uniform(0.8, 1.2), 2)
        u["updated_at"] = ts(as_of - timedelta(minutes=rng.randint(1, 1400)))
        upd_p.append(u)

    upd_o = []
    cand = [o for o in orders if o["status"] in NEXT_STATUS]
    for o in rng.sample(cand, len(cand) // 2):
        u = dict(o)
        u["status"] = NEXT_STATUS[o["status"]]
        u["updated_at"] = ts(as_of - timedelta(minutes=rng.randint(1, 1400)))
        upd_o.append(u)

    new_o = make_orders(rng, all_c, products, max(o["order_id"] for o in orders) + 1, as_of, 0, 23,
                        lambda r: 1 if r.random() < 0.10 else 0)
    new_e = make_events(rng, new_o, all_c, len(products), as_of, 0, 23, noise=(0, 3))

    fresh = {"customers": new_c + upd_c, "products": upd_p, "orders": new_o + upd_o, "events": new_e}
    replay = {  # at-least-once delivery: previously sent rows re-sent unchanged
        "customers": rng.sample(customers, int(len(customers) * 0.03)),
        "orders": rng.sample(orders, int(len(orders) * 0.03)),
        "events": rng.sample(base["events"], int(len(base["events"]) * 0.03)),
    }
    return finalize(rng, fresh, replay=replay)


def write_batch(rows, out_dir, batch, chunk=25000):
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    written = []
    for entity, data in rows.items():
        for i in range(0, max(len(data), 1), chunk):
            path = out / f"{entity}_b{batch}_{i // chunk + 1:04d}.jsonl"
            with path.open("w", encoding="utf-8") as fh:
                for r in data[i:i + chunk]:
                    fh.write(json.dumps(r) + "\n")
            written.append(path)
    return written


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--batch", type=int, choices=[1, 2], required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--customers", type=int, default=2000)
    ap.add_argument("--products", type=int, default=60)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--as-of", default=None,
                    help="UTC 'YYYY-MM-DD HH:MM:SS' (default: now). Use the same value for both batches.")
    cfg = ap.parse_args()
    as_of = parse(cfg.as_of) if cfg.as_of else datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    rows = build_batch1(cfg, as_of) if cfg.batch == 1 else build_batch2(cfg, as_of)
    for p in write_batch(rows, cfg.out, cfg.batch):
        print(f"wrote {p}")
    print({k: len(v) for k, v in rows.items()})


if __name__ == "__main__":
    main()
