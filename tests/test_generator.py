from argparse import Namespace
from datetime import datetime

from data_generator import generate as g

CFG = Namespace(customers=200, products=20, seed=7)
AS_OF = datetime(2026, 1, 1, 12, 0, 0)


def test_deterministic():
    assert g.build_batch1(CFG, AS_OF) == g.build_batch1(CFG, AS_OF)


def test_batch1_contains_dirty_and_duplicate_rows():
    b1 = g.build_batch1(CFG, AS_OF)
    assert any(c["customer_id"] is None or c["email"] != c["email"].strip().lower() or "@" not in c["email"].replace("not-an-email", "")
               for c in b1["customers"]), "expected at least one dirty customer row"
    ids = [o["order_id"] for o in b1["orders"] if o["order_id"] is not None]
    assert len(ids) != len(set(ids)), "expected injected duplicate orders"


def test_batch2_has_newer_versions_of_existing_customers():
    b1 = g.build_batch1(CFG, AS_OF)
    b2 = g.build_batch2(CFG, AS_OF)
    first_seen = {}
    for c in b1["customers"]:
        if c["customer_id"] is not None:
            first_seen[c["customer_id"]] = min(first_seen.get(c["customer_id"], c["updated_at"]), c["updated_at"])
    updated = [c for c in b2["customers"]
               if c["customer_id"] in first_seen and c["updated_at"] > first_seen[c["customer_id"]]]
    assert updated, "batch 2 should contain newer versions of batch-1 customers"


def test_batch2_adds_new_customers():
    b1 = g.build_batch1(CFG, AS_OF)
    b2 = g.build_batch2(CFG, AS_OF)
    max1 = max(c["customer_id"] for c in b1["customers"] if c["customer_id"] is not None)
    assert any(c["customer_id"] and c["customer_id"] > max1 for c in b2["customers"])


def test_orders_never_precede_signup():
    b = g.build_base(CFG, AS_OF)
    signup = {c["customer_id"]: c["updated_at"] for c in b["customers"]}
    assert all(o["order_ts"] >= signup[o["customer_id"]] for o in b["orders"])
