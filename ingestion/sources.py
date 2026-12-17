"""Multi-source retail data generators simulating POS, ERP, eCommerce, and Other Sources."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import random
import uuid

STORES = [
    {"store_id": "STR-001", "store_name": "NYC Fifth Ave Flagship", "region": "Northeast", "format": "Flagship"},
    {"store_id": "STR-002", "store_name": "Chicago Michigan Ave", "region": "Midwest", "format": "Urban"},
    {"store_id": "STR-003", "store_name": "SF Union Square", "region": "West", "format": "Flagship"},
    {"store_id": "STR-004", "store_name": "Austin Domain", "region": "South", "format": "Lifestyle"},
    {"store_id": "STR-005", "store_name": "Seattle Downtown", "region": "West", "format": "Urban"},
]

CATALOG = [
    {"sku": "SKU-1001", "product_name": "AeroRun Pro Sneakers", "category": "Footwear", "brand": "Veloce", "list_price": 149.00, "unit_cost": 58.00},
    {"sku": "SKU-1002", "product_name": "Merino Tech Quarter-Zip", "category": "Apparel", "brand": "NordPeak", "list_price": 118.00, "unit_cost": 42.50},
    {"sku": "SKU-1003", "product_name": "Urban Commuter Backpack 24L", "category": "Accessories", "brand": "CarryLab", "list_price": 135.00, "unit_cost": 46.00},
    {"sku": "SKU-1004", "product_name": "Apex Smartwatch Series 4", "category": "Electronics", "brand": "PulseTech", "list_price": 299.00, "unit_cost": 148.00},
    {"sku": "SKU-1005", "product_name": "HydroShield Rain Shell", "category": "Outerwear", "brand": "NordPeak", "list_price": 210.00, "unit_cost": 79.00},
    {"sku": "SKU-1006", "product_name": "FlexWeave Training Shorts", "category": "Apparel", "brand": "Veloce", "list_price": 64.00, "unit_cost": 21.00},
    {"sku": "SKU-1007", "product_name": "Studio ANC Wireless Earbuds", "category": "Electronics", "brand": "PulseTech", "list_price": 179.00, "unit_cost": 74.00},
    {"sku": "SKU-1008", "product_name": "Minimalist Leather Cardholder", "category": "Accessories", "brand": "CarryLab", "list_price": 55.00, "unit_cost": 16.50},
    {"sku": "SKU-1009", "product_name": "TrailGrip GTX Hiking Boot", "category": "Footwear", "brand": "NordPeak", "list_price": 185.00, "unit_cost": 72.00},
    {"sku": "SKU-1010", "product_name": "Thermal Insulated Bottle 32oz", "category": "Accessories", "brand": "CarryLab", "list_price": 38.00, "unit_cost": 11.00},
]

PAYMENT_METHODS = ["Card", "Apple Pay", "Google Pay", "Cash", "Gift Card"]
ECOM_CHANNELS = ["Organic Search", "Paid Search", "Email Campaign", "Social Ads", "Direct"]
LOYALTY_TIERS = ["Bronze", "Silver", "Gold", "Platinum"]


def generate_pos_transactions(count: int = 250, seed: int = 42, days_back: int = 30) -> list[dict]:
    """Generate near real-time Point-of-Sale store transactions."""
    rng = random.Random(seed)
    now = datetime.now(timezone.utc)
    rows: list[dict] = []

    for i in range(count):
        store = rng.choice(STORES)
        item = rng.choice(CATALOG)
        qty = rng.choices([1, 2, 3, 4], weights=[0.65, 0.22, 0.09, 0.04])[0]
        discount_pct = rng.choices([0.0, 0.05, 0.10, 0.15, 0.25], weights=[0.55, 0.15, 0.15, 0.10, 0.05])[0]
        tx_time = now - timedelta(
            days=rng.randint(0, days_back - 1),
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
        )
        unit_price = item["list_price"]
        gross = round(unit_price * qty, 2)
        discount_amt = round(gross * discount_pct, 2)
        net_amount = round(gross - discount_amt, 2)

        rows.append({
            "transaction_id": f"POS-{tx_time.strftime('%Y%m%d')}-{10000 + i}",
            "store_id": store["store_id"],
            "store_name": store["store_name"],
            "region": store["region"],
            "register_id": f"REG-{rng.randint(1, 6):02d}",
            "sku": item["sku"],
            "customer_id": f"CUST-{rng.randint(1001, 1180)}",
            "quantity": qty,
            "unit_price": unit_price,
            "discount_amount": discount_amt,
            "net_amount": net_amount,
            "payment_method": rng.choice(PAYMENT_METHODS),
            "transaction_ts": tx_time.isoformat(),
        })
    return rows


def generate_erp_inventory(seed: int = 42) -> list[dict]:
    """Generate ERP product master, supplier costs, and warehouse stock levels."""
    rng = random.Random(seed)
    now = datetime.now(timezone.utc).isoformat()
    rows: list[dict] = []

    for item in CATALOG:
        for store in STORES:
            stock_on_hand = rng.randint(4, 140)
            reorder_point = rng.randint(18, 35)
            rows.append({
                "erp_record_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{item['sku']}-{store['store_id']}")),
                "sku": item["sku"],
                "product_name": item["product_name"],
                "category": item["category"],
                "brand": item["brand"],
                "store_id": store["store_id"],
                "unit_cost": item["unit_cost"],
                "list_price": item["list_price"],
                "stock_on_hand": stock_on_hand,
                "reorder_point": reorder_point,
                "supplier_id": f"SUP-{rng.randint(10, 25)}",
                "lead_time_days": rng.randint(3, 14),
                "snapshot_ts": now,
            })
    return rows


def generate_ecommerce_orders(count: int = 180, seed: int = 42, days_back: int = 30) -> list[dict]:
    """Generate eCommerce storefront orders and attribution metadata."""
    rng = random.Random(seed + 1)
    now = datetime.now(timezone.utc)
    rows: list[dict] = []

    for i in range(count):
        item = rng.choice(CATALOG)
        qty = rng.choices([1, 2, 3], weights=[0.70, 0.22, 0.08])[0]
        discount_pct = rng.choices([0.0, 0.10, 0.15, 0.20], weights=[0.45, 0.25, 0.20, 0.10])[0]
        order_time = now - timedelta(
            days=rng.randint(0, days_back - 1),
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
        )
        gross = round(item["list_price"] * qty, 2)
        discount_amt = round(gross * discount_pct, 2)
        shipping_fee = 0.0 if (gross - discount_amt) >= 100 else 9.95

        rows.append({
            "order_id": f"WEB-{order_time.strftime('%Y%m%d')}-{20000 + i}",
            "session_id": f"SESS-{rng.randint(100000, 999999)}",
            "sku": item["sku"],
            "customer_id": f"CUST-{rng.randint(1001, 1180)}",
            "quantity": qty,
            "unit_price": item["list_price"],
            "discount_amount": discount_amt,
            "shipping_fee": shipping_fee,
            "net_amount": round(gross - discount_amt, 2),
            "acquisition_channel": rng.choice(ECOM_CHANNELS),
            "fulfillment_status": rng.choices(["Delivered", "Shipped", "Processing"], weights=[0.75, 0.18, 0.07])[0],
            "region": rng.choice(["Northeast", "Midwest", "West", "South"]),
            "order_ts": order_time.isoformat(),
        })
    return rows


def generate_other_sources(seed: int = 42) -> list[dict]:
    """Generate Other Sources: CRM loyalty tiers, returns, and campaign engagement."""
    rng = random.Random(seed + 2)
    now = datetime.now(timezone.utc).isoformat()
    rows: list[dict] = []

    for cust_num in range(1001, 1181):
        tier = rng.choices(LOYALTY_TIERS, weights=[0.42, 0.30, 0.18, 0.10])[0]
        rows.append({
            "customer_id": f"CUST-{cust_num}",
            "loyalty_tier": tier,
            "lifetime_points": rng.randint(150, 12500),
            "email_opt_in": rng.random() > 0.22,
            "preferred_channel": rng.choice(["Omnichannel", "In-Store", "Online"]),
            "return_rate_pct": round(rng.uniform(0.0, 12.0), 2),
            "updated_ts": now,
        })
    return rows
