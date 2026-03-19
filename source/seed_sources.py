"""
Seed script for Swish Food Delivery case study.
Populates all source systems with realistic data:
- SQLite databases (locations, orders, order_items)
- CDC JSONL log (order status changes)
- Streaming CSV files (rider GPS pings)
- Excel files (brand campaigns, marketing events, menu manifests)
- Raw server access log file
- API cache (weather sample fallback)

Run once: python source/seed_sources.py
"""

import csv
import hashlib
import json
import os
import random
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

import openpyxl

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
SEED = 42
random.seed(SEED)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SOURCE_DIR = PROJECT_ROOT / "source"

INDIAN_CITIES = [
    ("Mumbai", "Maharashtra", "Western"),
    ("Delhi", "Delhi", "Northern"),
    ("Bangalore", "Karnataka", "Southern"),
    ("Hyderabad", "Telangana", "Southern"),
    ("Chennai", "Tamil Nadu", "Southern"),
    ("Pune", "Maharashtra", "Western"),
    ("Kolkata", "West Bengal", "Eastern"),
    ("Jaipur", "Rajasthan", "Northern"),
    ("Ahmedabad", "Gujarat", "Western"),
    ("Lucknow", "Uttar Pradesh", "Northern"),
]

ZONES = ["North", "South", "East", "West", "Central"]

FOOD_ITEMS = [
    ("Butter Chicken", "North Indian", 320, True),
    ("Paneer Tikka", "North Indian", 250, True),
    ("Masala Dosa", "South Indian", 150, True),
    ("Chicken Biryani", "Biryani", 280, False),
    ("Veg Biryani", "Biryani", 220, True),
    ("Margherita Pizza", "Pizza", 350, True),
    ("Chicken Burger", "Burger", 180, False),
    ("Veg Thali", "Thali", 200, True),
    ("Fish Curry", "Seafood", 300, False),
    ("Chole Bhature", "North Indian", 160, True),
    ("Idli Sambar", "South Indian", 120, True),
    ("Hakka Noodles", "Chinese", 190, True),
    ("Chicken Momos", "Chinese", 170, False),
    ("Gulab Jamun", "Dessert", 100, True),
    ("Rasgulla", "Dessert", 90, True),
    ("Cold Coffee", "Beverages", 130, True),
    ("Mango Lassi", "Beverages", 110, True),
    ("Tandoori Chicken", "North Indian", 350, False),
    ("Dal Makhani", "North Indian", 210, True),
    ("Pav Bhaji", "Street Food", 140, True),
]

PAYMENT_METHODS = ["upi", "credit_card", "debit_card", "wallet", "cash_on_delivery"]
ORDER_STATUSES = ["placed", "confirmed", "preparing", "out_for_delivery", "delivered", "cancelled"]

ENDPOINTS = [
    ("POST", "/api/v1/place_order"),
    ("POST", "/api/v1/payment"),
    ("GET", "/api/v1/track_order"),
    ("POST", "/api/v1/rate_order"),
    ("GET", "/api/v1/search_restaurants"),
    ("GET", "/api/v1/menu"),
    ("GET", "/health"),
    ("GET", "/api/v1/user/profile"),
    ("POST", "/api/v1/cart/add"),
    ("DELETE", "/api/v1/cart/remove"),
]

USER_AGENTS = [
    "SwishApp/3.2.1 Android/13",
    "SwishApp/3.2.0 Android/12",
    "SwishApp/3.1.9 iOS/17.2",
    "SwishApp/3.2.1 iOS/16.5",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Safari/17.2",
]

BRANDS = [
    "Coca-Cola", "Pepsi", "Dominos", "McDonalds", "KFC",
    "Burger King", "Subway", "Pizza Hut", "Starbucks", "Dunkin",
    "Haldirams", "Bikanervala", "Amul", "Mother Dairy", "Cadbury",
]

EVENT_NAMES = [
    ("HOLI_SPECIAL", "festival", 30),
    ("CHRISTMAS_COMBO", "festival", 25),
    ("NEW_YEAR_50_OFF", "new_year", 50),
    ("DIWALI_FEAST", "festival", 40),
    ("INDEPENDENCE_DAY_DEAL", "national", 20),
    ("REPUBLIC_DAY_OFFER", "national", 15),
    ("VALENTINES_DINNER", "seasonal", 20),
    ("SUMMER_COOL_DEALS", "seasonal", 25),
    ("MONSOON_MANIA", "seasonal", 35),
    ("WEEKEND_BINGE", "recurring", 15),
    ("MIDNIGHT_MUNCHIES", "recurring", 20),
    ("LUNCH_HOUR_RUSH", "recurring", 10),
    ("FIRST_ORDER_FREE", "acquisition", 100),
    ("REFER_AND_EARN", "acquisition", 50),
    ("SWISH_ANNIVERSARY", "company", 30),
]


# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------
def random_datetime(start: datetime, end: datetime) -> datetime:
    delta = end - start
    random_seconds = random.randint(0, int(delta.total_seconds()))
    return start + timedelta(seconds=random_seconds)


def random_ip() -> str:
    return f"{random.randint(10, 192)}.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}"


def random_latlon(city: str) -> tuple[float, float]:
    """Return approximate lat/lng for Indian cities."""
    city_coords = {
        "Mumbai": (19.076, 72.877),
        "Delhi": (28.613, 77.209),
        "Bangalore": (12.971, 77.594),
        "Hyderabad": (17.385, 78.486),
        "Chennai": (13.082, 80.270),
        "Pune": (18.520, 73.856),
        "Kolkata": (22.572, 88.363),
        "Jaipur": (26.912, 75.787),
        "Ahmedabad": (23.022, 72.571),
        "Lucknow": (26.846, 80.946),
    }
    lat, lng = city_coords.get(city, (20.0, 78.0))
    return (
        round(lat + random.uniform(-0.15, 0.15), 6),
        round(lng + random.uniform(-0.15, 0.15), 6),
    )


# ---------------------------------------------------------------------------
# 1. SQLite: swish_ops.db — locations table
# ---------------------------------------------------------------------------
def seed_ops_database():
    print("  [1/7] Creating swish_ops.db (locations)...")
    db_path = SOURCE_DIR / "databases" / "swish_ops.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(db_path))
    cur = conn.cursor()

    cur.execute("DROP TABLE IF EXISTS locations")
    cur.execute("""
        CREATE TABLE locations (
            location_id INTEGER PRIMARY KEY,
            city TEXT NOT NULL,
            zone TEXT NOT NULL,
            state TEXT NOT NULL,
            country TEXT DEFAULT 'India',
            pincode TEXT,
            latitude REAL,
            longitude REAL,
            is_active INTEGER DEFAULT 1,
            created_at TEXT,
            updated_at TEXT
        )
    """)

    now = datetime.now()
    rows = []
    loc_id = 1000
    for city, state, _ in INDIAN_CITIES:
        for zone in ZONES:
            for i in range(4):  # 4 locations per city-zone = 200 total
                lat, lng = random_latlon(city)
                pincode = str(random.randint(100000, 999999))
                created = random_datetime(now - timedelta(days=365), now - timedelta(days=30))
                updated = random_datetime(created, now)
                is_active = 1 if random.random() > 0.1 else 0
                rows.append((
                    loc_id, city, zone, state, "India", pincode,
                    lat, lng, is_active,
                    created.isoformat(), updated.isoformat()
                ))
                loc_id += 1

    cur.executemany(
        "INSERT INTO locations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    conn.commit()
    conn.close()
    print(f"    -> {len(rows)} locations inserted")


# ---------------------------------------------------------------------------
# 2. SQLite: swish_orders.db — orders + order_items tables
# ---------------------------------------------------------------------------
def seed_orders_database():
    print("  [2/7] Creating swish_orders.db (orders + order_items)...")
    db_path = SOURCE_DIR / "databases" / "swish_orders.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(db_path))
    cur = conn.cursor()

    cur.execute("DROP TABLE IF EXISTS order_items")
    cur.execute("DROP TABLE IF EXISTS orders")

    cur.execute("""
        CREATE TABLE orders (
            order_id TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            restaurant_id TEXT NOT NULL,
            location_id INTEGER,
            items_count INTEGER,
            subtotal REAL,
            tax REAL,
            delivery_fee REAL,
            total_amount REAL,
            payment_method TEXT,
            order_status TEXT,
            created_at TEXT,
            updated_at TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE order_items (
            item_id TEXT PRIMARY KEY,
            order_id TEXT NOT NULL,
            item_name TEXT NOT NULL,
            quantity INTEGER,
            unit_price REAL,
            total_price REAL,
            FOREIGN KEY (order_id) REFERENCES orders(order_id)
        )
    """)

    now = datetime.now()
    order_rows = []
    item_rows = []

    for i in range(5000):
        order_id = f"ORD-{100000 + i}"
        user_id = f"USR-{random.randint(1, 2000)}"
        restaurant_id = f"REST-{random.randint(100, 500)}"
        location_id = 1000 + random.randint(0, 199)

        # Pick random items for this order
        num_items = random.randint(1, 5)
        selected_items = random.sample(FOOD_ITEMS, min(num_items, len(FOOD_ITEMS)))
        subtotal = 0

        for j, (item_name, category, base_price, is_veg) in enumerate(selected_items):
            item_id = f"ITEM-{100000 + i}-{j}"
            quantity = random.randint(1, 3)
            unit_price = base_price + random.randint(-20, 50)
            total_price = unit_price * quantity
            subtotal += total_price
            item_rows.append((item_id, order_id, item_name, quantity, unit_price, total_price))

        tax = round(subtotal * 0.05, 2)
        delivery_fee = random.choice([0, 25, 30, 40, 50])
        total_amount = round(subtotal + tax + delivery_fee, 2)
        payment_method = random.choice(PAYMENT_METHODS)
        order_status = random.choice(ORDER_STATUSES)

        created_at = random_datetime(now - timedelta(days=90), now)
        updated_at = random_datetime(created_at, now)

        order_rows.append((
            order_id, user_id, restaurant_id, location_id,
            len(selected_items), round(subtotal, 2), tax, delivery_fee, total_amount,
            payment_method, order_status,
            created_at.isoformat(), updated_at.isoformat()
        ))

    cur.executemany(
        "INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        order_rows,
    )
    cur.executemany(
        "INSERT INTO order_items VALUES (?, ?, ?, ?, ?, ?)",
        item_rows,
    )

    # Create index on updated_at for incremental queries
    cur.execute("CREATE INDEX idx_orders_updated_at ON orders(updated_at)")

    conn.commit()
    conn.close()
    print(f"    -> {len(order_rows)} orders, {len(item_rows)} order_items inserted")


# ---------------------------------------------------------------------------
# 3. CDC JSONL log — order status changes
# ---------------------------------------------------------------------------
def seed_cdc_log():
    print("  [3/7] Creating order_changes.jsonl (CDC log)...")
    cdc_path = SOURCE_DIR / "cdc_log" / "order_changes.jsonl"
    cdc_path.parent.mkdir(parents=True, exist_ok=True)

    now = datetime.now()
    status_flow = ["placed", "confirmed", "preparing", "out_for_delivery", "delivered"]

    with open(cdc_path, "w") as f:
        change_id = 1
        for i in range(500):
            order_id = f"ORD-{100000 + random.randint(0, 4999)}"
            # Simulate 1-4 status transitions per order
            num_transitions = random.randint(1, 4)
            base_time = random_datetime(now - timedelta(days=30), now)

            for t in range(num_transitions):
                if t == 0:
                    old_status = "null"
                    new_status = "placed"
                    op = "I"
                else:
                    idx = min(t, len(status_flow) - 1)
                    old_status = status_flow[idx - 1]
                    # 10% chance of cancellation
                    if random.random() < 0.1:
                        new_status = "cancelled"
                        op = "U"
                    else:
                        new_status = status_flow[idx]
                        op = "U"

                changed_at = base_time + timedelta(minutes=t * random.randint(5, 30))

                record = {
                    "change_id": change_id,
                    "order_id": order_id,
                    "old_status": old_status,
                    "new_status": new_status,
                    "changed_at": changed_at.isoformat(),
                    "op": op,
                }
                f.write(json.dumps(record) + "\n")
                change_id += 1

                if new_status == "cancelled":
                    break

    print(f"    -> {change_id - 1} CDC events written")


# ---------------------------------------------------------------------------
# 4. Streaming CSV files — rider GPS pings
# ---------------------------------------------------------------------------
def seed_streaming_gps():
    print("  [4/7] Creating rider GPS CSV files (streaming)...")
    gps_dir = SOURCE_DIR / "streaming" / "rider_gps"
    gps_dir.mkdir(parents=True, exist_ok=True)

    now = datetime.now()
    base_time = now - timedelta(hours=1)
    total_pings = 0

    for file_idx in range(10):
        file_time = base_time + timedelta(minutes=file_idx * 5)
        filename = f"gps_{file_time.strftime('%Y%m%d_%H%M')}.csv"
        filepath = gps_dir / filename

        with open(filepath, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow([
                "rider_id", "order_id", "latitude", "longitude",
                "speed_kmh", "bearing", "accuracy_m", "battery_pct", "timestamp"
            ])

            num_pings = random.randint(80, 120)
            for _ in range(num_pings):
                rider_id = f"RIDER-{random.randint(1, 200)}"
                order_id = f"ORD-{100000 + random.randint(0, 4999)}"
                city = random.choice(INDIAN_CITIES)[0]
                lat, lng = random_latlon(city)
                speed = round(random.uniform(0, 60), 1)
                bearing = round(random.uniform(0, 360), 1)
                accuracy = round(random.uniform(3, 50), 1)
                battery = random.randint(5, 100)
                ts = random_datetime(file_time, file_time + timedelta(minutes=5))

                writer.writerow([
                    rider_id, order_id, lat, lng,
                    speed, bearing, accuracy, battery, ts.isoformat()
                ])
                total_pings += 1

    print(f"    -> 10 CSV files, {total_pings} GPS pings written")


# ---------------------------------------------------------------------------
# 5. Excel + images — menu uploads
# ---------------------------------------------------------------------------
def seed_menu_uploads():
    print("  [5/7] Creating menu upload files (Excel + placeholder images)...")
    menu_dir = SOURCE_DIR / "batch_files" / "menu_uploads"
    menu_dir.mkdir(parents=True, exist_ok=True)

    total_items = 0
    for rest_num in range(101, 111):  # 10 restaurants
        rest_id = f"restaurant_{rest_num}"
        rest_dir = menu_dir / rest_id / "images"
        rest_dir.mkdir(parents=True, exist_ok=True)

        # Create Excel manifest
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "menu_items"
        ws.append(["item_name", "description", "price", "category", "is_veg", "image_filename"])

        num_items = random.randint(8, 15)
        selected = random.sample(FOOD_ITEMS, min(num_items, len(FOOD_ITEMS)))

        for item_name, category, base_price, is_veg in selected:
            price = base_price + random.randint(-30, 50)
            img_name = item_name.lower().replace(" ", "_") + random.choice([".jpg", ".png", ".jpeg"])
            ws.append([
                item_name,
                f"Delicious {item_name} prepared fresh",
                price,
                category,
                "Yes" if is_veg else "No",
                img_name,
            ])

            # Create a small placeholder "image" file (just bytes for demo)
            img_path = rest_dir / img_name
            content = f"PLACEHOLDER_IMAGE:{rest_id}:{item_name}:{hashlib.md5(f'{rest_id}{item_name}'.encode()).hexdigest()}"
            img_path.write_text(content)
            total_items += 1

        manifest_path = menu_dir / rest_id / "menu_manifest.xlsx"
        wb.save(str(manifest_path))

    print(f"    -> 10 restaurants, {total_items} menu items + images created")


# ---------------------------------------------------------------------------
# 6. Excel files — brand campaigns + marketing events
# ---------------------------------------------------------------------------
def seed_excel_files():
    print("  [6/7] Creating Excel files (campaigns + events)...")
    excel_dir = SOURCE_DIR / "excel"
    excel_dir.mkdir(parents=True, exist_ok=True)

    now = datetime.now()

    # --- Brand Campaigns ---
    wb = openpyxl.Workbook()

    # Active campaigns sheet
    ws_active = wb.active
    ws_active.title = "active_campaigns"
    ws_active.append([
        "campaign_id", "brand_name", "discount_pct", "start_date",
        "end_date", "target_cities", "budget_usd", "status"
    ])
    for i in range(15):
        brand = random.choice(BRANDS)
        discount = random.choice([10, 15, 20, 25, 30])
        start = now - timedelta(days=random.randint(0, 10))
        end = start + timedelta(days=random.randint(7, 45))
        cities = ", ".join(random.sample([c[0] for c in INDIAN_CITIES], random.randint(2, 5)))
        budget = random.randint(5000, 100000)
        ws_active.append([
            f"CAMP-{2000 + i}", brand, discount,
            start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d"),
            cities, budget, "active"
        ])

    # Historical campaigns sheet
    ws_hist = wb.create_sheet("historical")
    ws_hist.append([
        "campaign_id", "brand_name", "discount_pct", "start_date",
        "end_date", "target_cities", "budget_usd", "status"
    ])
    for i in range(50):
        brand = random.choice(BRANDS)
        discount = random.choice([10, 15, 20, 25, 30, 40, 50])
        start = now - timedelta(days=random.randint(60, 365))
        end = start + timedelta(days=random.randint(7, 30))
        cities = ", ".join(random.sample([c[0] for c in INDIAN_CITIES], random.randint(1, 4)))
        budget = random.randint(3000, 80000)
        status = random.choice(["completed", "expired", "cancelled"])
        ws_hist.append([
            f"CAMP-{1000 + i}", brand, discount,
            start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d"),
            cities, budget, status
        ])

    wb.save(str(excel_dir / "brand_campaigns.xlsx"))

    # --- Marketing Events ---
    wb2 = openpyxl.Workbook()
    ws_events = wb2.active
    ws_events.title = "all_events"
    ws_events.append([
        "event_id", "event_name", "event_type", "discount_percent",
        "start_date", "end_date", "target_cities", "budget", "created_by"
    ])

    creators = ["marketing_team", "growth_team", "partnerships", "regional_head"]
    for i, (name, etype, discount) in enumerate(EVENT_NAMES):
        start = now + timedelta(days=random.randint(-30, 60))
        end = start + timedelta(days=random.randint(1, 7))
        cities = ", ".join(random.sample([c[0] for c in INDIAN_CITIES], random.randint(2, 6)))
        budget = random.randint(10000, 500000)
        ws_events.append([
            f"EVT-{3000 + i}", name, etype, discount,
            start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d"),
            cities, budget, random.choice(creators)
        ])

    # Add a few more events to reach ~30
    for i in range(15):
        name = f"FLASH_SALE_{random.randint(1, 99)}"
        start = now + timedelta(days=random.randint(-15, 30))
        end = start + timedelta(days=random.randint(1, 3))
        cities = ", ".join(random.sample([c[0] for c in INDIAN_CITIES], random.randint(1, 3)))
        ws_events.append([
            f"EVT-{3100 + i}", name, "flash_sale", random.randint(10, 60),
            start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d"),
            cities, random.randint(5000, 50000), random.choice(creators)
        ])

    wb2.save(str(excel_dir / "marketing_events.xlsx"))
    print("    -> brand_campaigns.xlsx (15 active + 50 historical), marketing_events.xlsx (30 events)")


# ---------------------------------------------------------------------------
# 7. Server access log
# ---------------------------------------------------------------------------
def seed_server_logs():
    print("  [7/7] Creating server_access.log...")
    log_path = SOURCE_DIR / "logs" / "server_access.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)

    now = datetime.now()

    with open(log_path, "w") as f:
        for i in range(5000):
            ip = random_ip()
            user = f"user_{random.randint(1, 2000)}" if random.random() > 0.3 else "-"
            ts = random_datetime(now - timedelta(days=7), now)
            ts_str = ts.strftime("%d/%b/%Y:%H:%M:%S +0530")
            method, endpoint = random.choice(ENDPOINTS)

            # Weighted status codes: mostly 200, some errors
            r = random.random()
            if r < 0.75:
                status = 200
            elif r < 0.82:
                status = 201
            elif r < 0.88:
                status = 400
            elif r < 0.92:
                status = 401
            elif r < 0.95:
                status = 404
            elif r < 0.98:
                status = 500
            else:
                status = 503

            response_bytes = random.randint(100, 15000)
            referrer = random.choice([
                "https://swish.app/cart",
                "https://swish.app/restaurants",
                "https://swish.app/track",
                "-",
            ])
            user_agent = random.choice(USER_AGENTS)
            latency_ms = random.randint(5, 2000) if status < 500 else random.randint(500, 10000)

            line = (
                f'{ip} - {user} [{ts_str}] '
                f'"{method} {endpoint} HTTP/1.1" {status} {response_bytes} '
                f'"{referrer}" "{user_agent}" {latency_ms}\n'
            )
            f.write(line)

    print("    -> 5000 log lines written")


# ---------------------------------------------------------------------------
# 8. Weather API cache (fallback sample)
# ---------------------------------------------------------------------------
def seed_api_cache():
    cache_dir = SOURCE_DIR / "api_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)

    cities_data = []
    for city, state, region in INDIAN_CITIES[:8]:
        lat, lng = random_latlon(city)
        cities_data.append({
            "city": city,
            "state": state,
            "latitude": lat,
            "longitude": lng,
            "temperature_c": round(random.uniform(18, 42), 1),
            "feels_like_c": round(random.uniform(20, 45), 1),
            "humidity_pct": random.randint(30, 95),
            "wind_speed_kmh": round(random.uniform(2, 30), 1),
            "rain_probability": round(random.uniform(0, 1), 2),
            "weather_condition": random.choice([
                "Clear", "Partly Cloudy", "Cloudy", "Light Rain",
                "Heavy Rain", "Thunderstorm", "Haze", "Fog"
            ]),
            "recorded_at": datetime.now().isoformat(),
        })

    sample = {"source": "cached_sample", "data": cities_data}
    cache_path = cache_dir / "weather_sample.json"
    cache_path.write_text(json.dumps(sample, indent=2))
    print("    -> Weather API cache sample created")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    print("=" * 60)
    print("  SWISH FOOD DELIVERY — Source Data Seeder")
    print("=" * 60)
    print()

    seed_ops_database()
    seed_orders_database()
    seed_cdc_log()
    seed_streaming_gps()
    seed_menu_uploads()
    seed_excel_files()
    seed_server_logs()
    seed_api_cache()

    print()
    print("=" * 60)
    print("  All source data created successfully!")
    print(f"  Location: {SOURCE_DIR}")
    print("=" * 60)


if __name__ == "__main__":
    main()
