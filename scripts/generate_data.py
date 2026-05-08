"""
generate_data.py
----------------
يولّد بيانات مبيعات E-Commerce وهمية وواقعية
ويحفظها في /data/raw/ كـ CSV
"""

import pandas as pd
import numpy as np
import random
import os
from datetime import datetime, timedelta

# ─── إعدادات ────────────────────────────────────
SEED = 42
random.seed(SEED)
np.random.seed(SEED)

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")
os.makedirs(OUTPUT_DIR, exist_ok=True)

# ─── بيانات المنتجات ────────────────────────────
PRODUCTS = [
    {"name": "Laptop Pro 15",       "category": "Electronics", "price": 1200},
    {"name": "Wireless Headphones", "category": "Electronics", "price": 150},
    {"name": "Smart Watch",         "category": "Electronics", "price": 250},
    {"name": "Running Shoes",       "category": "Clothing",    "price": 80},
    {"name": "Winter Jacket",       "category": "Clothing",    "price": 120},
    {"name": "Yoga Mat",            "category": "Sports",      "price": 45},
    {"name": "Protein Powder",      "category": "Health",      "price": 55},
    {"name": "Coffee Maker",        "category": "Home",        "price": 90},
    {"name": "Desk Lamp",           "category": "Home",        "price": 35},
    {"name": "Python Book",         "category": "Books",       "price": 40},
    {"name": "Data Science Book",   "category": "Books",       "price": 45},
    {"name": "Gaming Mouse",        "category": "Electronics", "price": 65},
    {"name": "Office Chair",        "category": "Home",        "price": 300},
    {"name": "Backpack",            "category": "Clothing",    "price": 70},
    {"name": "Water Bottle",        "category": "Sports",      "price": 25},
]

CITIES = [
    "Cairo", "Alexandria", "Giza", "Luxor",
    "Aswan", "Mansoura", "Tanta", "Port Said"
]

PAYMENT_METHODS = ["Credit Card", "Debit Card", "Cash on Delivery", "Wallet"]

def generate_sales(days: int = 30, records_per_day: int = 200) -> pd.DataFrame:
    """يولّد بيانات مبيعات يومية"""
    rows = []
    start_date = datetime.now() - timedelta(days=days)

    for day in range(days):
        current_date = start_date + timedelta(days=day)
        # بيع أكتر في weekend
        multiplier = 1.4 if current_date.weekday() >= 4 else 1.0
        daily_count = int(records_per_day * multiplier)

        for _ in range(daily_count):
            product = random.choice(PRODUCTS)
            quantity = random.randint(1, 5)
            discount = round(random.choice([0, 0, 0, 5, 10, 15]) / 100, 2)
            unit_price = product["price"]
            total = round(unit_price * quantity * (1 - discount), 2)

            # حقن بعض الأخطاء والـ nulls للتنظيف
            city = random.choice(CITIES) if random.random() > 0.03 else None
            total = total if random.random() > 0.02 else -total  # قيم سالبة خاطئة

            rows.append({
                "order_id":       f"ORD-{day:04d}-{len(rows):06d}",
                "customer_id":    f"CUST-{random.randint(1000, 9999)}",
                "product_name":   product["name"],
                "category":       product["category"],
                "quantity":       quantity,
                "unit_price":     unit_price,
                "discount_pct":   discount,
                "total_amount":   total,
                "city":           city,
                "payment_method": random.choice(PAYMENT_METHODS),
                "sale_date":      current_date.strftime("%Y-%m-%d"),
                "sale_time":      f"{random.randint(8,23):02d}:{random.randint(0,59):02d}",
                "status":         random.choice(["Completed", "Completed", "Completed", "Returned", "Pending"]),
            })

    df = pd.DataFrame(rows)
    return df


def generate_customers(n: int = 500) -> pd.DataFrame:
    """يولّد بيانات عملاء"""
    rows = []
    for i in range(1000, 1000 + n):
        rows.append({
            "customer_id":   f"CUST-{i}",
            "name":          f"Customer_{i}",
            "email":         f"customer{i}@example.com",
            "city":          random.choice(CITIES),
            "age":           random.randint(18, 65),
            "joined_date":   (datetime.now() - timedelta(days=random.randint(30, 730))).strftime("%Y-%m-%d"),
            "loyalty_tier":  random.choice(["Bronze", "Silver", "Gold", "Platinum"]),
        })
    return pd.DataFrame(rows)


if __name__ == "__main__":
    print("⚙️  Generating sample data...")

    # مبيعات
    sales_df = generate_sales(days=30, records_per_day=200)
    sales_path = os.path.join(OUTPUT_DIR, "sales_data.csv")
    sales_df.to_csv(sales_path, index=False)
    print(f"✅ Sales data: {len(sales_df):,} records → {sales_path}")

    # عملاء
    customers_df = generate_customers(n=500)
    customers_path = os.path.join(OUTPUT_DIR, "customers.csv")
    customers_df.to_csv(customers_path, index=False)
    print(f"✅ Customers data: {len(customers_df):,} records → {customers_path}")

    print("\n📊 Sample sales data:")
    print(sales_df.head(3).to_string())
