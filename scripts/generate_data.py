import pandas as pd
import random
from faker import Faker
from pathlib import Path

fake = Faker()

# -----------------------------
# Paths
# -----------------------------
BASE_DIR = Path(__file__).resolve().parent.parent

RAW_DIR = BASE_DIR / "data" / "raw"
RAW_DIR.mkdir(parents=True, exist_ok=True)

# -----------------------------
# Customers
# -----------------------------
num_customers = 100000

customers = []

for i in range(1, num_customers + 1):
    customers.append([
        i,
        fake.name(),
        fake.city(),
        fake.state()
    ])

customers_df = pd.DataFrame(
    customers,
    columns=[
        "customer_id",
        "customer_name",
        "city",
        "state"
    ]
)

customers_df.to_csv(
    RAW_DIR / "customers.csv",
    index=False
)

# -----------------------------
# Products
# -----------------------------
categories = [
    "Electronics",
    "Fashion",
    "Books",
    "Home",
    "Sports"
]

num_products = 10000

products = []

for i in range(1, num_products + 1):
    products.append([
        i,
        f"Product_{i}",
        random.choice(categories),
        round(random.uniform(100, 5000), 2)
    ])

products_df = pd.DataFrame(
    products,
    columns=[
        "product_id",
        "product_name",
        "category",
        "price"
    ]
)

products_df.to_csv(
    RAW_DIR / "products.csv",
    index=False
)

# -----------------------------
# Orders
# -----------------------------
num_orders = 2000000

orders = []

for i in range(1, num_orders + 1):

    customer_id = random.randint(1, num_customers)
    product_id = random.randint(1, num_products)

    quantity = random.randint(1, 10)

    orders.append([
        i,
        customer_id,
        product_id,
        quantity,
        fake.date_between(
            start_date="-2y",
            end_date="today"
        )
    ])

orders_df = pd.DataFrame(
    orders,
    columns=[
        "order_id",
        "customer_id",
        "product_id",
        "quantity",
        "order_date"
    ]
)

# -----------------------------
# Inject Bad Records
# -----------------------------

# Null customer_id
orders_df.loc[0:499, "customer_id"] = None
orders_df["customer_id"] = orders_df["customer_id"].astype("Int64")

# Null product_id
orders_df.loc[500:999, "product_id"] = None
orders_df["product_id"] = orders_df["product_id"].astype("Int64")

# Negative quantity
orders_df.loc[1000:1499, "quantity"] = -5

# Duplicate records
duplicates = orders_df.sample(
    n=1000,
    random_state=42
)

orders_df = pd.concat(
    [orders_df, duplicates],
    ignore_index=True
)

orders_df.to_csv(
    RAW_DIR / "orders.csv",
    index=False
)

print("Customers:", len(customers_df))
print("Products:", len(products_df))
print("Orders:", len(orders_df))
print("Files generated successfully!")