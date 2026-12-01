import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

random.seed(42)  # same data every run, so your results are reproducible
OUT = Path("csv_files")
OUT.mkdir(exist_ok=True)

START_YEAR = 2023
END_YEAR = 2025
START = datetime(START_YEAR, 1, 1)
DAYS = (datetime(END_YEAR + 1, 1, 1) - START).days  

N_CUSTOMERS = 1000
N_RESTAURANTS = 80
N_ORDERS = 7500

# ---------- Reference data ----------
CITIES = [
    ("Bengaluru", "Karnataka"), ("Mumbai", "Maharashtra"), ("Delhi", "Delhi"),
    ("Chennai", "Tamil Nadu"), ("Hyderabad", "Telangana"), ("Pune", "Maharashtra"),
    ("Kolkata", "West Bengal"), ("Ahmedabad", "Gujarat"),
]
CUISINES = ["North Indian", "South Indian", "Chinese", "Italian",
            "Fast Food", "Biryani", "Desserts"]
MENU = {
    "Paneer Butter Masala": 260, "Masala Dosa": 120, "Veg Fried Rice": 180,
    "Margherita Pizza": 320, "Chicken Burger": 210, "Chicken Biryani": 280,
    "Gulab Jamun": 90, "Idli Sambar": 80, "Hakka Noodles": 190,
    "Pasta Alfredo": 300,
}


def random_date():
    return START + timedelta(days=random.randint(0, DAYS - 1))


# ---------- Step 1: clean data ----------
def make_customers(n):
    rows = []
    for i in range(1, n + 1):
        city, state = random.choice(CITIES)
        rows.append({"customer_id": f"C{i:04d}", "customer_name": f"Customer {i}",
                     "city": city, "state": state})
    return pd.DataFrame(rows)


def make_restaurants(n):
    rows = []
    for i in range(1, n + 1):
        rows.append({"restaurant_id": f"R{i:03d}", "restaurant_name": f"Restaurant {i}",
                     "cuisine_type": random.choice(CUISINES),
                     "city": random.choice(CITIES)[0]})
    return pd.DataFrame(rows)


def make_orders_and_items(customers, restaurants, n):
    customer_ids = customers["customer_id"].tolist()
    restaurant_ids = restaurants["restaurant_id"].tolist()
    orders, items = [], []
    item_id = 1
    for i in range(1, n + 1):
        oid = f"O{i:05d}"
        status = random.choices(["Delivered", "Cancelled"], weights=[85, 15])[0]
        orders.append({
            "order_id": oid,
            "customer_id": random.choice(customer_ids),
            "restaurant_id": random.choice(restaurant_ids),
            "order_date": random_date().strftime("%Y-%m-%d"),
            "order_status": status,
        })
        fee = random.choice([20, 30, 40, 50])  
        for name in random.sample(list(MENU), random.randint(1, 4)):
            items.append({
                "order_id": oid, "item_id": f"I{item_id:06d}", "item_name": name,
                "quantity": random.randint(1, 4), "item_price": MENU[name],
                "delivery_fee": fee,
            })
            item_id += 1
    return pd.DataFrame(orders), pd.DataFrame(items)


# ---------- Step 2: make it dirty ----------
def pick(df, pct):
    """Random row positions covering pct% of the dataframe."""
    return random.sample(range(len(df)), int(len(df) * pct / 100))


def make_dirty(customers, restaurants, orders, items):
    # Orders
    orders = orders.astype("object")
    fmts = ["%d/%m/%Y", "%d-%b-%Y"]  
    for idx in pick(orders, 12):
        d = datetime.strptime(orders.at[idx, "order_date"], "%Y-%m-%d")
        orders.at[idx, "order_date"] = d.strftime(random.choice(fmts))
    for idx in pick(orders, 0.8):
        orders.at[idx, "order_id"] = None       
    for idx in pick(orders, 1.2):
        orders.at[idx, "customer_id"] = None    
    for idx in pick(orders, 0.6):
        orders.at[idx, "order_date"] = None     

    # Order items
    items = items.astype("object")
    for idx in pick(items, 0.3):
        items.at[idx, "quantity"] = random.choice([0, -1, -2])   
    for idx in pick(items, 0.3):
        items.at[idx, "item_price"] = -abs(items.at[idx, "item_price"])  
    for idx in pick(items, 0.2):
        items.at[idx, "item_price"] = "abc"    
    for idx in pick(items, 0.2):
        items.at[idx, "delivery_fee"] = None   
    for idx in pick(items, 0.2):
        items.at[idx, "item_name"] = None       

    # Customers and restaurants
    customers = customers.astype("object")
    for idx in pick(customers, 2.5):
        customers.at[idx, "city"] = None
    for idx in pick(customers, 1.5):
        customers.at[idx, "customer_name"] = None
    restaurants = restaurants.astype("object")
    for idx in pick(restaurants, 7):
        restaurants.at[idx, "cuisine_type"] = None

    # Duplicates: copy random rows and append them
    def add_dupes(df, pct):
        k = int(len(df) * pct / 100)
        return pd.concat([df, df.sample(k, random_state=1)], ignore_index=True)

    customers = add_dupes(customers, 2)
    restaurants = add_dupes(restaurants, 5)
    orders = add_dupes(orders, 2.5)
    items = add_dupes(items, 2)
    return customers, restaurants, orders, items

if __name__ == "__main__":
    customers = make_customers(N_CUSTOMERS)
    restaurants = make_restaurants(N_RESTAURANTS)
    orders, items = make_orders_and_items(customers, restaurants, N_ORDERS)
    customers, restaurants, orders, items = make_dirty(customers, restaurants, orders, items)

    customers.to_csv(OUT / "customers.csv", index=False)
    restaurants.to_csv(OUT / "restaurants.csv", index=False)
    orders.to_csv(OUT / "orders.csv", index=False)
    items.to_csv(OUT / "order_items.csv", index=False)

    for name, df in [("customers", customers), ("restaurants", restaurants),
                     ("orders", orders), ("order_items", items)]:
        print(f"{name}.csv: {len(df)} rows")