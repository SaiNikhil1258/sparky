#!/usr/bin/env python3
"""
sql_practice.py - build a practice dataset for Spark SQL and run queries against it.

Setup (once):        pip install pyspark        (needs Java 17 installed)
Generate the data:   python sql_practice.py
Run one query:       python sql_practice.py sql "SELECT COUNT(*) FROM orders"
Run a .sql file:     python sql_practice.py run my_queries.sql
Run one question:    python sql_practice.py run spark_sql_practice.sql --only 4.7
Run a whole level:   python sql_practice.py run spark_sql_practice.sql --only 4

In a notebook (Jupyter, Colab, Databricks):
    from sql_practice import get_spark, load_views
    spark = get_spark(); load_views(spark)
    spark.sql("SELECT * FROM orders LIMIT 5").show()

Tables created (about 400,000 rows in total, fixed seeds so everyone gets the same data):
    customers         5,000    customer_id, customer_name, email, city, state, signup_date,
                               segment, is_active, referrer_id
    products            200    product_id, product_name, category, list_price, cost_price, launch_date
    employees           300    emp_id, emp_name, dept, manager_id, salary, hire_date
    orders           60,000    order_id, customer_id, order_ts, status, channel, discount_pct,
                               ship_date, delivery_date
    order_items    ~180,000    order_id, line_no, product_id, quantity, unit_price
    web_events     ~200,000    event_id, user_id, event_ts, event_type, page, device, properties (JSON)
    customer_updates 3,000     update_id, customer_id, new_city, new_segment, updated_at, op
    raw_signups       2,000    raw_id, full_name, signup_date_str, phone, amount_str, tags

The data is deliberately a bit dirty: NULLs, messy casing and whitespace, duplicate events,
orders pointing at customers that do not exist, mixed date formats, and so on.
Order data runs from 2024-01-01 to 2026-11-23 and web events from 2026-08-25 to 2026-11-23.
"""
import argparse
import calendar
import os
import re
import sys
from datetime import datetime

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from pyspark.sql import SparkSession, functions as F  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
DATA_DIR = os.path.join(HERE, "sql_practice_data")

N_CUSTOMERS = 5_000
N_PRODUCTS = 200
N_EMPLOYEES = 300
N_ORDERS = 60_000
N_SESSIONS = 25_000   # about 200k web events
N_UPDATES = 3_000
N_RAW = 2_000
PARTS = 4             # fixed partition count so the random data is identical on every machine
AS_OF = datetime(2026, 11, 23)

TABLES = ["customers", "products", "employees", "orders", "order_items",
          "web_events", "customer_updates", "raw_signups"]

FIRST = ["Aarav", "Vivaan", "Aditya", "Sai", "Arjun", "Ishaan", "Rohan", "Karan", "Ananya", "Diya",
         "Isha", "Meera", "Priya", "Kavya", "Neha", "Riya", "Sneha", "Tanvi", "Aisha", "Zoya"]
LAST = ["Sharma", "Reddy", "Patel", "Iyer", "Nair", "Gupta", "Singh", "Khan", "Das", "Mehta",
        "Rao", "Joshi", "Kulkarni", "Menon", "Bose"]
CITIES = [("Hyderabad", "Telangana"), ("Mumbai", "Maharashtra"), ("Pune", "Maharashtra"),
          ("Bengaluru", "Karnataka"), ("Chennai", "Tamil Nadu"), ("Delhi", "Delhi"),
          ("Kolkata", "West Bengal"), ("Ahmedabad", "Gujarat"), ("Jaipur", "Rajasthan"),
          ("Kochi", "Kerala")]
SEGMENTS = [("Bronze", 0.45), ("Silver", 0.30), ("Gold", 0.18), ("Platinum", 0.07)]
CATEGORIES = ["Electronics", "Home & Kitchen", "Books", "Fashion", "Beauty", "Sports", "Toys", "Grocery"]
DEPTS = ["Engineering", "Sales", "Marketing", "Finance", "HR", "Support", "Operations", "Data"]
STATUSES = [("delivered", 0.70), ("shipped", 0.08), ("pending", 0.05),
            ("cancelled", 0.07), ("returned", 0.06), ("refunded", 0.04)]
CHANNELS = [("web", 0.45), ("mobile_app", 0.35), ("store", 0.12), ("marketplace", 0.08)]
EVENT_TYPES = [("page_view", 0.70), ("add_to_cart", 0.12), ("checkout_start", 0.08),
               ("purchase", 0.05), ("login", 0.05)]
TAGS = ["vip", "newsletter", "mobile", "referral", "promo", "student", "corporate", "gift"]


# ----------------------------------------------------------------------------- helpers
def get_spark():
    return (SparkSession.builder.appName("sql_practice")
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def epoch(year, month, day):
    return calendar.timegm((year, month, day, 0, 0, 0))


def seconds_between(start, end):
    return int((end - start).total_seconds())


def with_rands(df, n, seed):
    """Add columns _r1.._rn holding independent seeded random numbers in [0, 1)."""
    for i in range(1, n + 1):
        df = df.withColumn(f"_r{i}", F.rand(seed * 100 + i))
    return df


def pick(r, options):
    """Uniform random choice from a list of strings, driven by the random column named r."""
    items = ", ".join("'" + o + "'" for o in options)
    return F.expr(f"element_at(array({items}), cast(floor({r} * {len(options)}) + 1 as int))")


def weighted(r, pairs):
    """Weighted random choice from [(value, weight), ...], driven by the random column named r."""
    total = float(sum(w for _, w in pairs))
    cum, parts = 0.0, []
    for value, w in pairs[:-1]:
        cum += w / total
        parts.append(f"WHEN {r} < {cum:.4f} THEN '{value}'")
    return F.expr("CASE " + " ".join(parts) + f" ELSE '{pairs[-1][0]}' END")


def drop_helpers(df):
    return df.select([c for c in df.columns if not c.startswith("_")])


# ----------------------------------------------------------------------------- tables
def make_customers(spark):
    df = spark.range(1, N_CUSTOMERS + 1, 1, PARTS).withColumnRenamed("id", "customer_id")
    df = with_rands(df, 10, 1)
    name = F.concat_ws(" ", F.col("_first"), F.col("_last"))
    email = F.concat(F.lower(F.col("_first")), F.lit("."), F.lower(F.col("_last")),
                     F.col("customer_id").cast("string"), F.lit("@example.com"))
    df = (
        df.withColumn("_first", pick("_r1", FIRST))
        .withColumn("_last", pick("_r2", LAST))
        .withColumn("_cs", pick("_r3", [f"{c}|{s}" for c, s in CITIES]))
        .withColumn("customer_name",
                    F.when(F.col("_r10") < 0.03, F.concat(F.lit("  "), name, F.lit(" ")))
                     .when(F.col("_r10") < 0.06, F.upper(name))
                     .otherwise(name))
        .withColumn("email",
                    F.when(F.col("_r9") < 0.05, F.lit(None).cast("string"))
                     .when(F.col("_r9") < 0.15, F.upper(email))
                     .otherwise(email))
        .withColumn("city", F.split(F.col("_cs"), "[|]").getItem(0))
        .withColumn("state", F.split(F.col("_cs"), "[|]").getItem(1))
        .withColumn("signup_date", F.expr("date_add(DATE'2023-01-01', cast(_r4 * 1400 as int))"))
        .withColumn("segment", weighted("_r5", SEGMENTS))
        .withColumn("is_active", F.col("_r6") > 0.12)
        .withColumn("referrer_id",
                    F.when((F.col("_r7") < 0.30) & (F.col("customer_id") > 1),
                           (F.floor(F.col("_r8") * (F.col("customer_id") - 1)) + 1).cast("long")))
    )
    return df.select("customer_id", "customer_name", "email", "city", "state",
                     "signup_date", "segment", "is_active", "referrer_id")


def make_products(spark):
    df = spark.range(1, N_PRODUCTS + 1, 1, 1).withColumnRenamed("id", "product_id")
    df = with_rands(df, 4, 2)
    df = (
        df.withColumn("category", pick("_r1", CATEGORIES))
        .withColumn("product_name", F.concat(F.col("category"), F.lit(" item "), F.col("product_id").cast("string")))
        .withColumn("list_price", F.round(5 + F.col("_r2") * 495, 2))
        .withColumn("cost_price", F.round(F.col("list_price") * (0.4 + F.col("_r3") * 0.4), 2))
        .withColumn("launch_date", F.expr("date_add(DATE'2022-01-01', cast(_r4 * 900 as int))"))
    )
    return df.select("product_id", "product_name", "category", "list_price", "cost_price", "launch_date")


def make_employees(spark):
    df = spark.range(1, N_EMPLOYEES + 1, 1, 1).withColumnRenamed("id", "emp_id")
    df = with_rands(df, 6, 3)
    df = (
        df.withColumn("dept", pick("_r1", DEPTS))
        .withColumn("emp_name", F.concat_ws(" ", pick("_r2", FIRST), pick("_r3", LAST)))
        .withColumn("manager_id",
                    F.when(F.col("emp_id") > 5,
                           (F.floor(F.col("_r4") * (F.col("emp_id") - 1)) + 1).cast("long")))
        .withColumn("salary", (F.round((30000 + F.col("_r5") * 120000) / 5000) * 5000).cast("int"))
        .withColumn("hire_date", F.expr("date_add(DATE'2015-01-01', cast(_r6 * 4000 as int))"))
    )
    return df.select("emp_id", "emp_name", "dept", "manager_id", "salary", "hire_date")


def make_orders(spark):
    start = epoch(2024, 1, 1)
    span = seconds_between(datetime(2024, 1, 1), AS_OF)
    df = spark.range(1, N_ORDERS + 1, 1, PARTS).withColumnRenamed("id", "order_id")
    df = with_rands(df, 9, 4)
    df = (
        df.withColumn("customer_id",
                      F.when(F.col("_r1") < 0.005, N_CUSTOMERS + 1 + F.floor(F.col("_r2") * 50))  # orphans
                       .otherwise(F.floor(F.pow(F.col("_r2"), 1.5) * N_CUSTOMERS) + 1)           # skewed
                       .cast("long"))
        .withColumn("order_ts", F.expr(f"timestamp_seconds({start} + cast(_r3 * {span} as bigint))"))
        .withColumn("status", weighted("_r4", STATUSES))
        .withColumn("channel", weighted("_r5", CHANNELS))
        .withColumn("discount_pct",
                    F.when(F.col("_r6") < 0.03, F.lit(None).cast("int"))
                     .when(F.col("_r6") < 0.60, F.lit(0))
                     .otherwise(pick("_r7", ["5", "10", "15", "20", "25"]).cast("int")))
        .withColumn("ship_date",
                    F.when(~F.col("status").isin("pending", "cancelled"),
                           F.expr("least(date_add(to_date(order_ts), cast(1 + _r8 * 7 as int)), DATE'2026-11-23')")))
        .withColumn("delivery_date",
                    F.when(F.col("status").isin("delivered", "returned", "refunded") & F.col("ship_date").isNotNull(),
                           F.expr("least(date_add(ship_date, cast(1 + _r9 * 6 as int)), DATE'2026-11-23')")))
    )
    return df.select("order_id", "customer_id", "order_ts", "status", "channel",
                     "discount_pct", "ship_date", "delivery_date")


def make_order_items(orders, products):
    o = with_rands(orders.select("order_id"), 1, 5)
    o = o.withColumn("n_items", (F.floor(F.col("_r1") * 5) + 1).cast("int"))
    items = o.select("order_id", F.explode(F.sequence(F.lit(1), F.col("n_items"))).alias("line_no"))
    items = with_rands(items, 3, 15)
    items = (
        items.withColumn("product_id", (F.floor(F.col("_r1") * N_PRODUCTS) + 1).cast("long"))
        .withColumn("quantity", (F.floor(F.col("_r2") * 4) + 1).cast("int"))
    )
    items = items.join(F.broadcast(products.select("product_id", "list_price")), "product_id")
    items = items.withColumn("unit_price", F.round(F.col("list_price") * (0.9 + F.col("_r3") * 0.2), 2))
    return items.select("order_id", "line_no", "product_id", "quantity", "unit_price")


def make_web_events(spark):
    start = epoch(2026, 8, 25)
    span = seconds_between(datetime(2026, 8, 25), AS_OF)
    s = spark.range(1, N_SESSIONS + 1, 1, PARTS).withColumnRenamed("id", "session_id")
    s = with_rands(s, 6, 6)
    s = (
        s.withColumn("user_id",
                     F.when(F.col("_r1") < 0.10, F.lit(None).cast("long"))
                      .otherwise((F.floor(F.col("_r2") * N_CUSTOMERS) + 1).cast("long")))
        .withColumn("session_start", F.expr(f"timestamp_seconds({start} + cast(_r3 * {span} as bigint))"))
        .withColumn("n_events", (F.floor(F.col("_r4") * 15) + 1).cast("int"))
        .withColumn("device", pick("_r5", ["desktop", "mobile", "tablet"]))
        .withColumn("source", weighted("_r6", [("organic", 0.40), ("google_ads", 0.25),
                                                ("email", 0.20), ("social", 0.15)]))
        .select("session_id", "user_id", "session_start", "n_events", "device", "source")
    )
    e = s.select("*", F.explode(F.sequence(F.lit(1), F.col("n_events"))).alias("seq"))
    e = with_rands(e, 3, 16)
    e = (
        e.withColumn("event_id", F.col("session_id") * 100 + F.col("seq"))
        .withColumn("event_ts",
                    F.expr("timestamp_seconds(unix_timestamp(session_start) + seq * 60 + cast(_r1 * 50 as int))"))
        .withColumn("event_type", weighted("_r2", EVENT_TYPES))
        .withColumn("page", pick("_r3", ["/home", "/search", "/product", "/cart", "/checkout", "/help"]))
        .withColumn("properties",
                    F.to_json(F.struct(F.col("source").alias("utm_source"),
                                       F.col("device").alias("device"),
                                       F.round(F.col("_r1") * 500, 2).alias("value"))))
        .select("event_id", "user_id", "event_ts", "event_type", "page", "device", "properties")
    )
    dups = e.sample(False, 0.01, 7)          # about 1% duplicated events for de-dup practice
    return e.unionByName(dups)


def make_customer_updates(spark):
    start = epoch(2025, 1, 1)
    span = seconds_between(datetime(2025, 1, 1), AS_OF)
    df = spark.range(1, N_UPDATES + 1, 1, 1).withColumnRenamed("id", "update_id")
    df = with_rands(df, 5, 7)
    df = (
        df.withColumn("customer_id", (F.floor(F.col("_r1") * 600) + 1).cast("long"))
        .withColumn("new_city", pick("_r2", [c for c, _ in CITIES]))
        .withColumn("new_segment", weighted("_r3", SEGMENTS))
        .withColumn("updated_at", F.expr(f"timestamp_seconds({start} + cast(_r4 * {span} as bigint))"))
        .withColumn("op", weighted("_r5", [("UPDATE", 0.95), ("DELETE", 0.05)]))
    )
    return df.select("update_id", "customer_id", "new_city", "new_segment", "updated_at", "op")


def make_raw_signups(spark):
    df = spark.range(1, N_RAW + 1, 1, 1).withColumnRenamed("id", "raw_id")
    df = with_rands(df, 12, 8)
    nm = F.concat_ws(" ", pick("_r1", FIRST), pick("_r2", LAST))
    d = "date_add(DATE'2024-01-01', cast(_r4 * 900 as int))"
    df = (
        df.withColumn("full_name",
                      F.when(F.col("_r12") < 0.25, F.upper(nm))
                       .when(F.col("_r12") < 0.50, F.lower(nm))
                       .when(F.col("_r12") < 0.65, F.concat(F.lit("  "), nm, F.lit("   ")))
                       .otherwise(nm))
        .withColumn("signup_date_str",
                    F.expr(f"CASE WHEN _r5 < 0.34 THEN date_format({d}, 'dd/MM/yyyy') "
                           f"WHEN _r5 < 0.67 THEN date_format({d}, 'yyyy-MM-dd') "
                           f"ELSE date_format({d}, 'MMM d, yyyy') END"))
        .withColumn("_num", F.expr("cast(floor(6000000000 + _r6 * 3999999999) as string)"))
        .withColumn("phone",
                    F.when(F.col("_r7") < 0.33, F.concat(F.lit("+91-"), F.col("_num")))
                     .when(F.col("_r7") < 0.66, F.concat(F.substring("_num", 1, 5), F.lit(" "), F.substring("_num", 6, 5)))
                     .otherwise(F.col("_num")))
        .withColumn("amount_str", F.expr("format_number(_r3 * 20000, 2)"))
        .withColumn("tags",
                    F.when(F.col("_r8") < 0.10, F.lit(None).cast("string"))
                     .when(F.col("_r8") < 0.55, F.concat_ws(",", pick("_r9", TAGS), pick("_r10", TAGS)))
                     .otherwise(F.concat_ws(", ", pick("_r9", TAGS), pick("_r10", TAGS), pick("_r11", TAGS))))
    )
    return df.select("raw_id", "full_name", "signup_date_str", "phone", "amount_str", "tags")


# ----------------------------------------------------------------------------- generate / load
def save(spark, df, name):
    path = os.path.join(DATA_DIR, name)
    df.write.mode("overwrite").parquet(path)
    back = spark.read.parquet(path)
    print(f"  {name:<18}{back.count():>10,} rows")
    return back


def generate(spark):
    os.makedirs(DATA_DIR, exist_ok=True)
    print(f"Writing practice data to {DATA_DIR}")
    save(spark, make_customers(spark), "customers")
    products = save(spark, make_products(spark), "products")
    save(spark, make_employees(spark), "employees")
    orders = save(spark, make_orders(spark), "orders")
    save(spark, make_order_items(orders, products), "order_items")
    save(spark, make_web_events(spark), "web_events")
    save(spark, make_customer_updates(spark), "customer_updates")
    save(spark, make_raw_signups(spark), "raw_signups")
    print("Done.")


def load_views(spark):
    """Register every practice table as a temp view so spark.sql('SELECT ... FROM orders') works."""
    if not all(os.path.isdir(os.path.join(DATA_DIR, t)) for t in TABLES):
        generate(spark)
    for t in TABLES:
        spark.read.parquet(os.path.join(DATA_DIR, t)).createOrReplaceTempView(t)


# ----------------------------------------------------------------------------- running SQL
LABEL_RE = re.compile(r"^--\s*Q(\d+\.\d+)\b")


def split_statements(text):
    """Split a .sql file on semicolons. Keeps the question label (e.g. 4.7) found in a '-- Q4.7' comment."""
    out, label, title = [], None, None
    for chunk in text.split(";"):
        lines = chunk.strip().splitlines()
        code = [ln for ln in lines if ln.strip() and not ln.strip().startswith("--")]
        if not code:
            continue
        for ln in lines:
            m = LABEL_RE.match(ln.strip())
            if m:
                label, title = m.group(1), ln.strip().lstrip("- ").strip()
                break
        out.append({"label": label, "title": title or code[0].strip()[:90], "sql": chunk.strip()})
    return out


def run_file(spark, path, only=None, rows=20):
    with open(path, encoding="utf-8") as f:
        statements = split_statements(f.read())
    ran = 0
    for st in statements:
        lab = st["label"] or ""
        if only and not (lab == only or lab.startswith(only + ".")):
            continue
        ran += 1
        print(f"\n=== {st['title']} ===")
        try:
            spark.sql(st["sql"]).show(rows, truncate=False)
        except Exception as exc:  # keep going so one failure does not hide the rest
            print(f"!! FAILED: {str(exc)[:700]}")
    if ran == 0:
        print("No statements matched.")


def main():
    parser = argparse.ArgumentParser(description="Spark SQL practice data and runner")
    sub = parser.add_subparsers(dest="cmd")
    sub.add_parser("generate", help="(re)build the practice data")
    q = sub.add_parser("sql", help="run one query given as a string")
    q.add_argument("query")
    q.add_argument("--rows", type=int, default=20)
    r = sub.add_parser("run", help="run the statements in a .sql file")
    r.add_argument("file")
    r.add_argument("--only", help="question label such as 4.7, or a level such as 4")
    r.add_argument("--rows", type=int, default=20)
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    cmd = args.cmd or "generate"
    if cmd == "generate":
        generate(spark)
        return
    load_views(spark)
    if cmd == "sql":
        spark.sql(args.query).show(args.rows, truncate=False)
    elif cmd == "run":
        run_file(spark, args.file, args.only, args.rows)


if __name__ == "__main__":
    main()