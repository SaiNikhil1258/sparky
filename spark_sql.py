#!/usr/bin/env python3
"""
spark_sql_practice.py - ONE file: builds the practice data AND holds 134 graded Spark SQL questions.

(Do not rename it to pyspark.py: a file with that name hides the real pyspark library.)

Setup once:           pip install pyspark          (Java 17 must be installed)
Run everything:       python spark_sql_practice.py
Run one question:     python spark_sql_practice.py --only 4.7
Run one level:        python spark_sql_practice.py --only 4
List all questions:   python spark_sql_practice.py --list
Hide the solutions:   python spark_sql_practice.py --only 4 --hide-sql      (try writing it yourself first)
Show more rows:       python spark_sql_practice.py --only 4 --rows 50
Your own queries:     edit my_queries() near the bottom of this file, then run:
                      python spark_sql_practice.py --mine

Data files:           the first run writes the data as Parquet files into a folder called
                      sql_practice_data next to this script. Later runs just load those files (a few seconds).
Rebuild the data:     python spark_sql_practice.py --regenerate
Build data and stop:  python spark_sql_practice.py --generate-only
Also write CSV copies (to open in Excel, VS Code, etc.):  python spark_sql_practice.py --export-csv
Use another folder:   python spark_sql_practice.py --data-dir /path/to/folder

In a notebook (Jupyter, Colab, Databricks):
    from spark_sql_practice import get_spark, build_data, run_questions
    spark = get_spark(); build_data(spark)
    run_questions(spark, only="4.7")
    spark.sql("SELECT * FROM orders LIMIT 5").show()
    spark.read.parquet("sql_practice_data/orders").show(5)     # read a data file directly

About 400,000 rows in total across these tables:
    customers          5,000   customer_id, customer_name, email, city, state, signup_date,
                               segment, is_active, referrer_id
    products             200   product_id, product_name, category, list_price, cost_price, launch_date
    employees            300   emp_id, emp_name, dept, manager_id, salary, hire_date
    orders            60,000   order_id, customer_id, order_ts, status, channel, discount_pct,
                               ship_date, delivery_date
    order_items     ~180,000   order_id, line_no, product_id, quantity, unit_price
    web_events      ~200,000   event_id, user_id, event_ts, event_type, page, device, properties (JSON text)
    customer_updates   3,000   update_id, customer_id, new_city, new_segment, updated_at, op
    raw_signups        2,000   raw_id, full_name, signup_date_str, phone, amount_str, tags

The data is deliberately a bit dirty (NULLs, messy casing and spaces, duplicate events, orders for
customers that do not exist, mixed date formats). It uses fixed random seeds, so you get the same data
every run. Order data runs 2024-01-01 to 2026-11-23, web events 2026-08-25 to 2026-11-23, and the
date questions treat 2026-11-23 as "today".

Each question has the question text, then the solution SQL, then the result. Questions marked (classic)
are patterns that come up again and again in data engineer interviews. Written for Spark 3.4+.
"""

import argparse
import calendar
import os
import sys
import tempfile
from datetime import datetime

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from pyspark.sql import SparkSession, functions as F  # noqa: E402

N_CUSTOMERS = 5_000
N_PRODUCTS = 200
N_EMPLOYEES = 300
N_ORDERS = 60_000
N_SESSIONS = 25_000  # about 200k web events
N_UPDATES = 3_000
N_RAW = 2_000
PARTS = 4  # fixed partition count so the random data is identical on every machine
AS_OF = datetime(2026, 11, 23)

HERE = (
    os.path.dirname(os.path.abspath(__file__))
    if "__file__" in globals()
    else os.getcwd()
)
DATA_DIR = os.path.join(HERE, "sql_practice_data")
TABLES = [
    "customers",
    "products",
    "employees",
    "orders",
    "order_items",
    "web_events",
    "customer_updates",
    "raw_signups",
]

FIRST = [
    "Aarav",
    "Vivaan",
    "Aditya",
    "Sai",
    "Arjun",
    "Ishaan",
    "Rohan",
    "Karan",
    "Ananya",
    "Diya",
    "Isha",
    "Meera",
    "Priya",
    "Kavya",
    "Neha",
    "Riya",
    "Sneha",
    "Tanvi",
    "Aisha",
    "Zoya",
]
LAST = [
    "Sharma",
    "Reddy",
    "Patel",
    "Iyer",
    "Nair",
    "Gupta",
    "Singh",
    "Khan",
    "Das",
    "Mehta",
    "Rao",
    "Joshi",
    "Kulkarni",
    "Menon",
    "Bose",
]
CITIES = [
    ("Hyderabad", "Telangana"),
    ("Mumbai", "Maharashtra"),
    ("Pune", "Maharashtra"),
    ("Bengaluru", "Karnataka"),
    ("Chennai", "Tamil Nadu"),
    ("Delhi", "Delhi"),
    ("Kolkata", "West Bengal"),
    ("Ahmedabad", "Gujarat"),
    ("Jaipur", "Rajasthan"),
    ("Kochi", "Kerala"),
]
SEGMENTS = [("Bronze", 0.45), ("Silver", 0.30), ("Gold", 0.18), ("Platinum", 0.07)]
CATEGORIES = [
    "Electronics",
    "Home & Kitchen",
    "Books",
    "Fashion",
    "Beauty",
    "Sports",
    "Toys",
    "Grocery",
]
DEPTS = [
    "Engineering",
    "Sales",
    "Marketing",
    "Finance",
    "HR",
    "Support",
    "Operations",
    "Data",
]
STATUSES = [
    ("delivered", 0.70),
    ("shipped", 0.08),
    ("pending", 0.05),
    ("cancelled", 0.07),
    ("returned", 0.06),
    ("refunded", 0.04),
]
CHANNELS = [("web", 0.45), ("mobile_app", 0.35), ("store", 0.12), ("marketplace", 0.08)]
EVENT_TYPES = [
    ("page_view", 0.70),
    ("add_to_cart", 0.12),
    ("checkout_start", 0.08),
    ("purchase", 0.05),
    ("login", 0.05),
]
TAGS = [
    "vip",
    "newsletter",
    "mobile",
    "referral",
    "promo",
    "student",
    "corporate",
    "gift",
]


# ============================================================================ SPARK + DATA GENERATION
def get_spark():
    # A fresh warehouse folder per run, so CREATE TABLE questions can be re-run without "location exists" errors.
    warehouse = tempfile.mkdtemp(prefix="spark_sql_practice_")
    return (
        SparkSession.builder.appName("spark_sql_practice")
        .master("local[*]")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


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
    return F.expr(
        f"element_at(array({items}), cast(floor({r} * {len(options)}) + 1 as int))"
    )


def weighted(r, pairs):
    """Weighted random choice from [(value, weight), ...], driven by the random column named r."""
    total = float(sum(w for _, w in pairs))
    cum, parts = 0.0, []
    for value, w in pairs[:-1]:
        cum += w / total
        parts.append(f"WHEN {r} < {cum:.4f} THEN '{value}'")
    return F.expr("CASE " + " ".join(parts) + f" ELSE '{pairs[-1][0]}' END")


def make_customers(spark):
    df = spark.range(1, N_CUSTOMERS + 1, 1, PARTS).withColumnRenamed(
        "id", "customer_id"
    )
    df = with_rands(df, 10, 1)
    name = F.concat_ws(" ", F.col("_first"), F.col("_last"))
    email = F.concat(
        F.lower(F.col("_first")),
        F.lit("."),
        F.lower(F.col("_last")),
        F.col("customer_id").cast("string"),
        F.lit("@example.com"),
    )
    df = (
        df.withColumn("_first", pick("_r1", FIRST))
        .withColumn("_last", pick("_r2", LAST))
        .withColumn("_cs", pick("_r3", [f"{c}|{s}" for c, s in CITIES]))
        .withColumn(
            "customer_name",
            F.when(F.col("_r10") < 0.03, F.concat(F.lit("  "), name, F.lit(" ")))
            .when(F.col("_r10") < 0.06, F.upper(name))
            .otherwise(name),
        )
        .withColumn(
            "email",
            F.when(F.col("_r9") < 0.05, F.lit(None).cast("string"))
            .when(F.col("_r9") < 0.15, F.upper(email))
            .otherwise(email),
        )
        .withColumn("city", F.split(F.col("_cs"), "[|]").getItem(0))
        .withColumn("state", F.split(F.col("_cs"), "[|]").getItem(1))
        .withColumn(
            "signup_date", F.expr("date_add(DATE'2023-01-01', cast(_r4 * 1400 as int))")
        )
        .withColumn("segment", weighted("_r5", SEGMENTS))
        .withColumn("is_active", F.col("_r6") > 0.12)
        .withColumn(
            "referrer_id",
            F.when(
                (F.col("_r7") < 0.30) & (F.col("customer_id") > 1),
                (F.floor(F.col("_r8") * (F.col("customer_id") - 1)) + 1).cast("long"),
            ),
        )
    )
    return df.select(
        "customer_id",
        "customer_name",
        "email",
        "city",
        "state",
        "signup_date",
        "segment",
        "is_active",
        "referrer_id",
    )


def make_products(spark):
    df = spark.range(1, N_PRODUCTS + 1, 1, 1).withColumnRenamed("id", "product_id")
    df = with_rands(df, 4, 2)
    df = (
        df.withColumn("category", pick("_r1", CATEGORIES))
        .withColumn(
            "product_name",
            F.concat(
                F.col("category"), F.lit(" item "), F.col("product_id").cast("string")
            ),
        )
        .withColumn("list_price", F.round(5 + F.col("_r2") * 495, 2))
        .withColumn(
            "cost_price", F.round(F.col("list_price") * (0.4 + F.col("_r3") * 0.4), 2)
        )
        .withColumn(
            "launch_date", F.expr("date_add(DATE'2022-01-01', cast(_r4 * 900 as int))")
        )
    )
    return df.select(
        "product_id",
        "product_name",
        "category",
        "list_price",
        "cost_price",
        "launch_date",
    )


def make_employees(spark):
    df = spark.range(1, N_EMPLOYEES + 1, 1, 1).withColumnRenamed("id", "emp_id")
    df = with_rands(df, 6, 3)
    df = (
        df.withColumn("dept", pick("_r1", DEPTS))
        .withColumn("emp_name", F.concat_ws(" ", pick("_r2", FIRST), pick("_r3", LAST)))
        .withColumn(
            "manager_id",
            F.when(
                F.col("emp_id") > 5,
                (F.floor(F.col("_r4") * (F.col("emp_id") - 1)) + 1).cast("long"),
            ),
        )
        .withColumn(
            "salary",
            (F.round((30000 + F.col("_r5") * 120000) / 5000) * 5000).cast("int"),
        )
        .withColumn(
            "hire_date", F.expr("date_add(DATE'2015-01-01', cast(_r6 * 4000 as int))")
        )
    )
    return df.select("emp_id", "emp_name", "dept", "manager_id", "salary", "hire_date")


def make_orders(spark):
    start = epoch(2024, 1, 1)
    span = seconds_between(datetime(2024, 1, 1), AS_OF)
    df = spark.range(1, N_ORDERS + 1, 1, PARTS).withColumnRenamed("id", "order_id")
    df = with_rands(df, 9, 4)
    df = (
        df.withColumn(
            "customer_id",
            F.when(
                F.col("_r1") < 0.005, N_CUSTOMERS + 1 + F.floor(F.col("_r2") * 50)
            )  # orphans
            .otherwise(F.floor(F.pow(F.col("_r2"), 1.5) * N_CUSTOMERS) + 1)  # skewed
            .cast("long"),
        )
        .withColumn(
            "order_ts",
            F.expr(f"timestamp_seconds({start} + cast(_r3 * {span} as bigint))"),
        )
        .withColumn("status", weighted("_r4", STATUSES))
        .withColumn("channel", weighted("_r5", CHANNELS))
        .withColumn(
            "discount_pct",
            F.when(F.col("_r6") < 0.03, F.lit(None).cast("int"))
            .when(F.col("_r6") < 0.60, F.lit(0))
            .otherwise(pick("_r7", ["5", "10", "15", "20", "25"]).cast("int")),
        )
        .withColumn(
            "ship_date",
            F.when(
                ~F.col("status").isin("pending", "cancelled"),
                F.expr(
                    "least(date_add(to_date(order_ts), cast(1 + _r8 * 7 as int)), DATE'2026-11-23')"
                ),
            ),
        )
        .withColumn(
            "delivery_date",
            F.when(
                F.col("status").isin("delivered", "returned", "refunded")
                & F.col("ship_date").isNotNull(),
                F.expr(
                    "least(date_add(ship_date, cast(1 + _r9 * 6 as int)), DATE'2026-11-23')"
                ),
            ),
        )
    )
    return df.select(
        "order_id",
        "customer_id",
        "order_ts",
        "status",
        "channel",
        "discount_pct",
        "ship_date",
        "delivery_date",
    )


def make_order_items(orders, products):
    o = with_rands(orders.select("order_id"), 1, 5)
    o = o.withColumn("n_items", (F.floor(F.col("_r1") * 5) + 1).cast("int"))
    items = o.select(
        "order_id", F.explode(F.sequence(F.lit(1), F.col("n_items"))).alias("line_no")
    )
    items = with_rands(items, 3, 15)
    items = items.withColumn(
        "product_id", (F.floor(F.col("_r1") * N_PRODUCTS) + 1).cast("long")
    ).withColumn("quantity", (F.floor(F.col("_r2") * 4) + 1).cast("int"))
    items = items.join(
        F.broadcast(products.select("product_id", "list_price")), "product_id"
    )
    items = items.withColumn(
        "unit_price", F.round(F.col("list_price") * (0.9 + F.col("_r3") * 0.2), 2)
    )
    return items.select("order_id", "line_no", "product_id", "quantity", "unit_price")


def make_web_events(spark):
    start = epoch(2026, 8, 25)
    span = seconds_between(datetime(2026, 8, 25), AS_OF)
    s = spark.range(1, N_SESSIONS + 1, 1, PARTS).withColumnRenamed("id", "session_id")
    s = with_rands(s, 6, 6)
    s = (
        s.withColumn(
            "user_id",
            F.when(F.col("_r1") < 0.10, F.lit(None).cast("long")).otherwise(
                (F.floor(F.col("_r2") * N_CUSTOMERS) + 1).cast("long")
            ),
        )
        .withColumn(
            "session_start",
            F.expr(f"timestamp_seconds({start} + cast(_r3 * {span} as bigint))"),
        )
        .withColumn("n_events", (F.floor(F.col("_r4") * 15) + 1).cast("int"))
        .withColumn("device", pick("_r5", ["desktop", "mobile", "tablet"]))
        .withColumn(
            "source",
            weighted(
                "_r6",
                [
                    ("organic", 0.40),
                    ("google_ads", 0.25),
                    ("email", 0.20),
                    ("social", 0.15),
                ],
            ),
        )
        .select(
            "session_id", "user_id", "session_start", "n_events", "device", "source"
        )
    )
    e = s.select("*", F.explode(F.sequence(F.lit(1), F.col("n_events"))).alias("seq"))
    e = with_rands(e, 3, 16)
    e = (
        e.withColumn("event_id", F.col("session_id") * 100 + F.col("seq"))
        .withColumn(
            "event_ts",
            F.expr(
                "timestamp_seconds(unix_timestamp(session_start) + seq * 60 + cast(_r1 * 50 as int))"
            ),
        )
        .withColumn("event_type", weighted("_r2", EVENT_TYPES))
        .withColumn(
            "page",
            pick(
                "_r3", ["/home", "/search", "/product", "/cart", "/checkout", "/help"]
            ),
        )
        .withColumn(
            "properties",
            F.to_json(
                F.struct(
                    F.col("source").alias("utm_source"),
                    F.col("device").alias("device"),
                    F.round(F.col("_r1") * 500, 2).alias("value"),
                )
            ),
        )
        .select(
            "event_id",
            "user_id",
            "event_ts",
            "event_type",
            "page",
            "device",
            "properties",
        )
        .cache()
    )
    e.count()
    dups = e.sample(False, 0.01, 7)  # about 1% duplicated events for de-dup practice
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
        .withColumn(
            "updated_at",
            F.expr(f"timestamp_seconds({start} + cast(_r4 * {span} as bigint))"),
        )
        .withColumn("op", weighted("_r5", [("UPDATE", 0.95), ("DELETE", 0.05)]))
    )
    return df.select(
        "update_id", "customer_id", "new_city", "new_segment", "updated_at", "op"
    )


def make_raw_signups(spark):
    df = spark.range(1, N_RAW + 1, 1, 1).withColumnRenamed("id", "raw_id")
    df = with_rands(df, 12, 8)
    nm = F.concat_ws(" ", pick("_r1", FIRST), pick("_r2", LAST))
    d = "date_add(DATE'2024-01-01', cast(_r4 * 900 as int))"
    df = (
        df.withColumn(
            "full_name",
            F.when(F.col("_r12") < 0.25, F.upper(nm))
            .when(F.col("_r12") < 0.50, F.lower(nm))
            .when(F.col("_r12") < 0.65, F.concat(F.lit("  "), nm, F.lit("   ")))
            .otherwise(nm),
        )
        .withColumn(
            "signup_date_str",
            F.expr(
                f"CASE WHEN _r5 < 0.34 THEN date_format({d}, 'dd/MM/yyyy') "
                f"WHEN _r5 < 0.67 THEN date_format({d}, 'yyyy-MM-dd') "
                f"ELSE date_format({d}, 'MMM d, yyyy') END"
            ),
        )
        .withColumn(
            "_num", F.expr("cast(floor(6000000000 + _r6 * 3999999999) as string)")
        )
        .withColumn(
            "phone",
            F.when(F.col("_r7") < 0.33, F.concat(F.lit("+91-"), F.col("_num")))
            .when(
                F.col("_r7") < 0.66,
                F.concat(
                    F.substring("_num", 1, 5), F.lit(" "), F.substring("_num", 6, 5)
                ),
            )
            .otherwise(F.col("_num")),
        )
        .withColumn("amount_str", F.expr("format_number(_r3 * 20000, 2)"))
        .withColumn(
            "tags",
            F.when(F.col("_r8") < 0.10, F.lit(None).cast("string"))
            .when(
                F.col("_r8") < 0.55,
                F.concat_ws(",", pick("_r9", TAGS), pick("_r10", TAGS)),
            )
            .otherwise(
                F.concat_ws(
                    ", ", pick("_r9", TAGS), pick("_r10", TAGS), pick("_r11", TAGS)
                )
            ),
        )
    )
    return df.select(
        "raw_id", "full_name", "signup_date_str", "phone", "amount_str", "tags"
    )


def _path(name):
    return os.path.join(DATA_DIR, name)


def data_exists():
    return all(os.path.isdir(_path(t)) for t in TABLES)


def load_table(spark, name, verb="loaded"):
    """Read one table's Parquet files and expose it to SQL under its name."""
    df = spark.read.parquet(_path(name))
    df.createOrReplaceTempView(name)
    print(f"  {name:<18}{df.count():>10,} rows  ({verb})")
    return df


def save_table(spark, name, df):
    """Write one table to Parquet files, then read it back so every later step uses the saved file."""
    df.write.mode("overwrite").parquet(_path(name))
    return load_table(spark, name, "written")


def generate_data(spark):
    os.makedirs(DATA_DIR, exist_ok=True)
    print(f"Writing practice data as Parquet files to {DATA_DIR}")
    print("(this happens once, later runs just load the files)")
    save_table(spark, "customers", make_customers(spark))
    products = save_table(spark, "products", make_products(spark))
    save_table(spark, "employees", make_employees(spark))
    orders = save_table(spark, "orders", make_orders(spark))
    save_table(spark, "order_items", make_order_items(orders, products))
    save_table(spark, "web_events", make_web_events(spark))
    save_table(spark, "customer_updates", make_customer_updates(spark))
    save_table(spark, "raw_signups", make_raw_signups(spark))


def build_data(spark, force=False):
    """Make the data files if they do not exist yet (or force=True), then register every table for spark.sql()."""
    if force or not data_exists():
        generate_data(spark)
    else:
        print(f"Loading practice data from {DATA_DIR}")
        for t in TABLES:
            load_table(spark, t)
    print("Data ready.\n")


def export_csv(spark):
    """Optional: write a CSV copy of every table. Each table becomes a folder holding one part-*.csv file."""
    out = DATA_DIR + "_csv"
    for t in TABLES:
        (
            spark.read.parquet(_path(t))
            .coalesce(1)
            .write.mode("overwrite")
            .option("header", True)
            .csv(os.path.join(out, t))
        )
        print(f"  {t:<18} -> {os.path.join(out, t)}")
    print("Done. Open the part-*.csv file inside each folder.")


# ============================================================================ QUESTION REGISTRY + RUNNER
ITEMS = []  # ("section", title, description) or ("q", label, question_text, [sql, ...])


def section(title, description=""):
    ITEMS.append(("section", title, description.strip("\n")))


def q(label, text, *statements):
    ITEMS.append(("q", label, text, [s.strip() for s in statements]))


def _matches(label, only):
    return only is None or label == only or label.startswith(only + ".")


def list_questions():
    for item in ITEMS:
        if item[0] == "section":
            print(f"\n{item[1]}")
        else:
            print(f"  Q{item[1]:<6} {item[2]}")


def run_questions(spark, only=None, rows=20, show_sql=True):
    """Run every question (or only one, like '4.7', or a whole level, like '4')."""
    pending, ran = None, 0
    for item in ITEMS:
        if item[0] == "section":
            pending = item
            continue
        _, label, text, statements = item
        if not _matches(label, only):
            continue
        if pending is not None:
            print("\n" + "#" * 96)
            print(pending[1])
            if pending[2]:
                print(pending[2])
            print("#" * 96)
            pending = None
        print(f"\n=== Q{label}: {text}")
        for stmt in statements:
            if show_sql:
                print("--- SQL ---")
                print(stmt)
                print("--- result ---")
            try:
                df = spark.sql(stmt)
                if df.columns:
                    df.show(rows, truncate=False)
            except Exception as exc:  # keep going so one failure does not hide the rest
                print(f"!! FAILED: {str(exc)[:700]}")
        ran += 1
    if ran == 0:
        print("No question matched. Use --list to see the question numbers.")


# ============================================================================ THE QUESTIONS

section(
    "LEVEL 0: LOOK AROUND",
    """

""",
)

q(
    "0.1",
    "Which tables can I query?",
    """
SHOW TABLES
""",
)

q(
    "0.2",
    "What columns and types does the customers table have?",
    """
DESCRIBE customers
""",
)

q(
    "0.3",
    "Show me 10 raw rows of customers.",
    """
SELECT * FROM customers LIMIT 10
""",
)

q(
    "0.4",
    "How many rows are in orders?",
    """
SELECT COUNT(*) AS n_orders FROM orders
""",
)


section(
    "LEVEL 1: FILTER, SORT, LIMIT (SELECT, WHERE, ORDER BY, DISTINCT, LIKE, IN, BETWEEN, IS NULL)",
    """

""",
)

q(
    "1.1",
    "Names and cities of all customers who live in Hyderabad.",
    """
SELECT customer_name, city FROM customers WHERE city = 'Hyderabad'
""",
)

q(
    "1.2",
    "Active customers in the Gold or Platinum segment.",
    """
SELECT customer_id, customer_name, segment
FROM customers
WHERE is_active = true AND segment IN ('Gold', 'Platinum')
""",
)

q(
    "1.3",
    "Products priced from 100 to 200 inclusive, most expensive first.",
    """
SELECT product_id, product_name, list_price
FROM products
WHERE list_price BETWEEN 100 AND 200
ORDER BY list_price DESC
""",
)

q(
    "1.4",
    "Which distinct order statuses exist?",
    """
SELECT DISTINCT status FROM orders
""",
)

q(
    "1.5",
    "Customers with no email on file.",
    """
SELECT customer_id, customer_name FROM customers WHERE email IS NULL
""",
)

q(
    "1.6",
    "The 10 most expensive products.",
    """
SELECT product_name, list_price FROM products ORDER BY list_price DESC LIMIT 10
""",
)

q(
    "1.7",
    "Web or mobile-app orders that were not cancelled.",
    """
SELECT order_id, channel, status
FROM orders
WHERE channel IN ('web', 'mobile_app') AND status <> 'cancelled'
LIMIT 20
""",
)

q(
    "1.8",
    "Products whose name starts with Books.",
    """
SELECT product_id, product_name FROM products WHERE product_name LIKE 'Books%'
""",
)

q(
    "1.9",
    "Orders with a missing discount. Remember NULL is not the same as 0, and = NULL never matches.",
    """
SELECT order_id, discount_pct FROM orders WHERE discount_pct IS NULL LIMIT 10
""",
)


section(
    "LEVEL 2: EXPRESSIONS, CASE, STRINGS, NULL HANDLING, CASTING",
    """

""",
)

q(
    "2.1",
    "Line total for each order item, rounded to 2 decimals.",
    """
SELECT order_id, line_no, quantity, unit_price, ROUND(quantity * unit_price, 2) AS line_total
FROM order_items
LIMIT 10
""",
)

q(
    "2.2",
    "Margin and margin percent per product.",
    """
SELECT product_id, list_price, cost_price,
       ROUND(list_price - cost_price, 2) AS margin,
       ROUND(100.0 * (list_price - cost_price) / list_price, 1) AS margin_pct
FROM products
LIMIT 10
""",
)

q(
    "2.3",
    "Label each product budget (under 50), mid (50 to 199) or premium (200 and up).",
    """
SELECT product_id, list_price,
       CASE WHEN list_price < 50 THEN 'budget'
            WHEN list_price < 200 THEN 'mid'
            ELSE 'premium' END AS price_tier
FROM products
LIMIT 10
""",
)

q(
    "2.4",
    "Clean customer names: trim spaces, then proper case.",
    """
SELECT customer_name, initcap(lower(trim(customer_name))) AS clean_name
FROM customers
LIMIT 10
""",
)

q(
    "2.5",
    "Split an email into the part before and after the @, in lower case.",
    """
SELECT email,
       substring_index(lower(email), '@', 1) AS username,
       substring_index(lower(email), '@', -1) AS domain
FROM customers
WHERE email IS NOT NULL
LIMIT 10
""",
)

q(
    "2.6",
    "Replace a missing discount with 0 and show the final price multiplier.",
    """
SELECT order_id, discount_pct,
       COALESCE(discount_pct, 0) AS discount_filled,
       (100 - COALESCE(discount_pct, 0)) / 100.0 AS price_multiplier
FROM orders
LIMIT 10
""",
)

q(
    "2.7",
    "Avoid divide-by-zero errors with NULLIF.",
    """
SELECT product_id,
       ROUND(100.0 * (list_price - cost_price) / NULLIF(list_price, 0), 1) AS margin_pct
FROM products
LIMIT 5
""",
)

q(
    "2.8",
    "Change types with CAST.",
    """
SELECT CAST(order_id AS STRING) AS order_id_text,
       CAST(order_ts AS DATE) AS order_date,
       CAST(discount_pct AS DOUBLE) AS discount_double,
       CAST('2026-01-05' AS DATE) AS literal_date
FROM orders
LIMIT 5
""",
)

q(
    "2.9",
    "Build a padded order code like ORD-000123.",
    """
SELECT order_id, concat('ORD-', lpad(CAST(order_id AS STRING), 6, '0')) AS order_code
FROM orders
LIMIT 5
""",
)

q(
    "2.10",
    "Pull the last name out of the email with a regular expression.",
    """
SELECT email, regexp_extract(lower(email), '^([a-z]+)[.]([a-z]+)', 2) AS last_name
FROM customers
WHERE email IS NOT NULL
LIMIT 10
""",
)


section(
    "LEVEL 3: AGGREGATION (COUNT, SUM, AVG, MIN, MAX, GROUP BY, HAVING, conditional aggregation)",
    """

""",
)

q(
    "3.1",
    "How many orders per status, biggest first?",
    """
SELECT status, COUNT(*) AS orders
FROM orders
GROUP BY status
ORDER BY orders DESC
""",
)

q(
    "3.2",
    "Overall item revenue, average line total, smallest and largest line.",
    """
SELECT ROUND(SUM(quantity * unit_price), 2) AS revenue,
       ROUND(AVG(quantity * unit_price), 2) AS avg_line,
       MIN(quantity * unit_price) AS min_line,
       MAX(quantity * unit_price) AS max_line
FROM order_items
""",
)

q(
    "3.3",
    "Cities with at least 500 customers.",
    """
SELECT city, COUNT(*) AS customers
FROM customers
GROUP BY city
HAVING COUNT(*) >= 500
ORDER BY customers DESC
""",
)

q(
    "3.4",
    "Product count and average price per category, highest average first.",
    """
SELECT category, COUNT(*) AS products, ROUND(AVG(list_price), 2) AS avg_price
FROM products
GROUP BY category
ORDER BY avg_price DESC
""",
)

q(
    "3.5",
    "COUNT(*) vs COUNT(column) vs COUNT(DISTINCT column) on customers.",
    """
SELECT COUNT(*) AS all_rows,
       COUNT(email) AS rows_with_email,
       COUNT(*) - COUNT(email) AS rows_without_email,
       COUNT(DISTINCT city) AS distinct_cities,
       COUNT(DISTINCT segment) AS distinct_segments
FROM customers
""",
)

q(
    "3.6",
    "Per channel: total orders, delivered orders and cancel rate percent.",
    """
SELECT channel,
       COUNT(*) AS orders,
       SUM(CASE WHEN status = 'delivered' THEN 1 ELSE 0 END) AS delivered,
       ROUND(100.0 * SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) / COUNT(*), 2) AS cancel_pct
FROM orders
GROUP BY channel
ORDER BY cancel_pct DESC
""",
)

q(
    "3.7",
    "Same idea with Spark shortcuts: COUNT_IF and the FILTER clause.",
    """
SELECT channel,
       COUNT_IF(status = 'returned') AS returned_a,
       COUNT(*) FILTER (WHERE status = 'returned') AS returned_b
FROM orders
GROUP BY channel
""",
)

q(
    "3.8",
    "Orders by channel and status together.",
    """
SELECT channel, status, COUNT(*) AS orders
FROM orders
GROUP BY channel, status
ORDER BY channel, orders DESC
""",
)

q(
    "3.9",
    "(classic) Find duplicate rows: event_ids that appear more than once.",
    """
SELECT event_id, COUNT(*) AS copies
FROM web_events
GROUP BY event_id
HAVING COUNT(*) > 1
ORDER BY copies DESC, event_id
LIMIT 10
""",
)

q(
    "3.10",
    "Distinct customers who ordered in each year.",
    """
SELECT year(order_ts) AS yr, COUNT(DISTINCT customer_id) AS buyers, COUNT(*) AS orders
FROM orders
GROUP BY year(order_ts)
ORDER BY yr
""",
)


section(
    "LEVEL 4: DATES AND TIMESTAMPS",
    """
Key functions: year month day hour dayofweek date_format date_trunc trunc datediff date_add
date_sub add_months months_between last_day next_day to_date to_timestamp make_date
unix_timestamp from_unixtime from_utc_timestamp INTERVAL
""",
)

q(
    "4.1",
    "Break an order timestamp into parts. dayofweek: 1 is Sunday and 7 is Saturday.",
    """
SELECT order_id, order_ts,
       year(order_ts) AS yr, month(order_ts) AS mon, dayofmonth(order_ts) AS dom,
       hour(order_ts) AS hr, quarter(order_ts) AS qtr, weekofyear(order_ts) AS wk,
       dayofweek(order_ts) AS dow_sun_is_1, date_format(order_ts, 'EEEE') AS day_name
FROM orders
LIMIT 10
""",
)

q(
    "4.2",
    "Orders per month using a text label.",
    """
SELECT date_format(order_ts, 'yyyy-MM') AS order_month, COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1
""",
)

q(
    "4.3",
    "Orders per month using date_trunc, which keeps a real date you can sort and join on.",
    """
SELECT CAST(date_trunc('month', order_ts) AS DATE) AS month_start, COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1
""",
)

q(
    "4.4",
    "Orders placed in Q3 2026. Use a half-open range: start inclusive, end exclusive.",
    """
SELECT COUNT(*) AS q3_orders
FROM orders
WHERE order_ts >= '2026-07-01' AND order_ts < '2026-10-01'
""",
)

q(
    "4.5",
    "Orders in the 30 days ending on 2026-11-23 (inclusive of that day).",
    """
SELECT COUNT(*) AS last_30_days
FROM orders
WHERE order_ts >= date_sub(DATE'2026-11-23', 29)
  AND order_ts <  date_add(DATE'2026-11-23', 1)
""",
)

q(
    "4.6",
    "Days between order and shipping, average and worst case per channel.",
    """
SELECT channel,
       ROUND(AVG(datediff(ship_date, CAST(order_ts AS DATE))), 2) AS avg_days_to_ship,
       MAX(datediff(ship_date, CAST(order_ts AS DATE))) AS max_days_to_ship
FROM orders
WHERE ship_date IS NOT NULL
GROUP BY channel
""",
)

q(
    "4.7",
    "What percent of delivered orders arrived within 5 days of shipping?",
    """
SELECT ROUND(100.0 * COUNT_IF(datediff(delivery_date, ship_date) <= 5) / COUNT(*), 2) AS pct_within_5_days
FROM orders
WHERE delivery_date IS NOT NULL
""",
)

q(
    "4.8",
    "Calendar math: warranty end (12 months later), month end, next Monday, plus 7 days.",
    """
SELECT order_id,
       CAST(order_ts AS DATE) AS order_date,
       add_months(CAST(order_ts AS DATE), 12) AS warranty_end,
       last_day(CAST(order_ts AS DATE)) AS month_end,
       next_day(CAST(order_ts AS DATE), 'Mon') AS next_monday,
       date_add(CAST(order_ts AS DATE), 7) AS plus_7_days
FROM orders
LIMIT 10
""",
)

q(
    "4.9",
    "Account age in days and whole months as of 2026-11-23.",
    """
SELECT customer_id, signup_date,
       datediff(DATE'2026-11-23', signup_date) AS age_days,
       CAST(floor(months_between(DATE'2026-11-23', signup_date)) AS INT) AS age_months
FROM customers
LIMIT 10
""",
)

q(
    "4.10",
    "Bucket customers by tenure and count each bucket.",
    """
SELECT CASE WHEN months_between(DATE'2026-11-23', signup_date) < 6 THEN '0-6 months'
            WHEN months_between(DATE'2026-11-23', signup_date) < 12 THEN '6-12 months'
            WHEN months_between(DATE'2026-11-23', signup_date) < 24 THEN '1-2 years'
            ELSE '2+ years' END AS tenure,
       COUNT(*) AS customers
FROM customers
GROUP BY 1
ORDER BY MIN(signup_date) DESC
""",
)

q(
    "4.11",
    "Interval arithmetic on timestamps, plus truncating to the hour.",
    """
SELECT event_ts,
       event_ts + INTERVAL 30 MINUTES AS plus_30_min,
       event_ts - INTERVAL 1 DAY AS minus_1_day,
       CAST(event_ts AS DATE) AS event_date,
       date_trunc('hour', event_ts) AS hour_bucket
FROM web_events
LIMIT 10
""",
)

q(
    "4.12",
    "Parse and format dates from literals.",
    """
SELECT to_date('15/03/2026', 'dd/MM/yyyy') AS parsed_date,
       to_timestamp('2026-03-15 14:30:00') AS parsed_ts,
       make_date(2026, 3, 15) AS built_date,
       unix_timestamp(TIMESTAMP'2026-03-15 14:30:00') AS epoch_seconds,
       from_unixtime(1773585000) AS epoch_to_text,
       date_format(DATE'2026-03-15', 'dd MMM yyyy') AS pretty
""",
)

q(
    "4.13",
    "For each logged-in user, how many days between first and last event?",
    """
SELECT user_id, MIN(event_ts) AS first_ts, MAX(event_ts) AS last_ts,
       ROUND((unix_timestamp(MAX(event_ts)) - unix_timestamp(MIN(event_ts))) / 86400, 1) AS span_days
FROM web_events
WHERE user_id IS NOT NULL
GROUP BY user_id
ORDER BY span_days DESC
LIMIT 10
""",
)

q(
    "4.14",
    "Weekday vs weekend: total orders and orders per calendar day.",
    """
SELECT CASE WHEN dayofweek(order_ts) IN (1, 7) THEN 'weekend' ELSE 'weekday' END AS day_type,
       COUNT(*) AS orders,
       ROUND(COUNT(*) / COUNT(DISTINCT CAST(order_ts AS DATE)), 1) AS orders_per_day
FROM orders
GROUP BY 1
""",
)

q(
    "4.15",
    "Timestamps are stored in UTC. Count orders by hour of day in India time.",
    """
SELECT hour(from_utc_timestamp(order_ts, 'Asia/Kolkata')) AS ist_hour, COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1
""",
)

q(
    "4.16",
    "Orders per Indian fiscal year (April to March). Label by the year in which it starts.",
    """
SELECT CASE WHEN month(order_ts) >= 4 THEN year(order_ts) ELSE year(order_ts) - 1 END AS fiscal_year_start,
       COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1
""",
)

q(
    "4.17",
    "Orders per week. date_trunc('week', ...) returns the Monday of that week.",
    """
SELECT CAST(date_trunc('week', order_ts) AS DATE) AS week_start, COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1 DESC
LIMIT 10
""",
)


section(
    "LEVEL 5: JOINS",
    """

""",
)

q(
    "5.1",
    "Each order with the customer name (inner join).",
    """
SELECT o.order_id, c.customer_name, o.status
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
LIMIT 10
""",
)

q(
    "5.2",
    "Orders per city.",
    """
SELECT c.city, COUNT(*) AS orders
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
GROUP BY c.city
ORDER BY orders DESC
""",
)

q(
    "5.3",
    "Every customer with their order count, including customers with zero orders. COUNT(o.order_id) ignores the NULLs a LEFT JOIN creates, COUNT(*) would wrongly give 1.",
    """
SELECT c.customer_id, c.customer_name, COUNT(o.order_id) AS orders
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.customer_id
GROUP BY c.customer_id, c.customer_name
ORDER BY orders ASC, c.customer_id
LIMIT 10
""",
)

q(
    "5.4",
    "(classic) Customers who never ordered. Three equivalent ways, check the counts match.",
    """
SELECT COUNT(*) AS never_ordered_leftjoin
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.customer_id
WHERE o.order_id IS NULL
""",
    """
SELECT COUNT(*) AS never_ordered_not_exists
FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id)
""",
    """
SELECT COUNT(*) AS never_ordered_anti
FROM customers c
LEFT ANTI JOIN orders o ON o.customer_id = c.customer_id
""",
)

q(
    "5.5",
    "Data quality: orders whose customer_id does not exist in customers (orphans).",
    """
SELECT o.customer_id, COUNT(*) AS orphan_orders
FROM orders o
LEFT ANTI JOIN customers c ON o.customer_id = c.customer_id
GROUP BY o.customer_id
ORDER BY orphan_orders DESC
LIMIT 10
""",
)

q(
    "5.6",
    "Customers who have at least one delivered order (semi join, no duplicate rows).",
    """
SELECT COUNT(*) AS customers_with_delivered
FROM customers c
LEFT SEMI JOIN orders o ON o.customer_id = c.customer_id AND o.status = 'delivered'
""",
)

q(
    "5.7",
    "Revenue by product category and year (three tables).",
    """
SELECT p.category, year(o.order_ts) AS yr, ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
FROM order_items i
JOIN orders o ON o.order_id = i.order_id
JOIN products p ON p.product_id = i.product_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY p.category, year(o.order_ts)
ORDER BY p.category, yr
""",
)

q(
    "5.8",
    "Top 10 customers by revenue.",
    """
SELECT c.customer_id, c.customer_name, ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
FROM customers c
JOIN orders o ON o.customer_id = c.customer_id
JOIN order_items i ON i.order_id = o.order_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY c.customer_id, c.customer_name
ORDER BY revenue DESC
LIMIT 10
""",
)

q(
    "5.9",
    "Self join: each employee next to their manager, then employees who earn more than their manager.",
    """
SELECT e.emp_name, e.salary, m.emp_name AS manager_name, m.salary AS manager_salary
FROM employees e
JOIN employees m ON e.manager_id = m.emp_id
WHERE e.salary > m.salary
ORDER BY e.salary - m.salary DESC
LIMIT 10
""",
)

q(
    "5.10",
    "Self join several times: management chain (up to 3 levels) of employee 250.",
    """
SELECT e.emp_id, e.emp_name, m1.emp_name AS manager_1, m2.emp_name AS manager_2, m3.emp_name AS manager_3
FROM employees e
LEFT JOIN employees m1 ON e.manager_id = m1.emp_id
LEFT JOIN employees m2 ON m1.manager_id = m2.emp_id
LEFT JOIN employees m3 ON m2.manager_id = m3.emp_id
WHERE e.emp_id = 250
""",
)

q(
    "5.11",
    "Who are the top 10 referrers? Self join customers on referrer_id.",
    """
SELECT r.customer_id AS referrer_id, r.customer_name AS referrer_name, COUNT(*) AS referred_customers
FROM customers c
JOIN customers r ON c.referrer_id = r.customer_id
GROUP BY r.customer_id, r.customer_name
ORDER BY referred_customers DESC, r.customer_id
LIMIT 10
""",
)

q(
    "5.12",
    "CROSS JOIN to build a complete segment x channel grid, so combinations with zero orders still show.",
    """
WITH seg AS (SELECT DISTINCT segment FROM customers),
     ch AS (SELECT DISTINCT channel FROM orders),
     cnt AS (SELECT c.segment, o.channel, COUNT(*) AS orders
             FROM orders o JOIN customers c ON o.customer_id = c.customer_id
             GROUP BY c.segment, o.channel)
SELECT seg.segment, ch.channel, COALESCE(cnt.orders, 0) AS orders
FROM seg
CROSS JOIN ch
LEFT JOIN cnt ON cnt.segment = seg.segment AND cnt.channel = ch.channel
ORDER BY seg.segment, ch.channel
""",
)

q(
    "5.13",
    "Non-equi join: pairs of employees in the same department with the same salary.",
    """
SELECT a.dept, a.emp_name AS emp_a, b.emp_name AS emp_b, a.salary
FROM employees a
JOIN employees b ON a.dept = b.dept AND a.salary = b.salary AND a.emp_id < b.emp_id
ORDER BY a.dept, a.salary
LIMIT 10
""",
)


section(
    "LEVEL 6: SUBQUERIES, CTEs, SET OPERATIONS",
    """

""",
)

q(
    "6.1",
    "Products priced above the average price (scalar subquery).",
    """
SELECT product_id, product_name, list_price
FROM products
WHERE list_price > (SELECT AVG(list_price) FROM products)
ORDER BY list_price
LIMIT 10
""",
)

q(
    "6.2",
    "Customers who have at least one cancelled order (IN subquery).",
    """
SELECT customer_id, customer_name
FROM customers
WHERE customer_id IN (SELECT customer_id FROM orders WHERE status = 'cancelled')
LIMIT 10
""",
)

q(
    "6.3",
    "Employees who earn more than their own department's average (correlated subquery).",
    """
SELECT emp_name, dept, salary
FROM employees e
WHERE salary > (SELECT AVG(salary) FROM employees x WHERE x.dept = e.dept)
ORDER BY dept, salary DESC
LIMIT 15
""",
)

q(
    "6.4",
    "Customers with an order in 2026 (EXISTS).",
    """
SELECT COUNT(*) AS customers_active_2026
FROM customers c
WHERE EXISTS (SELECT 1 FROM orders o
              WHERE o.customer_id = c.customer_id AND o.order_ts >= '2026-01-01')
""",
)

q(
    "6.5",
    "CTE: build order totals first, then average order value per channel.",
    """
WITH order_totals AS (
  SELECT order_id, SUM(quantity * unit_price) AS order_total
  FROM order_items
  GROUP BY order_id
)
SELECT o.channel, COUNT(*) AS orders, ROUND(AVG(t.order_total), 2) AS avg_order_value
FROM orders o
JOIN order_totals t ON t.order_id = o.order_id
GROUP BY o.channel
ORDER BY avg_order_value DESC
""",
)

q(
    "6.6",
    "Chained CTEs: customers whose total spend is above 3x the average customer spend.",
    """
WITH order_totals AS (
  SELECT order_id, SUM(quantity * unit_price) AS order_total FROM order_items GROUP BY order_id
),
customer_spend AS (
  SELECT o.customer_id, SUM(t.order_total) AS spend
  FROM orders o JOIN order_totals t ON t.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY o.customer_id
)
SELECT customer_id, ROUND(spend, 2) AS spend
FROM customer_spend
WHERE spend > 3 * (SELECT AVG(spend) FROM customer_spend)
ORDER BY spend DESC
LIMIT 10
""",
)

q(
    "6.7",
    "UNION ALL stacks results and keeps duplicates. Orders vs web events per day.",
    """
SELECT 'order' AS source, CAST(order_ts AS DATE) AS d, COUNT(*) AS n FROM orders GROUP BY 2
UNION ALL
SELECT 'event', CAST(event_ts AS DATE), COUNT(*) FROM web_events GROUP BY 2
ORDER BY d DESC, source
LIMIT 10
""",
)

q(
    "6.8",
    "UNION removes duplicates, UNION ALL does not. Compare the counts.",
    """
SELECT COUNT(*) AS union_all_rows
FROM (SELECT segment FROM customers UNION ALL SELECT segment FROM customers) t
""",
    """
SELECT COUNT(*) AS union_rows
FROM (SELECT segment FROM customers UNION SELECT segment FROM customers) t
""",
)

q(
    "6.9",
    "EXCEPT and INTERSECT: users seen in web events who never placed an order, and users who did both.",
    """
SELECT COUNT(*) AS browsers_without_orders
FROM (SELECT DISTINCT user_id FROM web_events WHERE user_id IS NOT NULL
      EXCEPT
      SELECT DISTINCT customer_id FROM orders) t
""",
    """
SELECT COUNT(*) AS browsers_and_buyers
FROM (SELECT DISTINCT user_id FROM web_events WHERE user_id IS NOT NULL
      INTERSECT
      SELECT DISTINCT customer_id FROM orders) t
""",
)

q(
    "6.10",
    "(classic) The NOT IN trap. referrer_id contains NULLs, so the first query returns 0, which is wrong.",
    """
SELECT COUNT(*) AS wrong_answer
FROM customers
WHERE customer_id NOT IN (SELECT referrer_id FROM customers)
""",
    """
SELECT COUNT(*) AS customers_who_never_referred
FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM customers r WHERE r.referrer_id = c.customer_id)
""",
)


section(
    "LEVEL 7: DATA MANIPULATION AND CLEANING",
    """
Part A transforms messy values (strings, dates, JSON, arrays, pivot).
Part B creates and loads tables (CTAS, INSERT).
UPDATE, DELETE and MERGE need a Delta or Iceberg table, see the template in Level 11.
""",
)

q(
    "7.1",
    "Clean names: lower, trim, collapse repeated spaces, proper case.",
    """
SELECT raw_id, full_name,
       initcap(regexp_replace(trim(lower(full_name)), '[ ]+', ' ')) AS clean_name
FROM raw_signups
LIMIT 10
""",
)

q(
    "7.2",
    "Standardise phone numbers: keep digits, take the last 10, add +91.",
    """
SELECT phone,
       right(regexp_replace(phone, '[^0-9]', ''), 10) AS phone_10,
       concat('+91', right(regexp_replace(phone, '[^0-9]', ''), 10)) AS phone_e164
FROM raw_signups
LIMIT 10
""",
)

q(
    "7.3",
    "(classic) Parse a date column that has three different formats.",
    """
SELECT signup_date_str,
       CASE WHEN signup_date_str RLIKE '^[0-9]{4}-' THEN to_date(signup_date_str, 'yyyy-MM-dd')
            WHEN signup_date_str RLIKE '^[0-9]{2}/' THEN to_date(signup_date_str, 'dd/MM/yyyy')
            ELSE to_date(signup_date_str, 'MMM d, yyyy') END AS signup_date
FROM raw_signups
LIMIT 10
""",
)

q(
    "7.4",
    "Turn amount text like 1,234.50 into a decimal and total it.",
    """
SELECT ROUND(SUM(CAST(regexp_replace(amount_str, ',', '') AS DECIMAL(12, 2))), 2) AS total_amount
FROM raw_signups
""",
)

q(
    "7.5",
    "One row per tag: split a comma separated string and explode it.",
    """
SELECT raw_id, trim(tag) AS tag
FROM raw_signups
LATERAL VIEW explode(split(tags, ',')) t AS tag
WHERE tags IS NOT NULL
LIMIT 10
""",
)

q(
    "7.6",
    "Most common tags.",
    """
SELECT trim(tag) AS tag, COUNT(*) AS uses
FROM raw_signups
LATERAL VIEW explode(split(tags, ',')) t AS tag
WHERE tags IS NOT NULL
GROUP BY trim(tag)
ORDER BY uses DESC
""",
)

q(
    "7.7",
    "Roll rows back up: the distinct channels each customer has used, as one sorted text value.",
    """
SELECT customer_id, concat_ws(',', sort_array(collect_set(channel))) AS channels_used
FROM orders
GROUP BY customer_id
ORDER BY customer_id
LIMIT 10
""",
)

q(
    "7.8",
    "Read JSON text. get_json_object for quick picks, from_json for a proper struct.",
    """
SELECT event_id,
       get_json_object(properties, '$.utm_source') AS utm_source,
       CAST(get_json_object(properties, '$.value') AS DOUBLE) AS value
FROM web_events
LIMIT 10
""",
    """
SELECT event_id, p.utm_source, p.device, p.value
FROM (SELECT event_id, from_json(properties, 'utm_source STRING, device STRING, value DOUBLE') AS p
      FROM web_events) t
LIMIT 10
""",
)

q(
    "7.9",
    "Pivot rows into columns: order counts per channel for three statuses.",
    """
SELECT *
FROM (SELECT channel, status, order_id FROM orders)
PIVOT (COUNT(order_id) FOR status IN ('delivered', 'cancelled', 'returned'))
ORDER BY channel
""",
)

q(
    "7.10",
    "Unpivot columns back into rows with stack.",
    """
WITH p AS (
  SELECT * FROM (SELECT channel, status, order_id FROM orders)
  PIVOT (COUNT(order_id) FOR status IN ('delivered', 'cancelled', 'returned'))
)
SELECT channel, stack(3, 'delivered', delivered, 'cancelled', cancelled, 'returned', returned) AS (status, n)
FROM p
ORDER BY channel, status
""",
)

q(
    "7.11",
    "Arrays and higher-order functions: transform, filter, aggregate, exists.",
    """
SELECT transform(array(1, 2, 3, 4), x -> x * 10) AS times_ten,
       filter(array(1, 2, 3, 4), x -> x % 2 = 0) AS evens,
       aggregate(array(1, 2, 3, 4), 0, (acc, x) -> acc + x) AS total,
       exists(array(1, 2, 3), x -> x > 2) AS has_big
""",
)

q(
    "7.12",
    "Arrays on real data: build a basket per order, then count orders containing both product 1 and product 2.",
    """
WITH baskets AS (
  SELECT order_id, collect_set(product_id) AS products FROM order_items GROUP BY order_id
)
SELECT COUNT(*) AS orders_with_both, MAX(size(products)) AS biggest_basket
FROM baskets
WHERE array_contains(products, 1) AND array_contains(products, 2)
""",
)

q(
    "7.13",
    "Safe casting: try_cast returns NULL instead of failing on bad text (Spark 3.4+).",
    """
SELECT try_cast('abc' AS INT) AS bad_value, try_cast('42' AS INT) AS good_value
""",
)

q(
    "7.14",
    "Part B. A reusable named result: a temporary view.",
    """
CREATE OR REPLACE TEMP VIEW order_totals AS
SELECT order_id, SUM(quantity * unit_price) AS order_total
FROM order_items
GROUP BY order_id
""",
    """
SELECT * FROM order_totals ORDER BY order_total DESC LIMIT 5
""",
)

q(
    "7.15",
    "Part B. Create a saved table with CTAS, load more rows, then rebuild it safely.",
    """
DROP TABLE IF EXISTS gold_daily_sales
""",
    """
CREATE TABLE gold_daily_sales USING parquet AS
SELECT CAST(o.order_ts AS DATE) AS sale_date, o.channel,
       COUNT(DISTINCT o.order_id) AS orders,
       ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
FROM orders o
JOIN order_items i ON i.order_id = o.order_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY CAST(o.order_ts AS DATE), o.channel
""",
    """
SELECT COUNT(*) AS rows_in_table FROM gold_daily_sales
""",
    """
INSERT INTO gold_daily_sales VALUES (DATE'2026-11-24', 'web', 0, 0.0)
""",
    """
-- Re-running a load must not double count. INSERT OVERWRITE replaces the table with the query result.
INSERT OVERWRITE TABLE gold_daily_sales
SELECT CAST(o.order_ts AS DATE) AS sale_date, o.channel,
       COUNT(DISTINCT o.order_id) AS orders,
       ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
FROM orders o
JOIN order_items i ON i.order_id = o.order_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY CAST(o.order_ts AS DATE), o.channel
""",
    """
SELECT COUNT(*) AS rows_after_rebuild FROM gold_daily_sales
""",
)


section(
    "LEVEL 8: WINDOW FUNCTIONS",
    """
Shape: function() OVER (PARTITION BY group ORDER BY sort ROWS BETWEEN ... AND ...)
Windows keep every row, GROUP BY collapses rows. Windows run after WHERE and GROUP BY.
""",
)

q(
    "8.1",
    "Number each customer's orders in time order.",
    """
SELECT customer_id, order_id, order_ts,
       ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS order_number
FROM orders
ORDER BY customer_id, order_number
LIMIT 15
""",
)

q(
    "8.2",
    "(classic) Latest order per customer. Always add a tiebreaker to the ORDER BY.",
    """
WITH ranked AS (
  SELECT o.*, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts DESC, order_id DESC) AS rn
  FROM orders o
)
SELECT order_id, customer_id, order_ts, status
FROM ranked
WHERE rn = 1
ORDER BY customer_id
LIMIT 15
""",
)

q(
    "8.3",
    "(classic) Top 3 products by revenue inside each category.",
    """
WITH rev AS (
  SELECT p.category, p.product_id, SUM(i.quantity * i.unit_price) AS revenue
  FROM order_items i
  JOIN products p ON p.product_id = i.product_id
  GROUP BY p.category, p.product_id
),
ranked AS (
  SELECT category, product_id, revenue,
         DENSE_RANK() OVER (PARTITION BY category ORDER BY revenue DESC) AS rnk
  FROM rev
)
SELECT category, product_id, ROUND(revenue, 2) AS revenue, rnk
FROM ranked
WHERE rnk <= 3
ORDER BY category, rnk
""",
)

q(
    "8.4",
    "ROW_NUMBER vs RANK vs DENSE_RANK when salaries tie. Notice the named WINDOW clause.",
    """
SELECT dept, emp_name, salary,
       ROW_NUMBER() OVER w AS row_num,
       RANK() OVER w AS rnk,
       DENSE_RANK() OVER w AS dense_rnk
FROM employees
WINDOW w AS (PARTITION BY dept ORDER BY salary DESC)
ORDER BY dept, salary DESC, emp_name
LIMIT 30
""",
)

q(
    "8.5",
    "(classic) Second highest salary in each department.",
    """
SELECT DISTINCT dept, salary
FROM (SELECT dept, salary, DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS r
      FROM employees) t
WHERE r = 2
ORDER BY dept
""",
)

q(
    "8.6",
    "Daily revenue with a running (cumulative) total.",
    """
WITH daily AS (
  SELECT CAST(o.order_ts AS DATE) AS d, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY CAST(o.order_ts AS DATE)
)
SELECT d, ROUND(revenue, 2) AS revenue,
       ROUND(SUM(revenue) OVER (ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS running_revenue
FROM daily
ORDER BY d
LIMIT 15
""",
)

q(
    "8.7",
    "(classic) Days since the customer's previous order using LAG.",
    """
WITH o AS (
  SELECT customer_id, order_id, CAST(order_ts AS DATE) AS order_date,
         LAG(CAST(order_ts AS DATE)) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS prev_order_date
  FROM orders
  WHERE status <> 'cancelled'
)
SELECT customer_id, order_id, order_date, prev_order_date,
       datediff(order_date, prev_order_date) AS days_since_previous
FROM o
ORDER BY customer_id, order_date
LIMIT 15
""",
)

q(
    "8.8",
    "(classic) Month over month revenue growth percent.",
    """
WITH monthly AS (
  SELECT CAST(date_trunc('month', o.order_ts) AS DATE) AS month_start,
         SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY 1
)
SELECT month_start, ROUND(revenue, 2) AS revenue,
       ROUND(LAG(revenue) OVER (ORDER BY month_start), 2) AS prev_revenue,
       ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY month_start))
             / LAG(revenue) OVER (ORDER BY month_start), 2) AS mom_growth_pct
FROM monthly
ORDER BY month_start
""",
)

q(
    "8.9",
    "Share of total: each category's percent of all revenue.",
    """
WITH cat AS (
  SELECT p.category, SUM(i.quantity * i.unit_price) AS revenue
  FROM order_items i JOIN products p ON p.product_id = i.product_id
  GROUP BY p.category
)
SELECT category, ROUND(revenue, 2) AS revenue,
       ROUND(100.0 * revenue / SUM(revenue) OVER (), 2) AS pct_of_total
FROM cat
ORDER BY revenue DESC
""",
)

q(
    "8.10",
    "7-day moving average of daily revenue, by rows and by true calendar days. The RANGE version orders by a day number so missing days are handled correctly.",
    """
WITH daily AS (
  SELECT CAST(o.order_ts AS DATE) AS d, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY CAST(o.order_ts AS DATE)
)
SELECT d, ROUND(revenue, 2) AS revenue,
       ROUND(AVG(revenue) OVER (ORDER BY d ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS ma7_rows,
       ROUND(AVG(revenue) OVER (ORDER BY unix_date(d) RANGE BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS ma7_days
FROM daily
ORDER BY d DESC
LIMIT 10
""",
)

q(
    "8.11",
    "NTILE: split buyers into 4 spend quartiles and summarise each.",
    """
WITH spend AS (
  SELECT o.customer_id, SUM(i.quantity * i.unit_price) AS spend
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY o.customer_id
),
q AS (SELECT customer_id, spend, NTILE(4) OVER (ORDER BY spend) AS quartile FROM spend)
SELECT quartile, COUNT(*) AS customers, ROUND(MIN(spend), 2) AS min_spend, ROUND(MAX(spend), 2) AS max_spend
FROM q
GROUP BY quartile
ORDER BY quartile
""",
)

q(
    "8.12",
    "FIRST_VALUE and LAST_VALUE: first and latest channel per customer. LAST_VALUE needs an explicit full frame, otherwise it only sees up to the current row.",
    """
SELECT DISTINCT customer_id,
       FIRST_VALUE(channel) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS first_channel,
       LAST_VALUE(channel) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id
                                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS latest_channel
FROM orders
ORDER BY customer_id
LIMIT 15
""",
)

q(
    "8.13",
    "Compare each employee with their department: difference from average and percent rank.",
    """
SELECT dept, emp_name, salary,
       ROUND(salary - AVG(salary) OVER (PARTITION BY dept), 0) AS diff_from_dept_avg,
       ROUND(PERCENT_RANK() OVER (PARTITION BY dept ORDER BY salary), 2) AS pct_rank
FROM employees
ORDER BY dept, salary DESC
LIMIT 15
""",
)


section(
    "LEVEL 9: TIME SERIES AND CALENDAR WORK (advanced dates)",
    """

""",
)

q(
    "9.1",
    "Generate a calendar of dates with sequence and explode.",
    """
SELECT explode(sequence(DATE'2026-11-01', DATE'2026-11-10', INTERVAL 1 DAY)) AS d
""",
)

q(
    "9.2",
    "(classic) Fill gaps: daily returned-order counts for Oct and Nov 2026 with zeros on empty days.",
    """
WITH cal AS (SELECT explode(sequence(DATE'2026-10-01', DATE'2026-11-23', INTERVAL 1 DAY)) AS d),
     ret AS (SELECT CAST(order_ts AS DATE) AS d, COUNT(*) AS returns
             FROM orders WHERE status = 'returned' GROUP BY CAST(order_ts AS DATE))
SELECT cal.d, COALESCE(ret.returns, 0) AS returns
FROM cal
LEFT JOIN ret ON cal.d = ret.d
ORDER BY cal.d
""",
)

q(
    "9.3",
    "Month spine: orders per month for every month from 2024-01 to 2026-11.",
    """
WITH months AS (SELECT explode(sequence(DATE'2024-01-01', DATE'2026-11-01', INTERVAL 1 MONTH)) AS month_start),
     m AS (SELECT CAST(date_trunc('month', order_ts) AS DATE) AS month_start, COUNT(*) AS orders
           FROM orders GROUP BY 1)
SELECT months.month_start, COALESCE(m.orders, 0) AS orders
FROM months
LEFT JOIN m ON m.month_start = months.month_start
ORDER BY months.month_start
""",
)

q(
    "9.4",
    "Rolling 30-day revenue with a range join on a daily table.",
    """
WITH daily AS (
  SELECT CAST(o.order_ts AS DATE) AS d, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY CAST(o.order_ts AS DATE)
)
SELECT a.d, ROUND(SUM(b.revenue), 2) AS rolling_30d_revenue
FROM daily a
JOIN daily b ON b.d BETWEEN date_sub(a.d, 29) AND a.d
GROUP BY a.d
ORDER BY a.d DESC
LIMIT 10
""",
)

q(
    "9.5",
    "Month-to-date revenue: the running total resets at the start of every month.",
    """
WITH daily AS (
  SELECT CAST(o.order_ts AS DATE) AS d, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY CAST(o.order_ts AS DATE)
)
SELECT d, ROUND(revenue, 2) AS revenue,
       ROUND(SUM(revenue) OVER (PARTITION BY date_trunc('month', d) ORDER BY d
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS month_to_date
FROM daily
ORDER BY d DESC
LIMIT 10
""",
)

q(
    "9.6",
    "Year over year: compare each month with the same month a year earlier. LAG(..., 12) only works because every month is present. Use a month spine if gaps are possible.",
    """
WITH monthly AS (
  SELECT CAST(date_trunc('month', o.order_ts) AS DATE) AS month_start,
         SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY 1
)
SELECT month_start, ROUND(revenue, 2) AS revenue,
       ROUND(LAG(revenue, 12) OVER (ORDER BY month_start), 2) AS same_month_last_year,
       ROUND(100.0 * (revenue - LAG(revenue, 12) OVER (ORDER BY month_start))
             / LAG(revenue, 12) OVER (ORDER BY month_start), 2) AS yoy_pct
FROM monthly
ORDER BY month_start DESC
LIMIT 12
""",
)

q(
    "9.7",
    "Weekdays between shipping and delivery: build the date list for each order and filter out weekends.",
    """
SELECT order_id, ship_date, delivery_date,
       datediff(delivery_date, ship_date) AS calendar_days,
       size(filter(sequence(ship_date, delivery_date), x -> dayofweek(x) NOT IN (1, 7))) AS weekdays_in_range
FROM orders
WHERE delivery_date IS NOT NULL AND delivery_date >= ship_date
LIMIT 15
""",
)

q(
    "9.8",
    "(classic) Cohort table: customers grouped by first-order month, counted by months since that first month.",
    """
WITH first_orders AS (
  SELECT customer_id, date_trunc('month', MIN(order_ts)) AS cohort_month
  FROM orders WHERE status <> 'cancelled' GROUP BY customer_id
),
activity AS (
  SELECT DISTINCT customer_id, date_trunc('month', order_ts) AS active_month
  FROM orders WHERE status <> 'cancelled'
)
SELECT CAST(f.cohort_month AS DATE) AS cohort_month,
       CAST(months_between(a.active_month, f.cohort_month) AS INT) AS month_index,
       COUNT(DISTINCT a.customer_id) AS customers
FROM first_orders f
JOIN activity a ON a.customer_id = f.customer_id
GROUP BY 1, 2
ORDER BY 1, 2
LIMIT 20
""",
)

q(
    "9.9",
    "Turn the cohort counts into retention percent relative to month 0.",
    """
WITH first_orders AS (
  SELECT customer_id, date_trunc('month', MIN(order_ts)) AS cohort_month
  FROM orders WHERE status <> 'cancelled' GROUP BY customer_id
),
activity AS (
  SELECT DISTINCT customer_id, date_trunc('month', order_ts) AS active_month
  FROM orders WHERE status <> 'cancelled'
),
cohort AS (
  SELECT CAST(f.cohort_month AS DATE) AS cohort_month,
         CAST(months_between(a.active_month, f.cohort_month) AS INT) AS month_index,
         COUNT(DISTINCT a.customer_id) AS customers
  FROM first_orders f JOIN activity a ON a.customer_id = f.customer_id
  GROUP BY 1, 2
)
SELECT cohort_month, month_index, customers,
       ROUND(100.0 * customers / FIRST_VALUE(customers) OVER (PARTITION BY cohort_month ORDER BY month_index), 1) AS retention_pct
FROM cohort
ORDER BY cohort_month, month_index
LIMIT 20
""",
)


section(
    "LEVEL 10: ADVANCED ANALYTICS PATTERNS",
    """

""",
)

q(
    "10.1",
    "(classic) Gaps and islands: users active on 2 or more consecutive days. Trick: date minus ROW_NUMBER stays constant inside a streak. Change >= 2 to >= 3 for longer streaks.",
    """
WITH days AS (
  SELECT DISTINCT user_id, CAST(event_ts AS DATE) AS d
  FROM web_events WHERE user_id IS NOT NULL
),
numbered AS (
  SELECT user_id, d, date_sub(d, CAST(ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY d) AS INT)) AS grp
  FROM days
)
SELECT user_id, MIN(d) AS streak_start, MAX(d) AS streak_end, COUNT(*) AS streak_days
FROM numbered
GROUP BY user_id, grp
HAVING COUNT(*) >= 2
ORDER BY streak_days DESC, user_id
LIMIT 15
""",
)

q(
    "10.2",
    "(classic) Sessionization: a new session starts after 30 minutes of inactivity. Pattern: LAG to see the previous event, CASE to flag a break, running SUM to number the sessions.",
    """
WITH ordered AS (
  SELECT user_id, event_ts,
         LAG(event_ts) OVER (PARTITION BY user_id ORDER BY event_ts) AS prev_ts
  FROM web_events
  WHERE user_id IS NOT NULL
),
flagged AS (
  SELECT user_id, event_ts,
         CASE WHEN prev_ts IS NULL OR unix_timestamp(event_ts) - unix_timestamp(prev_ts) > 1800
              THEN 1 ELSE 0 END AS new_session
  FROM ordered
),
sessions AS (
  SELECT user_id, event_ts,
         SUM(new_session) OVER (PARTITION BY user_id ORDER BY event_ts
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_no
  FROM flagged
)
SELECT user_id, session_no,
       MIN(event_ts) AS session_start, MAX(event_ts) AS session_end,
       COUNT(*) AS events,
       ROUND((unix_timestamp(MAX(event_ts)) - unix_timestamp(MIN(event_ts))) / 60.0, 1) AS minutes
FROM sessions
GROUP BY user_id, session_no
ORDER BY events DESC, user_id
LIMIT 15
""",
)

q(
    "10.3",
    "(classic) Ordered funnel: view then cart then checkout then purchase, per user, with step timestamps.",
    """
WITH steps AS (
  SELECT user_id,
         MIN(CASE WHEN event_type = 'page_view' THEN event_ts END) AS t_view,
         MIN(CASE WHEN event_type = 'add_to_cart' THEN event_ts END) AS t_cart,
         MIN(CASE WHEN event_type = 'checkout_start' THEN event_ts END) AS t_checkout,
         MIN(CASE WHEN event_type = 'purchase' THEN event_ts END) AS t_purchase
  FROM web_events
  WHERE user_id IS NOT NULL
  GROUP BY user_id
)
SELECT COUNT(t_view) AS viewed,
       COUNT(CASE WHEN t_cart > t_view THEN 1 END) AS carted,
       COUNT(CASE WHEN t_checkout > t_cart AND t_cart > t_view THEN 1 END) AS reached_checkout,
       COUNT(CASE WHEN t_purchase > t_checkout AND t_checkout > t_cart AND t_cart > t_view THEN 1 END) AS purchased
FROM steps
""",
)

q(
    "10.4",
    "RFM scoring: recency, frequency, monetary, each split into 5 groups with NTILE (5 is best).",
    """
WITH base AS (
  SELECT o.customer_id,
         datediff(DATE'2026-11-23', CAST(MAX(o.order_ts) AS DATE)) AS recency_days,
         COUNT(DISTINCT o.order_id) AS frequency,
         SUM(i.quantity * i.unit_price) AS monetary
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status <> 'cancelled'
  GROUP BY o.customer_id
)
SELECT customer_id, recency_days, frequency, ROUND(monetary, 2) AS monetary,
       NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
       NTILE(5) OVER (ORDER BY frequency) AS f_score,
       NTILE(5) OVER (ORDER BY monetary) AS m_score
FROM base
ORDER BY monetary DESC
LIMIT 10
""",
)

q(
    "10.5",
    "Pareto: how many customers produce 80 percent of revenue?",
    """
WITH cust AS (
  SELECT o.customer_id, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY o.customer_id
),
cum AS (
  SELECT customer_id, revenue,
         SUM(revenue) OVER (ORDER BY revenue DESC, customer_id
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) / SUM(revenue) OVER () AS cum_share
  FROM cust
)
SELECT COUNT(*) AS customers_for_80_pct, (SELECT COUNT(*) FROM cust) AS total_customers
FROM cum
WHERE cum_share <= 0.8
""",
)

q(
    "10.6",
    "Market basket: products most often bought together in the same order.",
    """
SELECT a.product_id AS product_a, b.product_id AS product_b, COUNT(DISTINCT a.order_id) AS orders_together
FROM order_items a
JOIN order_items b ON a.order_id = b.order_id AND a.product_id < b.product_id
GROUP BY a.product_id, b.product_id
ORDER BY orders_together DESC, product_a, product_b
LIMIT 10
""",
)

q(
    "10.7",
    "New vs returning customers each month.",
    """
WITH first_order AS (
  SELECT customer_id, date_trunc('month', MIN(order_ts)) AS first_month
  FROM orders GROUP BY customer_id
)
SELECT CAST(date_trunc('month', o.order_ts) AS DATE) AS month_start,
       COUNT(DISTINCT CASE WHEN date_trunc('month', o.order_ts) = f.first_month THEN o.customer_id END) AS new_customers,
       COUNT(DISTINCT CASE WHEN date_trunc('month', o.order_ts) > f.first_month THEN o.customer_id END) AS returning_customers
FROM orders o
JOIN first_order f ON f.customer_id = o.customer_id
GROUP BY 1
ORDER BY 1 DESC
LIMIT 12
""",
)

q(
    "10.8",
    "Repeat purchase: what percent of buyers place a second order within 30 days of their first?",
    """
WITH ranked AS (
  SELECT customer_id, order_ts, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts) AS rn
  FROM orders WHERE status <> 'cancelled'
),
pairs AS (
  SELECT customer_id,
         MAX(CASE WHEN rn = 1 THEN order_ts END) AS first_ts,
         MAX(CASE WHEN rn = 2 THEN order_ts END) AS second_ts
  FROM ranked GROUP BY customer_id
)
SELECT COUNT(*) AS buyers,
       COUNT_IF(second_ts IS NOT NULL AND second_ts <= first_ts + INTERVAL 30 DAYS) AS repeat_within_30d,
       ROUND(100.0 * COUNT_IF(second_ts IS NOT NULL AND second_ts <= first_ts + INTERVAL 30 DAYS) / COUNT(*), 2) AS repeat_pct
FROM pairs
""",
)

q(
    "10.9",
    "Churn: buyers whose last order was more than 90 days before 2026-11-23.",
    """
WITH last_orders AS (
  SELECT customer_id, MAX(order_ts) AS last_order_ts
  FROM orders WHERE status <> 'cancelled' GROUP BY customer_id
)
SELECT COUNT(*) AS total_buyers,
       COUNT_IF(last_order_ts < date_sub(DATE'2026-11-23', 90)) AS churned_90d
FROM last_orders
""",
)

q(
    "10.10",
    "Median and percentiles of order value. percentile_approx is fast, percentile is exact.",
    """
WITH t AS (SELECT order_id, SUM(quantity * unit_price) AS order_total FROM order_items GROUP BY order_id)
SELECT ROUND(AVG(order_total), 2) AS mean_value,
       percentile_approx(order_total, array(0.5, 0.9, 0.99)) AS p50_p90_p99,
       ROUND(percentile(order_total, 0.5), 2) AS exact_median
FROM t
""",
)

q(
    "10.11",
    "Outliers: orders more than 2.5 standard deviations above their channel's average.",
    """
WITH t AS (
  SELECT o.order_id, o.channel, SUM(i.quantity * i.unit_price) AS order_total
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  GROUP BY o.order_id, o.channel
),
z AS (
  SELECT order_id, channel, order_total,
         (order_total - AVG(order_total) OVER (PARTITION BY channel))
           / STDDEV_SAMP(order_total) OVER (PARTITION BY channel) AS z_score
  FROM t
)
SELECT order_id, channel, ROUND(order_total, 2) AS order_total, ROUND(z_score, 2) AS z_score
FROM z
WHERE z_score > 2.5
ORDER BY z_score DESC
LIMIT 10
""",
)


section(
    "LEVEL 11: DATA ENGINEERING PATTERNS",
    """

""",
)

q(
    "11.1",
    "(classic) Latest state per key from a change feed (CDC). Ignore customers whose latest change is a delete.",
    """
WITH ranked AS (
  SELECT u.*, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, update_id DESC) AS rn
  FROM customer_updates u
)
SELECT customer_id, new_city, new_segment, updated_at
FROM ranked
WHERE rn = 1 AND op <> 'DELETE'
ORDER BY customer_id
LIMIT 10
""",
)

q(
    "11.2",
    "(classic) SCD Type 2: turn the change feed into validity ranges with valid_from, valid_to and is_current.",
    """
WITH changes AS (
  SELECT customer_id, new_city AS city, new_segment AS segment, updated_at
  FROM customer_updates WHERE op = 'UPDATE'
)
SELECT customer_id, city, segment,
       updated_at AS valid_from,
       COALESCE(LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at),
                TIMESTAMP'9999-12-31 00:00:00') AS valid_to,
       LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at) IS NULL AS is_current
FROM changes
ORDER BY customer_id, valid_from
LIMIT 15
""",
)

q(
    "11.3",
    "Point-in-time join: which segment was each customer in when they placed the order? Orders before a customer's first change get NULL, which is why real SCD2 tables also keep an initial row.",
    """
WITH scd AS (
  SELECT customer_id, new_segment AS segment, updated_at AS valid_from,
         COALESCE(LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at),
                  TIMESTAMP'9999-12-31 00:00:00') AS valid_to
  FROM customer_updates WHERE op = 'UPDATE'
)
SELECT s.segment AS segment_at_order_time, COUNT(*) AS orders
FROM orders o
LEFT JOIN scd s
  ON s.customer_id = o.customer_id AND o.order_ts >= s.valid_from AND o.order_ts < s.valid_to
WHERE o.customer_id <= 600
GROUP BY s.segment
ORDER BY orders DESC
""",
)

q(
    "11.4",
    "Data quality suite: one query that lists failed-row counts for several checks.",
    """
SELECT 'orders_duplicate_ids' AS check_name, COUNT(*) AS failed_rows
FROM (SELECT order_id FROM orders GROUP BY order_id HAVING COUNT(*) > 1) d
UNION ALL
SELECT 'orders_orphan_customer', COUNT(*)
FROM orders o LEFT ANTI JOIN customers c ON o.customer_id = c.customer_id
UNION ALL
SELECT 'orders_shipped_before_ordered', COUNT(*)
FROM orders WHERE ship_date < CAST(order_ts AS DATE)
UNION ALL
SELECT 'orders_delivered_without_date', COUNT(*)
FROM orders WHERE status = 'delivered' AND delivery_date IS NULL
UNION ALL
SELECT 'orders_discount_out_of_range', COUNT(*)
FROM orders WHERE discount_pct < 0 OR discount_pct > 100
UNION ALL
SELECT 'customers_missing_email', COUNT(*)
FROM customers WHERE email IS NULL
UNION ALL
SELECT 'web_events_duplicate_event_id', COUNT(*)
FROM (SELECT event_id FROM web_events GROUP BY event_id HAVING COUNT(*) > 1) d2
""",
)

q(
    "11.5",
    "Reconciliation: a row count, distinct key count and checksum, then a row-level diff with EXCEPT.",
    """
SELECT COUNT(*) AS n_rows, COUNT(DISTINCT order_id) AS distinct_ids,
       SUM(CAST(hash(order_id, customer_id, status) AS BIGINT)) AS fingerprint
FROM orders
""",
    """
SELECT status, COUNT(*) AS rows_missing_from_copy
FROM (SELECT * FROM orders
      EXCEPT
      SELECT * FROM orders WHERE status <> 'pending') t
GROUP BY status
""",
)

q(
    "11.6",
    "Subtotals and grand total in one query with ROLLUP. grouping() is 1 on the subtotal rows.",
    """
SELECT p.category, o.channel,
       ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue,
       grouping(p.category) AS is_all_categories,
       grouping(o.channel) AS is_all_channels
FROM order_items i
JOIN orders o ON o.order_id = i.order_id
JOIN products p ON p.product_id = i.product_id
GROUP BY ROLLUP (p.category, o.channel)
ORDER BY p.category, o.channel
""",
)

q(
    "11.7",
    "Keys: a stable hash key from business columns, plus a random UUID.",
    """
SELECT order_id, customer_id,
       md5(concat_ws('|', CAST(order_id AS STRING), CAST(customer_id AS STRING))) AS row_hash_key,
       uuid() AS random_id
FROM orders
LIMIT 5
""",
)

q(
    "11.8",
    "Sampling a table for quick experiments.",
    """
SELECT COUNT(*) AS sampled_rows FROM orders TABLESAMPLE (1 PERCENT)
""",
)

q(
    "11.9",
    "Spot skew: do a few keys dominate? Compare the busiest customers with the average.",
    """
SELECT customer_id, COUNT(*) AS orders,
       ROUND(COUNT(*) / (SELECT COUNT(*) / COUNT(DISTINCT customer_id) FROM orders), 1) AS times_average
FROM orders
GROUP BY customer_id
ORDER BY orders DESC
LIMIT 10
""",
)

q(
    "11.10",
    "Read the plan. A broadcast hint ships the small table to every executor and avoids a big shuffle.",
    """
EXPLAIN FORMATTED
SELECT /*+ BROADCAST(p) */ p.category, SUM(i.quantity * i.unit_price) AS revenue
FROM order_items i
JOIN products p ON p.product_id = i.product_id
GROUP BY p.category
""",
)

q(
    "11.11",
    "Partitioned table: write by month, then check the plan to see partition pruning (PartitionFilters).",
    """
DROP TABLE IF EXISTS fact_orders
""",
    """
CREATE TABLE fact_orders USING parquet PARTITIONED BY (order_month) AS
SELECT order_id, customer_id, order_ts, status, channel, date_format(order_ts, 'yyyy-MM') AS order_month
FROM orders
""",
    """
EXPLAIN FORMATTED SELECT COUNT(*) FROM fact_orders WHERE order_month = '2026-11'
""",
    """
SELECT COUNT(*) AS nov_2026_orders FROM fact_orders WHERE order_month = '2026-11'
""",
)

q(
    "11.12",
    "Idempotent partition reload: with dynamic mode only the months present in the query are replaced.",
    """
SET spark.sql.sources.partitionOverwriteMode=dynamic
""",
    """
INSERT OVERWRITE TABLE fact_orders PARTITION (order_month)
SELECT order_id, customer_id, order_ts, status, channel, date_format(order_ts, 'yyyy-MM') AS order_month
FROM orders
WHERE order_ts >= '2026-11-01'
""",
    """
SELECT order_month, COUNT(*) AS orders FROM fact_orders GROUP BY order_month ORDER BY order_month DESC LIMIT 3
""",
)

q(
    "11.13",
    "Approximate distinct counts are much cheaper on huge data. Compare with the exact count.",
    """
SELECT COUNT(DISTINCT user_id) AS exact_users, approx_count_distinct(user_id) AS approx_users
FROM web_events
""",
)


# ============================================================================ YOUR PRACTICE AREA
def my_queries(spark):
    """Write your own practice queries here, then run:  python spark_sql_practice.py --mine"""
    spark.sql("""
        SELECT segment, COUNT(*) AS customers
        FROM customers
        GROUP BY segment
        ORDER BY customers DESC
    """).show()

    # The same thing with the DataFrame API, so you can compare the two styles:
    # spark.table("customers").groupBy("segment").count().orderBy("count", ascending=False).show()


# ==========================================================================================
# TEMPLATES FOR TABLE FORMATS THAT SUPPORT UPDATE, DELETE AND MERGE (Delta Lake or Apache Iceberg)
# These are comments on purpose: they do not run on the plain Parquet tables used above.
#
# Upsert plus deletes from a change feed:
# MERGE INTO dim_customer t
# USING staged_updates s ON t.customer_id = s.customer_id
# WHEN MATCHED AND s.op = 'DELETE' THEN DELETE
# WHEN MATCHED THEN UPDATE SET t.city = s.new_city, t.segment = s.new_segment
# WHEN NOT MATCHED THEN INSERT (customer_id, city, segment) VALUES (s.customer_id, s.new_city, s.new_segment)
#
# Simple row edits:
# UPDATE dim_customer SET segment = 'Gold' WHERE customer_id = 42
# DELETE FROM dim_customer WHERE is_active = false
#
# SCD Type 2 is usually two steps: first close the current row (set valid_to and is_current = false)
# for keys whose attributes changed, then insert the new version as a fresh row.
# ==========================================================================================


def main():
    global DATA_DIR
    parser = argparse.ArgumentParser(
        description="Spark SQL practice: data files and graded questions"
    )
    parser.add_argument(
        "--only", help="a question such as 4.7, or a whole level such as 4"
    )
    parser.add_argument(
        "--list", action="store_true", help="list the questions and exit"
    )
    parser.add_argument(
        "--mine", action="store_true", help="run my_queries() instead of the questions"
    )
    parser.add_argument(
        "--rows", type=int, default=20, help="rows to print per result (default 20)"
    )
    parser.add_argument(
        "--hide-sql", action="store_true", help="do not print the solution SQL"
    )
    parser.add_argument(
        "--regenerate", action="store_true", help="rebuild the data files from scratch"
    )
    parser.add_argument(
        "--generate-only", action="store_true", help="build the data files and stop"
    )
    parser.add_argument(
        "--export-csv", action="store_true", help="also write CSV copies of every table"
    )
    parser.add_argument(
        "--data-dir",
        help="folder for the data files (default: sql_practice_data next to this script)",
    )
    args = parser.parse_args()

    if args.list:
        list_questions()
        return
    if args.data_dir:
        DATA_DIR = os.path.abspath(args.data_dir)
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    build_data(spark, force=args.regenerate)
    if args.export_csv:
        export_csv(spark)
    if args.generate_only or args.export_csv:
        return
    if args.mine:
        my_queries(spark)
    else:
        run_questions(spark, only=args.only, rows=args.rows, show_sql=not args.hide_sql)


if __name__ == "__main__":
    main()
