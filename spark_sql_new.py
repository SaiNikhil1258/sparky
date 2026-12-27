#!/usr/bin/env python3
"""
spark_sql.py: builds the practice data and quizzes you on 164 Spark SQL questions.

(Do not rename it to pyspark.py: a file with that name hides the real pyspark library.)

Setup once:           pip install pyspark          (Java 17 must be installed)
Practise (quiz):      python spark_sql.py          (you type the SQL, it says PASS or FAIL)
Print all solutions:  python spark_sql.py --run
Run one question:     python spark_sql.py --only 4.7
Run one level:        python spark_sql.py --only 4
List all questions:   python spark_sql.py --list
Hide the solutions:   python spark_sql.py --only 4 --hide-sql      (try writing it yourself first)
Show more rows:       python spark_sql.py --only 4 --rows 50
Your own queries:     edit my_queries() near the bottom of this file, then run:
                      python spark_sql.py --mine

Data files:           the first run writes the data as Parquet files into a folder called
                      sql_practice_data next to this script. Later runs just load those files (a few seconds).
Rebuild the data:     python spark_sql.py --regenerate
Build data and stop:  python spark_sql.py --generate-only
Also write CSV copies (to open in Excel, VS Code, etc.):  python spark_sql.py --export-csv
Use another folder:   python spark_sql.py --data-dir /path/to/folder

In a notebook (Jupyter, Colab, Databricks):
    from spark_sql import get_spark, build_data, run_questions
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

The questions live in sql_questions.sql (keep it next to this file; you can add your own there).
"""

import argparse
import calendar
import io
import json
import logging
import os
import random
import re
import shutil
import sys
import tempfile
import time
from collections import Counter
from contextlib import redirect_stdout
from datetime import date, datetime, timedelta
from decimal import Decimal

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
        .config("spark.ui.showConsoleProgress", "false")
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
        run_setup(spark, label)
        for stmt in statements:
            if show_sql:
                print("--- SQL ---")
                print(stmt)
                print("--- result ---")
            try:
                if mode_of(label) == "choice":
                    continue
                df = solve(spark, label, stmt)
                if df.columns:
                    df.show(rows, truncate=False)
            except Exception as exc:  # keep going so one failure does not hide the rest
                print(f"!! FAILED: {str(exc)[:700]}")
        ran += 1
    if ran == 0:
        print("No question matched. Use --list to see the question numbers.")


# ============================================================================ THE QUESTIONS
QUESTION_FILE = os.path.join(HERE, "sql_questions.sql")
META = {}  # question number -> its optional "-- @name value" settings


def load_questions(path=QUESTION_FILE):
    """Read the question file into ITEMS and META."""
    if not os.path.exists(path):
        sys.exit(f"Question file not found: {path}\nKeep sql_questions.sql next to spark_sql.py.")
    ITEMS.clear()
    META.clear()
    label, text, statements, buffer = None, "", [], []

    def finish():
        nonlocal label, text, statements, buffer
        if label is not None:
            if "\n".join(buffer).strip():
                statements.append("\n".join(buffer))
            q(label, text, *statements)
        label, text, statements, buffer = None, "", [], []

    with open(path, encoding="utf-8") as f:
        for line in f.read().splitlines():
            found = re.match(r"--\s*@(\w+)\s?(.*)", line)
            if found:
                name, value = found.group(1), found.group(2).rstrip()
                if name in ("question", "section"):
                    finish()
                if name == "section":
                    section(value)
                elif name == "note" and label is None and ITEMS:
                    kind, title, notes = ITEMS[-1]
                    ITEMS[-1] = (kind, title, (notes + "\n" + value).strip("\n"))
                elif name == "question":
                    label = value.strip()
                    META[label] = {}
                elif label is not None and name == "text":
                    text = (text + " " + value).strip()
                elif label is not None:
                    META[label][name] = (META[label][name] + "\n" + value) if name in META[label] else value
            elif label is not None and (line.strip() or buffer):
                if line.startswith("--") and not buffer:
                    continue
                if line.rstrip().endswith(";") and not line.lstrip().startswith("--"):
                    statements.append("\n".join(buffer + [line.rstrip()[:-1]]).strip())
                    buffer = []
                else:
                    buffer.append(line)
    finish()


def numbers(label, name):
    """Column or statement numbers from the file (1 based) as 0 based positions."""
    return [int(v) - 1 for v in META.get(label, {}).get(name, "").split()]


load_questions()


# ============================================================================ INTERACTIVE PRACTICE MODE
PROGRESS_FILE = os.path.join(HERE, "sql_practice_progress.json")

HELP = """
Type your SQL (several lines are fine). To submit, end with ;  or press Enter on an empty line.
  :tables     show the input tables again (:tables 10 for more rows)
  :sql        show the SQL version of a PySpark question\n  :history    your earlier attempts at this question
  :hint       get a hint (ask again for a bigger one)
  :expected   show some rows of the correct result
  :answer     show the solution SQL
  :skip       go to the next question          :back   go to the previous one
  :goto 4.7   jump to a question or level      :list   list all questions
  :menu       back to the main menu            :quit   save and exit
  :help       show this help
"""


def _split_tail(sql):
    """Find the final ORDER BY / LIMIT of a query (ignores the ones inside brackets)."""
    sql = re.sub(r"--[^\n]*", "", sql).strip()
    text = re.sub(r"'[^']*'", lambda m: "x" * len(m.group()), sql)
    depth, chars = 0, []
    for ch in text:
        depth -= ch == ")"
        chars.append(ch if depth == 0 or ch == "\n" else "_")
        depth += ch == "("
    top = "".join(chars)
    orders = list(re.finditer(r"\bORDER\s+BY\b", top, re.I))
    limit = re.search(r"\bLIMIT\s+\d+\s*$", top, re.I)
    order = orders[-1] if orders else None
    start = order.start() if order else (limit.start() if limit else None)
    tail = " ".join(sql[start:].split()) if start is not None else ""
    no_limit = sql[: limit.start()] if limit else sql
    return sql, tail, no_limit, bool(limit), bool(order)


def _norm(value):
    """Make values comparable: 5, 5.0 and DECIMAL 5.00 are all the same answer."""
    if isinstance(value, (float, Decimal)):
        number = float(value)
        if number.is_integer():
            return int(number)
        return float(f"{number:.11g}")
    if isinstance(value, (list, tuple)):
        return tuple(_norm(v) for v in value)
    if isinstance(value, dict):
        return tuple(sorted((k, _norm(v)) for k, v in value.items()))
    return value


def _rows(rows):
    return [tuple(_norm(v) for v in row) for row in rows]


def _drop(row, ignored):
    return tuple(v for i, v in enumerate(row) if i not in ignored)


def _all_found(df, wanted, ignored):
    """True if every wanted row (duplicates counted) is somewhere in df."""
    missing = Counter(wanted)
    for row in df.toLocalIterator():
        key = _drop(_rows([row])[0], ignored)
        if missing[key] > 0:
            missing[key] -= 1
            if not +missing:
                return True
    return not +missing


def tie_key(spec):
    """'2,3' compares columns 2 and 3; '2-4' compares column 2 minus column 4."""
    def key(row):
        return tuple(
            row[int(t.split("-")[0]) - 1] - row[int(t.split("-")[1]) - 1] if "-" in t else row[int(t) - 1]
            for t in spec.split(",")
        )
    return key


def mode_of(label):
    return META.get(label, {}).get("mode", "sql")


def run_setup(spark, label):
    """Create a question's own sample tables and return their names."""
    names = []
    for line in META.get(label, {}).get("setup", "").splitlines():
        spark.sql(line.rstrip(";"))
        names.append(re.search(r"VIEW\s+(\w+)", line, re.I).group(1))
    VIEWS.update(names)
    return names


VIEWS = set()  # sample tables created so far


def is_pyspark(answer):
    """Tell a PySpark answer from a SQL one by how it starts."""
    known = "|".join(["spark", "F", "Window", *TABLES, *VIEWS])
    return bool(re.match(rf"\(*\s*(({known})\s*([.\[)]|$)|\w+\s*=[^=])", answer.strip()))


def run_code(spark, code):
    """Run PySpark code. One expression, or several lines that set a variable called result."""
    from pyspark.sql import Window

    names = {n: getattr(F, n) for n in dir(F) if not n.startswith("_")}  # col, sum, when ...
    names.update(spark=spark, F=F, Window=Window)
    names.update({t: spark.table(t) for t in [*TABLES, *VIEWS] if spark.catalog.tableExists(t)})
    try:
        compiled = compile("(" + code + "\n)", "<answer>", "eval")
    except SyntaxError:
        exec(code, names)
        value = names.get("result")
    else:
        value = eval(compiled, names)
    if not hasattr(value, "dtypes"):
        raise TypeError(f"Return a DataFrame, not {type(value).__name__}. Leave out show(), collect() and count().")
    return value


def solve(spark, label, code):
    """The DataFrame for SQL or PySpark text, depending on the question."""
    if "pyspark" in (mode_of(label), META.get(label, {}).get("lang")) or (mode_of(label) == "sql" and is_pyspark(code)):
        return run_code(spark, code)
    return spark.sql(code)


def prepare_question(spark, label, statements):
    """Run the stored solution and return what a correct answer looks like, one entry per part."""
    run_setup(spark, label)
    if mode_of(label) == "choice":
        return [{"sql": statements[-1].strip().upper(), "columns": [], "rows": [], "tail": ""}]
    if "pyspark" in (mode_of(label), META.get(label, {}).get("lang")):
        df = run_code(spark, statements[-1])
        code = statements[-1]
        limit = re.search(r"\.limit\(\d+\)$", code)  # without a sort, any matching rows will do
        return [{"sql": code, "columns": df.dtypes, "rows": _rows(df.collect()),
                 "tail": META[label].get("tail", ""), "no_limit": code[: limit.start()] if limit else code,
                 "preview": bool(limit) and "orderBy" not in code}]
    frames = []
    for stmt in statements:
        clean = _split_tail(stmt)[0]
        clean = re.sub(r"^EXPLAIN(\s+FORMATTED)?\s+", "", clean, flags=re.I)
        frames.append((clean, spark.sql(clean)))
    returning = [i for i, (_, df) in enumerate(frames) if df.columns]
    # An EXPLAIN that only sets the scene for a later SELECT is never the graded one.
    wanted = numbers(label, "parts") or returning[-1:]
    parts = []
    for i in wanted:
        sql, df = frames[i]
        _, tail, no_limit, has_limit, has_order = _split_tail(sql)
        parts.append(
            {
                "sql": sql,
                "columns": df.dtypes,
                "rows": _rows(df.collect()),
                "tail": tail,
                "no_limit": no_limit,
                "preview": has_limit and not has_order,
            }
        )
    return parts


def check_answer(spark, label, part, df):
    """Compare the learner's result with the correct one. Returns (passed, reason)."""
    expected = part["rows"]
    n_cols = len(part["columns"])
    if len(df.columns) != n_cols:
        return False, f"expected {n_cols} column(s), you returned {len(df.columns)}."
    got = _rows(df.limit(len(expected) + 1).collect())

    if label == "11.8" and "sqltwin" not in META.get(label, {}):  # a random 1% sample: any sensible count is right
        ok = len(got) == 1 and isinstance(got[0][0], int) and 300 <= got[0][0] <= 900
        return ok, "" if ok else "a 1 percent sample of orders should be about 600 rows."

    if len(got) != len(expected):
        shown = f"more than {len(expected)}" if len(got) > len(expected) else len(got)
        return False, f"expected {len(expected)} row(s), you returned {shown}."

    ignored = numbers(label, "ignore")
    mine = [_drop(r, ignored) for r in got]
    right = [_drop(r, ignored) for r in expected]
    wrong = "the number of rows is right but some values differ (check filters and rounding)."

    ties = META.get(label, {}).get("ties")
    if ties:
        key = tie_key(ties)
        try:
            same = sorted(map(key, got), key=repr) == sorted(map(key, expected), key=repr)
        except TypeError:  # wrong column types or unexpected NULLs
            same = False
        if not same or not _all_found(solve(spark, label, part["no_limit"]), mine, ignored):
            return False, wrong
    elif part["preview"]:  # LIMIT without ORDER BY: any correct rows will do
        if not _all_found(solve(spark, label, part["no_limit"]), mine, ignored):
            return False, wrong
    elif Counter(mine) != Counter(right):
        names = [
            name
            for i, (name, _) in enumerate(part["columns"])
            if i not in ignored
            and Counter(repr(r[i]) for r in got) != Counter(repr(r[i]) for r in expected)
        ]
        if names:
            return False, f"these columns have wrong values: {', '.join(names)}."
        return False, "each column looks right on its own, but values are paired in the wrong rows."

    for i in numbers(label, "order"):
        if [r[i] for r in got] != [r[i] for r in expected]:
            return False, "the rows are right but not in the order the question asks for."
    return True, ""


# Terminal colours. Set NO_COLOR=1 to switch them off.
USE_COLOR = "NO_COLOR" not in os.environ and (sys.stdout.isatty() or "FORCE_COLOR" in os.environ or "ipykernel" in sys.modules)
if USE_COLOR and os.name == "nt":
    os.system("")  # turns on colour support in the Windows console
BOLD, RED, GREEN, YELLOW, BLUE, MAGENTA, CYAN = "1", "1;31", "1;32", "33", "1;34", "35", "36"


def paint(text, color):
    return f"\033[{color}m{text}\033[0m" if USE_COLOR else text


def columns_table(columns):
    """Column names and data types, drawn like DataFrame.show()."""
    rows = [("column_name", "data_type")] + list(columns)
    widths = [max(len(row[i]) for row in rows) for i in (0, 1)]
    line = "+" + "+".join("-" * w for w in widths) + "+"
    body = ["|" + "|".join(v.ljust(w) for v, w in zip(row, widths)) + "|" for row in rows]
    return "\n".join([line, body[0], line, *body[1:], line])


def show_text(df, rows):
    """What df.show() would print, returned as text so it can be coloured."""
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        df.show(rows, truncate=False)
    return buffer.getvalue().rstrip()


def input_tables(label, statements):
    """The tables a question reads from, in the order the solution uses them."""
    sql = re.sub(r"--[^\n]*|'[^']*'", " ", "\n".join(statements))
    known = TABLES + (["fact_orders"] if label == "11.12" else [])
    one = r"\w+(?:\s+(?:AS\s+)?\w+)?"  # a table name, maybe with an alias
    found = []
    for match in re.finditer(rf"\b(?:FROM|JOIN|DESCRIBE(?:\s+TABLE)?)\s+({one}(?:\s*,\s*{one})*)", sql, re.I):
        for item in match.group(1).split(","):
            name = item.split()[0].lower()
            if name in known and name not in found:
                found.append(name)
    return found


def grid(header_rows, rows):
    """A boxed table like the one DataFrame.show() prints."""
    everything = header_rows + rows
    widths = [max(len(r[i]) for r in everything) for i in range(len(everything[0]))]
    line = "+" + "+".join("-" * w for w in widths) + "+"

    def draw(r):
        return "|" + "|".join(v.ljust(w) for v, w in zip(r, widths)) + "|"

    return "\n".join([line, *map(draw, header_rows), line, *map(draw, rows), line])


def cell(value):
    text = "NULL" if value is None else str(value).replace("\n", " ")
    return text if len(text) <= 28 else text[:25] + "..."


def table_preview(spark, name, count=3):
    """Every column of a table with its type and a few sample rows.

    A table too wide for the terminal is turned on its side: one line per column.
    """
    df = spark.table(name)
    names = [n for n, _ in df.dtypes]
    types = [t for _, t in df.dtypes]
    sample = [[cell(v) for v in row] for row in df.limit(count).collect()]
    wide = grid([names, types], sample)
    if len(wide.splitlines()[0]) <= shutil.get_terminal_size((100, 24)).columns:
        return wide
    header = ["column_name", "data_type"] + [f"row {i + 1}" for i in range(len(sample))]
    lines = [[n, t] + [row[i] for row in sample] for i, (n, t) in enumerate(zip(names, types))]
    return grid([header], lines)


def show_inputs(spark, names, count=3):
    count = 15 if count == 3 and any(n in VIEWS for n in names) else count  # small samples: show all
    if not names:
        print("This question does not read from a table.")
    for name in names:
        print(paint(f"\nInput table: {name}", BLUE))
        print(table_preview(spark, name, count))


def make_hint(part, level):
    """Level 1: clauses and functions. Level 2: the beginning. Level 3: solution with blanks."""
    sql = part["sql"]
    half = sql.split()
    half = "Start like this: " + " ".join(half[: max(1, len(half) // 2)]) + " ..."
    if level == 1:
        clauses = [
            "WITH", "DISTINCT", "LEFT ANTI JOIN", "LEFT SEMI JOIN", "LEFT JOIN", "CROSS JOIN", "JOIN",
            "WHERE", "GROUP BY", "ROLLUP", "HAVING", "CASE", "OVER", "PARTITION BY", "EXISTS", "IN",
            "BETWEEN", "LIKE", "RLIKE", "IS NULL", "IS NOT NULL", "UNION ALL", "UNION", "EXCEPT",
            "INTERSECT", "PIVOT", "LATERAL VIEW", "INTERVAL", "ORDER BY", "LIMIT",
        ]
        rest, found = re.sub(r"'[^']*'", "''", sql), []
        for clause in clauses:  # longer names come first, so LEFT JOIN is not also reported as JOIN
            pattern = r"\b" + clause.replace(" ", r"\s+") + r"\b"
            if re.search(pattern, rest, re.I):
                found.append(clause)
                if "JOIN" in clause or clause in ("UNION ALL", "IS NOT NULL"):
                    rest = re.sub(pattern, " ", rest, flags=re.I)
        not_functions = {
            "in", "over", "as", "on", "and", "or", "exists", "select", "from", "where", "by",
            "join", "when", "then", "else", "decimal", "for", "pivot", "not", "values",
        }
        calls = re.findall(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\(", rest)
        functions = sorted({c for c in calls if c.lower() not in not_functions})
        hint = "Clauses used: " + (", ".join(found) or "just SELECT")
        if functions:
            hint += "\nFunctions used: " + ", ".join(functions)
        return hint
    if level == 2:
        return half
    blanked = re.sub(r"'[^']*'|\b\d+(\.\d+)?\b", "___", sql)
    if blanked == sql:  # nothing to blank out, so do not give the whole answer away
        return half
    return "Fill in the blanks:\n" + blanked


def error_hint(exc):
    message = str(exc).strip()
    for code, advice in (
        ("PARSE_SYNTAX_ERROR", "Check for a missing or extra comma, bracket, quote or keyword."),
        ("UNRESOLVED_COLUMN", "A column name is wrong. Text values also need 'single quotes'."),
        ("TABLE_OR_VIEW_NOT_FOUND", "Check the table name."),
        ("UNRESOLVED_ROUTINE", "Check the function name."),
        ("MISSING_GROUP_BY", "Add a GROUP BY for the columns that are not inside an aggregate."),
        ("MISSING_AGGREGATION", "Every plain column in SELECT must also be in GROUP BY."),
    ):
        if code in message:
            return advice + "\n" + message.splitlines()[0][:300]
    return message.splitlines()[0][:300] if message else type(exc).__name__


def read_answer(single=False, prompt="sql> "):
    """Read one command, or an answer ending with ';' or an empty line (single: one line)."""
    lines = []
    while True:
        line = input(prompt if not lines else "...> ")
        stripped = line.strip()
        if stripped.startswith(":"):
            return stripped
        if not stripped:
            if lines:
                break
            continue
        lines.append(line)
        if single or stripped.endswith(";"):
            break
    return "\n".join(lines).strip().rstrip(";").strip()


def load_progress():
    try:
        with open(PROGRESS_FILE, encoding="utf-8") as f:
            data = json.load(f)
        return {"passed": list(data.get("passed", [])), "next": data.get("next"),
                "review": dict(data.get("review", {}))}
    except (OSError, ValueError, AttributeError):
        return {"passed": [], "next": None, "review": {}}


def save_progress(progress):
    try:
        with open(PROGRESS_FILE, "w", encoding="utf-8") as f:
            json.dump(progress, f, indent=2)
    except OSError as exc:
        print(f"(could not save progress: {exc})")


def find_question(questions, wanted):
    """Index of question '4.7', or of the first question in level '4'. None if not found."""
    wanted = wanted.strip().lstrip("Qq")
    for i, (label, _, _) in enumerate(questions):
        if label == wanted or label.startswith(wanted + "."):
            return i
    return None


def level_of(label):
    return int(label.split(".")[0])


def random_order(questions, passed, per_level=None, level=None):
    """Shuffled question indexes, ones not yet passed first.

    per_level: take that many from each level, easiest level first.
    level:     only that level. With neither, every question in any order.
    """
    pool = [i for i, item in enumerate(questions) if level is None or level_of(item[0]) == level]
    random.shuffle(pool)
    pool.sort(key=lambda i: questions[i][0] in passed)  # stable, so still shuffled
    if per_level is None:
        return pool
    order = []
    for lvl in sorted({level_of(questions[i][0]) for i in pool}):
        order += [i for i in pool if level_of(questions[i][0]) == lvl][:per_level]
    return order


# ---------------------------------------------------------------- extra feedback
def rounding_note(sql):
    """Which columns the solution rounds, so the learner does not have to guess."""
    notes = []
    for found in re.finditer(r"\bROUND\s*\(", sql, re.I):
        depth, i = 1, found.end()
        while i < len(sql) and depth:
            depth += {"(": 1, ")": -1}.get(sql[i], 0)
            i += 1
        places = re.search(r",\s*(\d+)\s*\)$", sql[found.start():i])
        alias = re.match(r"\s+AS\s+(\w+)", sql[i:], re.I)
        if places and alias:
            notes.append(f"{alias.group(1)} to {places.group(1)} decimals")
    return ", ".join(dict.fromkeys(notes))


def _not_found(df, rows, ignored):
    """The rows (duplicates counted) that are nowhere in df."""
    missing = Counter(rows)
    for row in df.toLocalIterator():
        key = _drop(_rows([row])[0], ignored)
        if missing[key] > 0:
            missing[key] -= 1
            if not +missing:
                break
    return list((+missing).elements())


def row_feedback(spark, label, part, df):
    """Show a few rows that should not be there and a few that are missing."""
    if len(df.columns) != len(part["columns"]) or len(part["rows"]) == 1:
        return  # for a one-row result, showing the missing row would give the answer away
    ignored = numbers(label, "ignore")
    names = [n for i, (n, _) in enumerate(part["columns"]) if i not in ignored]
    got = df.limit(20_000).collect()
    mine = [_drop(r, ignored) for r in _rows(got)]
    right = [_drop(r, ignored) for r in part["rows"]]
    if part["preview"] or META.get(label, {}).get("ties"):  # many answers are valid
        extra, missing = _not_found(solve(spark, label, part["no_limit"]), mine[:200], ignored), []
    else:
        extra = list((Counter(mine) - Counter(right)).elements())
        missing = list((Counter(right) - Counter(mine)).elements()) if len(got) < 20_000 else []
    for title, rows in (("Rows you returned that should not be there", extra), ("Rows you are missing", missing)):
        if rows:
            print(paint(f"{title} ({len(rows)}, first 3):", YELLOW))
            print(grid([names], [[cell(v) for v in r] for r in rows[:3]]))


def plan_problem(spark, label, sql):
    """For performance questions: does the query plan meet the goal? '' means yes."""
    meta = META.get(label, {})
    if not {"max_shuffles", "plan_without", "plan_needs"} & set(meta):
        return ""
    if mode_of(label) == "pyspark" or is_pyspark(sql):
        plan = run_code(spark, sql)._jdf.queryExecution().executedPlan().toString()
    else:
        plan = spark.sql("EXPLAIN " + sql).first()[0]
    shuffles = len(re.findall(r"\bExchange\b", plan))
    if "max_shuffles" in meta and shuffles > int(meta["max_shuffles"]):
        return f"right result, but the plan has {shuffles} shuffle(s); the goal is at most {meta['max_shuffles']}."
    if "plan_without" in meta and meta["plan_without"] in plan:
        return f"right result, but the plan still contains a {meta['plan_without']}."
    if "plan_needs" in meta and meta["plan_needs"] not in plan:
        return f"right result, but the plan does not show {meta['plan_needs']}...) yet."
    return ""


def _token(value):
    """One predicted value in a standard spelling."""
    if value is None:
        return "null"
    text = str(value).strip().strip("'\"").lower()
    if text in ("null", "none"):
        return "null"
    try:
        return str(_norm(float(text)))
    except (ValueError, OverflowError):
        return text


def check_prediction(part, answer):
    mine = [tuple(_token(v) for v in line.strip("()| ").split(",")) for line in answer.splitlines() if line.strip()]
    right = [tuple(_token(v) for v in row) for row in part["rows"]]
    if len(mine) != len(right):
        return False, f"the result has {len(right)} row(s), you typed {len(mine)}."
    if any(len(r) != len(part["columns"]) for r in mine):
        return False, f"each row has {len(part['columns'])} value(s), separated by commas."
    return Counter(mine) == Counter(right), "some values are not what Spark returns."


# ---------------------------------------------------------------- history, review, report
ATTEMPTS_FILE = os.path.join(HERE, "sql_practice_attempts.jsonl")
REVIEW_DAYS = [1, 3, 7, 14]
TOPICS = [
    ("joins", r"\bJOIN\b"), ("aggregation", r"\bGROUP\s+BY\b|groupBy|\.agg\(|\bCOUNT\(|\bSUM\("),
    ("window functions", r"\bOVER\b"), ("CTEs", r"\bWITH\b"), ("subqueries and sets", r"\(\s*SELECT|\bEXCEPT\b|\bUNION\b"),
    ("dates", r"date|month|year\(|_ts\b"), ("strings and cleaning", r"regexp|trim\(|concat|split\(|initcap"),
    ("CASE and NULLs", r"\bCASE\b|COALESCE|NULL"),
]


def log_attempt(label, answer, passed):
    record = {"time": datetime.now().isoformat(timespec="seconds"), "q": label, "passed": passed, "sql": answer}
    try:
        with open(ATTEMPTS_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(record) + "\n")
    except OSError as exc:
        print(f"(could not save the attempt: {exc})")


def attempts():
    records = []
    try:
        with open(ATTEMPTS_FILE, encoding="utf-8") as f:
            for line in f:
                try:
                    records.append(json.loads(line))
                except ValueError:
                    pass
    except OSError:
        pass
    return records


def update_review(progress, label, struggled, passed):
    """Missed questions come back after 1 day, then 3, 7 and 14 days of clean answers."""
    review, today = progress["review"], date.today()
    if struggled:
        review[label] = {"stage": 0, "due": str(today + timedelta(days=1))}
    elif passed and label in review and review[label]["due"] <= str(today):
        stage = review[label]["stage"] + 1
        if stage >= len(REVIEW_DAYS):
            del review[label]
        else:
            review[label] = {"stage": stage, "due": str(today + timedelta(days=REVIEW_DAYS[stage]))}
    save_progress(progress)


def report(questions, progress):
    first, tries = {}, Counter()
    for r in attempts():
        first.setdefault(r["q"], r["passed"])
        tries[r["q"]] += 1
    rows = []
    for lvl in sorted({level_of(item[0]) for item in questions}):
        labels = [item[0] for item in questions if level_of(item[0]) == lvl]
        tried = [x for x in labels if x in first]
        rate = f"{100 * sum(first[x] for x in tried) // len(tried)}%" if tried else "-"
        done = sum(x in progress["passed"] for x in labels)
        rows.append([str(lvl), f"{done}/{len(labels)}", str(sum(tries[x] for x in labels)), rate])
    print(grid([["level", "passed", "attempts", "right first try"]], rows))
    scores = []
    for topic, pattern in TOPICS:
        tried = [x for x, _, st in questions if x in first and re.search(pattern, " ".join(st), re.I)]
        if tried:
            scores.append((100 * sum(first[x] for x in tried) // len(tried), topic, len(tried)))
    if scores:
        print("Topics, weakest first (right on the first try):")
        for rate, topic, count in sorted(scores):
            print(f"  {topic:<22}{rate:>3}%   ({count} tried)")
    print(f"In your review queue: {len(progress['review'])}")


# ---------------------------------------------------------------- the quiz
def hint_for(label, part, level):
    if mode_of(label) == "predict":
        return "Think it through row by row."
    if mode_of(label) == "choice":
        return "Rule out the options you know are wrong."
    if mode_of(label) == "pyspark":
        code = part["sql"]
        if level == 1:
            return "Methods used: " + ", ".join(dict.fromkeys(re.findall(r"(?:\.|F\.)([A-Za-z_]+)\(", code)))
        return "Start like this: " + code[: len(code) // 2] + " ..."
    return make_hint(part, min(level, 3))


def sql_solution(number):
    """The stored SQL for a question number in sql_questions.sql, or None."""
    if not number or not os.path.exists(QUESTION_FILE):
        return None
    with open(QUESTION_FILE, encoding="utf-8") as f:
        text = f.read()
    found = re.search(rf"^-- @question {re.escape(number)}\n(.*?)(?=^-- @(?:question|section)|\Z)", text, re.M | re.S)
    if not found:
        return None
    return "\n".join(l for l in found.group(1).splitlines() if not l.startswith("-- @")).strip()


def use_questions(path):
    """Switch to another question file, with its own progress and history."""
    global PROGRESS_FILE, ATTEMPTS_FILE
    path = path if os.path.exists(path) else os.path.join(HERE, path)
    load_questions(path)
    stem = os.path.splitext(os.path.basename(path))[0]
    PROGRESS_FILE = os.path.join(HERE, f"{stem}_progress.json")
    ATTEMPTS_FILE = os.path.join(HERE, f"{stem}_attempts.jsonl")


def start(questions=None):
    """Run the quiz from a notebook:  import spark_sql; spark_sql.start("spark_questions.txt")"""
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    build_data(spark)
    if questions:
        use_questions(questions)
    practice(spark)


def check_questions(spark):
    """Make sure every stored solution runs, returns rows and passes its own check."""
    problems, total = [], 0
    questions = [item[1:] for item in ITEMS if item[0] == "q"]
    for label, _, statements in questions:
        total += 1
        try:
            if "needs" in META[label]:
                for stmt in questions[find_question(questions, META[label]["needs"])][2]:
                    spark.sql(stmt)
            for part in prepare_question(spark, label, statements):
                if mode_of(label) == "choice":
                    ok, why = part["sql"] in "ABCD", "the answer must be A, B, C or D"
                elif mode_of(label) == "predict":
                    ok, why = bool(part["rows"]), "returns no rows"
                else:
                    ok, why = check_answer(spark, label, part, solve(spark, label, part["sql"]))
                    why = why or plan_problem(spark, label, part["sql"])
                    ok = ok and not why and bool(part["rows"]) or (ok and not why and not part["columns"])
                if not ok:
                    problems.append((label, why or "returns no rows"))
        except Exception as exc:
            problems.append((label, str(exc).strip().splitlines()[0][:200]))
    for label, why in problems:
        print(f"Q{label}: {why}")
    print(f"Checked {total} questions, {len(problems)} with problems.")


def ask_question(spark, questions, index, rows=20, counter="", stats=None, deadline=None):
    """Keep asking one question until it is passed or a command moves elsewhere.

    stats collects what happened. A deadline means interview mode: no help of any kind.
    """
    stats = {} if stats is None else stats
    stats.update(struggled=False, first_try=None)
    interview = deadline is not None
    label, text, statements = questions[index]
    meta = META.get(label, {})
    predict = meta.get("mode") == "predict"
    choice, code = meta.get("mode") == "choice", meta.get("mode") == "pyspark"
    print("\n" + "=" * 96)
    print(paint(f"{counter}Q{label}: {text}", BOLD))
    print("=" * 96)
    try:
        if "needs" in meta:  # it uses a table that another question creates
            for stmt in questions[find_question(questions, meta["needs"])][2]:
                spark.sql(stmt)
        parts = prepare_question(spark, label, statements)
    except Exception as exc:
        print(f"!! This question could not be prepared, skipping it: {str(exc)[:500]}")
        return ("skip",)

    if "show" in meta:
        print(paint(meta["show"], CYAN))
    if code and "setup" in meta:
        tables = run_setup(spark, label)
    elif code:
        bare = re.sub(r"'[^']*'|\"[^\"]*\"", " ", statements[-1])
        tables = [t for t in TABLES if re.search(rf"\b{t}\b", bare)]
    else:
        tables = [] if predict or choice else run_setup(spark, label) or input_tables(label, statements)
    if tables:
        show_inputs(spark, tables)

    number, show_part, hints = 0, True, 0
    while number < len(parts):
        part = parts[number]
        if show_part:
            if len(parts) > 1:
                print(f"\nPart {number + 1} of {len(parts)}")
            if choice:
                print("Type the letter of your answer.")
            elif predict:
                print("Type the result: one line per row, values separated by commas, null for NULL.")
                print("Finish with an empty line.")
            else:
                print(paint("\nOutput: your result needs these columns, in this order:", CYAN))
                print(paint(columns_table(part["columns"]), CYAN))
                if code:
                    if "round" in meta:
                        print(f"Round: {meta['round']}")
                    print("Answer in PySpark. Each table is a DataFrame of the same name; F and Window are ready.")
                    print("Finish with an empty line.")
                elif rounding_note(part["sql"]):
                    print(f"Round: {rounding_note(part['sql'])}")
                if not code and "setup" in meta:
                    print("Answer in SQL or PySpark (end with an empty line).")
                if part["tail"]:
                    print(f"{'Sort and limit like this' if code else 'End your query with'}: {part['tail']}")
            show_part, hints = False, 0

        answer = read_answer(choice, "py> " if code else "answer> " if choice or predict else "sql> ")
        if answer.startswith(":"):
            command, _, value = answer[1:].partition(" ")
            command = command.lower()
            if command in ("quit", "q", "exit"):
                return ("quit",)
            if command in ("skip", "back", "menu"):
                return (command,)
            if interview and command != "tables":
                print("Interview mode: only :skip, :tables, :menu and :quit work.")
            elif command == "goto":
                target = find_question(questions, value) if value.strip() else None
                if target is not None:
                    return ("goto", target)
                print("No such question. Example: :goto 4.7   (use :list to see them)")
            elif command == "tables":
                show_inputs(spark, tables, int(value) if value.strip().isdecimal() else 3)
            elif command == "list":
                list_questions()
            elif command == "sql":
                twin = sql_solution(meta.get("sqltwin"))
                stats["struggled"] = True
                print(paint(twin, MAGENTA) if twin else "This question has no SQL version.")
            elif command == "history":
                for r in [r for r in attempts() if r["q"] == label][-5:]:
                    print(f"--- {r['time']}  {'PASS' if r['passed'] else 'FAIL'}\n{r['sql']}")
                print("Compare with the stored solution using :answer.")
            elif command in ("answer", "expected"):
                stats["struggled"] = True
                if command == "answer":
                    print(paint(part["sql"], MAGENTA))
                else:
                    print(paint(part["sql"] if choice else show_text(solve(spark, label, part["sql"]), rows), MAGENTA))
            elif command == "hint":
                hints += 1
                custom = meta.get("hint") if hints == 1 else None
                print(paint("HINT: " + (custom or hint_for(label, part, hints)), YELLOW))
            else:
                print(HELP)
            continue

        if deadline and time.time() > deadline:
            print(paint("Time is up.", RED))
            return ("timeup",)

        df = None
        try:
            if choice:
                passed, reason = answer.strip(" ).").upper() == part["sql"], "that is not the right option."
            elif predict:
                passed, reason = check_prediction(part, answer)
            else:
                if code and re.search(r"spark\s*\.\s*sql\s*\(", answer):
                    raise ValueError("Use DataFrame methods here, not spark.sql().")
                df = solve(spark, label, answer)
                if not df.columns:  # CREATE, DROP, INSERT and friends
                    print("Statement ran. Now enter the query that returns the result.")
                    continue
                output = show_text(df, rows)
                print(paint("\nYour result:", MAGENTA))
                print(paint(output, MAGENTA))
                passed, reason = check_answer(spark, label, part, df)
                if passed:
                    reason = plan_problem(spark, label, answer)
                    passed = not reason
                    if not passed:
                        df = None  # the rows are right, so there are none to point at
        except Exception as exc:
            passed, reason, df = False, error_hint(exc), None

        log_attempt(label, answer, passed)
        if stats["first_try"] is None:
            stats["first_try"] = passed

        if passed:
            if choice and "why" in meta:
                print(paint("Why: " + meta["why"], MAGENTA))
            if not interview and not predict and not choice:
                print(paint("\nStored solution:\n" + part["sql"], MAGENTA))
            print(paint("\nPASS", GREEN))
            number += 1
            show_part = True
            continue

        stats["struggled"] = True
        print(paint("FAIL: " + reason, RED))
        if not interview:
            if df is not None:
                try:
                    row_feedback(spark, label, part, df)
                except Exception:
                    pass  # the columns are too different to compare row by row
            hints += 1
            custom = meta.get("hint") if hints == 1 else None
            tip = custom or (None if predict or choice else hint_for(label, part, hints))
            if tip:
                print(paint("HINT: " + tip, YELLOW))
        print("Try again (:skip to move on, :help for commands).")
    return ("pass",)


def interview(spark, questions, progress, rows=20):
    """Ten mixed questions against the clock, no help, with a score at the end."""
    typed = input("Time limit in minutes? (Enter for 30): ").strip()
    minutes = int(typed) if typed.isdecimal() and int(typed) > 0 else 30
    excluded = {"7.14", "7.15", "11.8", "11.10", "11.11", "11.12"}
    pool = [i for i, item in enumerate(questions) if level_of(item[0]) > 0 and item[0] not in excluded]
    by_level = {}
    for i in pool:
        by_level.setdefault(level_of(questions[i][0]), []).append(i)
    levels = random.sample(sorted(by_level), min(10, len(by_level)))
    order = [random.choice(by_level[lvl]) for lvl in sorted(levels)]
    deadline = time.time() + minutes * 60
    results, action = [], ""
    for n, index in enumerate(order):
        if time.time() > deadline:
            break
        left = int((deadline - time.time()) // 60)
        stats, started = {}, time.time()
        label = questions[index][0]
        action = ask_question(spark, questions, index, rows, f"[{n + 1} of {len(order)}, {left} min left] ", stats, deadline)[0]
        passed = action == "pass"
        if action in ("quit", "menu", "timeup") and stats.get("first_try") is None:
            break  # left before trying this one, so it does not count against you
        results.append([label, "passed" if passed else "missed", "yes" if passed and stats["first_try"] else "no",
                        f"{int(time.time() - started)}s"])
        if passed and label not in progress["passed"]:
            progress["passed"].append(label)
        update_review(progress, label, not passed or stats["struggled"], passed)
        if action in ("quit", "menu", "timeup"):
            break
    print(paint("\nINTERVIEW SCORE", BOLD))
    if results:
        print(grid([["question", "result", "first try", "time"]], results))
    print(paint(f"{sum(r[1] == 'passed' for r in results)} of {len(order)} passed. Missed ones are in your review queue.", GREEN))
    return action == "quit"


def practice(spark, rows=20):
    """Menu driven quiz. Progress is saved in sql_practice_progress.json."""
    try:
        import readline  # noqa: F401  (arrow keys and history, where available)
    except ImportError:
        pass
    logging.getLogger("SQLQueryContextLogger").disabled = True  # no stack traces for typos
    questions = [item[1:] for item in ITEMS if item[0] == "q"]
    everything = list(range(len(questions)))
    labels = [item[0] for item in questions]
    progress = load_progress()
    print(HELP)

    while True:
        resume = find_question(questions, progress["next"]) if progress["next"] else None
        due = [x for x, r in progress["review"].items() if x in labels and r["due"] <= str(date.today())]
        print(f"\nPassed so far: {len(set(progress['passed']) & set(labels))} of {len(questions)}")
        if resume is not None:
            print(f"  1) Continue where you left off (Q{questions[resume][0]})")
        print("  2) Start from the beginning")
        print("  3) Start from a question of your choice, then carry on in order")
        print("  4) Try just one question")
        print("  5) List all questions")
        print("  6) Random questions, easy to hard")
        print("  7) Random questions, any order")
        print(f"  8) Review missed questions ({len(due)} due)")
        print("  9) Interview mode")
        print("  p) Progress report")
        print("  q) Quit")
        choice = input("Choose: ").strip().lower()

        # mode is "order" (remembers your place), "single", "random" or "review"
        order, pos, mode = everything, 0, "order"
        if choice == "1" and resume is not None:
            pos = resume
        elif choice == "2":
            pass
        elif choice in ("3", "4"):
            pos = find_question(questions, input("Question number (e.g. 4.7, or 4): ") or "?")
            if pos is None:
                print("No such question. Choose 5 to see the list.")
                continue
            if choice == "4":
                mode = "single"
        elif choice == "5":
            list_questions()
            continue
        elif choice == "6":
            typed = input("How many questions per level? (Enter for 3): ").strip()
            count = int(typed) if typed.isdecimal() and int(typed) > 0 else 3
            order, mode = random_order(questions, progress["passed"], per_level=count), "random"
        elif choice == "7":
            typed = input(f"Which level, 0 to {level_of(labels[-1])}? (Enter for all): ").strip()
            level = int(typed) if typed.isdecimal() else None
            order, mode = random_order(questions, progress["passed"], level=level), "random"
            if not order:
                print("There is no such level.")
                continue
        elif choice == "8":
            queue = [x for x in progress["review"] if x in labels]
            if not due and queue:
                nearest = min(progress["review"][x]["due"] for x in queue)
                if input(f"Nothing due until {nearest}. Practise them now anyway? (y/n): ").lower() == "y":
                    due = queue
            if not due:
                print("Nothing to review right now.")
                continue
            order, mode = [labels.index(x) for x in due], "review"
        elif choice == "9":
            if interview(spark, questions, progress, rows):
                return
            continue
        elif choice == "p":
            report(questions, progress)
            continue
        elif choice in ("q", "quit", ":quit"):
            return
        else:
            print("Please choose one of the options shown.")
            continue

        while pos < len(order):
            index = order[pos]
            label = questions[index][0]
            if mode == "order":
                progress["next"] = label
                save_progress(progress)
            counter = ""
            if mode in ("random", "review"):
                counter = f"[{pos + 1} of {len(order)}, level {level_of(label)}] "
            stats = {}
            result = ask_question(spark, questions, index, rows, counter, stats)
            action = result[0]
            if action == "pass" and label not in progress["passed"]:
                progress["passed"].append(label)
            update_review(progress, label, stats.get("struggled", False), action == "pass")
            if action == "quit":
                return
            if action == "menu":
                break
            if action == "goto":
                order, pos, mode = everything, result[1], "order"
                continue
            if mode == "single" and action in ("pass", "skip"):
                break
            pos = max(pos - 1, 0) if action == "back" else pos + 1
            if mode == "order":
                progress["next"] = questions[order[pos]][0] if pos < len(order) else None
                save_progress(progress)
        else:
            print("\nYou have reached the end of these questions.")


# ============================================================================ YOUR PRACTICE AREA
def my_queries(spark):
    """Write your own practice queries here, then run:  python spark_sql.py --mine"""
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
        "--run", action="store_true", help="print the solutions and results, no quiz"
    )
    parser.add_argument(
        "--only", help="print the solution for a question (4.7) or a level (4)"
    )
    parser.add_argument(
        "--questions", help="another question file, e.g. spark_questions.txt"
    )
    parser.add_argument(
        "--check", action="store_true", help="test every stored solution (use after adding questions)"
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

    if args.questions:
        use_questions(args.questions)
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
    elif args.check:
        check_questions(spark)
    elif args.run or args.only or args.hide_sql:
        run_questions(spark, only=args.only, rows=args.rows, show_sql=not args.hide_sql)
    else:
        try:
            practice(spark, rows=args.rows)
        except (KeyboardInterrupt, EOFError):
            print()
        print("Bye. Your progress is saved.")


if __name__ == "__main__":
    main()