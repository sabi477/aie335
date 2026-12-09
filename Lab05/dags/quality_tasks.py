"""Lab 05, Part G - the quality gate: check the silver data, build the warehouse, publish or notify."""
import io                                           # files in memory
import json                                         # the small gold/latest.json file
from pathlib import Path                            # where lab05/ is

import boto3                                        # the simulated S3
import duckdb                                       # the warehouse, as in Labs 01 and 02
import pandas as pd                                 # tables in Python

LAB05 = Path(__file__).resolve().parents[1]         # dags/.. = lab05/
WAREHOUSE = LAB05 / "aie335.duckdb"
TOLERANCE = 0.05                                    # revenue may move 5 % from the last published day

REVENUE_SQL = """
CREATE OR REPLACE TABLE revenue_by_category AS
SELECT
    p.category,
    count(DISTINCT i.id)                    AS carts,
    sum(i.item_quantity)                    AS items_sold,
    round(sum(i.item_total), 2)             AS revenue,
    round(sum(i.item_discountedTotal), 2)   AS revenue_after_discount
FROM silver_cart_items AS i
JOIN silver_products AS p ON p.id = i.item_id
GROUP BY p.category
ORDER BY revenue_after_discount DESC
"""


def read_silver(bucket: str, key: str) -> pd.DataFrame:
    """One silver Parquet file from the lake, as a DataFrame."""
    body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
    return pd.read_parquet(io.BytesIO(body))


def check_quality(bucket: str, partition: str, **context):
    """The products of the day against the expectation suite of Part C; fail the task if they miss."""
    import great_expectations as gx                 # imported here: a big library, only this task needs it
    from great_expectations.core.run_identifier import RunIdentifier

    products = read_silver(bucket, f"silver/{partition}/products.parquet")
    gx_context = gx.get_context(mode="file", project_root_dir=LAB05)      # lab05/gx/, from Part C
    checkpoint = gx_context.checkpoints.get("products_checkpoint")
    result = checkpoint.run(batch_parameters={"dataframe": products},
                            run_id=RunIdentifier(run_name=f"lake_pipeline {context['ds']}"))
    if not result.success:
        raise ValueError(f"data quality: silver/{partition}/products.parquet fails the suite - see Data Docs")
    print(f"data quality: {len(products)} products pass the suite")


def build_warehouse(bucket: str, partition: str) -> float:
    """Silver -> warehouse tables -> revenue by category. Returns the total revenue (-> XCom)."""
    items = read_silver(bucket, f"silver/{partition}/carts.parquet")
    products = read_silver(bucket, f"silver/{partition}/products.parquet")
    with duckdb.connect(str(WAREHOUSE)) as con:     # with: the file is closed at the end
        con.register("items_df", items)             # a DataFrame, visible to SQL by this name
        con.register("products_df", products)
        con.execute("CREATE OR REPLACE TABLE silver_cart_items AS SELECT * FROM items_df")
        con.execute("CREATE OR REPLACE TABLE silver_products AS SELECT * FROM products_df")
        con.execute(REVENUE_SQL)
        revenue = con.execute("SELECT round(sum(revenue_after_discount), 2) FROM revenue_by_category").fetchone()[0]
    print(f"warehouse: revenue after discount {revenue}")
    return revenue


HISTORY_KEY = "gold/history.json"                  # H2: the published days, newest last
HISTORY_DAYS = 7                                    # H2: the gate compares with the mean of the last 7


def baseline(history: list[dict], days: int = HISTORY_DAYS) -> float | None:
    """H2: the mean revenue of the last `days` published days (None if nothing was published yet)."""
    recent = history[-days:]
    return round(sum(day["revenue"] for day in recent) / len(recent), 2) if recent else None


def read_history(bucket: str) -> list[dict]:
    """H2: the published days so far; falls back to gold/latest.json for a lake from before H2."""
    s3 = boto3.client("s3")
    for key in (HISTORY_KEY, "gold/latest.json"):
        try:
            answer = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
        except s3.exceptions.NoSuchKey:
            continue
        return answer if isinstance(answer, list) else [answer]
    return []


def revenue_change(bucket: str, revenue: float) -> tuple[float | None, float | None, int]:
    """H2: (relative change against the 7-day mean, that mean, how many days it averages)."""
    history = read_history(bucket)
    mean = baseline(history)
    if mean is None:
        return None, None, 0
    return abs(revenue - mean) / mean, mean, len(history[-HISTORY_DAYS:])


def is_publishable(bucket: str, **context) -> str:
    """The branch: 'publish' if today's revenue is close to the recent published days, else 'notify'."""
    revenue = context["ti"].xcom_pull(task_ids="build_warehouse")   # what build_warehouse returned
    change, mean, days = revenue_change(bucket, revenue)
    if change is None:                              # nothing published yet: nothing to compare with
        print("no published day yet")
        return "publish"
    print(f"revenue {revenue}, mean of the last {days} published days {mean}: change {change:.1%}")
    if change <= TOLERANCE:
        return "publish"
    return "notify"


def publish(bucket: str, partition: str, **context):
    """SERVE: the result table as CSV in the gold zone, the day's revenue in gold/latest.json and in the history."""
    with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
        table = con.sql("SELECT * FROM revenue_by_category").df()
    revenue = context["ti"].xcom_pull(task_ids="build_warehouse")
    s3 = boto3.client("s3")
    key = f"gold/{partition}/revenue_by_category.csv"
    s3.put_object(Bucket=bucket, Key=key, Body=table.to_csv(index=False))
    s3.put_object(Bucket=bucket, Key="gold/latest.json",
                  Body=json.dumps({"date": context["ds"], "revenue": revenue}))
    # H2: one entry per day - publishing the same day again replaces it (idempotent)
    history = [day for day in read_history(bucket) if day["date"] != context["ds"]]
    history.append({"date": context["ds"], "revenue": revenue})
    history.sort(key=lambda day: day["date"])
    s3.put_object(Bucket=bucket, Key=HISTORY_KEY, Body=json.dumps(history))
    print(f"published s3://{bucket}/{key}")


def notify(bucket: str, **context):
    """Low-quality data is worse than no data: do not publish, tell a person - and record a metric (H2)."""
    revenue = context["ti"].xcom_pull(task_ids="build_warehouse")
    change, mean, days = revenue_change(bucket, revenue)
    boto3.client("cloudwatch").put_metric_data(     # H2: monitoring - a metric a dashboard or alarm can use
        Namespace="AIE335/lake_pipeline",
        MetricData=[{
            "MetricName": "RevenueChange",
            "Dimensions": [{"Name": "dag_id", "Value": "lake_pipeline"}],
            "Timestamp": context["logical_date"],
            "Value": round(100 * (change or 0.0), 2),
            "Unit": "Percent",
        }],
    )
    print(f"metric AIE335/lake_pipeline RevenueChange = {100 * (change or 0.0):.2f} %")
    print(f"NOT PUBLISHED - revenue {revenue} is too far from the mean of the last {days} published days ({mean}). "
          "Someone must look at the source before the dashboard is updated.")
