# Lab 05 — DataOps and Orchestration: Terraform, Data Quality, CI and Airflow

| File / folder | What it does |
|---|---|
| `AIE 335 Lab05 Document.ipynb` | the lab notebook, every TODO solved, Parts A–H run |
| `extract.py`, `load.py`, `transform.py`, `transform.sql`, `serve.py`, `run.sh` | Lab 02's pipeline, copied (A1): it fills `aie335.duckdb` |
| `start_airflow.sh` | A6 — starts `airflow standalone` with this lab's settings |
| `terraform/` | Part B — the data lake: S3 backend, AWS provider (moto), variables, a module `modules/data_lake` (bucket, versioning, public-access block) |
| `gx/` | Part C — Great Expectations: data source `shop`, suite `products_suite`, checkpoint `products_checkpoint` |
| `sample/products.json`, `tests/` | Part D/F/H — 30 real products and the pytest tests (7 tests) |
| `requirements-ci.txt`, `../.github/workflows/lab05.yml` | Part D — GitHub Actions runs `lab05/tests` at every push |
| `dags/carts_daily.py` | Part E — daily carts + their customers → `landing/` |
| `dags/lake_tasks.py`, `dags/lake_pipeline.py` | Part F — bronze/silver for every source (task groups, Variable, templates, XCom) |
| `dags/quality_tasks.py` | Part G + H2 — quality gate, warehouse, branch publish / notify, CloudWatch metric |

`.env`, `terraform/.terraform/`, `*.tfstate`, `*.duckdb`, `raw/`, `output/` and `gx/uncommitted/` stay out of git.

## Results

- **B:** `Plan: 3 to add` → `apply` built `aie335-123456789012-data-lake`; state in `s3://aie335-terraform-state/lab05/terraform.tfstate`. Second plan: *No changes*. `-var owner=someone-else` → `~ update in-place` (1 to change); `-var project=aie336` → bucket, versioning and access block *must be replaced* (3 to add, 3 to destroy).
- **C:** 194 products in 24 categories, **24 of 24 batches passed**. The bad batch failed all three expectations (unexpected: `[1, 1]`, `[nan]`, `[7.5]`).
- **D:** `3 passed` (later `5`, then `7 passed` with Part F and H2 tests).
- **E:** all 8 catch-up runs (05.11–12.11) failed at `get_carts`. After 4 tries, the log ends with **`AssertionError: Not Found`**: the DAG asked for `/shopping_carts`, but DummyJSON's endpoint is `/carts`. Fixed, cleared with *Past + Downstream*: 8 green runs. `landing/` holds 16 files (8 `users_…`, 8 `complete_carts_…`); `cleanup` removed the intermediate ones.
- **F4 — valid records:** carts **798** (one row per product in a cart), products **194**, users **208**.
- **G3:** run 1 `no published day yet` → publish; run 2 change 0.0 % → publish; same files both times (`gold/2026/11/19/revenue_by_category.csv`, `gold/latest.json` = 3 456 642.45).
- **G4 (loud):** rating 7.5 → `data_quality` **failed** (`fails the suite - see Data Docs`), everything after it *upstream failed*. Repair by re-extracting: green.
- **G5 (silent):** amounts × 0.92 → `data_quality` **passed**; `is_publishable` saw revenue 3 180 110.94 vs 3 456 642.45 = **8.0 %** > 5 % → `notify`, `publish` skipped. Repair: green and published again.

## H2 — my turn

1. **Monitoring.** `notify` writes the revenue change as a CloudWatch metric (`AIE335/lake_pipeline` · `RevenueChange`, unit Percent, dimension `dag_id`). The G5 scenario again: `metric ... RevenueChange = 8.00 %`, read back with `get_metric_statistics`: `max 8.0 Percent over 1 notification(s)`.
2. **A better gate.** `publish` keeps `gold/history.json` (one entry per date; republishing a day replaces it, so idempotence is kept). `is_publishable` compares today's revenue with `baseline()` = the **mean of the last seven published days**. A single odd day can no longer become the reference for the next day, and a slow drift is measured against a week, not against yesterday. `tests/test_quality_gate.py` tests `baseline()` without Airflow or S3.

## Questions

**1. What does `terraform plan` compare? Why *No changes*, and why would a new `project` destroy the bucket?**
`plan` compares three things: the **configuration** (the `.tf` files = what we want), the **state** (what Terraform built before) and the **real platform** (it refreshes each resource from AWS). It prints the difference as `+` / `~` / `-` and changes nothing. The second plan said *No changes* because the configuration describes an **end state**, not steps. The bucket, its versioning and its access block already existed exactly as declared, so there was nothing to do (declarative = idempotent). A new `project` changes the bucket's **name** (`${var.project}-${var.account_id}-data-lake`), and an S3 bucket cannot be renamed: `bucket` is a *forces replacement* attribute. Terraform would **destroy** the old bucket (with `force_destroy`, every file in it) and create a new one. Versioning and the access block hang on the bucket, so they are replaced too (3 to add, 3 to destroy).

**2. Where is Terraform's state, and why is it not in git?**
In the S3 backend: `s3://aie335-terraform-state/lab05/terraform.tfstate`, with a lock file next to it (`use_lockfile = true`). The state bucket was made by hand (A5) because Terraform cannot keep its state in a bucket it has not built yet. It is not in git because (a) it can hold **secrets** in plain text (passwords, keys, resource attributes), (b) it must have **one current version** that everybody shares: two people with two git copies would overwrite each other, and the lock only works in the shared backend, and (c) it changes at every `apply`, so it is generated data, not code.

**3. What is a batch in Part C? What would it be in my term project?**
A **batch** is one slice of the data that GX validates on its own. In Part C it was **one product category** (`products.groupby("category")`, 24 batches): the batch definition `one_category` takes the whole DataFrame that each run hands over. The result says *which* slice broke a rule, not just "the table". In my term project a batch would be **one day's partition** of the incoming data, for example `silver/YYYY/MM/DD/<source>.parquet`, as in Part G. Each daily load is validated before it reaches the warehouse, and a bad day is stopped without blocking the good ones.

**4. Which failure did GX catch in Part G, which one not, and what caught the second one?**
GX caught the **loud** failure (G4): a rating of 7.5 breaks `ExpectColumnValuesToBeBetween(rating, 0, 5)`, so `data_quality` failed and nothing was built or published. GX did **not** catch the **silent** failure (G5): every amount became euros (× 0.92). Each single value is still a valid, non-null, positive number, so no rule about single values can see it. It was caught by the **reconciliation** in `is_publishable`: today's revenue was 8 % below the last published day, more than the 5 % tolerance, so the branch followed `notify` and the dashboard kept the last good figures.

**5. Why do the file names carry the logical date? What did `catchup=True` do in Part E?**
The **logical date** (`ds`) is the day the run is *for*, not the day it happens to run. Putting it into the key (`landing/carts/2026-11-05/…`, `bronze/2026/11/19/…`) makes every run **idempotent**: running a day again, after a fix or a clear, overwrites that day's files instead of adding duplicates (G3 wrote the same files twice). Every day also stays separate, so it can be found, re-run or deleted on its own. With `catchup=True` Airflow created a run for **every missed interval** between `start_date` (05.11) and `end_date` (12.11): 8 runs at once, executed one after the other (`max_active_runs=1`). That is how one bug made 8 red runs, and why *Clear* with *Past* fixed all of them.

**6. Variables, templates, XCom — one sentence each, with an example.**
- **Variable:** a setting kept in Airflow instead of in the code. `data_lake_bucket` = `aie335-123456789012-data-lake` (Admin → Variables), so another environment only needs a different value, not a code change.
- **Template:** a Jinja string that Airflow fills in when the task **runs**, not when the file is parsed. `"{{ var.value.data_lake_bucket }}"` and `'{{ macros.ds_format(ds, "%Y-%m-%d", "%Y/%m/%d") }}'` turn into the bucket and `2026/11/19` in `op_kwargs`.
- **XCom:** a small value passed from one task to another through Airflow's database. `transform_<source>` pushes `valid_records` and `notification` pulls it (`798 / 194 / 208`). `build_warehouse` (TaskFlow) returns the revenue, which `is_publishable`, `publish` and `notify` pull.

**7. Why does `end` need the trigger rule `none_failed_min_one_success`?**
`is_publishable` is a **branch**: it follows either `publish` or `notify`, and Airflow marks the other one **skipped**. By default (`all_success`) a task runs only if **all** upstream tasks succeeded, and a skipped upstream is not a success, so `end` would itself be skipped on every run. `none_failed_min_one_success` runs `end` when nothing upstream **failed** and at least **one** succeeded, which is exactly "one branch ran". It still does not run after a real failure (G4: `end` was *upstream failed*).
