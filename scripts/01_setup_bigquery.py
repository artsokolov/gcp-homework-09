"""
Homework 09 – Part 1: BigQuery large dataset

What this script does:
  1. Creates dataset homework_09
  2. Creates large_table (>1 TB, 10B rows)
  3. Creates a VIEW for group-mean aggregation
  4. Creates a MATERIALIZED VIEW for the same aggregation
  5. Creates a SCHEDULED QUERY that writes results to a table
  6. Waits for the scheduled query to finish
  7. Runs each query method TWICE and prints elapsed-time comparison

Requirements:
    pip install google-cloud-bigquery google-cloud-bigquery-datatransfer
"""

import os
import time
from datetime import datetime, timezone

import requests
from google.api_core.exceptions import Conflict, NotFound
from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery
from google.cloud.bigquery_datatransfer_v1 import (
    DataTransferServiceClient,
    StartManualTransferRunsRequest,
    TransferState,
)
from google.oauth2 import service_account

# ── Config ────────────────────────────────────────────────────────────────────
PROJECT    = "gcp-project-495017"
DATASET    = "homework_09"
LOCATION   = "US"
KEY_FILE   = os.path.join(os.path.dirname(__file__), "..", "gcp-project-495017-7646ec1e9e8c.json")

LARGE_TABLE = f"{PROJECT}.{DATASET}.large_table"
VIEW        = f"{PROJECT}.{DATASET}.vw_group_mean"
MAT_VIEW    = f"{PROJECT}.{DATASET}.mv_group_mean"
SQ_TABLE    = f"{PROJECT}.{DATASET}.sq_group_mean"
# ─────────────────────────────────────────────────────────────────────────────

SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]


def get_credentials():
    return service_account.Credentials.from_service_account_file(KEY_FILE, scopes=SCOPES)


def get_bq_client():
    return bigquery.Client(project=PROJECT, credentials=get_credentials())


def get_transfer_client():
    return DataTransferServiceClient(credentials=get_credentials())


def wait_for_job(job: bigquery.QueryJob, poll_interval: int = 10):
    """Polls job status manually instead of using job.result() to avoid hangs."""
    client = job._client
    while True:
        job = client.get_job(job.job_id, location=job.location)
        state = job.state
        if state == "DONE":
            if job.errors:
                raise RuntimeError(f"Job {job.job_id} failed: {job.errors}")
            return job
        print(f"    job state: {state}, waiting {poll_interval}s …")
        time.sleep(poll_interval)


def grant_dts_permission(sa_email: str, dts_agent_email: str):
    """Grants roles/iam.serviceAccountTokenCreator to the DTS service agent."""
    creds = get_credentials()
    session = AuthorizedSession(creds)
    base = f"https://iam.googleapis.com/v1/projects/{PROJECT}/serviceAccounts/{sa_email}"

    # Get current policy
    resp = session.post(f"{base}:getIamPolicy", json={})
    resp.raise_for_status()
    policy = resp.json()

    role = "roles/iam.serviceAccountTokenCreator"
    member = f"serviceAccount:{dts_agent_email}"
    bindings = policy.setdefault("bindings", [])

    for b in bindings:
        if b["role"] == role:
            if member not in b["members"]:
                b["members"].append(member)
            else:
                print(f"[--] DTS permission already granted")
                return
            break
    else:
        bindings.append({"role": role, "members": [member]})

    resp = session.post(f"{base}:setIamPolicy", json={"policy": policy})
    resp.raise_for_status()
    print(f"[OK] Granted {role} to DTS service agent")


# ── Step helpers ──────────────────────────────────────────────────────────────

def create_dataset(client: bigquery.Client):
    ds = bigquery.Dataset(f"{PROJECT}.{DATASET}")
    ds.location = LOCATION
    try:
        client.create_dataset(ds)
        print(f"[OK] Dataset {DATASET} created")
    except Conflict:
        print(f"[--] Dataset {DATASET} already exists")


def table_exists(client: bigquery.Client, table_id: str) -> bool:
    """Checks table existence via SQL to avoid get_table() hangs."""
    _, dataset, table = table_id.split(".")
    sql = f"""
    SELECT COUNT(*) AS cnt
    FROM `{PROJECT}.{dataset}.INFORMATION_SCHEMA.TABLES`
    WHERE table_name = '{table}'
    """
    rows = list(client.query(sql, timeout=30).result(timeout=60))
    return rows[0].cnt > 0


def create_large_table(client: bigquery.Client):
    if table_exists(client, LARGE_TABLE):
        print(f"[--] large_table already exists, skipping")
        return

    print("[..] Creating large_table (~1 TB, 2B rows) — this takes 5–15 min …")
    sql = f"""
    CREATE OR REPLACE TABLE `{LARGE_TABLE}` AS
    SELECT
      MOD(ABS(a * 998244353 + b), 1000) + 1  AS group_id,
      RAND()                                  AS random_value,
      REPEAT('x', 500)                        AS padding
    FROM
      UNNEST(GENERATE_ARRAY(1, 50000)) AS a
      CROSS JOIN UNNEST(GENERATE_ARRAY(1, 40000)) AS b
    """
    job = client.query(sql, timeout=30)
    print(f"    job_id: {job.job_id}")
    wait_for_job(job)

    rows = list(client.query(
        f"SELECT COUNT(*) AS cnt, SUM(BYTE_LENGTH(CAST(group_id AS STRING))) AS b FROM `{LARGE_TABLE}`",
        timeout=30
    ).result(timeout=300))
    print(f"[OK] large_table created: {rows[0].cnt:,} rows")


def create_view(client: bigquery.Client):
    sql = f"""
    CREATE OR REPLACE VIEW `{VIEW}` AS
    SELECT
      group_id,
      AVG(random_value) AS mean_value,
      COUNT(*)          AS row_count
    FROM `{LARGE_TABLE}`
    GROUP BY group_id
    """
    wait_for_job(client.query(sql, timeout=30))
    print(f"[OK] View {VIEW} created")


def create_materialized_view(client: bigquery.Client):
    try:
        wait_for_job(client.query(f"DROP MATERIALIZED VIEW IF EXISTS `{MAT_VIEW}`", timeout=30))
    except Exception:
        pass
    sql = f"""
    CREATE MATERIALIZED VIEW `{MAT_VIEW}`
    OPTIONS (enable_refresh = TRUE, refresh_interval_minutes = 60)
    AS
    SELECT
      group_id,
      AVG(random_value) AS mean_value,
      COUNT(*)          AS row_count
    FROM `{LARGE_TABLE}`
    GROUP BY group_id
    """
    print("[..] Creating materialized view (initial build may take a few minutes) …")
    wait_for_job(client.query(sql, timeout=30))
    print(f"[OK] Materialized view {MAT_VIEW} created")


def create_scheduled_query(transfer_client: DataTransferServiceClient) -> str:
    parent = f"projects/{PROJECT}/locations/{LOCATION.lower()}"

    for cfg in transfer_client.list_transfer_configs(parent=parent):
        if cfg.display_name == "hw09_group_mean_scheduled":
            print(f"[--] Scheduled query already exists: {cfg.name}")
            return cfg.name

    query_sql = (
        f"SELECT group_id, AVG(random_value) AS mean_value, COUNT(*) AS row_count "
        f"FROM `{LARGE_TABLE}` GROUP BY group_id"
    )
    config = {
        "display_name": "hw09_group_mean_scheduled",
        "data_source_id": "scheduled_query",
        "destination_dataset_id": DATASET,
        "params": {
            "query": query_sql,
            "destination_table_name_template": "sq_group_mean",
            "write_disposition": "WRITE_TRUNCATE",
            "partitioning_field": "",
        },
        "schedule": "every 24 hours",
    }
    result = transfer_client.create_transfer_config(parent=parent, transfer_config=config)
    print(f"[OK] Scheduled query created: {result.name}")
    return result.name


def trigger_and_wait(transfer_client: DataTransferServiceClient, config_name: str):
    print("[..] Triggering scheduled query run …")
    now = datetime.now(timezone.utc)
    response = transfer_client.start_manual_transfer_runs(
        request=StartManualTransferRunsRequest(parent=config_name, requested_run_time=now)
    )
    runs = list(response.runs)
    if not runs:
        raise RuntimeError("No runs were started")
    run_name = runs[0].name

    while True:
        run = transfer_client.get_transfer_run(name=run_name)
        state = run.state
        if state == TransferState.SUCCEEDED:
            print("[OK] Scheduled query run completed")
            break
        elif state in (TransferState.FAILED, TransferState.CANCELLED):
            raise RuntimeError(f"Run ended with state: {state.name}")
        else:
            print(f"    state={state.name}, waiting 15s …")
            time.sleep(15)


# ── Benchmark ─────────────────────────────────────────────────────────────────

def run_query_timed(client: bigquery.Client, sql: str) -> float:
    job = client.query(sql, timeout=30)
    job = wait_for_job(job)
    return (job.ended - job.started).total_seconds()


def benchmark(client: bigquery.Client, label: str, sql: str, runs: int = 2):
    times = []
    for i in range(1, runs + 1):
        t = run_query_timed(client, sql)
        times.append(t)
        print(f"    run {i}: {t:.2f} s")
    print(f"  → avg: {sum(times)/len(times):.2f} s")
    return times


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    bq   = get_bq_client()
    xfer = get_transfer_client()

    print("\n=== 1. Setup ===")
    create_dataset(bq)
    create_large_table(bq)
    create_view(bq)
    create_materialized_view(bq)
    # DTS service agent from the error: service-133532991549@gcp-sa-bigquerydatatransfer.iam.gserviceaccount.com
    grant_dts_permission(
        sa_email="artem-408@gcp-project-495017.iam.gserviceaccount.com",
        dts_agent_email="service-133532991549@gcp-sa-bigquerydatatransfer.iam.gserviceaccount.com",
    )
    config_name = create_scheduled_query(xfer)
    trigger_and_wait(xfer, config_name)

    print("\n=== 2. Benchmarks (2 runs each) ===")

    print("\n[VIEW]")
    view_times = benchmark(bq, "view", f"SELECT * FROM `{VIEW}` ORDER BY group_id")

    print("\n[MATERIALIZED VIEW]")
    mv_times = benchmark(bq, "mv", f"SELECT * FROM `{MAT_VIEW}` ORDER BY group_id")

    print("\n[SCHEDULED QUERY result table]")
    sq_times = benchmark(bq, "sq", f"SELECT * FROM `{SQ_TABLE}` ORDER BY group_id")

    print("\n=== Results ===")
    print(f"{'Method':<25} {'Run 1':>8} {'Run 2':>8} {'Avg':>8}")
    print("-" * 55)
    for label, times in [("View", view_times), ("Materialized View", mv_times), ("Scheduled Query", sq_times)]:
        print(f"{label:<25} {times[0]:>7.2f}s {times[1]:>7.2f}s {sum(times)/len(times):>7.2f}s")


if __name__ == "__main__":
    main()
