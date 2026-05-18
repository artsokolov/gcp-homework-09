"""
Homework 09 – Part 2: Google Sheets dataset

What this script does:
  1. Creates a Google Sheet with 1,000,000 rows (group_id, random_value)
  2. Creates a BigQuery external table over that sheet
  3. Creates a VIEW for group-mean aggregation on the sheet data
  4. Creates a SCHEDULED QUERY that materialises the result into a BQ table
  5. Triggers the scheduled query and waits for it
  6. Benchmarks VIEW vs SCHEDULED QUERY result (2 runs each)

Requirements:
    pip install google-cloud-bigquery google-cloud-bigquery-datatransfer gspread google-auth numpy
"""

import os
import time
from datetime import datetime, timezone

import numpy as np
from google.api_core.exceptions import Conflict
from google.cloud import bigquery
from google.cloud.bigquery_datatransfer_v1 import (
    DataTransferServiceClient,
    StartManualTransferRunsRequest,
    TransferState,
)
from google.oauth2 import service_account
import gspread

# ── Config ────────────────────────────────────────────────────────────────────
PROJECT      = "gcp-project-495017"
DATASET      = "homework_09"
LOCATION     = "US"
KEY_FILE     = os.path.join(os.path.dirname(__file__), "..", "gcp-project-495017-7646ec1e9e8c.json")

SHEET_ID     = "1YCeJksOkjtQ7RA7MqSLMeO207CanOrOJZ5xxD4PkjQc"
NUM_ROWS     = 1_000_000
NUM_GROUPS   = 1_000
BATCH_SIZE   = 50_000

EXT_TABLE    = f"{PROJECT}.{DATASET}.sheets_data"
SHEETS_VIEW  = f"{PROJECT}.{DATASET}.vw_sheets_group_mean"
SQ_TABLE     = f"{PROJECT}.{DATASET}.sq_sheets_group_mean"
# ─────────────────────────────────────────────────────────────────────────────

SCOPES = [
    "https://www.googleapis.com/auth/cloud-platform",
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]


def get_credentials():
    return service_account.Credentials.from_service_account_file(KEY_FILE, scopes=SCOPES)


def get_bq_client():
    return bigquery.Client(project=PROJECT, credentials=get_credentials())


def get_transfer_client():
    return DataTransferServiceClient(credentials=get_credentials())


def get_sheets_client():
    return gspread.authorize(get_credentials())


# ── Step helpers ──────────────────────────────────────────────────────────────

def create_or_get_sheet(gc: gspread.Client) -> str:
    """Opens existing sheet and uploads data if empty. Returns spreadsheet URL."""
    sh = gc.open_by_key(SHEET_ID)
    ws = sh.sheet1
    ws.update_title("data")

    # Check if already has data
    existing = ws.acell("A2").value
    if existing:
        print(f"[--] Sheet already has data, skipping upload: {sh.url}")
        return sh.url

    print(f"[..] Uploading {NUM_ROWS:,} rows to existing sheet …")

    # Clear content and shrink to minimum to stay under 10M cell limit
    ws.clear()
    ws.resize(rows=1, cols=2)

    # Header
    ws.update(values=[["group_id", "random_value"]], range_name="A1:B1")

    # Generate all data upfront
    group_ids = np.random.randint(1, NUM_GROUPS + 1, NUM_ROWS).tolist()
    rand_vals = np.round(np.random.random(NUM_ROWS), 8).tolist()

    # append_rows extends the sheet automatically — no pre-sizing needed
    total_batches = (NUM_ROWS + BATCH_SIZE - 1) // BATCH_SIZE
    for i in range(total_batches):
        start = i * BATCH_SIZE
        end   = min(start + BATCH_SIZE, NUM_ROWS)
        rows  = [[group_ids[j], rand_vals[j]] for j in range(start, end)]
        ws.append_rows(rows, value_input_option="RAW", insert_data_option="INSERT_ROWS")
        print(f"    {end:,} / {NUM_ROWS:,} rows uploaded …")
        if i < total_batches - 1:
            time.sleep(1.2)

    print(f"[OK] Sheet uploaded: {sh.url}")
    return sh.url


def create_external_table(client: bigquery.Client, sheet_url: str):
    uri = f"https://docs.google.com/spreadsheets/d/{SHEET_ID}"

    schema = [
        bigquery.SchemaField("group_id",     "INT64"),
        bigquery.SchemaField("random_value", "FLOAT64"),
    ]
    ext_config = bigquery.ExternalConfig("GOOGLE_SHEETS")
    ext_config.source_uris = [uri]
    ext_config.schema = schema
    sheets_opts = bigquery.GoogleSheetsOptions()
    sheets_opts.range = "data!A2:B1000001"
    sheets_opts.skip_leading_rows = 0
    ext_config.google_sheets_options = sheets_opts

    table = bigquery.Table(EXT_TABLE, schema=schema)
    table.external_data_configuration = ext_config

    try:
        client.delete_table(EXT_TABLE)
    except Exception:
        pass
    client.create_table(table)
    print(f"[OK] External table {EXT_TABLE} created")


def create_sheets_view(client: bigquery.Client):
    sql = f"""
    CREATE OR REPLACE VIEW `{SHEETS_VIEW}` AS
    SELECT
      group_id,
      AVG(random_value) AS mean_value,
      COUNT(*)          AS row_count
    FROM `{EXT_TABLE}`
    GROUP BY group_id
    """
    client.query(sql).result()
    print(f"[OK] View {SHEETS_VIEW} created")


def create_sheets_scheduled_query(transfer_client: DataTransferServiceClient) -> str:
    parent = f"projects/{PROJECT}/locations/{LOCATION.lower()}"

    for cfg in transfer_client.list_transfer_configs(parent=parent):
        if cfg.display_name == "hw09_sheets_group_mean_scheduled":
            print(f"[--] Sheets scheduled query already exists: {cfg.name}")
            return cfg.name

    query_sql = (
        f"SELECT group_id, AVG(random_value) AS mean_value, COUNT(*) AS row_count "
        f"FROM `{EXT_TABLE}` GROUP BY group_id"
    )
    config = {
        "display_name": "hw09_sheets_group_mean_scheduled",
        "data_source_id": "scheduled_query",
        "destination_dataset_id": DATASET,
        "params": {
            "query": query_sql,
            "destination_table_name_template": "sq_sheets_group_mean",
            "write_disposition": "WRITE_TRUNCATE",
            "partitioning_field": "",
        },
        "schedule": "every 24 hours",
    }
    result = transfer_client.create_transfer_config(parent=parent, transfer_config=config)
    print(f"[OK] Sheets scheduled query created: {result.name}")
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
            print(f"    state={state.name}, waiting 15 s …")
            time.sleep(15)


# ── Benchmark ─────────────────────────────────────────────────────────────────

def run_query_timed(client: bigquery.Client, sql: str) -> float:
    job = client.query(sql)
    job.result()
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
    bq    = get_bq_client()
    xfer  = get_transfer_client()
    gc    = get_sheets_client()

    print("\n=== 1. Setup ===")
    sheet_url = create_or_get_sheet(gc)
    create_external_table(bq, sheet_url)
    create_sheets_view(bq)
    config_name = create_sheets_scheduled_query(xfer)
    trigger_and_wait(xfer, config_name)

    print("\n=== 2. Benchmarks (2 runs each) ===")

    print("\n[VIEW over Google Sheets]")
    view_times = benchmark(bq, "view", f"SELECT * FROM `{SHEETS_VIEW}` ORDER BY group_id")

    print("\n[SCHEDULED QUERY result table]")
    sq_times = benchmark(bq, "scheduled_query", f"SELECT * FROM `{SQ_TABLE}` ORDER BY group_id")

    print("\n=== Results ===")
    print(f"{'Method':<30} {'Run 1':>8} {'Run 2':>8} {'Avg':>8}")
    print("-" * 60)
    for label, times in [("View (Sheets)", view_times), ("Scheduled Query", sq_times)]:
        print(f"{label:<30} {times[0]:>7.2f}s {times[1]:>7.2f}s {sum(times)/len(times):>7.2f}s")


if __name__ == "__main__":
    main()
