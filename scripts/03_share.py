"""
Homework 09 – Share results with the instructor.

What this script does:
  1. Grants BigQuery Data Viewer access on dataset homework_09
  2. Shares the Google Sheet with the instructor

Requirements:
    pip install google-cloud-bigquery gspread google-auth
"""

import os
from google.cloud import bigquery
from google.oauth2 import service_account
import gspread

# ── Config ────────────────────────────────────────────────────────────────────
PROJECT        = "gcp-project-495017"
DATASET        = "homework_09"
SHEET_ID       = "1YCeJksOkjtQ7RA7MqSLMeO207CanOrOJZ5xxD4PkjQc"
INSTRUCTOR     = "parit.sripakdeevong@harbour.space"
KEY_FILE       = os.path.join(os.path.dirname(__file__), "..", "gcp-project-495017-7646ec1e9e8c.json")
# ─────────────────────────────────────────────────────────────────────────────

SCOPES = [
    "https://www.googleapis.com/auth/cloud-platform",
    "https://www.googleapis.com/auth/drive",
]


def get_credentials():
    return service_account.Credentials.from_service_account_file(KEY_FILE, scopes=SCOPES)


def share_bigquery_dataset():
    client = bigquery.Client(project=PROJECT, credentials=get_credentials())
    dataset = client.get_dataset(DATASET)

    entry = bigquery.AccessEntry(
        role="READER",
        entity_type="userByEmail",
        entity_id=INSTRUCTOR,
    )

    entries = list(dataset.access_entries)
    if any(e.entity_id == INSTRUCTOR for e in entries):
        print(f"[--] BigQuery dataset already shared with {INSTRUCTOR}")
    else:
        entries.append(entry)
        dataset.access_entries = entries
        client.update_dataset(dataset, ["access_entries"])
        print(f"[OK] BigQuery dataset shared with {INSTRUCTOR}")


def share_google_sheet():
    gc = gspread.authorize(get_credentials())
    sh = gc.open_by_key(SHEET_ID)
    sh.share(INSTRUCTOR, perm_type="user", role="reader", notify=False)
    print(f"[OK] Google Sheet shared with {INSTRUCTOR}")


def main():
    share_bigquery_dataset()
    share_google_sheet()
    print("\nDone. The instructor can now access:")
    print(f"  BigQuery: gcp-project-495017.homework_09")
    print(f"  Sheet:    https://docs.google.com/spreadsheets/d/{SHEET_ID}")


if __name__ == "__main__":
    main()
