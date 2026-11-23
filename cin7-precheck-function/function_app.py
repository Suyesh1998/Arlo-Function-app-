"""
Cin7 Fabric Capacity Pre-Check — v2 (trigger/poll split)
==========================================================
Two independent timer-triggered functions:

  1. cin7_trigger          — runs every 15 min. Does the cheap Cin7
                              pre-check, decides whether to wake capacity,
                              kicks off the pipeline, and returns in
                              seconds. Never blocks waiting for the
                              pipeline to finish.

  2. cin7_poll_and_suspend — runs every 3 min. Checks Table Storage for
                              an in-flight job. If one exists, polls its
                              status ONCE. If terminal, advances
                              last_known_total (on success), suspends capacity,
                              and clears the in-flight flag. If not
                              terminal, does nothing and exits — the
                              next invocation checks again.

State lives in one Azure Table row per company:
  last_known_total    - SaleList's Total count as of the last successful check
  last_trigger_ts      - last time cin7_trigger actually launched a run
  job_in_flight        - "true"/"false" — is a pipeline run currently active
  job_status_url       - Fabric job-instance status URL, while in flight
  job_started_at       - when the current in-flight job was launched
  pending_total        - the total to commit as last_known_total IF the
                          in-flight job succeeds

IMPORTANT — pre-check limitation:
  This checks Cin7's SaleList Total count, which only reliably detects NEW
  sales (total goes up). It cannot detect a sale that was only MODIFIED
  without any new sales being added, since the total count doesn't change
  in that case. (Cin7's `updatedSince` filter exists but has been reported
  as unreliable, and the real extraction pipeline itself doesn't rely on
  it for sales — it always pulls the full list and diffs client-side.)

  To cover that gap, MAX_WAIT_MINUTES is an UNCONDITIONAL backstop here —
  it fires regardless of whether the count changed, so modification-only
  activity still gets caught within that window, just not instantly like
  new-sale bursts would be.
"""

import datetime
import logging
import os
import time

import requests
import azure.functions as func
from azure.data.tables import TableServiceClient
from azure.identity import DefaultAzureCredential

app = func.FunctionApp()

# ── Configuration ────────────────────────────────────────────────────────────
STATE_STORAGE_CONNECTION_STRING = os.environ["STATE_STORAGE_CONNECTION_STRING"]
STATE_TABLE_NAME = os.environ.get("STATE_TABLE_NAME", "cin7precheckstate")

CIN7_BASE_URL = os.environ["CIN7_BASE_URL"]  # must end with "/", e.g. https://inventory.dearsystems.com/ExternalApi/v2/
CIN7_ACCOUNT_ID = os.environ["CIN7_ACCOUNT_ID"]
CIN7_APPLICATION_KEY = os.environ["CIN7_APPLICATION_KEY"]

AZURE_SUBSCRIPTION_ID = os.environ["AZURE_SUBSCRIPTION_ID"]
FABRIC_CAPACITY_RESOURCE_GROUP = os.environ["FABRIC_CAPACITY_RESOURCE_GROUP"]
FABRIC_CAPACITY_NAME = os.environ["FABRIC_CAPACITY_NAME"]

FABRIC_WORKSPACE_ID = os.environ["FABRIC_WORKSPACE_ID"]
FABRIC_PIPELINE_ITEM_ID = os.environ["FABRIC_PIPELINE_ITEM_ID"]

# Owner identity for the pipeline trigger — see trigger_pipeline().
OWNER_USER_PRINCIPAL_NAME = os.environ["OWNER_USER_PRINCIPAL_NAME"]
OWNER_USER_OBJECT_ID = os.environ["OWNER_USER_OBJECT_ID"]

CHANGE_THRESHOLD = int(os.environ.get("CHANGE_THRESHOLD", "15"))
MAX_WAIT_MINUTES = int(os.environ.get("MAX_WAIT_MINUTES", "45"))

CAPACITY_RESUME_TIMEOUT_SECONDS = int(os.environ.get("CAPACITY_RESUME_TIMEOUT_SECONDS", "180"))
PIPELINE_STUCK_TIMEOUT_SECONDS = int(os.environ.get("PIPELINE_STUCK_TIMEOUT_SECONDS", str(4 * 60 * 60)))

COMPANY_KEY = os.environ.get("COMPANY_KEY", "wheelsup_main")

_credential = DefaultAzureCredential()
_TERMINAL_STATUSES = {"completed", "failed", "cancelled", "deduped"}


# ── State (Azure Table Storage) ─────────────────────────────────────────────

def _table_client():
    service = TableServiceClient.from_connection_string(STATE_STORAGE_CONNECTION_STRING)
    try:
        service.create_table(STATE_TABLE_NAME)
    except Exception:
        pass
    return service.get_table_client(STATE_TABLE_NAME)


def get_state(company_key: str) -> dict:
    table = _table_client()
    try:
        return dict(table.get_entity(partition_key="cin7", row_key=company_key))
    except Exception:
        logging.info(f"No prior state for '{company_key}' — first run.")
        return {
            "PartitionKey": "cin7",
            "RowKey": company_key,
            "last_known_total": -1,  # -1 signals "unknown" — first check just baselines, doesn't trigger
            "last_trigger_ts": "2020-01-01T00:00:00Z",
            "job_in_flight": "false",
            "job_status_url": "",
            "job_started_at": "",
            "pending_total": -1,
        }


def save_state(company_key: str, updates: dict) -> None:
    table = _table_client()
    entity = get_state(company_key)
    entity.update(updates)
    entity["PartitionKey"] = "cin7"
    entity["RowKey"] = company_key
    table.upsert_entity(entity)


# ── Cin7 pre-check ───────────────────────────────────────────────────────────

def get_current_sale_total() -> int:
    """
    Asks Cin7's SaleList endpoint for its Total count (Limit=1, only the
    `Total` field is read). Deliberately does NOT filter by `updatedSince`
    (unreliable for this endpoint).

    On 429 (rate limited), this raises immediately rather than sleeping
    in-process. The caller treats any exception as fail-safe-skip, so the
    next scheduled tick acts as the natural retry.
    """
    url = f"{CIN7_BASE_URL}SaleList"
    headers = {
        "api-auth-accountid": CIN7_ACCOUNT_ID,
        "api-auth-applicationkey": CIN7_APPLICATION_KEY,
    }
    params = {"Page": 1, "Limit": 1}
    resp = requests.get(url, headers=headers, params=params, timeout=15)
    resp.raise_for_status()
    return resp.json().get("Total", 0)


# ── Fabric capacity control (ARM) ───────────────────────────────────────────

def _arm_token() -> str:
    return _credential.get_token("https://management.azure.com/.default").token


def _capacity_url(suffix: str = "") -> str:
    base = (
        f"https://management.azure.com/subscriptions/{AZURE_SUBSCRIPTION_ID}"
        f"/resourceGroups/{FABRIC_CAPACITY_RESOURCE_GROUP}"
        f"/providers/Microsoft.Fabric/capacities/{FABRIC_CAPACITY_NAME}"
    )
    return f"{base}{suffix}?api-version=2023-11-01"


def get_capacity_state() -> str:
    token = _arm_token()
    resp = requests.get(_capacity_url(), headers={"Authorization": f"Bearer {token}"}, timeout=15)
    resp.raise_for_status()
    return resp.json()["properties"]["state"]


def resume_capacity() -> None:
    token = _arm_token()
    resp = requests.post(_capacity_url("/resume"), headers={"Authorization": f"Bearer {token}"}, timeout=30)
    resp.raise_for_status()


def suspend_capacity() -> None:
    token = _arm_token()
    resp = requests.post(_capacity_url("/suspend"), headers={"Authorization": f"Bearer {token}"}, timeout=30)
    resp.raise_for_status()


def wait_for_capacity_active(timeout_seconds: int, poll_seconds: int = 10) -> bool:
    """Bounded wait (a few minutes max) — fine inside a single short invocation."""
    waited = 0
    while waited < timeout_seconds:
        if get_capacity_state() == "Active":
            return True
        time.sleep(poll_seconds)
        waited += poll_seconds
    return False


# ── Fabric pipeline trigger + status (Fabric REST API) ──────────────────────

def _fabric_token() -> str:
    return _credential.get_token("https://api.fabric.microsoft.com/.default").token


def trigger_pipeline() -> str:
    token = _fabric_token()
    url = (
        f"https://api.fabric.microsoft.com/v1/workspaces/{FABRIC_WORKSPACE_ID}"
        f"/items/{FABRIC_PIPELINE_ITEM_ID}/jobs/instances?jobType=Pipeline"
    )
    # A pure managed-identity token has no attached user identity, which
    # causes UserAccessTokenException on pipelines with Notebook activities.
    body = {
        "executionData": {
            "OwnerUserPrincipalName": OWNER_USER_PRINCIPAL_NAME,
            "OwnerUserObjectId": OWNER_USER_OBJECT_ID,
        }
    }
    resp = requests.post(url, headers={"Authorization": f"Bearer {token}"}, json=body, timeout=30)
    resp.raise_for_status()  # expect 202 Accepted
    location = resp.headers.get("Location")
    if not location:
        raise RuntimeError("Fabric API did not return a Location header for the job instance.")
    return location


def get_job_status(status_url: str) -> str:
    """Single, non-blocking status check — call once per poll invocation."""
    token = _fabric_token()
    resp = requests.get(status_url, headers={"Authorization": f"Bearer {token}"}, timeout=15)
    resp.raise_for_status()
    return (resp.json().get("status") or "").lower()


# ── Function 1: fast pre-check + trigger ────────────────────────────────────

@app.timer_trigger(
    schedule="0 */15 9-23,0-3 * * *",  # UTC hours for 5am-midnight US/Eastern
                                       # DURING DAYLIGHT TIME (EDT, UTC-4).
                                       # Use "0 */15 10-23,0-4 * * *" for
                                       # Standard Time (EST, UTC-5).
                                       # WEBSITE_TIME_ZONE/TZ aren't supported
                                       # on Flex Consumption.
    arg_name="mytimer",
    run_on_startup=False,
    use_monitor=True,
)
def cin7_trigger(mytimer: func.TimerRequest) -> None:
    logging.info("=== cin7_trigger tick started ===")
    state = get_state(COMPANY_KEY)

    if state.get("job_in_flight") == "true":
        logging.info("A pipeline run is already in flight — skipping this tick "
                     "(cin7_poll_and_suspend owns it).")
        return

    now = datetime.datetime.utcnow()
    last_trigger = datetime.datetime.fromisoformat(
        state["last_trigger_ts"].replace("Z", "+00:00")
    ).replace(tzinfo=None)
    minutes_since_last_run = (now - last_trigger).total_seconds() / 60

    try:
        current_total = get_current_sale_total()
    except Exception as exc:
        logging.error(f"Cin7 pre-check API call failed: {exc}")
        return  # fail safe — never wake capacity on an uncertain check

    last_known_total = int(state.get("last_known_total", -1))

    if last_known_total < 0:
        # First run ever — just baseline, don't trigger off an unknown delta.
        logging.info(f"No prior baseline — recording current_total={current_total} and skipping this tick.")
        save_state(COMPANY_KEY, {"last_known_total": current_total})
        return

    delta = max(0, current_total - last_known_total)

    logging.info(
        f"current_total={current_total}  last_known_total={last_known_total}  delta={delta}  "
        f"minutes_since_last_run={minutes_since_last_run:.1f}  "
        f"threshold={CHANGE_THRESHOLD}  max_wait={MAX_WAIT_MINUTES}"
    )

    # max_wait is UNCONDITIONAL — the delta can't see modification-only activity.
    should_run = delta >= CHANGE_THRESHOLD or minutes_since_last_run >= MAX_WAIT_MINUTES

    if not should_run:
        logging.info("Below threshold and within max-wait window — skipping this tick.")
        return

    logging.info(f"Condition met (delta={delta}, minutes_since_last_run={minutes_since_last_run:.1f}) — waking capacity.")

    try:
        if get_capacity_state() != "Active":
            resume_capacity()
            if not wait_for_capacity_active(CAPACITY_RESUME_TIMEOUT_SECONDS):
                logging.error("Capacity did not become Active in time — aborting this tick.")
                return
        else:
            logging.info("Capacity already active.")

        status_url = trigger_pipeline()
        logging.info(f"Pipeline triggered. Status URL stored for polling: {status_url}")

        save_state(COMPANY_KEY, {
            "last_trigger_ts": now.isoformat() + "Z",
            "job_in_flight": "true",
            "job_status_url": status_url,
            "job_started_at": now.isoformat() + "Z",
            "pending_total": current_total,
        })

    except Exception as exc:
        logging.error(f"cin7_trigger failed while starting the run: {exc}")
        # Best-effort: don't leave capacity running if we failed after resume.
        try:
            suspend_capacity()
        except Exception:
            pass


# ── Function 2: poll + suspend (short-lived, runs independently) ───────────

@app.timer_trigger(
    schedule="0 */3 * * * *",  # every 3 minutes — cheap no-op when nothing in flight
    arg_name="mytimer",
    run_on_startup=False,
    use_monitor=True,
)
def cin7_poll_and_suspend(mytimer: func.TimerRequest) -> None:
    state = get_state(COMPANY_KEY)

    if state.get("job_in_flight") != "true":
        return  # nothing to do

    logging.info("=== cin7_poll_and_suspend: job in flight, checking status ===")

    now = datetime.datetime.utcnow()
    started_at = datetime.datetime.fromisoformat(
        state["job_started_at"].replace("Z", "+00:00")
    ).replace(tzinfo=None)
    elapsed_seconds = (now - started_at).total_seconds()

    if elapsed_seconds > PIPELINE_STUCK_TIMEOUT_SECONDS:
        logging.error(
            f"Job has been in flight for {elapsed_seconds/3600:.1f}h — exceeds stuck "
            f"timeout. Forcing suspend and clearing state (last_known_total NOT advanced, "
            f"so next tick's pre-check will re-evaluate this window)."
        )
        try:
            suspend_capacity()
        except Exception as exc:
            logging.error(f"Failed to force-suspend stuck job: {exc}")
        save_state(COMPANY_KEY, {"job_in_flight": "false", "job_status_url": "", "job_started_at": ""})
        return

    try:
        status = get_job_status(state["job_status_url"])
    except Exception as exc:
        logging.error(f"Status check failed (will retry next tick): {exc}")
        return

    logging.info(f"Job status: {status}  (elapsed {elapsed_seconds/60:.1f} min)")

    if status not in _TERMINAL_STATUSES:
        return  # still running

    logging.info(f"Job reached terminal status '{status}' — suspending capacity.")

    try:
        suspend_capacity()
    except Exception as exc:
        logging.error(f"Failed to suspend capacity: {exc}")

    if status == "completed":
        save_state(COMPANY_KEY, {
            "last_known_total": state["pending_total"],
            "job_in_flight": "false",
            "job_status_url": "",
            "job_started_at": "",
        })
        logging.info(f"last_known_total advanced to {state['pending_total']}.")
    else:
        # Failed/cancelled — don't advance last_known_total.
        save_state(COMPANY_KEY, {"job_in_flight": "false", "job_status_url": "", "job_started_at": ""})
        logging.warning(f"Job ended with status='{status}' — last_known_total NOT advanced.")
