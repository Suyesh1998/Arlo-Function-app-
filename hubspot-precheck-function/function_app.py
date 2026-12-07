"""
HubSpot Fabric Capacity Pre-Check — trigger/poll split
==========================================================
Same two-function pattern as the Cin7 pre-check (cin7_trigger /
cin7_poll_and_suspend), adapted for HubSpot's actual API shape.

KEY DIFFERENCE FROM CIN7:
  Cin7's SaleList has one running `Total` count, so the pre-check just
  diffs current_total - last_known_total. HubSpot has no equivalent
  single number — instead, each object's Search API accepts a
  server-side filter (e.g. hs_lastmodifieddate >= X) and returns a
  `total` field for how many records match, with the actual records
  never fetched (limit=1). So instead of tracking a running total, this
  tracks a single watermark timestamp (`last_known_check_ts`) and asks
  HubSpot directly: "how many records changed since this timestamp?"
  across every portal x every incremental object type (7 x 8 = 56 calls).

  Per-call failures (e.g. a transient error on one portal/object combo)
  are caught and logged individually rather than failing the whole tick
  — the MAX_WAIT_MINUTES backstop covers anything under-counted this way.

  A 429 on any individual call is treated the same as any other error:
  logged, skipped, contributes 0 to this tick's count (fail-fast, no
  in-process retry/sleep — the next scheduled tick is the retry).

State lives in one Azure Table row (RowKey='hubspot' by default):
  last_known_check_ts  - watermark: pre-check asks "what changed since this?"
  last_trigger_ts       - last time hubspot_trigger actually launched a run
  job_in_flight         - "true"/"false" — is a pipeline run currently active
  job_status_url        - Fabric job-instance status URL, while in flight
  job_started_at        - when the current in-flight job was launched
  pending_check_ts      - the timestamp to commit as last_known_check_ts IF
                          the in-flight job succeeds (captured at trigger time)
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
STATE_TABLE_NAME = os.environ.get("STATE_TABLE_NAME", "hubspotprecheckstate")

HUBSPOT_BASE_API = os.environ.get("HUBSPOT_BASE_API", "https://api.hubapi.com")

# One app setting per portal, each a Key Vault reference, e.g.
# @Microsoft.KeyVault(SecretUri=https://<vault>.vault.azure.net/secrets/NovarloHubspotToken/)
# rather than a raw JSON blob, since these secrets already live in Key Vault.
# Add/remove entries here (and the matching app setting) as portals are
# added/removed from MASTER_CONFIG in the real extraction notebook.
_PORTAL_ENV_VAR_MAP = {
    "Novarlo": "HUBSPOT_TOKEN_NOVARLO",
    "Milson": "HUBSPOT_TOKEN_MILSON",
    "Arlo_Performance": "HUBSPOT_TOKEN_ARLO_PERFORMANCE",
    "Spencer_Barr": "HUBSPOT_TOKEN_SPENCER_BARR",
    "Agrituf": "HUBSPOT_TOKEN_AGRITUF",
    "Arlo_Hub": "HUBSPOT_TOKEN_ARLO_HUB",
    "Vohl": "HUBSPOT_TOKEN_VOHL",
}
HUBSPOT_PORTAL_TOKENS: dict = {
    portal_name: os.environ[env_var_name]
    for portal_name, env_var_name in _PORTAL_ENV_VAR_MAP.items()
}

AZURE_SUBSCRIPTION_ID = os.environ["AZURE_SUBSCRIPTION_ID"]
FABRIC_CAPACITY_RESOURCE_GROUP = os.environ["FABRIC_CAPACITY_RESOURCE_GROUP"]
FABRIC_CAPACITY_NAME = os.environ["FABRIC_CAPACITY_NAME"]  # myobprod

FABRIC_WORKSPACE_ID = os.environ["FABRIC_WORKSPACE_ID"]
FABRIC_PIPELINE_ITEM_ID = os.environ["FABRIC_PIPELINE_ITEM_ID"]

# Same owner-identity fix as the Cin7 pre-check — see trigger_pipeline() below.
OWNER_USER_PRINCIPAL_NAME = os.environ["OWNER_USER_PRINCIPAL_NAME"]
OWNER_USER_OBJECT_ID = os.environ["OWNER_USER_OBJECT_ID"]

# Threshold is a RECORD COUNT (sum of changed records across all
# portals/objects since last_known_check_ts), not a delta-of-totals like Cin7.
CHANGE_THRESHOLD = int(os.environ.get("CHANGE_THRESHOLD", "15"))
MAX_WAIT_MINUTES = int(os.environ.get("MAX_WAIT_MINUTES", "45"))

CAPACITY_RESUME_TIMEOUT_SECONDS = int(os.environ.get("CAPACITY_RESUME_TIMEOUT_SECONDS", "180"))
PIPELINE_STUCK_TIMEOUT_SECONDS = int(os.environ.get("PIPELINE_STUCK_TIMEOUT_SECONDS", str(4 * 60 * 60)))

# One row covers all portals since one pipeline run processes all of them.
COMPANY_KEY = os.environ.get("COMPANY_KEY", "hubspot")

_credential = DefaultAzureCredential()
_TERMINAL_STATUSES = {"completed", "failed", "cancelled", "deduped"}

# Mirrors OBJECT_REGISTRY's filter_prop / search_path from the extraction
# notebook — only what's needed for a count-only pre-check.
OBJECT_REGISTRY = {
    "contacts": {"filter_prop": "lastmodifieddate", "search_path": "/crm/v3/objects/contacts/search"},
    "companies": {"filter_prop": "hs_lastmodifieddate", "search_path": "/crm/v3/objects/companies/search"},
    "deals": {"filter_prop": "hs_lastmodifieddate", "search_path": "/crm/v3/objects/deals/search"},
    "calls": {"filter_prop": "hs_lastmodifieddate", "search_path": "/crm/v3/objects/calls/search"},
    "emails": {"filter_prop": "hs_lastmodifieddate", "search_path": "/crm/v3/objects/emails/search"},
    "meetings": {"filter_prop": "hs_lastmodifieddate", "search_path": "/crm/v3/objects/meetings/search"},
    "notes": {"filter_prop": "hs_lastmodifieddate", "search_path": "/crm/v3/objects/notes/search"},
    "tasks": {"filter_prop": "hs_lastmodifieddate", "search_path": "/crm/v3/objects/tasks/search"},
}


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
        return dict(table.get_entity(partition_key="hubspot", row_key=company_key))
    except Exception:
        logging.info(f"No prior state for '{company_key}' — first run.")
        return {
            "PartitionKey": "hubspot",
            "RowKey": company_key,
            "last_known_check_ts": "",  # empty signals "unknown" — first check just baselines
            "last_trigger_ts": "2020-01-01T00:00:00Z",
            "job_in_flight": "false",
            "job_status_url": "",
            "job_started_at": "",
            "pending_check_ts": "",
        }


def save_state(company_key: str, updates: dict) -> None:
    table = _table_client()
    entity = get_state(company_key)
    entity.update(updates)
    entity["PartitionKey"] = "hubspot"
    entity["RowKey"] = company_key
    table.upsert_entity(entity)


# ── HubSpot pre-check ────────────────────────────────────────────────────────

def _count_changed_for_portal_object(token: str, search_path: str, filter_prop: str, since_ms: int) -> int:
    """Single count-only search call — limit=1, only reads `total`."""
    url = f"{HUBSPOT_BASE_API}{search_path}"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    body = {
        "filterGroups": [{"filters": [
            {"propertyName": filter_prop, "operator": "GTE", "value": str(since_ms)},
        ]}],
        "limit": 1,
    }
    resp = requests.post(url, headers=headers, json=body, timeout=15)
    resp.raise_for_status()
    return resp.json().get("total", 0)


def get_total_changed_count(since_iso: str) -> int:
    """Sums changed-record counts across every portal x object type since
    `since_iso`. Individual failures are logged, not raised."""
    since_dt = datetime.datetime.fromisoformat(since_iso.replace("Z", "+00:00"))
    since_ms = int(since_dt.timestamp() * 1000)

    grand_total = 0
    for portal_name, token in HUBSPOT_PORTAL_TOKENS.items():
        for object_type, cfg in OBJECT_REGISTRY.items():
            try:
                grand_total += _count_changed_for_portal_object(
                    token, cfg["search_path"], cfg["filter_prop"], since_ms
                )
            except Exception as exc:
                logging.warning(f"HubSpot pre-check failed for {portal_name}/{object_type}: {exc}")
                continue  # contributes 0 — MAX_WAIT_MINUTES is the backstop

    return grand_total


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
    # Owner identity is required for pipelines with Notebook activities —
    # otherwise a pure MI token causes UserAccessTokenException.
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
    token = _fabric_token()
    resp = requests.get(status_url, headers={"Authorization": f"Bearer {token}"}, timeout=15)
    resp.raise_for_status()
    return (resp.json().get("status") or "").lower()


# ── Function 1: fast pre-check + trigger ────────────────────────────────────

@app.timer_trigger(
    schedule="0 */30 14-22 * * 1-5",  # UTC, every 30 min, Mon-Fri, 9am-6pm
                                      # EST (UTC-5). In EDT (from ~2nd Sunday
                                      # of March) use "0 */30 13-21 * * 1-5".
                                      # WEBSITE_TIME_ZONE/TZ aren't supported
                                      # on Flex Consumption.
    arg_name="mytimer",
    run_on_startup=False,
    use_monitor=True,
)
def hubspot_trigger(mytimer: func.TimerRequest) -> None:
    logging.info("=== hubspot_trigger tick started ===")
    state = get_state(COMPANY_KEY)

    if state.get("job_in_flight") == "true":
        logging.info("A pipeline run is already in flight — skipping this tick "
                     "(hubspot_poll_and_suspend owns it).")
        return

    now = datetime.datetime.utcnow()
    last_trigger = datetime.datetime.fromisoformat(
        state["last_trigger_ts"].replace("Z", "+00:00")
    ).replace(tzinfo=None)
    minutes_since_last_run = (now - last_trigger).total_seconds() / 60

    last_known_check_ts = state.get("last_known_check_ts") or ""

    if not last_known_check_ts:
        logging.info(f"No prior baseline — recording last_known_check_ts={now.isoformat()}Z and skipping this tick.")
        save_state(COMPANY_KEY, {"last_known_check_ts": now.isoformat() + "Z"})
        return

    try:
        changed_count = get_total_changed_count(last_known_check_ts)
    except Exception as exc:
        logging.error(f"HubSpot pre-check failed entirely: {exc}")
        return  # fail safe — never wake capacity on an uncertain check

    logging.info(
        f"changed_count={changed_count} (since {last_known_check_ts})  "
        f"minutes_since_last_run={minutes_since_last_run:.1f}  "
        f"threshold={CHANGE_THRESHOLD}  max_wait={MAX_WAIT_MINUTES}"
    )

    # Unconditional max-wait backstop — per-combo errors can under-count.
    should_run = changed_count >= CHANGE_THRESHOLD or minutes_since_last_run >= MAX_WAIT_MINUTES

    if not should_run:
        logging.info("Below threshold and within max-wait window — skipping this tick.")
        return

    logging.info(f"Condition met (changed_count={changed_count}, "
                 f"minutes_since_last_run={minutes_since_last_run:.1f}) — waking capacity.")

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
            "pending_check_ts": now.isoformat() + "Z",
        })

    except Exception as exc:
        logging.error(f"hubspot_trigger failed while starting the run: {exc}")
        try:
            suspend_capacity()
        except Exception:
            pass


# ── Function 2: poll + suspend (short-lived, runs independently) ───────────

@app.timer_trigger(
    schedule="0 */3 * * * *",
    arg_name="mytimer",
    run_on_startup=False,
    use_monitor=True,
)
def hubspot_poll_and_suspend(mytimer: func.TimerRequest) -> None:
    state = get_state(COMPANY_KEY)

    if state.get("job_in_flight") != "true":
        return  # nothing to do

    logging.info("=== hubspot_poll_and_suspend: job in flight, checking status ===")

    now = datetime.datetime.utcnow()
    started_at = datetime.datetime.fromisoformat(
        state["job_started_at"].replace("Z", "+00:00")
    ).replace(tzinfo=None)
    elapsed_seconds = (now - started_at).total_seconds()

    if elapsed_seconds > PIPELINE_STUCK_TIMEOUT_SECONDS:
        logging.error(
            f"Job has been in flight for {elapsed_seconds/3600:.1f}h — exceeds stuck "
            f"timeout. Forcing suspend and clearing state (last_known_check_ts NOT advanced)."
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
            "last_known_check_ts": state["pending_check_ts"],
            "job_in_flight": "false",
            "job_status_url": "",
            "job_started_at": "",
        })
        logging.info(f"last_known_check_ts advanced to {state['pending_check_ts']}.")
    else:
        # Failed/cancelled — don't advance the watermark, so the same window
        # gets re-evaluated on the next trigger tick.
        save_state(COMPANY_KEY, {"job_in_flight": "false", "job_status_url": "", "job_started_at": ""})
        logging.warning(f"Job ended with status='{status}' — last_known_check_ts NOT advanced.")
