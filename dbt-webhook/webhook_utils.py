"""
Utility functions for the dbt Cloud webhook handler.

Contains:
  - Webhook signature verification
  - Payload parsing
  - Legacy Fabric job mapping (temporary, for parallel transition)
"""

import hmac
import hashlib
import logging

logger = logging.getLogger("primary_logger")


def verify_dbt_signature(request_body: bytes, signature: str, secret: str) -> bool:
    """
    Verify a dbt Cloud webhook's HMAC-SHA256 signature.

    dbt Cloud signs the raw request body with the webhook secret and sends
    the hex digest. Behind the API Gateway, that digest arrives in
    X-Forwarded-Authorization (the gateway puts its own token in
    Authorization), so the caller must pass the X-Forwarded-Authorization
    value here. See docs/ARCHITECTURE.md "Webhook Authentication".

    Returns True only when a secret is configured and the signature matches.
    Leading and trailing whitespace in the secret is ignored.
    """
    if not signature:
        logger.warning("Missing dbt webhook signature")
        return False

    # A newline saved with the secret (echo | gcloud secrets versions add)
    # would otherwise change every computed signature.
    secret = (secret or "").strip()
    if not secret:
        logger.error("DBT_WEBHOOK_SECRET is not set; rejecting webhook")
        return False

    try:
        computed_hmac = hmac.new(
            secret.encode("utf-8"), request_body, hashlib.sha256
        ).hexdigest()
        return hmac.compare_digest(computed_hmac, signature)

    except Exception as e:
        logger.exception(f"Error verifying dbt webhook signature: {str(e)}")
        return False


def parse_dbt_webhook(payload: dict) -> dict:
    """
    Parse dbt Cloud webhook payload and extract relevant fields.

    Returns a dict with at minimum 'event_type' for ALL event types, so the
    caller can distinguish between a bad payload (empty dict) and a valid
    non-completion event (dict with event_type but no other fields).

    Returns:
        dict: Parsed fields. Empty dict only on parse failure.
    """
    try:
        event_type = payload.get("eventType", "")
        if not event_type:
            return {}

        data = payload.get("data", {})

        if event_type == "job.run.completed":
            return {
                "event_type": event_type,
                "job_id": str(data.get("jobId", "")),
                "job_name": data.get("jobName", ""),
                "run_id": str(data.get("runId", "")),
                "run_status": data.get("runStatus", ""),
                "run_status_code": int(data.get("runStatusCode", 0)),
                "run_status_humanized": data.get("runStatusMessage", ""),
                "environment_id": str(data.get("environmentId", "")),
                "account_id": str(payload.get("accountId", "")),
            }

        # Non-completion event — return event_type so caller can return 200
        return {"event_type": event_type}

    except Exception as e:
        logger.exception(f"Error parsing DBT webhook payload: {str(e)}")
        return {}


# ---------------------------------------------------------------------------
# Legacy Fabric mapping — kept for backward compatibility during parallel
# transition. Remove after Fabric workflow migrates to dbt-job-completed topic.
# ---------------------------------------------------------------------------

def map_dbt_to_fabric(dbt_job_id: str) -> dict:
    """
    Map a dbt job ID to Fabric workspace and item configuration.

    Returns the Fabric config dict if the job has a mapping, empty dict otherwise.
    This mapping will be removed when the Fabric workflow subscribes to the
    dbt-job-completed topic with a Pub/Sub attribute filter instead.
    """
    # Map dbt job IDs to their Fabric job config. Fields:
    #   workspace_id / item_id      Required. Fabric workspace and item (CopyJob, Notebook, ...)
    #   job_type                    Required. Fabric jobType: "Execute" (CopyJob), "RunNotebook"
    #   execution_data              Optional. Sent as the request body's executionData
    #                               (the workflow only sends it for RunNotebook).
    #   refresh_workspace_id /      Optional. If both set, the workflow also triggers a
    #   lakehouse_dataset_id        Power BI dataset refresh after the job completes.
    #
    # IDs are resource GUIDs, not credentials; the Azure service principal secret
    # lives in Secret Manager (fabric-workflow_AZURE_CLIENT_SECRET).
    dbt_to_fabric_mapping = {
        # "US Donations" → Fabric Notebook (prod lakehouse).
        # Each run does a full load of every table, so a duplicate or extra run is
        # safe (BigQuery data does not change during the day). Typical runtime is
        # 35-40 min; the workflow's 1-hour status check treats a still-running
        # notebook as stalled and flags it for manual review. No Power BI refresh:
        # the dataset the old CopyJob refreshed belonged to a retired lakehouse.
        "163545": {
            "workspace_id": "c2bafcfd-df3d-4383-8f76-aed296260453",
            "item_id": "84bf60cb-4059-4e20-b18a-120f640a121c",
            "job_type": "RunNotebook",
            "execution_data": {
                "parameters": {
                    "environment": {"value": "prod", "type": "string"},
                    "_inlineInstallationEnabled": {"value": True, "type": "bool"},
                }
            },
        },
    }

    mapping = dbt_to_fabric_mapping.get(dbt_job_id)
    if not mapping:
        return {}

    logger.info(
        f"Found Fabric mapping for DBT job {dbt_job_id}: "
        f"workspace={mapping['workspace_id']}, item={mapping['item_id']}"
    )
    return mapping


def create_fabric_job_message(fabric_config: dict, dbt_info: dict) -> dict:
    """
    Build the message payload for the legacy fabric-job-events topic.

    This message format is consumed by the fabric-job-workflow in Cloud Workflows.
    refresh_workspace_id / lakehouse_dataset_id are optional: the workflow skips
    the Power BI refresh when either is empty. execution_data is optional: the
    workflow sends it as the request body's executionData for RunNotebook jobs.
    """
    return {
        "workspace_id": fabric_config["workspace_id"],
        "item_id": fabric_config["item_id"],
        "refresh_workspace_id": fabric_config.get("refresh_workspace_id", ""),
        "lakehouse_dataset_id": fabric_config.get("lakehouse_dataset_id", ""),
        "job_type": fabric_config["job_type"],
        "trigger_source": "dbt_completion",
        "enable_monitoring": True,
        "source_job_id": dbt_info.get("job_id", ""),
        "source_system": "dbt",
        "execution_context": {
            "dbt_job_id": dbt_info.get("job_id", ""),
            "dbt_job_name": dbt_info.get("job_name", ""),
            "dbt_run_id": dbt_info.get("run_id", ""),
            "dbt_run_status": dbt_info.get("run_status", ""),
            "dbt_environment_id": dbt_info.get("environment_id", ""),
            "dbt_account_id": dbt_info.get("account_id", ""),
            "event_type": dbt_info.get("event_type", ""),
        },
        "execution_data": fabric_config.get("execution_data"),
    }
