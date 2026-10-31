"""Reads credentials from Google Secret Manager (NFR-SECRET).

google-cloud-secret-manager is an optional dependency (``uv sync --group secrets``),
so it is imported inside read_secret_manager. Local development needs neither it nor
a Google account, because credentials then come from .env.
"""

from collections.abc import Callable

# Settings field to secret id. infra/terraform/secrets.tf creates these secrets, and
# tests/test_access_policy.py checks that the two lists agree.
ALPACA_SECRET_IDS = {
    "alpaca_api_key": "alpaca-api-key",
    "alpaca_api_secret": "alpaca-api-secret",
}

SecretReader = Callable[[str, str], str]


def read_secret_manager(project: str, secret_id: str) -> str:
    """Return the latest version of a secret, using Application Default Credentials.

    Raises:
        ImportError: If google-cloud-secret-manager is not installed.
        google.api_core.exceptions.GoogleAPICallError: If the secret cannot be read,
            such as when the caller's service account has no access to it.
    """
    from google.cloud.secretmanager import SecretManagerServiceClient

    response = SecretManagerServiceClient().access_secret_version(
        name=f"projects/{project}/secrets/{secret_id}/versions/latest"
    )
    return response.payload.data.decode("utf-8").strip()
