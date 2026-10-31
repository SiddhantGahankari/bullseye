"""Checks the access rules in infra/terraform (NFR-SECRET, NFR-IAM).

These read the Terraform files as text, so they need neither Terraform nor a Google
account. They catch a grant that breaks the policy, but do not prove that the files
apply. That takes `terraform validate` and `terraform plan`.
"""

import re
from pathlib import Path

import pytest

from config.secrets import ALPACA_SECRET_IDS
from storage.bigtable_rows import FEATURES_FAMILY, METADATA_FAMILY

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TERRAFORM_DIR = PROJECT_ROOT / "infra" / "terraform"
_RESOURCE_START = re.compile(r'^resource "(\w+)" "(\w+)" \{', flags=re.MULTILINE)


def read_terraform() -> str:
    return "\n".join(path.read_text("utf-8") for path in TERRAFORM_DIR.glob("*.tf"))


def strip_comments(text: str) -> str:
    return re.sub(r"^\s*#.*$", "", text, flags=re.MULTILINE)


def resources() -> dict[tuple[str, str], str]:
    """Return each resource's body, keyed by its type and name."""
    text = strip_comments(read_terraform())
    found = {}
    for match in _RESOURCE_START.finditer(text):
        depth, position = 1, match.end()
        while depth:
            depth += {"{": 1, "}": -1}.get(text[position], 0)
            position += 1
        found[(match.group(1), match.group(2))] = text[match.end() : position]
    return found


def bodies_mentioning(account: str) -> dict[tuple[str, str], str]:
    return {
        key: body
        for key, body in resources().items()
        if f"google_service_account.{account}." in body
    }


def test_the_parser_finds_the_resources():
    assert ("google_service_account", "ingestion") in resources()
    assert ("google_project_iam_member", "admins") in resources()


@pytest.mark.parametrize("role", ["roles/owner", "roles/editor", "roles/viewer"])
def test_no_broad_basic_roles_are_granted(role):
    assert role not in strip_comments(read_terraform())


def test_no_downloaded_service_account_keys():
    assert not [key for key in resources() if key[0] == "google_service_account_key"]


def test_secret_values_stay_out_of_terraform_state():
    assert not [
        key for key in resources() if key[0] == "google_secret_manager_secret_version"
    ]


def test_each_service_has_its_own_account():
    accounts = [name for kind, name in resources() if kind == "google_service_account"]

    assert sorted(accounts) == ["flink", "ingestion", "serving"]


def test_secret_ids_match_what_the_code_reads():
    body = resources()[("google_secret_manager_secret", "alpaca")]

    assert set(re.findall(r'"(alpaca-[\w-]+)"', body)) == set(
        ALPACA_SECRET_IDS.values()
    )


def test_ingestion_is_the_only_account_given_a_secret_grant():
    grants = [
        key
        for key, body in resources().items()
        if key[0].startswith("google_secret_manager_secret_iam")
    ]

    assert grants == [
        ("google_secret_manager_secret_iam_member", "ingestion_reads_alpaca")
    ]
    assert "google_service_account.ingestion.member" in resources()[grants[0]]


def test_secret_access_is_per_secret_and_read_only():
    body = resources()[
        ("google_secret_manager_secret_iam_member", "ingestion_reads_alpaca")
    ]

    assert 'role      = "roles/secretmanager.secretAccessor"' in body
    assert "secret_id" in body


def test_ingestion_gets_nothing_else():
    assert list(bodies_mentioning("ingestion")) == [
        ("google_secret_manager_secret_iam_member", "ingestion_reads_alpaca")
    ]


def test_service_accounts_hold_no_project_role_beyond_running_jobs():
    for key, body in resources().items():
        if key[0] == "google_project_iam_member" and "google_service_account." in body:
            assert 'role    = "roles/bigquery.jobUser"' in body, key


def test_flink_writes_only_inside_the_dataset():
    body = resources()[("google_bigquery_dataset_iam_member", "flink_writes_history")]

    assert 'role       = "roles/bigquery.dataEditor"' in body


def test_serving_and_readers_can_only_read_bigtable():
    text = strip_comments(read_terraform())

    assert '"serving|roles/bigtable.reader"' in text
    assert '"${member}|roles/bigtable.reader"' in text
    assert re.findall(r'\|roles/bigtable\.(\w+)"', text) == [
        "user",
        "reader",
        "reader",
    ]


def test_readers_get_no_admin_or_write_role():
    for key, body in resources().items():
        if "var.reader_members" in body:
            assert "admin" not in body, key
            assert "dataEditor" not in body, key


def test_admin_roles_go_to_people_only():
    body = resources()[("google_project_iam_member", "admins")]

    assert "google_service_account." not in body
    variables = (TERRAFORM_DIR / "variables.tf").read_text("utf-8")
    assert variables.count('regex("^(user|group):", member)') == 2


def test_stored_data_is_protected_from_destroy():
    resource_map = resources()

    assert (
        "delete_contents_on_destroy = false"
        in resource_map[("google_bigquery_dataset", "history")]
    )
    assert (
        "deletion_protection = true"
        in resource_map[("google_bigtable_instance", "online")]
    )


def test_paid_bigtable_stays_off_by_default():
    variables = (TERRAFORM_DIR / "variables.tf").read_text("utf-8")

    block = variables.split('variable "create_bigtable_instance"')[1].split("}")[0]
    assert "default     = false" in block


def test_bigtable_table_and_families_match_what_the_code_uses():
    body = resources()[("google_bigtable_table", "online_features")]
    env_example = (PROJECT_ROOT / ".env.example").read_text("utf-8")

    assert set(re.findall(r'family = "(\w+)"', body)) == {
        FEATURES_FAMILY,
        METADATA_FAMILY,
    }
    assert "BIGTABLE_TABLE=online_features\n" in env_example
    assert 'name                = "online_features"' in body
    assert "BIGTABLE_INSTANCE=bullseye-online\n" in env_example
    assert 'toset(["bullseye-online"])' in read_terraform()


def test_online_table_is_protected_and_old_cells_expire():
    resource_map = resources()

    assert (
        'deletion_protection = "PROTECTED"'
        in resource_map[("google_bigtable_table", "online_features")]
    )
    assert "number = 3" in resource_map[("google_bigtable_gc_policy", "keep_recent")]


def test_services_cannot_create_or_delete_bigtable_tables():
    text = strip_comments(read_terraform())

    grants = re.findall(r'"(\w+)\|roles/bigtable\.(\w+)"', text)
    assert grants == [("flink", "user"), ("serving", "reader")]


def test_terraform_dataset_default_matches_the_env_example():
    variables = (TERRAFORM_DIR / "variables.tf").read_text("utf-8")
    env_example = (PROJECT_ROOT / ".env.example").read_text("utf-8")

    default = re.search(
        r'variable "dataset_id".*?default\s*= "(\w+)"', variables, flags=re.DOTALL
    ).group(1)
    assert f"BIGQUERY_DATASET={default}\n" in env_example


@pytest.mark.parametrize(
    "pattern",
    [
        ".env",
        "*-key.json",
        ".terraform/",
        "*.tfstate",
        "*.tfstate.*",
        "*.tfvars",
        "!*.tfvars.example",
    ],
)
def test_gitignore_keeps_secrets_and_state_out_of_git(pattern):
    lines = (PROJECT_ROOT / ".gitignore").read_text("utf-8").splitlines()

    assert pattern in lines
