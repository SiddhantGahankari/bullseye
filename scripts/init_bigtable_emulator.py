"""Create the online feature table in the local Bigtable emulator. Safe to rerun.

Usage: BIGTABLE_EMULATOR_HOST=localhost:8086 python scripts/init_bigtable_emulator.py

Only for the emulator: in Google Cloud, Terraform creates the table.
"""

import os
import sys

from storage.bigtable_rows import FEATURES_FAMILY, METADATA_FAMILY
from storage.settings import load_bigtable_settings


def main() -> None:
    if not os.environ.get("BIGTABLE_EMULATOR_HOST"):
        sys.exit("BIGTABLE_EMULATOR_HOST is not set; refusing to touch real Bigtable.")

    from google.cloud.bigtable import Client

    settings = load_bigtable_settings()
    table = (
        Client(project=settings.project, admin=True)
        .instance(settings.instance)
        .table(settings.table)
    )
    families = {FEATURES_FAMILY, METADATA_FAMILY}
    if not table.exists():
        table.create(column_families=dict.fromkeys(families))
        print(f"Created {settings.table} with families {sorted(families)}")
        return
    for name in families - set(table.list_column_families()):
        table.column_family(name).create()
        print(f"Added column family {name}")
    print(f"{settings.table} is ready")


if __name__ == "__main__":
    main()
