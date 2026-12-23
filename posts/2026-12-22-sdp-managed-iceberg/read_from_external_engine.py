"""Read a managed Iceberg table from an external engine with PyIceberg.

Illustrative example. It has not been run against a workspace.

Setup:
    pip install "pyiceberg[pyarrow]"
    export DATABRICKS_TOKEN=<your personal access token>

The token is read from the environment. Never hard-code it in this file.
The principal needs EXTERNAL USE SCHEMA on the schema that holds the table.
"""

import os

from pyiceberg.catalog import load_catalog

# Placeholders. Replace them with your own values.
WORKSPACE_URL = "https://<workspace-url>"
UC_CATALOG = "<uc-catalog-name>"
TABLE_IDENTIFIER = "<schema>.orders_raw"


def main() -> None:
    token = os.environ["DATABRICKS_TOKEN"]

    # Unity Catalog Iceberg REST Catalog endpoint. The warehouse setting is the
    # Unity Catalog catalog name, not a SQL warehouse.
    catalog = load_catalog(
        "unity_catalog",
        **{
            "type": "rest",
            "uri": f"{WORKSPACE_URL}/api/2.1/unity-catalog/iceberg-rest",
            "warehouse": UC_CATALOG,
            "token": token,
        },
    )

    table = catalog.load_table(TABLE_IDENTIFIER)

    # Scan the table into an Arrow table. Requires pyarrow.
    arrow_table = table.scan().to_arrow()
    print(f"Read {arrow_table.num_rows} rows from {TABLE_IDENTIFIER}")
    print("Columns:", arrow_table.column_names)


if __name__ == "__main__":
    main()
