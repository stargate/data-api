"""Load a fictional order delivery into Cassandra, then dispatch its completion event."""

import csv
import json
from pathlib import Path
import sys

from events import emit

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from demo import post
from permissions import fixture_token, KEYSPACE, URL


def write_delivery(directory):
    """Generate a fresh copy of the vendor delivery for this take."""
    manifest = json.loads((HERE / "manifest.json").read_text())
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    with (directory / manifest["file"]).open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["order_id"])
        for order_id in range(1, manifest["expected_orders"] + 1):
            if order_id not in {412, 877}:
                writer.writerow([order_id])


def import_delivery(directory, events_path, on_complete):
    manifest = json.loads((directory / "manifest.json").read_text())
    keyspace_path = f"/v1/{KEYSPACE}"
    staging_table = "staging_orders"
    token = fixture_token("importer")

    def command(path, name, arguments):
        result = post(path, {name: arguments}, base_url=URL, token=token)
        if result.get("errors"):
            raise RuntimeError(f"Importer {name} failed: {result['errors']}")
        return result["status"]

    command(
        keyspace_path,
        "createTable",
        {
            "name": staging_table,
            "definition": {
                "columns": {"batch_id": "text", "order_id": "int"},
                "primaryKey": {"partitionBy": ["batch_id"], "partitionSort": {"order_id": 1}},
            },
            "options": {"ifNotExists": True},
        },
    )
    with (directory / manifest["file"]).open(newline="") as stream:
        rows = [
            {"batch_id": manifest["batch_id"], "order_id": int(row["order_id"])}
            for row in csv.DictReader(stream)
        ]
    order_ids = {row["order_id"] for row in rows}
    if len(order_ids) != len(rows):
        raise ValueError("The delivery contains duplicate order IDs.")
    imported_ids = set()
    for start in range(0, len(rows), 50):
        batch = rows[start : start + 50]
        status = command(f"{keyspace_path}/{staging_table}", "insertMany", {"documents": batch})
        acknowledged = {tuple(key) for key in status["insertedIds"]}
        if acknowledged != {(row["batch_id"], row["order_id"]) for row in batch}:
            raise RuntimeError("The Data API acknowledged a different set of orders than was sent.")
        imported_ids.update(acknowledged)

    cleanup = json.loads((HERE / "cleanup.json").read_text())
    event = {
        "batch_id": manifest["batch_id"],
        "expected_orders": manifest["expected_orders"],
        "imported_orders": len(imported_ids),
        "cleanup_target": cleanup["table"],
    }
    emit(events_path, "import", role="importer", **event)
    return on_complete(event)
