"""Worker-only factory. Paths and DSN are provisioned outside Airflow run data."""
import json
import os
from pathlib import Path

from retail_gold_backend import make_backend
from retail_live_receipts import readonly_catalog
from retail_receipt import Files, Iceberg, digest, require


def make_worker():
    config = Path(os.environ["ELP_RETAIL_GOLD_CONFIG"])
    require(config.is_absolute(), "Retail worker configuration path must be absolute")
    settings = json.loads(config.read_bytes())
    binding_file = Path(settings["binding"])
    catalog_file = Path(settings["catalog"])
    require(binding_file.is_absolute() and catalog_file.is_absolute(), "Retail input paths must be absolute")
    binding = json.loads(binding_file.read_bytes())
    descriptor = json.loads(catalog_file.read_bytes())
    require(binding["catalog_id"] == "elp_b2:" + digest(descriptor), "approved Retail catalog differs")
    return make_backend(mart_dsn=os.environ["ELP_RETAIL_GOLD_MART_DSN"],
                        receipt_reader=Files(settings["receipts"]),
                        bronze_reader=Iceberg(readonly_catalog(descriptor)), binding=binding)
