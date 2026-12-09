"""Job task: reconcile changed merchants into gold.

Parameters: --catalog mizan_dev --src <synced src folder> [--full]
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--src", required=True)
    parser.add_argument("--full", action="store_true", help="recompute every merchant")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    # serverless runs this file through exec(), so __file__ is undefined: locate src from --src
    sys.path[:0] = [p for p in (args.src, "/Workspace" + args.src) if Path(p).is_dir()][:1]
    from mizan.jobs._bootstrap import add_src

    add_src(args.src)

    from pyspark.sql import SparkSession

    from mizan.spark_recon import run

    spark = SparkSession.builder.getOrCreate()
    settings_path = Path(f"/Volumes/{args.catalog}/bronze/landing/reference/merchants.jsonl")
    settings = {}
    if settings_path.exists():
        for line in settings_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                m = json.loads(line)
                settings[m["merchant_id"]] = m["settings"]
    logging.getLogger("mizan").info("merchant settings loaded for %d merchants", len(settings))
    print(json.dumps(run(spark, args.catalog, settings, full=args.full), default=str))


if __name__ == "__main__":
    main()
