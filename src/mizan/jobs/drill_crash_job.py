"""Drill 6 job: crash the reconciler after each write, then prove the end state is exact.

Parameters: --catalog mizan_dev --src <synced src folder>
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
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    # serverless runs this file through exec(), so __file__ is undefined: locate src from --src
    sys.path[:0] = [p for p in (args.src, "/Workspace" + args.src) if Path(p).is_dir()][:1]
    from mizan.jobs._bootstrap import add_src

    add_src(args.src)

    from pyspark.sql import SparkSession

    from mizan.drills import crash_between_writes

    spark = SparkSession.builder.getOrCreate()
    settings_path = Path(f"/Volumes/{args.catalog}/bronze/landing/reference/merchants.jsonl")
    settings = {
        m["merchant_id"]: m["settings"]
        for m in map(json.loads, settings_path.read_text(encoding="utf-8").splitlines())
    }
    if not crash_between_writes(spark, args.catalog, settings):
        raise SystemExit("drill 6 failed: see ops.drill_results")


if __name__ == "__main__":
    main()
