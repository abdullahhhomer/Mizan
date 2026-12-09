"""Job task: tenant isolation policies. Runs first, because the pipeline's silver tables and
the gold writers both depend on the functions it creates.

Parameters: --catalog mizan_dev --src <synced src folder>
"""

from __future__ import annotations

import argparse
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

    from mizan.governance import setup

    spark = SparkSession.builder.getOrCreate()
    principals = setup(spark, args.catalog)
    logging.getLogger("mizan.governance").info(
        "policies applied; consumer grants for %d mapped principals", len(principals)
    )


if __name__ == "__main__":
    main()
