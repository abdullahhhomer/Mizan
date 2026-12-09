"""Make the synced `src` folder importable on the driver and inside UDFs on workers."""

from __future__ import annotations

import sys
from pathlib import Path


def add_src(path: str) -> None:
    for candidate in (path, "/Workspace" + path):
        if Path(candidate).is_dir():
            if candidate not in sys.path:
                sys.path.insert(0, candidate)
            break
    else:
        raise FileNotFoundError(f"source folder not found: {path}")
    from pyspark import cloudpickle

    import mizan

    cloudpickle.register_pickle_by_value(mizan)
