"""Run the notebooks headless, like Restart & Run All, and save them with their outputs.

    python -m triplake.notebooks                         # every notebooks/*.ipynb, in order
    python -m triplake.notebooks notebooks/02_*.ipynb    # just these

Each notebook runs in a fresh kernel (the project venv's) from the notebooks/ folder, and the
first failing cell stops the run with its traceback. About 75 s for all five.
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import nbformat
from nbclient import NotebookClient

from . import config

NOTEBOOKS_DIR = config.ROOT / "notebooks"
CELL_TIMEOUT_S = 900


def run(path: Path) -> float:
    """Execute one notebook in place and return how long it took, in seconds."""
    notebook = nbformat.read(path, as_version=4)
    start = time.perf_counter()
    client = NotebookClient(
        notebook,
        timeout=CELL_TIMEOUT_S,
        kernel_name="python3",
        resources={"metadata": {"path": str(path.parent)}},
    )
    client.execute()
    nbformat.write(notebook, path)
    return time.perf_counter() - start


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="*", type=Path, help="default: every notebook, in order")
    paths = parser.parse_args().paths or sorted(NOTEBOOKS_DIR.glob("*.ipynb"))
    for path in paths:
        print(f"{path.name}: ran in {run(path):.0f} s", flush=True)


if __name__ == "__main__":
    main()
