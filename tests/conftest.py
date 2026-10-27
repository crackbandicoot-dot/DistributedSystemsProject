import os
from pathlib import Path

# Ray worker processes are separate from pytest, so pytest.ini's `pythonpath`
# doesn't reach them. Export it before any Cluster starts so workers inherit it.
SRC = str(Path(__file__).resolve().parents[1] / "src")
os.environ["PYTHONPATH"] = SRC + os.pathsep + os.environ.get("PYTHONPATH", "")