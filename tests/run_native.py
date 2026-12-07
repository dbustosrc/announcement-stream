"""Run the isolated suite in an official Home Assistant container."""

import io
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
files = {
    path.relative_to(root).as_posix(): path.read_text(encoding="utf-8")
    for path in (root / "custom_components/announcement_stream").glob("*.py")
}
sys.stdin = io.StringIO(json.dumps({"files": files}))
suite = root / "tests/verify_native.py"
exec(compile(suite.read_text(encoding="utf-8"), str(suite), "exec"),
     {"__name__": "__main__"})
