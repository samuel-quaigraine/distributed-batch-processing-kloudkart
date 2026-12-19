"""Put work/jobs and work/tests on sys.path, found relative to this file, for every check and probe.

Each check imports it for that side effect, before its other imports:
    import jobs_path  # noqa: F401
so no check hardcodes a container path, and a check runs the same from any working directory.
The probes in work/probes reach it by adding work/tests first (see work/probes/README.md).
"""

import sys
from pathlib import Path

_WORK = Path(__file__).resolve().parents[1]
for _folder in (_WORK / "tests", _WORK / "jobs"):      # jobs ends up first on the path
    if str(_folder) not in sys.path:
        sys.path.insert(0, str(_folder))
