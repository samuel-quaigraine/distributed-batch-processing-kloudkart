"""Run one Python script as a child process and report the child's peak resident memory.

Used by measure_laptop_run.sh inside the pinned containers. The container's own counter
(cgroup memory.peak) also counts the kernel's file cache, which it can reclaim, so it
overstates what a script itself held. The kernel keeps the child's high-water resident set
(ru_maxrss) even when the child is killed for running out of memory, so this works for
both runs that finish and runs that die.

    python peak_rss_launcher.py <script.py> [script args ...]

Logs MAX_RSS_MIB (the child) and LAUNCHER_RSS_MIB (this process, the overhead that
shares the container's memory limit). Exits with the child's exit code; a child killed
by signal N exits 128 + N, the same convention as a shell (137 = SIGKILL).
"""

import resource
import subprocess
import sys

from common.logs import get_logger

log = get_logger("peak_rss_launcher")


def main() -> int:
    if len(sys.argv) < 2:
        log.error("usage: peak_rss_launcher.py <script.py> [args ...]")
        return 2
    log.info("START child %s", " ".join(sys.argv[1:]))
    rc = subprocess.call([sys.executable, *sys.argv[1:]])
    child_kib = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss  # KiB on Linux
    self_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if rc < 0:
        log.warning("child killed by signal %d", -rc)
    log.info("END child rc=%d MAX_RSS_MIB=%d LAUNCHER_RSS_MIB=%d",
             rc, child_kib // 1024, self_kib // 1024)
    return 128 - rc if rc < 0 else rc


if __name__ == "__main__":
    sys.exit(main())
