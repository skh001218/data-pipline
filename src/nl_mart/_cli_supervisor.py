"""Own a Linux CLI process tree in a dedicated child subreaper."""

import ctypes
import os
import signal
import subprocess
import sys
from pathlib import Path
from time import sleep


PR_SET_CHILD_SUBREAPER = 36


def _reap_descendants(children: Path) -> None:
    # After the launcher exits, Linux reparents its remaining descendants to
    # this process or to their still-living parents. Rescan after each reap.
    while True:
        for child in children.read_text().split():
            try:
                os.kill(int(child), signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            reaped, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if reaped == 0:
            sleep(0.005)


def main() -> int:
    # PR_SET_CHILD_SUBREAPER is process-wide, so set it in this helper only.
    children = Path(f"/proc/self/task/{os.getpid()}/children")
    if sys.platform != "linux" or not children.is_file():
        return 1
    if ctypes.CDLL(None).prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        return 1

    timeout, *command = sys.argv[1:]
    try:
        launcher = subprocess.Popen(command, start_new_session=True)
    except OSError:
        return 1
    try:
        status = launcher.wait(timeout=float(timeout))
        return status if status in (0, 10, 11, 12) else 1
    except subprocess.TimeoutExpired:
        launcher.kill()
        launcher.wait()
        return 124
    finally:
        _reap_descendants(children)


if __name__ == "__main__":
    sys.exit(main())
