"""Exercise two real processes against one private synthetic mart lock."""
import subprocess
import sys
from unittest.mock import Mock

import pytest

from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once


def test_same_mart_skips_while_busy_and_releases_after_failed_refresh(tmp_path):
    mart_id = "synthetic_daily_totals"
    # The child runs independently while the first callback still owns the lock.
    child = """
import sys
from pathlib import Path
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once

def must_not_execute():
    raise AssertionError("second refresh reached build or publication")

print(run_synthetic_refresh_once(Path(sys.argv[1]), sys.argv[2], must_not_execute))
"""

    def first_refresh():
        result = subprocess.run([sys.executable, "-B", "-c", child, str(tmp_path), mart_id],
                                capture_output=True, text=True, check=True, timeout=10)
        assert result.stdout.strip() == "skipped_overlap"
        raise RuntimeError("synthetic_refresh_failure")

    first = Mock(side_effect=first_refresh)
    with pytest.raises(RuntimeError, match="^synthetic_refresh_failure$"):
        run_synthetic_refresh_once(tmp_path, mart_id, first)
    first.assert_called_once_with()
    # A new invocation after failure must acquire the same lock even though the inode remains.
    recovery = Mock()
    assert run_synthetic_refresh_once(tmp_path, mart_id, recovery) == "ran_offline"
    recovery.assert_called_once_with()
