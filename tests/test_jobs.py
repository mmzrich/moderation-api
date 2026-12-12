import fcntl
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from jobs import moderation_monitor as monitor
from jobs.moderation_worker import backoff_delay


@pytest.mark.parametrize(
    "attempt, base", [(0, 0.5), (1, 1), (2, 2), (4, 8), (5, 10), (9, 10)]
)
@pytest.mark.parametrize("jitter", [0, 0.12, 0.25])
def test_backoff(attempt, base, jitter):
    with patch("random.uniform", return_value=jitter) as uniform:
        assert backoff_delay(attempt) == base + jitter
        uniform.assert_called_once_with(0, 0.25)


def test_monitor_unavailable_and_locked(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with patch.object(monitor, "metrics", side_effect=OSError("offline")):
        monitor.main()
    path = Path("logs/moderation_monitor.log")
    with path.open() as log:
        fcntl.flock(log, fcntl.LOCK_EX)
        monitor.main()
    record = json.loads(path.read_text())
    assert record["ok"] is False
    assert record["error"] == "offline"
