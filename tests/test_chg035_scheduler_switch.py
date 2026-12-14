"""CHG-035: API_SCHEDULER=off keeps the API from starting its own scheduler thread.

The API starts a thread at start-up that runs the pipeline_schedule rows and the
reattempts. A developer's copy pointed at a shared database would crawl and write
from that thread. With API_SCHEDULER=off the thread is not started and a warning
says so; unset or anything else, it starts as before. Importing the API needs no
database; the start-up hook is called directly with the thread class replaced.
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from apis import pipeline_api  # noqa: E402


@pytest.mark.parametrize("value,expected", [
    (None, True), ("", True), ("on", True), ("1", True), ("yes", True), ("anything", True),
    ("off", False), ("OFF", False), (" off ", False), ("0", False), ("false", False), ("no", False),
])
def test_switch_reads_the_environment(monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("API_SCHEDULER", raising=False)
    else:
        monkeypatch.setenv("API_SCHEDULER", value)
    assert pipeline_api.api_scheduler_enabled() is expected


class _Thread:
    started = []

    def __init__(self, target=None, daemon=None, name=None):
        self.target, self.daemon, self.name = target, daemon, name

    def start(self):
        _Thread.started.append(self)


@pytest.fixture
def thread(monkeypatch):
    _Thread.started = []
    monkeypatch.setattr(pipeline_api, "Thread", _Thread)
    return _Thread


def test_on_starts_the_scheduler_thread(monkeypatch, thread):
    monkeypatch.delenv("API_SCHEDULER", raising=False)
    pipeline_api.start_scheduler()
    assert len(thread.started) == 1
    t = thread.started[0]
    assert t.target is pipeline_api.scheduler_loop and t.daemon is True and t.name == "api-scheduler"


def test_off_starts_nothing_and_warns(monkeypatch, thread, caplog):
    monkeypatch.setenv("API_SCHEDULER", "off")
    with caplog.at_level("WARNING"):
        pipeline_api.start_scheduler()
    assert thread.started == []
    assert any("API_SCHEDULER=off" in r.getMessage() for r in caplog.records)
