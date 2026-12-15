"""CHG-033: calls to the library API must come through the suite gateway.

The gateway adds ``Authorization: Bearer <gateway key>`` to every call it
forwards; the API refuses a call without a known key. Two keys may be
configured (current and previous) so a key can be rotated with no downtime;
with none configured the check is off and a warning is logged. ``/health``
stays open.

Most tests use a small app of their own, no database. The last two install
nothing: they flip the keys on the real API object and call its root route,
which needs no database either.
"""
import logging
import os
import sys

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from apis import gateway_key  # noqa: E402


def small_app(keys):
    app = FastAPI()

    @app.get("/health")
    def health():
        return {"status": "healthy"}

    @app.get("/regulations")
    def regulations():
        return {"data": []}

    @app.post("/trigger/x")
    def trigger():
        return {"started": True}

    gateway_key.install(app, keys)
    return TestClient(app)


# --------------------------------------------------------------------------- #
#  reading the configuration                                                   #
# --------------------------------------------------------------------------- #

def test_keys_from_env_current_then_previous():
    assert gateway_key.keys_from_env({"GATEWAY_KEY": "new", "GATEWAY_KEY_PREVIOUS": "old"}) == ("new", "old")


def test_keys_from_env_drops_blanks_and_whitespace():
    assert gateway_key.keys_from_env({"GATEWAY_KEY": "  k1  ", "GATEWAY_KEY_PREVIOUS": "   "}) == ("k1",)
    assert gateway_key.keys_from_env({"GATEWAY_KEY": "", "GATEWAY_KEY_PREVIOUS": "old"}) == ("old",)


def test_keys_from_env_empty_when_unset():
    assert gateway_key.keys_from_env({}) == ()


def test_install_reads_the_process_environment(monkeypatch):
    monkeypatch.setenv("GATEWAY_KEY", "from-env")
    monkeypatch.delenv("GATEWAY_KEY_PREVIOUS", raising=False)
    app = FastAPI()
    assert gateway_key.install(app) == ("from-env",)
    assert app.state.gateway_keys == ("from-env",)


# --------------------------------------------------------------------------- #
#  the header                                                                  #
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("header, key", [
    ("Bearer abc", "abc"),
    ("bearer abc", "abc"),
    ("BEARER  abc  ", "abc"),
    ("Basic abc", ""),
    ("abc", ""),
    ("Bearer", ""),
    ("Bearer ", ""),
    ("", ""),
    (None, ""),
])
def test_presented_key(header, key):
    assert gateway_key.presented_key(header) == key


def test_accepted_matches_any_configured_key_and_nothing_else():
    assert gateway_key.accepted("new", ("new", "old"))
    assert gateway_key.accepted("old", ("new", "old"))
    assert not gateway_key.accepted("ne", ("new", "old"))
    assert not gateway_key.accepted("newer", ("new", "old"))
    assert not gateway_key.accepted("", ("new", "old"))
    assert not gateway_key.accepted("new", ())


# --------------------------------------------------------------------------- #
#  the check on an app                                                         #
# --------------------------------------------------------------------------- #

def test_refuses_a_call_without_the_header():
    r = small_app(("k1",)).get("/regulations")
    assert r.status_code == 401
    assert r.headers["WWW-Authenticate"] == "Bearer"
    assert r.json() == {"detail": gateway_key.REFUSAL}


def test_refuses_a_wrong_key_and_a_wrong_scheme():
    c = small_app(("k1",))
    assert c.get("/regulations", headers={"Authorization": "Bearer k2"}).status_code == 401
    assert c.get("/regulations", headers={"Authorization": "Basic k1"}).status_code == 401
    assert c.get("/regulations", headers={"Authorization": "k1"}).status_code == 401


def test_serves_the_current_and_the_previous_key():
    c = small_app(("new", "old"))
    assert c.get("/regulations", headers={"Authorization": "Bearer new"}).status_code == 200
    assert c.get("/regulations", headers={"Authorization": "Bearer old"}).status_code == 200
    assert c.get("/regulations", headers={"Authorization": "bearer new"}).status_code == 200


def test_writes_are_checked_too():
    c = small_app(("k1",))
    assert c.post("/trigger/x").status_code == 401
    assert c.post("/trigger/x", headers={"Authorization": "Bearer k1"}).status_code == 200


def test_health_stays_open():
    c = small_app(("k1",))
    assert c.get("/health").status_code == 200
    assert c.get("/health", headers={"Authorization": "Bearer wrong"}).status_code == 200


def test_health_stays_open_under_a_root_path():
    """The suite runs the API with ``--root-path /crawlerapi``; the path then arrives as /crawlerapi/health."""
    app = FastAPI()

    @app.get("/health")
    def health():
        return {"status": "healthy"}

    @app.get("/regulations")
    def regulations():
        return {"data": []}

    gateway_key.install(app, ("k1",))
    c = TestClient(app, root_path="/crawlerapi")
    assert c.get("/crawlerapi/health").status_code == 200
    assert c.get("/crawlerapi/regulations").status_code == 401
    assert c.get("/crawlerapi/regulations", headers={"Authorization": "Bearer k1"}).status_code == 200


def test_unknown_path_is_refused_before_routing():
    # a scanner gets the same 401 for a path that exists and one that does not
    c = small_app(("k1",))
    assert c.get("/no-such-route").status_code == 401
    assert c.get("/no-such-route", headers={"Authorization": "Bearer k1"}).status_code == 404


def test_check_off_with_no_key(caplog):
    with caplog.at_level(logging.WARNING, logger="apis.gateway_key"):
        c = small_app(())
    assert c.get("/regulations").status_code == 200
    assert c.post("/trigger/x").status_code == 200
    assert any("gateway key check is OFF" in m for m in caplog.messages)


def test_check_on_logs_no_warning(caplog):
    with caplog.at_level(logging.WARNING, logger="apis.gateway_key"):
        small_app(("k1",))
    assert not any("OFF" in m for m in caplog.messages)


def test_refusal_is_logged_without_the_key(caplog):
    c = small_app(("k1",))
    with caplog.at_level(logging.WARNING, logger="apis.gateway_key"):
        c.get("/regulations", headers={"Authorization": "Bearer secret-attempt"})
    lines = [m for m in caplog.messages if "refused" in m]
    assert lines and "GET /regulations" in lines[0]
    assert "secret-attempt" not in lines[0]


def test_keys_can_change_after_install():
    c = small_app(("k1",))
    c.app.state.gateway_keys = ("k2",)
    assert c.get("/regulations", headers={"Authorization": "Bearer k1"}).status_code == 401
    assert c.get("/regulations", headers={"Authorization": "Bearer k2"}).status_code == 200
    c.app.state.gateway_keys = ()
    assert c.get("/regulations").status_code == 200


# --------------------------------------------------------------------------- #
#  the real API object                                                         #
# --------------------------------------------------------------------------- #

def test_pipeline_api_has_the_check_installed():
    from apis import pipeline_api as api
    assert hasattr(api.app.state, "gateway_keys")


def test_pipeline_api_refuses_and_serves_by_key():
    from apis import pipeline_api as api
    before = api.app.state.gateway_keys
    api.app.state.gateway_keys = ("test-key",)
    try:
        c = TestClient(api.app)
        assert c.get("/").status_code == 401
        assert c.get("/", headers={"Authorization": "Bearer test-key"}).status_code == 200
    finally:
        api.app.state.gateway_keys = before
