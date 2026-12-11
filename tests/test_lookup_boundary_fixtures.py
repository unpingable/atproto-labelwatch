"""Replay query and resolver boundary fixtures through the recent product handler."""
import json
from pathlib import Path
from urllib.parse import urlencode
import pytest
from test_recent_site import get, site, store  # noqa: F401

FIXTURES = Path(__file__).parent / "fixtures/lookup-boundaries"

@pytest.mark.parametrize("case", ["duplicate-days", "malformed-resolver-did"])
def test_lookup_fixture(store, case):
    fixture = json.loads((FIXTURES / (case + ".json")).read_text())
    assert ["account", "fixture.example"] in fixture["query"]
    expected_days = [["days", "7"], ["days", "30"]] if case == "duplicate-days" else [["days", "30"]]
    assert [pair for pair in fixture["query"] if pair[0] == "days"] == expected_days
    assert fixture["resolver_value"] == (
        "did:plc:abcdefghijklmnopqrstuvwx" if case == "duplicate-days" else "did:plc:fixture123/forbidden"
    )
    calls = []

    def resolver(handle):
        calls.append(handle)
        return fixture["resolver_value"]

    _, handler = site(store, resolver=resolver)
    status, headers, body = get(handler, "/lookup?" + urlencode([tuple(pair) for pair in fixture["query"]]),
                                accept="application/json")
    assert status == 409
    assert "Location" not in headers
    if case == "duplicate-days":
        assert json.loads(body)["error"] == "duplicate_parameter"
        assert calls == []
    else:
        assert calls == ["fixture.example"]
        assert b"could not be resolved" in body
