import json
from pathlib import Path

import pytest

FIXTURE = Path(__file__).parent / "fixtures" / "results_small.json"


@pytest.fixture
def results() -> dict:
    return json.loads(FIXTURE.read_text())


@pytest.fixture
def lcl_home(tmp_path, monkeypatch):
    """Point every lcl path at a temp dir."""
    from lcl import config
    monkeypatch.setattr(config, "DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "data" / "raw")
    monkeypatch.setattr(config, "WAREHOUSE_DIR", tmp_path / "data" / "warehouse")
    monkeypatch.setattr(config, "STATE_DIR", tmp_path / "data" / "state")
    monkeypatch.setattr(config, "RESULTS_DIR", tmp_path / "results")
    return tmp_path
