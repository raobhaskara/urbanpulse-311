import json
from pathlib import Path
from typing import Any

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def metadata_payload() -> dict[str, Any]:
    return json.loads((FIXTURES / "socrata_metadata.json").read_text(encoding="utf-8"))


@pytest.fixture
def sample_payload() -> list[dict[str, Any]]:
    return json.loads((FIXTURES / "socrata_sample.json").read_text(encoding="utf-8"))
