"""Run: .venv\\Scripts\\python -m pytest tests/test_single_instance.py"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import single_instance  # noqa: E402


def test_second_copy_is_refused_and_other_bots_are_not():
    single_instance.claim(9001)
    single_instance.claim(9002)
    with pytest.raises(SystemExit, match="already running"):
        single_instance.claim(9001)
