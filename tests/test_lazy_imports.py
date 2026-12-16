"""Lazy imports of the heavy libraries (PEP 810, Python >= 3.15): ``__lazy_modules__`` in the aqua modules."""

import subprocess
import sys

import pytest

CODE = "import sys, aqua.core; print(sorted(m for m in ('seaborn', 'kerchunk') if m in sys.modules))"


@pytest.mark.aqua
@pytest.mark.skipif(sys.version_info < (3, 15), reason="lazy imports need Python 3.15")
def test_heavy_libraries_not_imported():
    """Heavy libraries are not imported by aqua.core, only when first used."""
    out = subprocess.run([sys.executable, "-c", CODE], capture_output=True, text=True, check=True).stdout
    assert out.strip() == "[]"
