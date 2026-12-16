"""Lazy imports (PEP 810, Python >= 3.15): ``__lazy_modules__`` in the aqua modules."""

import subprocess
import sys

import pytest

CODE = """
import sys
{statement}
print(sorted(m for m in ('aqua.core.reader', 'aqua.core.graphics', 'seaborn', 'kerchunk', 'dask.array') if m in sys.modules))
"""


def _loaded(statement):
    code = CODE.format(statement=statement)
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout.strip()


@pytest.mark.aqua
@pytest.mark.skipif(sys.version_info < (3, 15), reason="lazy imports need Python 3.15")
@pytest.mark.parametrize("statement", ["import aqua", "import aqua.core.console.main"])
def test_package_and_console_import_are_light(statement):
    """The package and the console do not import Reader, the graphics or the heavy libraries."""
    assert _loaded(statement) == "[]"


@pytest.mark.aqua
@pytest.mark.skipif(sys.version_info < (3, 15), reason="lazy imports need Python 3.15")
def test_public_names_are_bound_when_used():
    """The public names of aqua are imported on first use."""
    assert _loaded("import aqua; aqua.Reader").startswith("['aqua.core.reader'")
