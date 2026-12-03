import matplotlib
import pytest

from aqua.core.graphics import ConfigStyle
from aqua.core.util import dump_yaml


@pytest.fixture(autouse=True)
def _restore_rcparams():
    """ConfigStyle activates a matplotlib style: do not leak it to the following tests."""
    with matplotlib.rc_context():
        yield


@pytest.mark.graphics
class TestConfigStyle:
    def test_configstyle_maptplotlib(self):
        """
        Test that ConfigStyle class is correctly initialized
        with a matplotlib style
        """
        style = "ggplot"

        cs = ConfigStyle(style=style)
        assert cs.style == style

    def test_configstyle_default(self):
        """
        Test that ConfigStyle class is correctly initialized with default style
        """
        cs = ConfigStyle()
        assert cs.style == "aqua"

    def test_wrong_style(self):
        """
        Test that ConfigStyle class is correctly initialized with wrong style
        """
        with pytest.raises(OSError):
            ConfigStyle(style="wrong_style")

    def test_style_from_custom_layer_and_duplicate(self, tmp_path):
        """Fails if a style of the custom layer is not found, or a style in two layers is accepted: no priority."""
        dump_yaml(str(tmp_path / "config-aqua.yaml"), {"project": None})
        for layer in ("core", "custom"):
            (tmp_path / "styles" / layer).mkdir(parents=True)
        (tmp_path / "styles" / "custom" / "mine.mplstyle").write_text("lines.linewidth: 3\n")

        assert ConfigStyle(style="mine", configdir=str(tmp_path)).style_file == str(tmp_path / "styles/custom/mine.mplstyle")
        assert matplotlib.rcParams["lines.linewidth"] == 3

        (tmp_path / "styles" / "core" / "mine.mplstyle").write_text("lines.linewidth: 2\n")
        with pytest.raises(ValueError, match="Style mine is defined in more than one layer"):
            ConfigStyle(style="mine", configdir=str(tmp_path))
