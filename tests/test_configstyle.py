import os

import matplotlib
import matplotlib.pyplot as plt
import pytest
from matplotlib import font_manager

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

    def test_default_style_uses_climatedt_font(self):
        """Fails if the shipped Rajdhani font is not the default family or is added again at every plot."""
        cs = ConfigStyle()
        registered = len(font_manager.fontManager.ttflist)
        ConfigStyle()
        assert len(font_manager.fontManager.ttflist) == registered

        # a set: matplotlib adds each SemiBold file twice, with the family name and its legacy name (e.g. "Rajdhani SemiBold")
        fonts = font_manager.fontManager.ttflist
        shipped = {os.path.basename(font.fname) for font in fonts if font.fname.startswith(cs.configdir)}
        assert shipped == {
            f"{family}-{weight}.ttf" for family in ("Rajdhani", "FiraSans") for weight in ("Regular", "SemiBold", "Bold")
        }

        for weight, expected in [
            ("normal", "Rajdhani-Regular.ttf"),
            (plt.rcParams["axes.titleweight"], "Rajdhani-SemiBold.ttf"),
            ("bold", "Rajdhani-Bold.ttf"),
        ]:
            font = font_manager.findfont(font_manager.FontProperties(weight=weight), fallback_to_default=False)
            assert os.path.basename(font) == expected

    def test_default_style_draws_glyphs_missing_in_rajdhani(self, recwarn, caplog):
        """Fails if Greek letters and superscripts, missing in Rajdhani, are not drawn with Fira Sans,
        or if a font of the list has no semibold weight for the titles or no bold weight."""
        ConfigStyle()
        fig, ax = plt.subplots()
        # a size used nowhere else: matplotlib caches the font lookups and warns only at the first one
        ax.set_title("ERA5 ±2σ ΔT [m² s⁻¹]", fontsize=17.3)
        ax.set_xlabel("ERA5 ±2σ", fontsize=17.3, fontweight="bold")
        fig.canvas.draw()
        plt.close(fig)
        assert not [str(w.message) for w in recwarn if "missing from font" in str(w.message)]
        assert not [record.message for record in caplog.records if "Failed to find font weight" in record.message]
