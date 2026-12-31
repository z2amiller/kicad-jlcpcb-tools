"""The details dialog in real wx: what it shows, draws and passes on."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import replace
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from .jlcfootprint_detail_support import look_closer
from .jlcfootprint_fetch_support import led, sot23
from .jlcfootprint_support import recorded
from .native_wx_support import pump, run_native, wait_until
from .wx_harness import load_siblings

pytestmark = pytest.mark.native_wx

BARE = (255, 255, 0)  # what the drawing is painted on here, a colour it does not have
# Of KiCad's layers, each told from the others and from JLC's green and magenta.
COLOURS = {
    "background": (0, 0, 40, 255),
    "grid": (90, 90, 90, 255),
    "copper": (200, 0, 0, 255),
    "mask": (0, 0, 255, 102),
    "silkscreen": (240, 240, 160, 255),
    "fabrication": (170, 170, 170, 255),
    "courtyard": (0, 200, 200, 255),
    "edge": (210, 210, 210, 255),
}


class _Footprints:
    """The session's side: it does what it is asked, and says so."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.asked: list[tuple[Any, ...]] = []
        self.options: dict[str, Any] = {}
        self.around: Any = None
        self.colours = COLOURS
        self.looks: list[tuple[str, float]] = []

    def view(self, part: Any, reach_mm: float) -> SimpleNamespace:
        """Return the board around the part, which a test can give."""
        self.looks.append((part.key, reach_mm))
        return SimpleNamespace(around=self.around, colours=self.colours)

    def read(self) -> Any:
        """Return the part as the last request left it."""
        return look_closer(
            self.folder,
            replace(sot23("Q1"), key="key of Q1"),
            recorded("C2132"),
            others=[sot23("Q2")],
            **self.options,
        )

    def set_override(self, *request: Any) -> SimpleNamespace:
        self.asked.append(request)
        _key, turn, note = (*request, "")[:3]
        self.options = {} if turn is None else {"turn": turn, "note": note}
        return SimpleNamespace(ok=True, messages=(f"turn {turn}",))

    def refetch(self, keys: list[str]) -> SimpleNamespace:
        self.asked.append(("fetch", *keys))
        return SimpleNamespace(ok=False, messages=("fetch",))


@pytest.fixture
def opened(tmp_path: Path) -> Iterator[Callable[..., None]]:
    """Open the dialog on a SOT-23 and run a check on it while it is shown."""
    if os.environ.get("KICAD_JLCPCB_NATIVE_TESTS") != "1":
        pytest.skip("native wx checks require an enabled desktop session")
    wx = pytest.importorskip("wx")

    def run(
        check: Callable[[SimpleNamespace], None],
        settings: Any = None,
        around: Any = None,
        **options: Any,
    ) -> None:
        footprints = _Footprints(tmp_path)
        footprints.options = options
        footprints.around = around
        settings = {} if settings is None else settings

        def show(frame: Any, _wx: Any) -> None:
            log: list[str] = []
            dialog = modules["footprint_details_dialog"].FootprintDetailsDialog(
                frame,
                footprints,
                footprints.read,
                footprints.read(),
                log.extend,
                settings,
            )
            try:
                dialog.Show()
                pump(wx)
                check(
                    SimpleNamespace(
                        wx=wx, dialog=dialog, footprints=footprints, log=log
                    )
                )
            finally:
                dialog.Destroy()

        run_native(show)

    with load_siblings(
        "_footprint_details_native", ("footprint_details_dialog",), {}
    ) as modules:
        yield run


def _press(ui: SimpleNamespace, button: Any) -> None:
    """Press a button that can be pressed."""
    assert button.IsEnabled()
    button.ProcessEvent(ui.wx.CommandEvent(ui.wx.wxEVT_BUTTON, button.GetId()))


def _texts(window: Any) -> list[str]:
    """Return the label of every text in a window."""
    return [child.GetLabel() for child in window.GetChildren()]


def test_the_user_sets_a_turn_and_takes_it_back(opened: Callable[..., None]) -> None:
    """The dialog passes it on, and shows what became of it once the window says so."""

    def check(ui: SimpleNamespace) -> None:
        dialog = ui.dialog
        assert dialog.GetTitle() == "Q1 · C2132"
        assert dialog.summary.GetLabel().startswith("✓ Turned 180° to match")
        assert dialog.angle.GetValue() == "180"
        assert "Q2" in dialog.scope.GetLabel()
        assert not dialog.clear_button.IsEnabled()

        for text in ("", "quarter", "22.5"):
            dialog.angle.SetValue(text)
            assert not dialog.set_button.IsEnabled()
        dialog.angle.SetValue("90")
        dialog.note.SetValue(" by the datasheet ")
        _press(ui, dialog.set_button)
        assert ui.footprints.asked == [("key of Q1", 90, "by the datasheet")]
        assert ui.log == ["turn 90"]
        dialog.refresh()
        assert (dialog.angle.GetValue(), dialog.note.GetValue()) == (
            "90",
            "by the datasheet",
        )

        # The window tells it, as after an answer of EasyEDA's.
        dialog.note.SetValue("still typing")
        dialog.refresh()
        assert dialog.summary.GetLabel().startswith("✓ Turned 90° as you set it.")
        assert "Your note: by the datasheet" in dialog.summary.GetLabel()
        assert dialog.note.GetValue() == "still typing"

        _press(ui, dialog.clear_button)
        dialog.refresh()
        assert ui.footprints.asked[1:] == [("key of Q1", None, "")]
        assert (dialog.angle.GetValue(), dialog.note.GetValue()) == ("180", "")
        assert not dialog.clear_button.IsEnabled()
        _press(ui, dialog.refetch_button)
        assert ui.footprints.asked[2:] == [("fetch", "key of Q1")]
        assert dialog.scope.GetLabel().startswith("That did not work")

    opened(check)


def test_the_rotation_offered_follows_the_part_until_one_is_entered(
    opened: Callable[..., None],
) -> None:
    """Else the turn of the moment the dialog was opened could be set by mistake."""

    def check(ui: SimpleNamespace) -> None:
        dialog = ui.dialog
        dialog.note.SetValue("seen in the preview")
        ui.footprints.options = {"turn": 270}
        dialog.refresh()
        assert (dialog.angle.GetValue(), dialog.note.GetValue()) == (
            "270",
            "seen in the preview",
        )
        dialog.angle.SetValue("45")
        ui.footprints.options = {}
        dialog.refresh()
        assert dialog.angle.GetValue() == "45"

    opened(check)


def test_a_field_with_the_focus_is_filled_and_not_typed_in(
    opened: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A combo box on macOS reports both alike, as ``SetValue`` does everywhere."""

    def check(ui: SimpleNamespace) -> None:
        dialog = ui.dialog
        monkeypatch.setattr(dialog.angle, "ChangeValue", dialog.angle.SetValue)
        for turn in (270, 90):
            ui.footprints.options = {"turn": turn}
            dialog.refresh()
            assert dialog.angle.GetValue() == str(turn)
        enter = ui.wx.CommandEvent(ui.wx.wxEVT_TEXT_ENTER, dialog.angle.GetId())
        enter.SetEventObject(dialog.angle)
        dialog.angle.ProcessEvent(enter)
        assert ui.footprints.asked == []

    opened(check)


def test_a_failure_is_told_until_something_works(opened: Callable[..., None]) -> None:
    """Answers for other parts go on arriving, and the log can lie behind the dialog."""

    def check(ui: SimpleNamespace) -> None:
        dialog = ui.dialog
        _press(ui, dialog.refetch_button)
        dialog.refresh()
        assert dialog.scope.GetLabel().startswith("That did not work")
        dialog.angle.SetValue("90")
        _press(ui, dialog.set_button)
        assert "Q2" in dialog.scope.GetLabel()

    opened(check)


def test_the_legend_gives_the_grid_that_is_drawn(opened: Callable[..., None]) -> None:
    """How wide it is depends on the size of the drawing."""

    def check(ui: SimpleNamespace) -> None:
        dialog = ui.dialog
        grids = set()
        smallest = tuple(dialog.GetMinSize())
        for size in (smallest, (2 * smallest[0], smallest[1]), smallest):
            dialog.SetSize(*size)
            pump(ui.wx)
            assert dialog.legend.GetLabel() == dialog.canvas.overlay().legend
            grids.add(dialog.legend.GetLabel().partition(".")[0])
        assert len(grids) > 1

    opened(check)


def test_an_ampersand_is_shown(opened: Callable[..., None]) -> None:
    """In a label it marks a key to press, and is not drawn."""

    def check(ui: SimpleNamespace) -> None:
        dialog = ui.dialog
        ui.footprints.options = {"turn": 90, "note": "checked by R&D"}
        dialog.refresh()
        assert "Your note: checked by R&D" in dialog.summary.GetLabelText()
        dialog._add_facts("More", [("Pins", "1 = P&C")])
        assert "1 = P&C" in [
            child.GetLabelText() for child in dialog.facts_panel.GetChildren()
        ]

    opened(check)


def test_the_summary_is_of_the_moment_even_without_a_width_to_fill(
    opened: Callable[..., None],
) -> None:
    """A window that is still being placed can be next to nothing wide."""

    def check(ui: SimpleNamespace) -> None:
        for width in (0, 2):
            ui.footprints.options = {"turn": 90 + width}
            ui.dialog.GetClientSize = lambda width=width: ui.wx.Size(width, 1)
            ui.dialog.refresh()
            assert f"Turned {90 + width}° as you" in ui.dialog.summary.GetLabel()

    opened(check)


@pytest.mark.parametrize("field", ["angle", "note"])
def test_enter_sets_the_rotation_that_was_entered(
    opened: Callable[..., None], field: str
) -> None:
    """In a field left alone it does nothing, and it never closes the dialog on an entry."""

    def check(ui: SimpleNamespace) -> None:
        wx, dialog = ui.wx, ui.dialog
        control = getattr(dialog, field)

        def enter() -> list[Any]:
            event = wx.CommandEvent(wx.wxEVT_TEXT_ENTER, control.GetId())
            event.SetEventObject(control)
            assert control.ProcessEvent(event), "the default button would get it"
            return ui.footprints.asked

        assert enter() == []
        dialog.angle.SetValue("22.5")
        assert enter() == []
        dialog.angle.SetValue("45")
        assert enter() == [("key of Q1", 45, "")]

    opened(check)


def test_a_part_that_can_no_longer_be_read_stays_as_it_was(
    opened: Callable[..., None],
) -> None:
    """The user can still read it, and close the dialog."""

    def check(ui: SimpleNamespace) -> None:
        before = ui.dialog.summary.GetLabel()
        ui.dialog._read = lambda: None
        ui.dialog.refresh()
        assert ui.dialog.summary.GetLabel() == before

    opened(check)


def test_the_facts_are_there_in_full(opened: Callable[..., None]) -> None:
    """One that is too long for its line has the rest in its tip."""

    def check(ui: SimpleNamespace) -> None:
        dialog = ui.dialog
        texts = _texts(dialog.facts_panel)
        for heading in ("Your footprint", "JLC's footprint", "Comparison"):
            assert heading in texts
        for child in dialog.facts_panel.GetChildren():
            if child.GetLabel() == "SOT-23-3_L2.9-W1.6-P1.90-LS2.8-BR":
                assert child.GetToolTipText() == child.GetLabel()
                break
        else:
            pytest.fail("JLC's footprint is not named")
        # Every time it is filled again, the old texts go.
        dialog.refresh()
        pump(ui.wx)
        assert _texts(dialog.facts_panel) == texts
        ui.dialog.SetSize(ui.dialog.GetMinSize())
        pump(ui.wx)
        panel = dialog.facts_panel
        assert panel.GetVirtualSize().height >= dialog.facts.GetMinSize().height

    opened(check)


def _painted(
    ui: SimpleNamespace, x: float, y: float, colours: Any = None
) -> tuple[int, ...]:
    """Return the colour the drawing has at a point of the canvas."""
    wx, canvas = ui.wx, ui.dialog.canvas
    bitmap = wx.Bitmap(*canvas.GetClientSize())
    dc = wx.MemoryDC(bitmap)
    dc.SetBackground(wx.Brush(wx.Colour(*BARE)))
    dc.Clear()
    draw = type(ui.dialog).__init__.__globals__["draw"]
    draw(dc, canvas.overlay().shapes, colours or COLOURS, canvas.jlc_colour)
    dc.SelectObject(wx.NullBitmap)
    image = bitmap.ConvertToImage()
    at = (round(x), round(y))
    return image.GetRed(*at), image.GetGreen(*at), image.GetBlue(*at)


def _switch(ui: SimpleNamespace, layer: str, shown: bool) -> None:
    """Tick the box of a layer, or untick it."""
    box = ui.dialog.layer_boxes[layer]
    box.SetValue(shown)
    event = ui.wx.CommandEvent(ui.wx.wxEVT_CHECKBOX, box.GetId())
    event.SetInt(int(shown))
    box.ProcessEvent(event)


def _is_near(colour: tuple[int, ...], other: tuple[int, ...]) -> bool:
    """Return whether two colours look the same."""
    return all(abs(one - two) < 12 for one, two in zip(colour, other))


def test_jlcs_outline_is_dashed_and_yours_is_as_in_kicad(
    opened: Callable[..., None],
) -> None:
    """They are told from the pads, and switched together."""

    def check(ui: SimpleNamespace) -> None:
        part = replace(ui.dialog.detail.part, outline=(((-1.0, 2.0), (1.0, 2.0)),))
        ui.dialog.canvas.show(replace(ui.dialog.detail, part=part))
        shapes = ui.dialog.canvas.overlay().shapes
        (theirs,) = (each.at for each in shapes if each.role == "outline")
        ((x1, y1, x2, _y2),) = (
            each.at for each in shapes if each.role == "fabrication"
        )
        middle = (x1 + x2) / 2, y1
        assert _is_near(_painted(ui, *middle), COLOURS["fabrication"])
        # The left side of JLC's outline is clear of all pads.
        left = min(theirs[::2])
        side = [y for x, y in zip(theirs[::2], theirs[1::2]) if x < left + 1]
        top, bottom = min(side), max(side)
        along = [
            _is_near(_painted(ui, left, y), (77, 255, 136))
            for y in range(round(top) + 3, round(bottom) - 3, 2)
        ]
        assert 0.3 < sum(along) / len(along) < 0.9
        _switch(ui, "outlines", False)
        assert _painted(ui, *middle) == BARE
        assert not any(each.role == "outline" for each in _shown(ui))

    opened(check)


def _shown(ui: SimpleNamespace) -> list[Any]:
    """Return the shapes on the canvas."""
    return ui.dialog.canvas.overlay().shapes


def test_a_switched_layer_is_drawn(opened: Callable[..., None]) -> None:
    """Your pads show through JLC's, and each has a switch of its own."""

    def check(ui: SimpleNamespace) -> None:
        dialog = ui.dialog
        first = next(
            each for each in _shown(ui) if (each.role, each.layer) == ("pad", "jlc")
        )
        ((x, y, radius),) = (
            each.at for each in _shown(ui) if (each.role, each.layer) == ("pin1", "jlc")
        )
        red, green, blue = _painted(ui, x - radius, y)
        assert min(red, blue) > green + 100, "JLC's pin 1 is magenta"
        # Clear of the marks in the middle of the pad, and on yours.
        x = first.at[0] + (first.at[4] - first.at[0]) * 0.2
        y = first.at[1] + (first.at[5] - first.at[1]) * 0.2
        both = _painted(ui, x, y)
        assert "JLC's a magenta ring" in dialog.legend.GetLabel()
        _switch(ui, "jlc", False)
        assert _is_near(_painted(ui, x, y), COLOURS["copper"])
        assert "JLC's a magenta ring" not in dialog.legend.GetLabel()
        _switch(ui, "yours", False)
        assert _painted(ui, x, y) == BARE
        _switch(ui, "jlc", True)
        assert _painted(ui, x, y) not in (BARE, both)
        _switch(ui, "yours", True)
        assert _painted(ui, x, y) == both
        assert "JLC's a magenta ring" in dialog.legend.GetLabel()

    opened(check)


def _box(x1: float, y1: float, x2: float, y2: float) -> SimpleNamespace:
    """Return a polygon as the board has it, its corners in mm."""
    corners = ((x1, y1), (x2, y1), (x2, y2), (x1, y2))
    return SimpleNamespace(
        kind="polygon",
        points_nm=tuple((round(x * 1e6), round(y * 1e6)) for x, y in corners),
    )


@pytest.mark.parametrize("covers", [102, 255])
def test_the_board_is_drawn_in_kicads_colours(
    opened: Callable[..., None], covers: int
) -> None:
    """A mask lets the copper through, a hole does not, and both go with their owner.

    The copper shows as well in a theme with a solid mask, as KiCad's classic one is.
    """
    colours = {**COLOURS, "mask": (*COLOURS["mask"][:3], covers)}

    def drawn(layer: str, outline: Any, is_filled: bool, is_own: bool) -> Any:
        return SimpleNamespace(
            layer=layer,
            outline=outline,
            width_nm=0 if is_filled else 100_000,
            is_filled=is_filled,
            is_own=is_own,
        )

    # A SOT-23 has nothing between its pads 1 and 2, which are 1.9 mm apart, nor beside
    # its pad 3.
    hole = SimpleNamespace(
        kind="circle", points_nm=((-1_150_000, 0), (-1_150_000, 100_000))
    )
    around = SimpleNamespace(
        position_nm=(0, 0),
        orientation_deg=0.0,
        side="top",
        shapes=(
            drawn("copper", _box(-2.2, -0.4, -0.9, 0.4), True, False),
            drawn("mask", _box(-1.9, -0.4, -1.4, 0.4), True, False),
            drawn("hole", hole, True, False),
            drawn("copper", _box(1.0, 0.8, 2.0, 1.2), True, True),
        ),
    )

    def check(ui: SimpleNamespace) -> None:
        shapes = _shown(ui)
        track, mask, hole, own = (
            next(each for each in shapes if (each.role, each.layer) == wanted)
            for wanted in (
                ("copper", "board"),
                ("mask", "board"),
                ("hole", "board"),
                ("copper", "yours"),
            )
        )
        bare_copper = (track.at[0] + 4, (track.at[1] + track.at[5]) / 2)
        opening = (mask.at[0] + 4, (mask.at[1] + mask.at[5]) / 2)
        x, y, radius = hole.at
        yours = ((own.at[0] + own.at[2]) / 2, (own.at[1] + own.at[5]) / 2)
        assert _is_near(_painted(ui, *bare_copper, colours), COLOURS["copper"])
        assert _is_near(_painted(ui, *opening, colours), (120, 0, 102))
        assert _is_near(_painted(ui, x, y, colours), COLOURS["background"])
        edge = [
            min(_painted(ui, x + radius + away, y, colours)) for away in (0, 0.5, 1)
        ]
        assert max(edge) > 100, "the hole has a rim"
        assert _is_near(_painted(ui, *yours, colours), COLOURS["copper"])

        _switch(ui, "board", False)
        for point in (bare_copper, opening, (x, y)):
            red, green, _blue = _painted(ui, *point, colours)
            assert min(red, green) > 180, "no more than a line of the grid is there"
        assert _is_near(_painted(ui, *yours, colours), COLOURS["copper"])

    opened(check, around=around)


def test_lines_over_the_copper(opened: Callable[..., None]) -> None:
    """A courtyard lets it through, and a line that has no width is a thin one."""

    def line(layer: str, y: float, width_nm: int) -> SimpleNamespace:
        points = tuple((round(x * 1e6), round(y * 1e6)) for x in (-2.2, -0.9))
        outline = SimpleNamespace(kind="line", points_nm=points)
        return SimpleNamespace(
            layer=layer,
            outline=outline,
            width_nm=width_nm,
            is_filled=False,
            is_own=False,
        )

    copper = SimpleNamespace(
        layer="copper",
        outline=_box(-2.2, -0.4, -0.9, 0.4),
        width_nm=0,
        is_filled=True,
        is_own=False,
    )
    around = SimpleNamespace(
        position_nm=(0, 0),
        orientation_deg=0.0,
        side="top",
        shapes=(copper, line("courtyard", -0.2, 100_000), line("silkscreen", 0.2, 0)),
    )

    def check(ui: SimpleNamespace) -> None:
        shapes = [each for each in _shown(ui) if each.layer == "board"]
        colours = []
        for role in ("courtyard", "silkscreen"):
            ((x1, y, x2, _),) = (each.at for each in shapes if each.role == role)
            found = [_painted(ui, (x1 + x2) / 2, y + off) for off in (-1, 0)]
            # Of the two pixels it can be on, the one that is less like the copper.
            colours.append(max(found, key=lambda colour: colour[1]))
        courtyard, silkscreen = colours
        assert _is_near(courtyard, (90, 110, 110))
        assert silkscreen[1] > 100

    opened(check, around=around)


def test_your_marks_show_on_a_light_background(opened: Callable[..., None]) -> None:
    """KiCad has light themes too."""

    def check(ui: SimpleNamespace) -> None:
        ((x, y, _radius),) = (
            each.at
            for each in _shown(ui)
            if (each.role, each.layer) == ("pin1", "yours")
        )
        light = {**COLOURS, "background": (250, 250, 250, 255)}
        # The rim is of the background, so the one of a wrong dot is as light.
        assert max(_painted(ui, x, y, light)) < 40
        assert min(_painted(ui, x, y)) > 215

    opened(check)


def test_the_board_is_read_again_where_the_drawing_reaches_further(
    opened: Callable[..., None],
) -> None:
    """JLC's footprint can arrive while the dialog is open, and be larger than yours."""

    def check(ui: SimpleNamespace) -> None:
        looks = ui.footprints.looks
        assert [key for key, _reach in looks] == ["key of Q1"]
        ui.dialog.refresh()
        assert len(looks) == 1
        known = ui.dialog.detail
        wide = [pad._replace(x=pad.x * 5) for pad in known.comparison.pads]
        wider = replace(known, comparison=known.comparison._replace(pads=wide))
        for detail in (wider, known, wider):
            ui.dialog._read = lambda detail=detail: detail
            ui.dialog.refresh()
            assert ui.dialog.canvas.detail is detail
        assert len(looks) == 2
        assert looks[1][1] > looks[0][1]

    opened(check)


def test_the_marks_are_explained_in_full(
    opened: Callable[..., None], tmp_path: Path
) -> None:
    """At the smallest size, too, and with the line that a free shape adds."""
    # An LED has every mark there is.
    plain = look_closer(tmp_path, led("D1"), recorded("C2286"))
    pads = tuple(pad._replace(shape="custom") for pad in plain.part.pads)
    free = replace(plain, part=replace(plain.part, pads=pads))

    def check(ui: SimpleNamespace) -> None:
        dialog, legend = ui.dialog, ui.dialog.legend
        dialog.SetSize(dialog.GetMinSize())

        def show(detail: Any) -> int:
            """Show a part, and return how high its drawing is then."""
            dialog._read = lambda: detail
            dialog.refresh()
            pump(ui.wx)
            needed, got = legend.GetBestSize(), legend.GetSize()
            assert needed.width <= got.width
            assert needed.height <= got.height
            return dialog.canvas.GetSize().height

        below = show(plain)
        for mark in ("a magenta ring", "+ below it", "a bold ×."):
            assert mark in legend.GetLabel()
        assert show(free) < below
        assert "\nA pad of a free shape" in legend.GetLabel()

        # JLC's pads are plain, so the line goes with yours.
        _switch(ui, "yours", False)
        pump(ui.wx)
        assert "\n" not in legend.GetLabel()
        assert dialog.canvas.GetSize().height == below

    opened(check)


@pytest.mark.parametrize(
    ("kept", "colour"),
    [
        ("#3264c8", (50, 100, 200)),
        *((none, (77, 255, 136)) for none in (None, "", "green", "#12", [1, 2, 3], 5)),
    ],
)
def test_the_user_picks_the_colour_of_jlcs_shapes(
    opened: Callable[..., None], kept: Any, colour: tuple[int, ...]
) -> None:
    """Green on red is hard to tell apart for some; the next part has the same colour."""
    settings = {"jlcfootprint": {"jlc_colour": kept}}

    def check(ui: SimpleNamespace) -> None:
        wx, dialog = ui.wx, ui.dialog
        pad = next(
            each for each in _shown(ui) if (each.role, each.layer) == ("pad", "jlc")
        )
        side = pad.at[0], pad.at[1] + (pad.at[3] - pad.at[1]) * 0.3
        if side[1] == pad.at[1]:
            side = pad.at[0], pad.at[1] + (pad.at[5] - pad.at[1]) * 0.3
        assert tuple(dialog.colour_picker.GetColour())[:3] == colour
        assert _is_near(_painted(ui, *side), colour)
        assert settings["jlcfootprint"]["jlc_colour"] == kept, "nothing is picked yet"

        orange = wx.Colour(255, 160, 0)
        dialog.colour_picker.SetColour(orange)
        dialog.colour_picker.ProcessEvent(
            wx.ColourPickerEvent(
                dialog.colour_picker, dialog.colour_picker.GetId(), orange
            )
        )
        assert _is_near(_painted(ui, *side), (255, 160, 0))
        assert settings["jlcfootprint"]["jlc_colour"].lower() == "#ffa000"

    opened(check, settings)


@pytest.mark.parametrize("kept", [None, [1000, 600], [1, 1], ["wide", 3], [10**9, 5]])
def test_the_size_is_kept(opened: Callable[..., None], kept: Any) -> None:
    """A saved size opens the dialog within the screen; one of no use, as if there were none."""
    settings = {"jlcfootprint": {"details_size": kept}}

    def check(ui: SimpleNamespace) -> None:
        dialog = ui.dialog
        smallest = dialog.GetMinSize()
        screen = ui.wx.Display(0).GetClientArea()
        expected = {
            (1000, 600): (1000, 600),
            (1, 1): tuple(smallest),
            (10**9, 5): (screen.width, smallest.height),
        }.get(tuple(kept or ()), (1180, 760))
        assert tuple(dialog.GetSize()) == expected
        dialog.SetSize(smallest.width + 40, smallest.height + 30)
        wait_until(ui.wx, lambda: dialog.GetSize().width == smallest.width + 40)
        dialog.remember_size()
        assert settings["jlcfootprint"]["details_size"] == [
            smallest.width + 40,
            smallest.height + 30,
        ]

    opened(check, settings)
