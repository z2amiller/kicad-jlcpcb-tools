"""The details of one part's JLC footprint check, and the rotation the user sets for it."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
import re
from typing import TYPE_CHECKING, Any, Optional

# pyright: reportMissingImports=false, reportMissingModuleSource=false
import wx  # pylint: disable=import-error

from .helpers import HighResWxSize, sign_colour
from .jlcfootprint.detail import (
    Facts,
    PartDetail,
    comparison_facts,
    jlc_facts,
    parse_turn,
    scope,
    summary,
    title,
    your_facts,
)
from .jlcfootprint.overlay import (
    BOARD,
    BOARD_ROLES,
    JLC,
    JLC_UNTURNED,
    LAYERS,
    OUTLINES,
    SHOWN_AT_FIRST,
    YOURS,
    Overlay,
    Shape,
    overlay,
    reach,
)
from .jlcfootprint.presentation import sign_of
from .window_layout import restore_size, to_dip

if TYPE_CHECKING:
    from .app.assignments import Outcome
    from .app.footprints import Footprints, PartView
    from .app.notify import Message
    from .jlcfootprint.kicad_adapter import BoardPart

SIZE = (1180, 760)
SMALLEST = (960, 560)
BORDER = 8

_LAYER_NAMES = {
    YOURS: "Your footprint",
    BOARD: "The board around it",
    JLC: "JLC's pads",
    JLC_UNTURNED: "JLC's pads, not turned",
    OUTLINES: "Part outlines (JLC's dashed)",
}
_JLC_COLOUR = "#4dff88"  # until the user picks another one
_UNTURNED = (150, 150, 150)
# JLC's own preview marks pin 1 in magenta as well.
_JLC_PIN_1 = (255, 43, 255)
# How much of what lies below a colour of KiCad's covers here at most, of 255. The mask
# openings lie on the pads and would hide them in a theme that has them solid, as KiCad's
# classic one does. The courtyards would hide the pads they cross.
_COVERS = {"grid": 70, "mask": 102, "courtyard": 140}
_FILL_COVERS = 46  # inside JLC's pads
_DASHES = [2, 1]  # in widths of the line


def _saved_colour(value: Any) -> Any:
    """Return the colour the user picked for JLC's shapes, else the usual one."""
    is_colour = isinstance(value, str) and re.fullmatch("#[0-9a-fA-F]{6}", value)
    return wx.Colour(value if is_colour else _JLC_COLOUR)


def _colour(shape: Shape, colours: Mapping[str, Sequence[int]], jlc: Any) -> Any:
    """Return the colour of a shape, on the background of KiCad's editor."""
    if shape.role in BOARD_ROLES or shape.role == "grid":
        red, green, blue, covers = colours[
            "background" if shape.role == "hole" else shape.role
        ]
        return wx.Colour(red, green, blue, min(covers, _COVERS.get(shape.role, 255)))
    if shape.layer == YOURS:
        is_light = wx.Colour(*colours["background"]).GetLuminance() > 0.5
        return wx.Colour(*(0, 0, 0) if is_light else (255, 255, 255))
    if shape.role == "pin1":
        return wx.Colour(*_JLC_PIN_1)
    return wx.Colour(*_UNTURNED) if shape.layer == JLC_UNTURNED else jlc


def draw(
    dc: Any, shapes: Iterable[Shape], colours: Mapping[str, Sequence[int]], jlc: Any
) -> None:
    """Draw the shapes of an overlay in the colours of KiCad's layers, and JLC's in its own."""
    graphics = wx.GraphicsContext.Create(dc)
    for shape in shapes:
        colour = _colour(shape, colours, jlc)
        if shape.rim:
            below = "edge" if shape.role == "hole" else "background"
            rim = wx.Colour(*colours[below])
            _draw_one(
                graphics,
                shape._replace(width=shape.width + 2 * shape.rim),
                rim,
                wx.Pen(rim),
            )
        pen = wx.Pen(colour)
        fill = colour
        if shape.role == "pad":
            pen.SetJoin(wx.JOIN_MITER)
            fill = wx.Colour(colour.Red(), colour.Green(), colour.Blue(), _FILL_COVERS)
        elif shape.role == "outline":
            pen.SetStyle(wx.PENSTYLE_USER_DASH)
            pen.SetDashes(_DASHES)
            pen.SetCap(wx.CAP_BUTT)
        _draw_one(graphics, shape, fill, pen)


def _draw_one(graphics: Any, shape: Shape, fill: Any, pen: Any) -> None:
    """Draw one shape, with a pen of its width. One that isn't filled has a line anyway."""
    pen.SetWidth(max(1, round(shape.width)))
    has_line = shape.width or not shape.is_filled
    graphics.SetPen(pen if has_line else wx.TRANSPARENT_PEN)
    graphics.SetBrush(wx.Brush(fill) if shape.is_filled else wx.TRANSPARENT_BRUSH)
    if shape.kind == "circle":
        x, y, radius = shape.at
        graphics.DrawEllipse(x - radius, y - radius, 2 * radius, 2 * radius)
        return
    path = graphics.CreatePath()
    path.MoveToPoint(*shape.at[:2])
    for x, y in zip(shape.at[2::2], shape.at[3::2]):
        path.AddLineToPoint(x, y)
    if shape.kind == "area":
        path.CloseSubpath()
    graphics.DrawPath(path)


class OverlayCanvas(wx.Panel):
    """Your footprint on the board and JLC's over it, as large as the canvas allows.

    ``look`` returns what KiCad shows of a part and this many mm around it.
    """

    def __init__(
        self,
        parent: Any,
        detail: PartDetail,
        look: Callable[[BoardPart, float], PartView],
        jlc_colour: Any,
    ) -> None:
        wx.Panel.__init__(self, parent, style=wx.BORDER_THEME)
        self.jlc_colour = jlc_colour
        self._look = look
        self._reach = 0.0  # how far around the part the board has been read, in mm
        self.show(detail)
        self.layers = set(SHOWN_AT_FIRST)
        self.SetMinSize(HighResWxSize(self, wx.Size(420, 300)))
        self.SetBackgroundStyle(wx.BG_STYLE_PAINT)
        self.Bind(wx.EVT_PAINT, self._paint)
        self.Bind(wx.EVT_SIZE, self._resized)

    def show(self, detail: PartDetail) -> None:
        """Show a part. JLC's pads can make the drawing reach further than before.

        The board stays as it is while the dialog is open, so it is not read again for
        what is there already.
        """
        self.detail = detail
        needed = reach(detail)
        if needed > self._reach:
            self.view = self._look(detail.part, needed)
            self._reach = needed
        self.Refresh()

    def overlay(self) -> Overlay:
        """Return the drawing for the canvas as it is now."""
        width, height = self.GetClientSize()
        density = HighResWxSize(self, wx.Size(100, 100)).GetWidth() / 100
        size = (max(width, 1), max(height, 1))
        return overlay(self.detail, size, self.layers, density, self.view.around)

    def show_layer(self, layer: str, shown: bool) -> None:
        """Show a layer of the drawing, or hide it."""
        (self.layers.add if shown else self.layers.discard)(layer)
        self.Refresh()

    def _paint(self, _event: Any) -> None:
        dc = wx.AutoBufferedPaintDC(self)
        dc.SetBackground(wx.Brush(wx.Colour(*self.view.colours["background"])))
        dc.Clear()
        draw(dc, self.overlay().shapes, self.view.colours, self.jlc_colour)

    def _resized(self, event: Any) -> None:
        self.Refresh()
        event.Skip()


class FootprintDetailsDialog(wx.Dialog):
    """How one part lies on JLC's footprint, why, and what the user makes of it.

    ``read`` returns the part as it is now, None once it can't be told. ``log``
    takes what an action has to say. The size and the colour of JLC's shapes are kept in
    ``settings``.
    """

    def __init__(
        self,
        parent: Any,
        footprints: Footprints,
        read: Callable[[], Optional[PartDetail]],
        detail: PartDetail,
        log: Callable[[Iterable[Message]], None],
        settings: dict[str, Any],
    ) -> None:
        wx.Dialog.__init__(
            self,
            parent,
            title=title(detail),
            style=wx.DEFAULT_DIALOG_STYLE | wx.RESIZE_BORDER,
        )
        self.footprints = footprints
        self.detail = detail
        self._read = read
        self._log = log
        self._settings = settings
        self._wrapped_at: Optional[int] = None  # the width the summary is broken for
        self._typed: set[Any] = set()  # the fields that hold what the user entered
        self._failure = ""  # what to say while the last action has not worked

        self.summary = wx.StaticText(self)
        kept = self._settings.setdefault("jlcfootprint", {})
        colour = _saved_colour(kept.get("jlc_colour"))
        self.canvas = OverlayCanvas(self, detail, footprints.view, colour)
        self.legend = wx.StaticText(self)
        self.facts_panel = wx.ScrolledWindow(self, style=wx.VSCROLL)
        self.facts_panel.SetScrollRate(0, 10)
        self.facts = wx.FlexGridSizer(cols=2, vgap=3, hgap=BORDER)
        self.facts.AddGrowableCol(1)
        self.facts_panel.SetSizer(self.facts)
        self.facts_panel.SetMinSize(HighResWxSize(self, wx.Size(470, -1)))
        self.SetSizer(self._arranged(self._layer_row(), self._rotation_box()))
        self._show()
        restore_size(self, kept.get("details_size"), SIZE, SMALLEST)
        self.CentreOnParent()
        self.Bind(wx.EVT_SIZE, self._resized)
        self.canvas.Bind(wx.EVT_SIZE, self._show_legend)
        self._show_legend()

    # What it shows

    def refresh(self) -> None:
        """Show the part as it is now. What the user has typed stays."""
        detail = self._read()
        if detail is not None:
            self.detail = detail
            self.canvas.show(detail)
            self._show()

    def _show(self) -> None:
        """Show the part last read."""
        detail = self.detail
        self.Freeze()
        try:
            self._wrapped_at = None
            self._wrap()
            colour = sign_colour(self._sign.tone)
            self.summary.SetForegroundColour(colour or wx.NullColour)
            self._show_legend()
            self.facts.Clear(delete_windows=True)
            for heading, facts in (
                ("Your footprint", your_facts(detail)),
                ("JLC's footprint", jlc_facts(detail)),
                ("Comparison", comparison_facts(detail)),
            ):
                self._add_facts(heading, facts)
            verdict = detail.placement.verdict
            self.clear_button.Enable(
                verdict is not None and verdict.override_rotation is not None
            )
            # Each for itself, or a note would keep the rotation of the moment it was
            # begun, for "Set" to take as the user's.
            self._offer(self.angle, str(detail.turn))
            self._offer(self.note, (verdict and verdict.override_note) or "")
            self.set_button.Enable(parse_turn(self.angle.GetValue()) is not None)
            self.scope.SetLabel(self._failure or scope(detail))
            self.facts_panel.FitInside()
            self.Layout()
        finally:
            self.Thaw()

    def _offer(self, field: Any, value: str) -> None:
        """Fill a field unless the user has entered something there."""
        if field not in self._typed:
            field.ChangeValue(value)
            # macOS reports this as typing once a combo box has had the focus.
            self._typed.discard(field)

    def _show_legend(self, event: Any = None) -> None:
        """Say what the drawing shows now. How wide its grid is depends on its size."""
        self.legend.SetLabel(self.canvas.overlay().legend)
        if event is not None:
            event.Skip()

    @property
    def _sign(self) -> Any:
        return sign_of(self.detail.placement, rules_known=self.detail.rules_known)

    def _add_facts(self, heading: str, facts: Facts) -> None:
        """Add facts under their heading. A value too long for its line is in its tip."""
        if not facts:
            return
        above = 0 if self.facts.IsEmpty() else BORDER
        label = wx.StaticText(self.facts_panel, label=heading)
        label.SetFont(label.GetFont().Bold())
        self.facts.Add(label, 0, wx.TOP, above)
        self.facts.AddSpacer(0)
        for name, value in facts:
            self.facts.Add(wx.StaticText(self.facts_panel, label=f"{name}:"))
            text = wx.StaticText(self.facts_panel, style=wx.ST_ELLIPSIZE_END)
            text.SetLabelText(value)
            text.SetMinSize(wx.Size(1, -1))
            text.SetToolTip(value)
            self.facts.Add(text, 1, wx.EXPAND)

    # What the user can do

    def _layer_row(self) -> Any:
        """Return the checkboxes for the layers of the drawing, and JLC's colour."""
        row = wx.FlexGridSizer(cols=2, vgap=3, hgap=2 * BORDER)
        self.layer_boxes = {}
        for layer in LAYERS:
            box = wx.CheckBox(self, label=_LAYER_NAMES[layer])
            box.SetValue(layer in SHOWN_AT_FIRST)

            def switch(event: Any, layer: str = layer) -> None:
                self.canvas.show_layer(layer, event.IsChecked())
                self._show_legend()
                # It can have a line more now, or one less.
                self.Layout()

            box.Bind(wx.EVT_CHECKBOX, switch)
            self.layer_boxes[layer] = box
            row.Add(box, 0, wx.ALIGN_CENTER_VERTICAL)
        self.colour_picker = wx.ColourPickerCtrl(self, colour=self.canvas.jlc_colour)
        self.colour_picker.SetToolTip(
            f"The colour of JLC's pads and outline. At first it is {_JLC_COLOUR}."
        )
        self.colour_picker.Bind(wx.EVT_COLOURPICKER_CHANGED, self._colour_picked)
        colour = wx.BoxSizer(wx.HORIZONTAL)
        name = wx.StaticText(self, label="JLC's colour:")
        colour.Add(name, 0, wx.ALIGN_CENTER_VERTICAL | wx.RIGHT, 5)
        colour.Add(self.colour_picker, 0, wx.ALIGN_CENTER_VERTICAL)
        row.Add(colour, 0, wx.ALIGN_CENTER_VERTICAL)
        return row

    def _colour_picked(self, event: Any) -> None:
        """Draw JLC's shapes in another colour from now on, on every part."""
        self.canvas.jlc_colour = event.GetColour()
        self._settings["jlcfootprint"]["jlc_colour"] = event.GetColour().GetAsString(
            wx.C2S_HTML_SYNTAX
        )
        self.canvas.Refresh()

    def _rotation_box(self) -> Any:
        """Return the controls that set the user's own rotation."""
        self.angle = wx.ComboBox(
            self,
            choices=["0", "90", "180", "270"],
            style=wx.CB_DROPDOWN | wx.TE_PROCESS_ENTER,
        )
        self.angle.SetToolTip(
            "Degrees added to KiCad's angle, counter-clockwise: 0 to 359."
        )
        self.note = wx.TextCtrl(self, style=wx.TE_PROCESS_ENTER)
        self.set_button = wx.Button(self, label="Set")
        self.clear_button = wx.Button(self, label="Clear")
        self.clear_button.SetToolTip("Leave the rotation to the comparison again.")
        self.scope = wx.StaticText(self, style=wx.ST_ELLIPSIZE_END)
        self.angle.Bind(wx.EVT_COMBOBOX, self._entered)
        for field in (self.angle, self.note):
            field.Bind(wx.EVT_TEXT, self._entered)
            field.Bind(wx.EVT_TEXT_ENTER, self._enter_pressed)
        self.set_button.Bind(wx.EVT_BUTTON, self._set)
        self.clear_button.Bind(wx.EVT_BUTTON, self._clear)

        row = wx.BoxSizer(wx.HORIZONTAL)
        centred = wx.ALIGN_CENTER_VERTICAL | wx.RIGHT
        row.Add(wx.StaticText(self, label="Set the rotation yourself:"), 0, centred, 5)
        row.Add(self.angle, 0, centred, 2)
        row.Add(wx.StaticText(self, label="°"), 0, centred, 2 * BORDER)
        row.Add(wx.StaticText(self, label="Note:"), 0, centred, 5)
        row.Add(self.note, 1, centred, 2 * BORDER)
        row.Add(self.set_button, 0, centred, 5)
        row.Add(self.clear_button, 0, wx.ALIGN_CENTER_VERTICAL)
        box = wx.BoxSizer(wx.VERTICAL)
        box.Add(row, 0, wx.EXPAND)
        box.Add(self.scope, 0, wx.EXPAND | wx.TOP, 3)
        return box

    def _entered(self, event: Any) -> None:
        """Keep what the user enters, and offer to set only a whole number of degrees."""
        self._typed.add(event.GetEventObject())
        self.set_button.Enable(parse_turn(self.angle.GetValue()) is not None)
        event.Skip()

    def _enter_pressed(self, event: Any) -> None:
        """Set what the user has entered. With nothing entered, Enter does nothing."""
        if self._typed:
            self._set(event)

    def _set(self, _event: Any) -> None:
        """Turn the part as the user has entered it."""
        turn = parse_turn(self.angle.GetValue())
        if turn is not None:
            self._turn(turn, self.note.GetValue().strip())

    def _clear(self, _event: Any) -> None:
        """Leave the turn to the comparison and the correction rules again."""
        self._turn(None)

    def _turn(self, turn: Optional[int], note: str = "") -> None:
        """Set the user's own turn, or clear it. The fields then show the part again."""
        if self._act(lambda key: self.footprints.set_override(key, turn, note)):
            self._typed.clear()

    def _refetch(self, _event: Any) -> None:
        """Fetch JLC's footprint of the part once more."""
        self._act(lambda key: self.footprints.refetch([key]))

    def _act(self, action: Callable[[str], Outcome]) -> bool:
        """Do something with the part; return whether it worked. The window shows the rest."""
        outcome = action(self.detail.part.key)
        self._log(outcome.messages)
        # The dialog can cover the log.
        self._failure = (
            "" if outcome.ok else "That did not work: the plugin's log says why."
        )
        self.scope.SetLabel(self._failure or scope(self.detail))
        return outcome.ok

    # Its layout

    def _arranged(self, layers: Any, rotation: Any) -> Any:
        """Return the whole layout: the drawing at the left, the facts at its right."""
        drawing = wx.BoxSizer(wx.VERTICAL)
        drawing.Add(self.canvas, 1, wx.EXPAND)
        drawing.Add(layers, 0, wx.TOP, 5)
        middle = wx.BoxSizer(wx.HORIZONTAL)
        middle.Add(drawing, 1, wx.EXPAND | wx.RIGHT, 2 * BORDER)
        middle.Add(self.facts_panel, 1, wx.EXPAND)

        self.refetch_button = wx.Button(self, label="Re-fetch data")
        self.refetch_button.Bind(wx.EVT_BUTTON, self._refetch)
        # Close is the default, so that Enter sets a rotation only where one is entered.
        close = wx.Button(self, wx.ID_CANCEL, "Close")
        close.SetDefault()
        self.SetEscapeId(wx.ID_CANCEL)
        buttons = wx.BoxSizer(wx.HORIZONTAL)
        buttons.Add(self.refetch_button)
        buttons.AddStretchSpacer()
        buttons.Add(close)

        layout = wx.BoxSizer(wx.VERTICAL)
        layout.Add(self.summary, 0, wx.ALL | wx.EXPAND, BORDER)
        layout.Add(middle, 1, wx.LEFT | wx.RIGHT | wx.EXPAND, BORDER)
        # Below both, or a long one would take its width from the facts.
        layout.Add(self.legend, 0, wx.LEFT | wx.RIGHT | wx.TOP | wx.EXPAND, BORDER)
        layout.Add(wx.StaticLine(self), 0, wx.ALL | wx.EXPAND, BORDER)
        layout.Add(rotation, 0, wx.LEFT | wx.RIGHT | wx.EXPAND, BORDER)
        layout.Add(buttons, 0, wx.ALL | wx.EXPAND, BORDER)
        return layout

    def _wrap(self) -> None:
        """Break the summary's lines to fit the width of the dialog."""
        # A line exactly as wide as the control can still lose its last word.
        width = self.GetClientSize().GetWidth() - 2 * BORDER - 6
        if width == self._wrapped_at:
            return
        self._wrapped_at = width
        sign = self._sign.glyph
        # As a label, "R&D" in a note would read "RD".
        self.summary.SetLabelText(f"{sign} " + "\n".join(summary(self.detail)))
        if width > 0:
            self.summary.Wrap(width)

    def _resized(self, event: Any) -> None:
        self._wrap()
        self.Layout()
        event.Skip()

    def remember_size(self) -> None:
        """Keep the size in the settings, for the next part."""
        if not self.IsMaximized():
            size = to_dip(self, self.GetSize())
            self._settings["jlcfootprint"]["details_size"] = list(size)
