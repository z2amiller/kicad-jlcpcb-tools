"""The drawing of the details dialog: your footprint and JLC's over each other.

``overlay`` works out every shape in the pixels of the canvas, so the dialog only
gives them colours.

Everything is drawn where KiCad's PCB editor shows it, in mm from the footprint's
anchor with Y down: turned as the part is, and a part on the bottom seen through the
board.  The board around the part is drawn with it, or your footprint alone, in the same
place.

JLC's pads are turned as the CPL turns the part.  With the turn the comparison found
they lie where it fits them best.  With another one, the user's own or a correction
rule's, they lie where the CPL puts them: JLC's origin is in the middle of your pads,
moved by the rule.  JLC's outline of the part goes with its pads.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Iterator
import math
from typing import TYPE_CHECKING, NamedTuple, Optional

from .detail import KICAD_ORIGIN, PartDetail
from .fit import centreless
from .geometry import Pad, rotate
from .kicad_adapter import NM_PER_MM, BoardPart, seen_on_board
from .outline import Line, Point, drawn_line
from .polarity import function_terminals, terminal_of

if TYPE_CHECKING:
    from kicad_backend.records import Surroundings

# What can be shown.
BOARD = "board"
YOURS = "yours"
JLC = "jlc"
JLC_UNTURNED = "jlc_unturned"
OUTLINES = "outlines"
LAYERS = (YOURS, BOARD, JLC, OUTLINES, JLC_UNTURNED)
SHOWN_AT_FIRST = (YOURS, BOARD, JLC, OUTLINES)

# What the board's own layers have, from the lowest: the roles of its shapes.
BOARD_ROLES = (
    "far copper",
    "copper",
    "mask",
    "silkscreen",
    "fabrication",
    "courtyard",
    "edge",
    "hole",
)

MARGIN = 0.25  # around all the pads, as a part of their size
WIDEST = 3.0  # a canvas this many times as wide as high still shows the board all over
GRIDS_MM = (0.5, 1.0, 2.0, 5.0, 10.0, 20.0)
MOST_LINES = 200  # on the canvas's longer side; a denser grid is left out
FAB_LINE_MM = 0.1  # as wide as KiCad's libraries draw it
# The marks keep these sizes at any scale, in pixels of a screen of normal density.
DOT = 5.0
RING = 9.0
RING_WIDTH = 3.0
ARM = 5.0  # of a plus
PLUS_WIDTH = 2.0
GAP = 5.0  # between a pad and its plus
# The arms reach out of the dot, for many of KiCad's connectors have their origin on
# pin 1.  JLC's origin is the wider one and lies below, so both show where they meet,
# your rim included.
ORIGIN_ARM = 9.0
JLC_ORIGIN_WIDTH = 7.0
JLC_WIDTH = 3.0  # of the lines around JLC's pads and its outline of the part
RIM = 1.0  # around a mark and around a hole, to show on whatever lies below


class Shape(NamedTuple):
    """One shape on the canvas.

    ``at`` is the centre and the radius of a ``circle``, or the points of an ``area`` or
    along a ``line``: x and y by turns.  ``role`` says what it stands for: one of
    ``BOARD_ROLES``, or ``pad``, ``grid``, ``pin1``, ``plus``, ``origin`` or ``outline``.
    ``layer`` is the one of ``LAYERS`` it belongs to, "" for the grid.  ``width`` is that
    of its lines, 0 for a filled shape without one, and ``rim`` how far something in
    another colour is to stand out from under it on all sides.
    """

    kind: str
    role: str
    layer: str
    at: tuple[float, ...]
    width: float = 1.0
    is_filled: bool = False
    rim: float = 0.0


class Overlay(NamedTuple):
    """The shapes to draw, in their order, and what explains them."""

    shapes: list[Shape]
    legend: str


class _Scene(NamedTuple):
    """The two footprints as the board has them, in mm from your footprint's anchor."""

    pads: dict[str, list[tuple[Pad, list[Point]]]]  # each with its corners
    origins: dict[str, Point]
    outlines: dict[str, list[Line]]

    @property
    def points(self) -> list[Point]:
        """Return the points that the canvas has to show."""
        return [
            *(
                at
                for each in self.pads.values()
                for _, corners in each
                for at in corners
            ),
            *(at for each in self.outlines.values() for line in each for at in line),
            *self.origins.values(),
        ]


def _scene(detail: PartDetail, around: Optional[Surroundings]) -> _Scene:
    """Put both footprints where the board has the part."""
    part, origin, theirs = detail.part, detail.origin, detail.comparison.pads
    is_bottom, angle = part.is_bottom, part.placed_rotation
    if around is not None:
        # The part can have been turned since the check read it.
        is_bottom, angle = around.side == "bottom", around.orientation_deg

    def seen(point: Point) -> Point:
        return seen_on_board(point, is_bottom, angle)

    pads = {
        JLC_UNTURNED: _turned(theirs, 0, origin),
        JLC: _turned(theirs, detail.turn, origin),
        YOURS: _yours(part),
    }
    origins = {YOURS: KICAD_ORIGIN}
    if theirs and detail.is_origin_sure:
        origins[JLC] = origin
    return _Scene(
        {
            layer: [
                (pad._replace(x=x, y=y), [seen(corner) for corner in _corners(pad)])
                for pad in each
                for x, y in (seen((pad.x, pad.y)),)
            ]
            for layer, each in pads.items()
        },
        {layer: seen(point) for layer, point in origins.items()},
        {
            layer: [tuple(seen(point) for point in line) for line in outline]
            for layer, outline in ((JLC, detail.body), (YOURS, part.outline))
        },
    )


def _turned(pads: Iterable[Pad], turn: int, origin: Point) -> list[Pad]:
    """Return the pads turned counter-clockwise, their origin put at ``origin``."""
    turned = []
    for pad in pads:
        x, y = rotate(pad.x, pad.y, -turn)
        turned.append(
            pad._replace(x=x + origin[0], y=y + origin[1], rotation=pad.rotation + turn)
        )
    return turned


def _yours(part: BoardPart) -> list[Pad]:
    """Return the board's pads.  Those of a mirrored footprint keep their turn unmirrored."""
    if not part.is_bottom:
        return list(part.pads)
    return [pad._replace(rotation=-pad.rotation) for pad in part.pads]


def _corners(pad: Pad) -> list[Point]:
    """Return the corners of a pad, turned as it is."""
    right, down = pad.width / 2, pad.height / 2
    corners = []
    for across, along in ((-1, -1), (1, -1), (1, 1), (-1, 1)):
        x, y = rotate(across * right, along * down, -pad.rotation)
        corners.append((pad.x + x, pad.y + y))
    return corners


def _frame(points: Collection[Point]) -> tuple[Point, Point]:
    """Return the centre of all the points, and their extent with the margin."""
    left, top = (min(axis) for axis in zip(*points))
    right, bottom = (max(axis) for axis in zip(*points))
    widened = 1 + 2 * MARGIN
    return (
        ((left + right) / 2, (top + bottom) / 2),
        # A footprint without an extent would scale without end.
        (max(right - left, 0.1) * widened, max(bottom - top, 0.1) * widened),
    )


def reach(detail: PartDetail) -> float:
    """Return how far around a part its drawing shows the board, in mm."""
    return max(_frame(_scene(detail, None).points)[1]) * WIDEST / 2


def overlay(
    detail: PartDetail,
    size: Point,
    layers: Collection[str] = SHOWN_AT_FIRST,
    density: float = 1.0,
    around: Optional[Surroundings] = None,
) -> Overlay:
    """Return the drawing for a canvas of ``size`` pixels, with these ``layers``.

    ``around`` is what the board has around the part, None if it can't be read: your
    pads are boxes then.  The scale leaves room for both footprints, shown or not, so the
    drawing stays where it is when a layer is switched.  ``density`` is the pixels per
    pixel of a normal screen.
    """
    scene = _scene(detail, around)
    middle, extent = _frame(scene.points)
    scale = min(size[0] / extent[0], size[1] / extent[1])

    def at(point: Point) -> Point:
        return (
            size[0] / 2 + (point[0] - middle[0]) * scale,
            size[1] / 2 + (point[1] - middle[1]) * scale,
        )

    def flat(points: Iterable[Point]) -> tuple[float, ...]:
        return tuple(axis for point in points for axis in at(point))

    line, rim = JLC_WIDTH * density, RIM * density
    pitch = min(GRIDS_MM, key=lambda length: abs(length * scale - size[0] / 4))
    step = pitch * scale
    shapes = _grid(size, step) if max(size) <= MOST_LINES * step else []
    known = _boxes(scene) if around is None else _drawn(around)
    for each in sorted(known, key=lambda each: BOARD_ROLES.index(each.role)):
        if (OUTLINES if each.is_your_outline else each.layer) not in layers:
            continue
        where = flat(each.points)
        if each.kind == "circle":
            where = (*where[:2], math.dist(*each.points) * scale)
        shape = Shape(
            each.kind,
            each.role,
            each.layer,
            where,
            each.width * scale,
            each.is_filled,
            rim if each.role == "hole" else 0.0,
        )
        if _is_on(shape, size):
            shapes.append(shape)
    shown = {layer: each for layer, each in scene.pads.items() if layer in layers}
    for layer in (JLC_UNTURNED, JLC):
        for _, corners in shown.get(layer, ()):
            shapes.append(
                Shape("area", "pad", layer, flat(corners), line, layer == JLC)
            )
    if OUTLINES in layers:
        shapes.extend(
            Shape("line", "outline", JLC, flat(points), line)
            for points in scene.outlines[JLC]
        )
    positive = {
        YOURS: _your_positive(detail),
        JLC: _jlc_positive(detail),
        JLC_UNTURNED: _jlc_positive(detail),
    }
    for layer, each in shown.items():
        mine = layer == YOURS
        for pad, corners in each:
            x, y = at((pad.x, pad.y))
            if pad.number == "1":
                radius = (DOT if mine else RING) * density
                shapes.append(
                    Shape(
                        "circle",
                        "pin1",
                        layer,
                        (x, y, radius),
                        0.0 if mine else RING_WIDTH * density,
                        mine,
                        rim,
                    )
                )
            if pad.number == positive[layer]:
                # Yours above the pad and JLC's below it, so that both are seen
                # where the two pads lie on each other.
                downs = flat(corners)[1::2]
                away = (GAP + ARM) * density
                y = min(downs) - away if mine else max(downs) + away
                arm, wide = ARM * density, PLUS_WIDTH * density
                shapes.append(_cross("plus", layer, (x, y), arm, 0, wide, rim))
    for layer, width in ((JLC, JLC_ORIGIN_WIDTH), (YOURS, 1.0)):
        if layer in shown and layer in scene.origins:
            place, arm = at(scene.origins[layer]), ORIGIN_ARM * density
            shapes.append(_cross("origin", layer, place, arm, 45, width * density, rim))
    boxed = any(
        centreless(pad)
        for layer, each in shown.items()
        for pad, _ in each
        if layer != YOURS or around is None
    )
    return Overlay(shapes, _legend(detail, shapes, pitch, boxed))


class _Drawn(NamedTuple):
    """A shape on one of the board's layers, in mm from the footprint's anchor."""

    role: str
    layer: str  # YOURS or BOARD
    kind: str  # as a ``Shape``'s
    points: tuple[Point, ...]
    width: float
    is_filled: bool

    @property
    def is_your_outline(self) -> bool:
        """Return whether it is of your footprint's drawing of the part."""
        return (self.role, self.layer) == ("fabrication", YOURS)


def _drawn(around: Surroundings) -> Iterator[_Drawn]:
    """Return what the board has around the part."""
    left, top = around.position_nm
    for shape in around.shapes:
        kind = shape.outline.kind
        points = tuple(
            ((x - left) / NM_PER_MM, (y - top) / NM_PER_MM)
            for x, y in shape.outline.points_nm
        )
        if kind != "circle":
            points = drawn_line(kind, points)
            kind = "area" if shape.is_filled else "line"
        yield _Drawn(
            shape.layer,
            YOURS if shape.is_own else BOARD,
            kind,
            points,
            shape.width_nm / NM_PER_MM,
            shape.is_filled,
        )


def _boxes(scene: _Scene) -> Iterator[_Drawn]:
    """Return your footprint as far as the check knows it, its pads as boxes."""
    for _, corners in scene.pads[YOURS]:
        yield _Drawn("copper", YOURS, "area", tuple(corners), 0.0, True)
    for line in scene.outlines[YOURS]:
        yield _Drawn("fabrication", YOURS, "line", line, FAB_LINE_MM, False)


def _is_on(shape: Shape, size: Point) -> bool:
    """Return whether any of a shape can be on the canvas."""
    if shape.kind == "circle":
        x, y, radius = shape.at
        xs, ys = (x - radius, x + radius), (y - radius, y + radius)
    else:
        xs, ys = shape.at[::2], shape.at[1::2]
    half = shape.width / 2
    return (
        min(xs) - half < size[0]
        and max(xs) + half > 0
        and min(ys) - half < size[1]
        and max(ys) + half > 0
    )


def _grid(size: Point, step: float) -> list[Shape]:
    """Return the lines of a grid through the middle of the canvas."""
    width, height = size
    shapes = []
    for index in range(-int(width / 2 / step), int(width / 2 / step) + 1):
        x = width / 2 + index * step
        shapes.append(Shape("line", "grid", "", (x, 0.0, x, height)))
    for index in range(-int(height / 2 / step), int(height / 2 / step) + 1):
        y = height / 2 + index * step
        shapes.append(Shape("line", "grid", "", (0.0, y, width, y)))
    return shapes


def _cross(
    role: str, layer: str, at: Point, arm: float, angle: int, width: float, rim: float
) -> Shape:
    """Return a cross at a point, a plus at 0 degrees and an x at 45.

    It is one line, by way of the middle, or the rim of one stroke would cut the other.
    """
    x = arm * math.cos(math.radians(angle))
    y = arm * math.sin(math.radians(angle))
    ends = ((-x, -y), (x, y), (0.0, 0.0), (y, -x), (-y, x))
    path = tuple(axis for right, down in ends for axis in (at[0] + right, at[1] + down))
    return Shape("line", role, layer, path, width, rim=rim)


def _is_two_pad(pads: Iterable[Pad]) -> bool:
    """Return whether the pads have two numbers.  On others a plus is an input's name."""
    return len({pad.number for pad in pads if pad.number}) == 2


def _your_positive(detail: PartDetail) -> Optional[str]:
    """Return the number of the pad that the schematic makes the positive one."""
    pads = detail.part.pads
    # One name for both ends (a two-way diode's A1 and A2) says nothing of either.
    if not _is_two_pad(pads) or len(function_terminals(list(pads), diode=True)) != 2:
        return None
    return next(
        (pad.number for pad in pads if terminal_of(pad) in ("anode", "positive")), None
    )


def _jlc_positive(detail: PartDetail) -> Optional[str]:
    """Return the number of the pad that JLC's drawings mark as the positive one.

    None where the footprint and the symbol disagree: the turn follows from more than
    these marks, and one of them would make a part that is right look reversed.
    """
    marks = detail.comparison.marks
    if marks is None or not _is_two_pad(detail.comparison.pads):
        return None
    marked = {number for number in (marks.positive_pad, marks.positive_pin) if number}
    return marked.pop() if len(marked) == 1 else None


def _legend(
    detail: PartDetail, shapes: Iterable[Shape], pitch: float, boxed: bool
) -> str:
    """Explain the marks that are drawn. ``boxed`` pads have another shape than drawn.

    The marks fill a line of the smallest dialog, so what else there is to say has its
    own.
    """
    drawn = {(shape.role, shape.layer) for shape in shapes}
    theirs = {role for role, layer in drawn if layer in (JLC, JLC_UNTURNED)}
    said = [f"Grid: {pitch:g} mm."] if ("grid", "") in drawn else []
    for role, subject, your_mark, jlc_mark in (
        ("pin1", "Pin 1", "a dot", "a magenta ring"),
        ("plus", "Positive pad", "+ above it", "+ below it"),
        ("origin", "Origin", "a thin ×", "a bold ×"),
    ):
        marks = [f"yours {your_mark}"] if (role, YOURS) in drawn else []
        if role in theirs:
            marks.append(f"JLC's {jlc_mark}")
        if marks:
            said.append(f"{subject}: {', '.join(marks)}.")
    if not detail.comparison.pads:
        said.append("JLC's pads are not known.")
    line = " ".join(said)
    if boxed:
        line += (
            "\nA pad of a free shape is drawn as a box, which can lie off its copper."
        )
    return line
