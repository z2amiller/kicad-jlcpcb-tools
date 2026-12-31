"""The outline of a part, as a footprint draws it: lines of points, in mm with Y down.

KiCad's footprints have it on their fabrication layers, EasyEDA's on a layer of their
own.  Both are read into the frame of their footprint's pads.  An arc or a circle is a
line of short straight pieces, close enough to be drawn, and with every point in it that
its box touches.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Sequence
import math
from typing import Optional

from .geometry import Pad

Point = tuple[float, float]
Line = tuple[Point, ...]
Outline = tuple[Line, ...]
Box = tuple[float, float, float, float]

# The pieces of a circle turn by the first of these that keeps them this close to it: the
# edge of a board can be a large one.  A quarter turn is a multiple of each, so its
# outermost points are among the ends of the pieces.
STEPS_DEG = (15, 5, 1)
CLOSE_MM = 0.02
CURVE_PIECES = 12
ON_PAD_MM = 0.01  # how near a pad's middle a lead ends


def outline_box(outline: Iterable[Line]) -> Optional[Box]:
    """Return the box around an outline, None for one without a point."""
    points = [point for line in outline for point in line]
    if not points:
        return None
    xs, ys = zip(*points)
    return min(xs), min(ys), max(xs), max(ys)


def part_box(outline: Outline, pads: Collection[Pad]) -> Optional[Box]:
    """Return the box around the part in an outline, None where its leads set the size.

    KiCad's axial footprints draw the leads as lines from the body to the middle of
    their ``pads``.
    """
    box = outline_box(outline)
    body = [
        line
        for line in outline
        if line[0] == line[-1]
        or not any(
            math.dist(end, (pad.x, pad.y)) < ON_PAD_MM
            for end in (line[0], line[-1])
            for pad in pads
        )
    ]
    return box if box == outline_box(body) else None


def drawn_line(kind: str, points: Sequence[Point]) -> Line:
    """Return a drawn shape as a line, from the points KiCad keeps for its kind.

    ``kicad_backend.records.OutlineShape`` says which those are.
    """
    if kind == "polygon":
        return (*points, *points[:1])
    if kind == "circle":
        centre, on_it = points
        return _circle(centre, math.dist(centre, on_it))
    if kind == "arc":
        return _arc(*points)
    if kind == "curve":
        return tuple(
            _on_curve(points, piece / CURVE_PIECES) for piece in range(CURVE_PIECES + 1)
        )
    return tuple(points)


def _circle(centre: Point, radius: float) -> Line:
    """Return the points of a whole circle, the first one again at its end."""
    line = _around(centre, radius, 0, 360)
    return (*line[:-1], line[0])


def _around(centre: Point, radius: float, first: float, last: float) -> Line:
    """Return the points of a circle from one angle up to another, in degrees."""
    turn = next(
        (
            each
            for each in STEPS_DEG
            if radius * (1 - math.cos(math.radians(each / 2))) <= CLOSE_MM
        ),
        STEPS_DEG[-1],
    )
    steps = range(math.ceil(first / turn), math.floor(last / turn) + 1)
    angles = dict.fromkeys((first, *(step * turn for step in steps), last))
    return tuple(
        (
            centre[0] + radius * math.cos(math.radians(angle)),
            centre[1] + radius * math.sin(math.radians(angle)),
        )
        for angle in angles
    )


def _arc(start: Point, middle: Point, end: Point) -> Line:
    """Return the arc through three points, or its ends if they lie on one line.

    One that ends where it starts is a circle, with its middle across from there.
    """
    if start == end:
        centre = ((start[0] + middle[0]) / 2, (start[1] + middle[1]) / 2)
        return _circle(centre, math.dist(centre, start))
    (ax, ay), (bx, by) = (
        (point[0] - start[0], point[1] - start[1]) for point in (middle, end)
    )
    across = 2 * (ax * by - ay * bx)
    if abs(across) < 1e-9:
        return start, middle, end
    a, b = ax * ax + ay * ay, bx * bx + by * by
    x, y = (by * a - ay * b) / across, (ax * b - bx * a) / across
    centre = (start[0] + x, start[1] + y)
    # The middle lies to one side of the line between the ends: the arc goes round
    # from its start to its end with growing angles, or the other way.
    ends = (start, end) if across > 0 else (end, start)
    first, last = (
        math.degrees(math.atan2(point[1] - centre[1], point[0] - centre[0]))
        for point in ends
    )
    if last <= first:
        last += 360
    return _around(centre, math.hypot(x, y), first, last)


def _on_curve(points: Sequence[Point], at: float) -> Point:
    """Return the point of a cubic Bezier curve at a part of its way."""
    left = 1 - at
    weights = (left**3, 3 * left**2 * at, 3 * left * at**2, at**3)
    x, y = (sum(w * p[axis] for w, p in zip(weights, points)) for axis in (0, 1))
    return x, y
