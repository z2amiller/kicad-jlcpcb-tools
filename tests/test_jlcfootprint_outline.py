"""The outline of a part, as lines from the shapes that KiCad draws."""

import math

import pytest

from jlcfootprint.geometry import Pad
from jlcfootprint.outline import drawn_line, outline_box, part_box


def test_a_line_and_a_polygon_keep_their_points() -> None:
    """A polygon is closed, as KiCad does not repeat its first point."""
    corners = ((0.0, 0.0), (2.0, 0.0), (2.0, 1.0))
    assert drawn_line("line", corners[:2]) == corners[:2]
    assert drawn_line("polygon", corners) == (*corners, corners[0])


def test_a_circle_touches_its_box() -> None:
    """Whichever point on it KiCad keeps."""
    for turn in (0, 7, 90, 200):
        x, y = math.cos(math.radians(turn)), math.sin(math.radians(turn))
        line = drawn_line("circle", ((1.0, 2.0), (1.0 + 0.5 * x, 2.0 + 0.5 * y)))
        assert outline_box([line]) == pytest.approx((0.5, 1.5, 1.5, 2.5))
        assert line[0] == line[-1]


@pytest.mark.parametrize(
    ("ends", "box"),
    [
        # Over the top, and the same way round from the other end.
        ((180, 270, 360), (-1.0, -1.0, 1.0, 0.0)),
        ((360, 270, 180), (-1.0, -1.0, 1.0, 0.0)),
        # The long way round, past three of the four sides.
        ((45, 180, 315), (-1.0, -1.0, math.sqrt(0.5), 1.0)),
        ((10, 11, 12), None),
    ],
)
def test_an_arc_goes_through_its_middle(
    ends: tuple[float, float, float], box: tuple[float, float, float, float]
) -> None:
    """From its start to its end, and no further."""
    points = [
        (math.cos(math.radians(angle)), math.sin(math.radians(angle))) for angle in ends
    ]
    line = drawn_line("arc", points)
    ends_of_line = sorted((line[0], line[-1]))
    for found, end in zip(ends_of_line, sorted((points[0], points[2]))):
        assert found == pytest.approx(end)
    assert all(math.hypot(x, y) == pytest.approx(1) for x, y in line)
    if box is None:
        (x1, y1), (x2, y2) = points[0], points[2]
        box = (min(x1, x2), min(y1, y2), max(x1, x2), max(y1, y2))
    assert outline_box([line]) == pytest.approx(box)


@pytest.mark.parametrize("radius", [0.5, 5.0, 50.0, 300.0])
def test_the_pieces_stay_close_to_a_large_arc(radius: float) -> None:
    """The edge of a round board is one, and a part can sit a millimetre from it."""
    ends = [
        (radius * math.cos(math.radians(angle)), radius * math.sin(math.radians(angle)))
        for angle in (10, 55, 100)
    ]
    line = drawn_line("arc", ends)
    for (x1, y1), (x2, y2) in zip(line, line[1:]):
        assert radius - math.hypot((x1 + x2) / 2, (y1 + y2) / 2) < 0.021


def test_an_arc_that_ends_where_it_starts_is_a_circle() -> None:
    """KiCad's round diode bridge has its body drawn as one."""
    line = drawn_line("arc", ((-2.0, 2.5), (7.0, 2.5), (-2.0, 2.5)))
    assert outline_box([line]) == pytest.approx((-2.0, -2.0, 7.0, 7.0))


def test_a_closed_shape_that_touches_a_pads_middle_is_no_lead() -> None:
    """KiCad's round tantalum capacitor has a pad's middle on the edge of its body."""
    pad = Pad("2", 5.0, 0.0, 1.6, 1.6)
    circle = drawn_line("circle", ((2.5, 0.0), (5.0, 0.0)))
    square = drawn_line("polygon", ((5.0, 0.0), (5.0, 2.0), (3.0, 2.0), (3.0, 0.0)))
    lead = drawn_line("line", ((9.0, 0.0), (5.0, 0.0)))
    for body in (circle, square):
        assert part_box((body,), [pad]) == outline_box([body])
        assert part_box((body, lead), [pad]) is None


def test_an_arc_without_a_bend_is_a_line() -> None:
    """Its three points have no circle through them."""
    points = ((0.0, 0.0), (1.0, 1.0), (2.0, 2.0))
    assert drawn_line("arc", points) == points


def test_a_curve_runs_between_its_ends() -> None:
    """Its control points only pull at it."""
    line = drawn_line("curve", ((0.0, 0.0), (0.0, 1.0), (2.0, 1.0), (2.0, 0.0)))
    assert (line[0], line[-1]) == ((0.0, 0.0), (2.0, 0.0))
    assert line[len(line) // 2] == pytest.approx((1.0, 0.75))


def test_nothing_drawn_has_no_box() -> None:
    """A footprint can have an empty fabrication layer."""
    assert outline_box([]) is None
