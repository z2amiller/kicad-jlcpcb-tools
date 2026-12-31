"""The board around a part in the details dialog's drawing, as KiCad's editor shows it."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
import math
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from jlcfootprint.kicad_adapter import board_part
from jlcfootprint.overlay import (
    BOARD,
    BOARD_ROLES,
    JLC,
    JLC_UNTURNED,
    LAYERS,
    OUTLINES,
    YOURS,
    Shape,
    overlay,
    reach,
)

from .jlcfootprint_detail_support import look_closer
from .jlcfootprint_fetch_support import led
from .jlcfootprint_support import recorded
from .wx_harness import load_siblings

SIZE = (800.0, 600.0)
MM = 1_000_000
ANCHOR = (100 * MM, 50 * MM)


@pytest.fixture
def backend() -> Iterator[SimpleNamespace]:
    """Load the backend's records and its in-memory board under a scoped name."""
    with load_siblings(
        "_jlcfootprint_board_view_tests",
        ("kicad_backend", "kicad_backend.records", "kicad_backend.fake"),
        {},
    ) as modules:
        yield SimpleNamespace(
            records=modules["kicad_backend.records"], fake=modules["kicad_backend.fake"]
        )


def _led(backend: SimpleNamespace, angle: float = 0.0, side: str = "top") -> Any:
    """Return an LED of the board, whose second pad is turned in its footprint."""
    turn = math.radians(angle)
    pads = []
    for number, x, function, own_turn in (("1", -0.8, "K", 0.0), ("2", 0.8, "A", 30.0)):
        at = (
            round(ANCHOR[0] + x * MM * math.cos(turn)),
            round(ANCHOR[1] - x * MM * math.sin(turn)),
        )
        pads.append(
            backend.fake.pad(
                number=number,
                position_nm=at,
                size_nm=(900_000, 1_000_000),
                orientation_deg=angle + own_turn,
                pin_function=function,
            )
        )
    return backend.fake.component(
        "D1",
        side=side,
        fields={"LCSC": "C2286"},
        footprint="LED_SMD:LED_0603_1608Metric",
        position_nm=ANCHOR,
        orientation_deg=angle,
        pads=pads,
    )


def _around(backend: SimpleNamespace, *drawn: Any, **options: Any) -> Any:
    """Return the board around the part at ``ANCHOR``, with these shapes."""
    shapes = tuple(
        backend.records.DrawnShape(
            layer,
            backend.records.OutlineShape(
                kind,
                tuple(
                    (round(ANCHOR[0] + x * MM), round(ANCHOR[1] + y * MM))
                    for x, y in points
                ),
            ),
            round(width * MM),
            is_filled,
            is_own,
        )
        for layer, kind, points, width, is_filled, is_own in drawn
    )
    known = {"position_nm": ANCHOR, "orientation_deg": 0.0, "side": "top", **options}
    return backend.records.Surroundings(shapes=shapes, **known)


def _shapes(detail: Any, role: str, layer: str, **options: Any) -> list[Shape]:
    shapes = overlay(detail, SIZE, LAYERS, **options).shapes
    return [each for each in shapes if (each.role, each.layer) == (role, layer)]


@pytest.mark.parametrize("side", ["top", "bottom"])
@pytest.mark.parametrize("angle", [0.0, 90.0, 180.0, 30.0, -45.0])
def test_your_pads_lie_where_the_board_has_them(
    backend: SimpleNamespace, tmp_path: Path, side: str, angle: float
) -> None:
    """What the check knows of them, turned as the part is, is what KiCad shows.

    JLC's pads are placed on those, so this puts them on the board as well.
    """
    fake = backend.fake.FakeBackend([_led(backend, angle, side)])
    (component,) = fake.snapshot().components
    detail = look_closer(tmp_path, board_part(component), recorded("C2286"))
    around = fake.surroundings(component.key, round(reach(detail) * MM))

    worked_out = _shapes(detail, "copper", YOURS)
    drawn = _shapes(detail, "copper", YOURS, around=around)

    assert len(worked_out) == len(drawn) == 2
    for ours, theirs in zip(worked_out, drawn):
        corners = [
            sorted((round(x, 1), round(y, 1)) for x, y in set(zip(at[::2], at[1::2])))
            for at in (ours.at, theirs.at)
        ]
        flat = [[axis for at in each for axis in at] for each in corners]
        assert flat[0] == pytest.approx(flat[1], abs=0.2)


def test_the_board_is_drawn_from_its_lowest_layer_up(
    backend: SimpleNamespace, tmp_path: Path
) -> None:
    """JLC's pads and the marks lie on all of it."""
    line = ((-1.0, 0.0), (1.0, 0.0))
    around = _around(
        backend,
        *((role, "line", line, 0.1, False, False) for role in reversed(BOARD_ROLES)),
    )
    detail = look_closer(tmp_path, led("D1"), recorded("C2286"))
    shapes = overlay(detail, SIZE, LAYERS, around=around).shapes
    roles = list(dict.fromkeys(shape.role for shape in shapes))
    assert roles == ["grid", *BOARD_ROLES, "pad", "outline", "pin1", "plus", "origin"]
    layers = [shape.layer for shape in shapes if shape.role == "pad"]
    assert layers == [JLC_UNTURNED, JLC_UNTURNED, JLC, JLC]


def test_a_shape_keeps_its_place_and_its_width(
    backend: SimpleNamespace, tmp_path: Path
) -> None:
    """Whatever it is made of, at the scale of the pads."""
    around = _around(
        backend,
        ("copper", "line", ((-1.0, 0.0), (1.0, 0.0)), 0.5, False, False),
        ("mask", "circle", ((0.5, 0.0), (0.5, 0.25)), 0.0, True, False),
        (
            "silkscreen",
            "polygon",
            ((0.0, 0.0), (1.0, 0.0), (0.0, 1.0)),
            0.0,
            True,
            True,
        ),
        ("edge", "polygon", ((0.0, 0.0), (1.0, 0.0), (0.0, 1.0)), 0.1, False, False),
    )
    detail = look_closer(tmp_path, led("D1"), recorded("C2286"))
    ((track,), (via,), (filled,), (edge,)) = (
        _shapes(detail, role, layer, around=around)
        for role, layer in (
            ("copper", BOARD),
            ("mask", BOARD),
            ("silkscreen", YOURS),
            ("edge", BOARD),
        )
    )
    x1, y1, x2, y2 = track.at
    scale = (x2 - x1) / 2
    middle = ((x1 + x2) / 2, y1)
    assert y1 == y2
    assert (track.kind, track.width) == ("line", pytest.approx(0.5 * scale))
    assert track.is_filled is False
    assert (via.kind, via.is_filled) == ("circle", True)
    assert via.at == pytest.approx((middle[0] + 0.5 * scale, middle[1], 0.25 * scale))
    corners = (0.0, 0.0, 1.0, 0.0, 0.0, 1.0, 0.0, 0.0)
    expected = [middle[at % 2] + scale * axis for at, axis in enumerate(corners)]
    for shape, kind, is_filled in ((filled, "area", True), (edge, "line", False)):
        assert shape.at == pytest.approx(expected)
        assert (shape.kind, shape.is_filled) == (kind, is_filled)
    # The LED's own pads are where they were without the board.
    (origin,) = _shapes(detail, "origin", YOURS, around=around)
    assert origin.at[4:6] == pytest.approx(middle)


def test_a_bent_track_stays_a_line(backend: SimpleNamespace, tmp_path: Path) -> None:
    """In pieces that are close to its arc, here the upper half of a circle."""
    bend = ((-1.0, 0.0), (0.0, -1.0), (1.0, 0.0))
    around = _around(backend, ("copper", "arc", bend, 0.2, False, False))
    detail = look_closer(tmp_path, led("D1"), recorded("C2286"))
    (track,) = _shapes(detail, "copper", BOARD, around=around)
    points = list(zip(track.at[::2], track.at[1::2]))
    (left, middle), (right, _) = points[0], points[-1]
    radius = (right - left) / 2
    assert (track.kind, track.is_filled) == ("line", False)
    assert track.width == pytest.approx(0.2 * radius)
    assert min(y for _, y in points) == pytest.approx(middle - radius)
    centre = ((left + right) / 2, middle)
    for point in points:
        assert math.dist(point, centre) == pytest.approx(radius)


def test_a_part_flipped_since_the_check_is_drawn_on_its_side(
    backend: SimpleNamespace, tmp_path: Path
) -> None:
    """The board says where it is now, so JLC's pads are mirrored with it."""
    detail = look_closer(tmp_path, led("D1"), recorded("C2286"))
    top, bottom = (
        [
            pad.at
            for pad in _shapes(detail, "pad", JLC, around=_around(backend, side=side))
        ]
        for side in ("top", "bottom")
    )
    assert top != bottom
    middle = SIZE[1] / 2
    flipped = [
        tuple(2 * middle - axis if at % 2 else axis for at, axis in enumerate(pad))
        for pad in top
    ]
    for pad, expected in zip(bottom, flipped):
        assert pad == pytest.approx(expected)


def test_the_part_can_be_seen_alone_in_the_same_place(
    backend: SimpleNamespace, tmp_path: Path
) -> None:
    """Switching the board off takes what is not the footprint's, and moves nothing."""
    line = ((-1.0, 0.0), (1.0, 0.0))
    around = _around(
        backend,
        *(
            (role, "line", line, 0.1, False, is_own)
            for role in ("copper", "fabrication", "courtyard")
            for is_own in (False, True)
        ),
    )
    detail = look_closer(tmp_path, led("D1"), recorded("C2286"))
    everything = overlay(detail, SIZE, LAYERS, around=around).shapes
    for hidden, gone in (
        (BOARD, [(role, BOARD) for role in ("copper", "fabrication", "courtyard")]),
        (OUTLINES, [("fabrication", YOURS), ("outline", JLC)]),
        (
            YOURS,
            [
                (role, YOURS)
                for role in ("copper", "courtyard", "pin1", "plus", "origin")
            ],
        ),
    ):
        shown = [layer for layer in LAYERS if layer != hidden]
        some = overlay(detail, SIZE, shown, around=around).shapes
        assert some == [
            each for each in everything if (each.role, each.layer) not in gone
        ]


def test_what_is_off_the_canvas_is_left_out(
    backend: SimpleNamespace, tmp_path: Path
) -> None:
    """A wide line can still be seen from beyond the edge, and a pour from all around."""
    far = 1_000.0
    corners = ((-far, -far), (far, -far), (far, far), (-far, far))
    around = _around(
        backend,
        ("copper", "line", ((far, 0.0), (far + 1, 0.0)), 0.2, False, False),
        ("copper", "circle", ((0.0, -far), (0.0, 1 - far)), 0.0, True, False),
        ("mask", "line", ((far, 0.0), (far + 1, 0.0)), 2 * far, False, False),
        ("mask", "circle", ((0.0, -far), (0.0, 0.0)), 0.0, True, False),
        ("silkscreen", "polygon", corners, 0.0, True, False),
    )
    detail = look_closer(tmp_path, led("D1"), recorded("C2286"))
    assert _shapes(detail, "copper", BOARD, around=around) == []
    assert len(_shapes(detail, "mask", BOARD, around=around)) == 2
    assert len(_shapes(detail, "silkscreen", BOARD, around=around)) == 1


def test_a_part_turned_since_it_was_read_is_drawn_as_the_board_has_it(
    backend: SimpleNamespace, tmp_path: Path
) -> None:
    """Its pads come from the board, so JLC's have to follow them."""
    detail = look_closer(tmp_path, led("D1"), recorded("C2286"))
    turned = replace(detail, part=replace(detail.part, placed_rotation=90.0))
    beneath = replace(detail, part=replace(detail.part, is_bottom=True))
    for moved, options in (
        (turned, {"orientation_deg": 90.0}),
        (beneath, {"side": "bottom"}),
    ):
        around = _around(backend, **options)
        pads = [each.at for each in _shapes(detail, "pad", JLC, around=around)]
        assert pads == [each.at for each in _shapes(moved, "pad", JLC, around=around)]
        assert pads != [each.at for each in _shapes(detail, "pad", JLC)]


@pytest.mark.parametrize("size", [(900.0, 300.0), (400.0, 400.0), (300.0, 900.0)])
def test_the_board_fills_the_canvas(tmp_path: Path, size: tuple[float, float]) -> None:
    """As far as ``reach`` goes from the pads, which the editor's box is around."""
    for angle in (0.0, 90.0):
        part = replace(led("D1"), placed_rotation=angle)
        detail = look_closer(tmp_path, part, recorded("C2286"))
        shapes = overlay(detail, size, LAYERS).shapes
        lands = [shape.at for shape in shapes if shape.role == "copper"]
        assert len(lands) == 2
        # The two pads are 0.875 mm long and 1.575 mm apart.
        across = [axis for at in lands for axis in at[int(angle == 90.0) :: 2]]
        scale = (max(across) - min(across)) / (0.875 + 1.575)
        for axis in (0, 1):
            values = [value for at in lands for value in at[axis::2]]
            assert min(values) - reach(detail) * scale <= 0
            assert max(values) + reach(detail) * scale >= size[axis]


def test_pads_of_a_free_shape_are_drawn_as_the_board_has_them(
    backend: SimpleNamespace, tmp_path: Path
) -> None:
    """Without the board they are boxes, which the legend warns of."""
    part = led("D1")
    free = tuple(pad._replace(shape="custom") for pad in part.pads)
    detail = look_closer(tmp_path, replace(part, pads=free), recorded("C2286"))
    assert "free shape" in overlay(detail, SIZE).legend
    assert "free shape" not in overlay(detail, SIZE, around=_around(backend)).legend
