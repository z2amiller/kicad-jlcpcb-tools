"""What real KiCad has around a footprint: copper, mask openings, drawings and holes.

The footprints' own pads and drawings are the backend contract's. These are the board's
items, and what a pad has beside its land.
"""

from collections.abc import Iterator
import math
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from .native_kicad_support import Editor, native_bindings
from .wx_harness import load_siblings

__all__ = ["native_bindings"]

pytestmark = pytest.mark.native_kicad
MM = 1_000_000


@pytest.fixture
def scene(
    native_bindings: SimpleNamespace, tmp_path: Path
) -> Iterator[SimpleNamespace]:
    """Give a board with one footprint at (100, 100) mm, and a way to read around it."""
    pcbnew = native_bindings.pcbnew
    # KiCad 7 can't fill the zones of a board that has no project.
    board = pcbnew.NewBoard(str(tmp_path / "board.kicad_pcb"))
    footprint = pcbnew.FOOTPRINT(board)
    footprint.SetReference("U1")
    board.Add(footprint)
    footprint.SetPosition(pcbnew.VECTOR2I(100 * MM, 100 * MM))
    with load_siblings(
        "_swig_surroundings_tests", ("kicad_backend", "kicad_backend.swig"), {}
    ) as modules:
        backend = modules["kicad_backend.swig"].SwigBackend(Editor(pcbnew, board))
        (component,) = backend.snapshot().components

        def read(reach: float = 5.0) -> list[Any]:
            found = backend.surroundings(component.key, round(reach * MM))
            return list(found.shapes)

        yield SimpleNamespace(
            pcbnew=pcbnew,
            board=board,
            footprint=footprint,
            read=read,
            at=lambda x, y: pcbnew.VECTOR2I(round(x * MM), round(y * MM)),
        )


def _pad(scene: SimpleNamespace, layers: Any, attribute: int = 1) -> Any:
    """Add a 2 x 1 mm rectangle to the footprint, at its anchor."""
    pcbnew = scene.pcbnew
    pad = pcbnew.PAD(scene.footprint)
    pad.SetAttribute(attribute)
    pad.SetShape(pcbnew.PAD_SHAPE_RECT)
    pad.SetSize(scene.at(2, 1))
    pad.SetLayerSet(layers)
    pad.SetPosition(scene.at(100, 100))
    keep = getattr(pad, "SetLocalCoord", None)
    if callable(keep):  # KiCad 7 keeps the place in the footprint apart.
        keep()
    scene.footprint.Add(pad)
    return pad


def _box(shape: Any) -> tuple[float, ...]:
    """Return left, top, right and bottom of a shape's points, in mm from (100, 100)."""
    xs, ys = zip(*shape.outline.points_nm)
    return tuple(
        round(value / MM - 100, 3) for value in (min(xs), min(ys), max(xs), max(ys))
    )


def _on(shapes: list[Any], layer: str) -> list[Any]:
    return [shape for shape in shapes if shape.layer == layer]


def test_a_pad_has_an_opening_in_the_mask_as_wide_as_its_margin(
    scene: SimpleNamespace,
) -> None:
    """One wider than the pad has round corners; with a negative margin it is smaller."""
    pad = _pad(scene, scene.pcbnew.PAD.SMDMask())
    for margin, box in (
        (0.0, (-1.0, -0.5, 1.0, 0.5)),
        (0.1, (-1.1, -0.6, 1.1, 0.6)),
        (-0.1, (-0.9, -0.4, 0.9, 0.4)),
    ):
        pad.SetLocalSolderMaskMargin(round(margin * MM))
        shapes = scene.read()
        ((copper,), (mask,)) = (_on(shapes, layer) for layer in ("copper", "mask"))
        assert _box(copper) == (-1.0, -0.5, 1.0, 0.5)
        assert _box(mask) == pytest.approx(box, abs=0.006)
        assert (mask.is_filled, mask.is_own) == (True, True)
        assert (len(mask.outline.points_nm) > 4) is (margin > 0)


def test_the_footprints_pads_on_the_other_side_are_told_apart(
    scene: SimpleNamespace,
) -> None:
    """An edge connector has them. Those of its neighbours are out of sight."""
    pcbnew = scene.pcbnew
    layers = pcbnew.LSET()
    layers.AddLayer(pcbnew.B_Cu)
    layers.AddLayer(pcbnew.B_Mask)
    _pad(scene, layers)
    (land,) = scene.read()
    assert (land.layer, land.is_own) == ("far copper", True)
    assert _box(land) == (-1, -0.5, 1, 0.5)
    other = pcbnew.FOOTPRINT(scene.board)
    scene.board.Add(other)
    other.SetPosition(scene.at(100, 100))
    pad = pcbnew.PAD(other)
    pad.SetAttribute(1)
    pad.SetSize(scene.at(2, 1))
    pad.SetLayerSet(layers)
    pad.SetPosition(scene.at(100, 100))
    other.Add(pad)
    assert scene.read() == [land]


def test_a_rectangle_can_have_round_corners(scene: SimpleNamespace) -> None:
    """KiCad 10 has them, for the board's edge as well."""
    pcbnew, board = scene.pcbnew, scene.board
    edge = pcbnew.PCB_SHAPE(board)
    edge.SetShape(pcbnew.SHAPE_T_RECT)
    edge.SetStart(scene.at(98, 97))
    edge.SetEnd(scene.at(104, 101))
    edge.SetLayer(pcbnew.Edge_Cuts)
    edge.SetWidth(MM // 10)
    board.Add(edge)
    (sharp,) = scene.read()
    box = (-2.0, -3.0, 4.0, 1.0)
    assert (len(sharp.outline.points_nm), _box(sharp)) == (4, box)
    if not hasattr(edge, "SetCornerRadius"):
        return
    edge.SetCornerRadius(MM)
    (round_one,) = scene.read()
    assert _box(round_one) == box
    points = [(x / MM - 100, y / MM - 100) for x, y in round_one.outline.points_nm]
    middles = [(x, y) for x in (-1.0, 3.0) for y in (-2.0, 0.0)]
    for point in points:
        assert min(math.dist(point, middle) for middle in middles) == pytest.approx(1.0)
    # Round the rectangle once: no step is longer than a straight side.
    steps = [math.dist(*pair) for pair in zip(points, (*points[1:], points[0]))]
    assert sorted(round(step, 3) for step in steps)[-4:] == [2.0, 2.0, 4.0, 4.0]
    assert sum(steps) == pytest.approx(12 + 2 * math.pi, abs=0.01)


def test_holes_are_where_the_pad_has_them(scene: SimpleNamespace) -> None:
    """A slot is a line as wide as the tool, turned with its pad."""
    pcbnew = scene.pcbnew
    pad = _pad(scene, pcbnew.PAD.PTHMask(), attribute=0)
    pad.SetDrillSize(scene.at(0.6, 0.6))
    (hole,) = _on(scene.read(), "hole")
    assert (hole.outline.kind, hole.width_nm, hole.is_filled) == ("circle", 0, True)
    centre, on_it = hole.outline.points_nm
    assert centre == (100 * MM, 100 * MM)
    assert math.dist(centre, on_it) == 0.3 * MM

    pad.SetDrillShape(pcbnew.PAD_DRILL_SHAPE_OBLONG)
    for drill, angle, right, down in (
        ((1.4, 0.6), 0, 0.4, 0.0),
        ((0.6, 1.4), 0, 0.0, 0.4),
        # Counter-clockwise, so that the right end is the upper one.
        ((1.4, 0.6), 30, 0.4 * math.cos(math.pi / 6), -0.2),
    ):
        pad.SetDrillSize(scene.at(*drill))
        pad.SetOrientationDegrees(angle)
        (hole,) = _on(scene.read(), "hole")
        assert (hole.outline.kind, hole.width_nm) == ("line", 600_000)
        assert hole.is_filled is False
        ends = [(x / MM - 100, y / MM - 100) for x, y in sorted(hole.outline.points_nm)]
        expected = sorted([(-right, -down), (right, down)])
        assert [at for end in ends for at in end] == pytest.approx(
            [at for end in expected for at in end], abs=1e-5
        )


def test_a_bare_hole_has_no_copper(scene: SimpleNamespace) -> None:
    """KiCad gives it a land as large as the hole, and one with a ring around it shows it."""
    pcbnew = scene.pcbnew
    pad = _pad(scene, pcbnew.PAD.UnplatedHoleMask(), attribute=3)
    pad.SetShape(pcbnew.PAD_SHAPE_CIRCLE)
    pad.SetSize(scene.at(1, 1))
    layers = pad.GetLayerSet()
    layers.AddLayer(pcbnew.F_Cu)
    pad.SetLayerSet(layers)
    pad.SetDrillSize(scene.at(1, 1))
    assert {shape.layer for shape in scene.read()} == {"hole", "mask"}
    pad.SetDrillSize(scene.at(0.5, 0.5))
    assert {shape.layer for shape in scene.read()} == {"hole", "mask", "copper"}


def test_a_land_that_is_no_circle_around_its_hole_shows(scene: SimpleNamespace) -> None:
    """Whatever its size is: one beside the hole, or one with corners."""
    pcbnew = scene.pcbnew
    pad = _pad(scene, pcbnew.PAD.UnplatedHoleMask(), attribute=3)
    layers = pad.GetLayerSet()
    layers.AddLayer(pcbnew.F_Cu)
    pad.SetLayerSet(layers)
    pad.SetDrillSize(scene.at(1, 1))
    pad.SetSize(scene.at(1, 1))
    assert len(_on(scene.read(), "copper")) == 1
    pad.SetShape(pcbnew.PAD_SHAPE_CIRCLE)
    assert _on(scene.read(), "copper") == []
    pad.SetOffset(scene.at(1.5, 0))
    (land,) = _on(scene.read(), "copper")
    assert _box(land) == pytest.approx((1.0, -0.5, 2.0, 0.5), abs=0.01)


def test_a_ring_that_kicad_leaves_out_is_not_there(scene: SimpleNamespace) -> None:
    """A via or a plated pad can have it only on the layers with a connection."""
    pcbnew, board = scene.pcbnew, scene.board
    pad = _pad(scene, pcbnew.PAD.PTHMask(), attribute=0)
    pad.SetDrillSize(scene.at(0.5, 0.5))
    via = pcbnew.PCB_VIA(board)
    via.SetPosition(scene.at(103, 100))
    via.SetWidth(MM)
    via.SetDrill(MM // 2)
    board.Add(via)
    assert len(_on(scene.read(), "copper")) == 2
    for item in (pad, via):
        item.SetRemoveUnconnected(True)
        item.SetKeepStartEnd(False) if item is via else item.SetKeepTopBottom(False)
    board.BuildConnectivity()
    assert _on(scene.read(), "copper") == []
    assert len(_on(scene.read(), "hole")) == 2


def test_an_opening_around_a_ring_leaves_its_middle_covered(
    scene: SimpleNamespace,
) -> None:
    """As a microphone's port has it: the opening is wider than the ring on both sides."""
    pcbnew = scene.pcbnew
    pad = _pad(scene, pcbnew.PAD.SMDMask())
    pad.SetSize(scene.at(0.2, 0.2))
    pad.SetShape(pcbnew.PAD_SHAPE_CUSTOM)
    if hasattr(pad, "AddPrimitiveCircle"):  # KiCad 7
        pad.AddPrimitiveCircle(scene.at(0, 0), MM, MM // 5, False)
    else:
        ring = pcbnew.PCB_SHAPE(None, pcbnew.SHAPE_T_CIRCLE)
        ring.SetStart(scene.at(0, 0))
        ring.SetEnd(scene.at(1, 0))
        ring.SetWidth(MM // 5)
        ring.SetFilled(False)
        # KiCad 9 and later have the shape of a pad by its layer.
        layer = (pcbnew.F_Cu,) if hasattr(pad, "Padstack") else ()
        pad.AddPrimitiveShape(*layer, ring)
    pad.SetLocalSolderMaskMargin(MM // 20)
    ((opening,),) = (
        [each for each in _on(scene.read(), "mask") if _box(each)[2] > 0.5],
    )
    assert _box(opening) == pytest.approx((-1.15, -1.15, 1.15, 1.15), abs=0.02)
    points = opening.outline.points_nm
    twice = sum(
        x1 * y2 - x2 * y1
        for (x1, y1), (x2, y2) in zip(points, (*points[1:], points[0]))
    )
    expected = math.pi * (1.15**2 - 0.85**2)
    assert abs(twice) / 2 / MM**2 == pytest.approx(expected, rel=0.02)


def test_drawn_copper_can_have_an_opening(scene: SimpleNamespace) -> None:
    """KiCad 9 can open the mask over it, wider than the copper by a margin."""
    pcbnew, board = scene.pcbnew, scene.board
    line = pcbnew.PCB_SHAPE(board)
    line.SetShape(pcbnew.SHAPE_T_SEGMENT)
    line.SetStart(scene.at(99, 101))
    line.SetEnd(scene.at(102, 101))
    line.SetLayer(pcbnew.F_Cu)
    line.SetWidth(MM // 5)
    line.SetFilled(True)
    board.Add(line)
    (copper,) = scene.read()
    assert (copper.layer, copper.is_filled) == ("copper", False)
    if not hasattr(line, "SetHasSolderMask"):
        return
    line.SetHasSolderMask(True)
    line.SetLocalSolderMaskMargin(MM // 20)
    shapes = {each.layer: each for each in scene.read()}
    assert shapes == {
        "copper": copper,
        "mask": copper.__class__("mask", copper.outline, 300_000, False, False),
    }


def test_tracks_and_vias_on_the_side_are_read(scene: SimpleNamespace) -> None:
    """With their widths, and a via with its hole."""
    pcbnew, board = scene.pcbnew, scene.board
    for layer, y in ((pcbnew.F_Cu, 101), (pcbnew.B_Cu, 102), (pcbnew.F_Cu, 120)):
        track = pcbnew.PCB_TRACK(board)
        track.SetStart(scene.at(98, y))
        track.SetEnd(scene.at(130, y))
        track.SetWidth(MM // 4)
        track.SetLayer(layer)
        board.Add(track)
    bend = pcbnew.PCB_ARC(board)
    bend.SetStart(scene.at(99, 100))
    bend.SetMid(scene.at(100, 99))
    bend.SetEnd(scene.at(101, 100))
    bend.SetWidth(MM // 5)
    bend.SetLayer(pcbnew.F_Cu)
    board.Add(bend)
    via = pcbnew.PCB_VIA(board)
    via.SetPosition(scene.at(103, 100))
    via.SetWidth(MM)
    via.SetDrill(MM // 2)
    board.Add(via)

    copper = {
        (each.outline.kind, each.width_nm, each.is_filled): _box(each)
        for each in _on(scene.read(), "copper")
    }
    assert copper == {
        ("line", MM // 4, False): (-2.0, 1.0, 30.0, 1.0),
        ("arc", MM // 5, False): (-1.0, -1.0, 1.0, 0.0),
        ("circle", 0, True): (3.0, 0.0, 3.5, 0.0),
    }
    (hole,) = _on(scene.read(), "hole")
    assert _box(hole) == (3.0, 0.0, 3.25, 0.0)
    assert not any(shape.is_own for shape in scene.read())
    assert _on(scene.read(), "mask") == []


def test_a_pour_ends_where_the_box_does(scene: SimpleNamespace) -> None:
    """It goes around another net's pad, and one that has not been filled is left out."""
    pcbnew, board = scene.pcbnew, scene.board
    nets = [pcbnew.NETINFO_ITEM(board, name) for name in ("GND", "VCC")]
    for net in nets:
        board.Add(net)
    _pad(scene, pcbnew.PAD.SMDMask()).SetNet(nets[1])
    zone = pcbnew.ZONE(board)
    zone.SetLayer(pcbnew.F_Cu)
    zone.SetNet(nets[0])
    zone.SetIslandRemovalMode(pcbnew.ISLAND_REMOVAL_MODE_NEVER)
    outline = zone.Outline()
    outline.NewOutline()
    for x, y in ((80, 80), (120, 80), (120, 120), (80, 120)):
        outline.Append(x * MM, y * MM)
    board.Add(zone)
    assert len(_on(scene.read(), "copper")) == 1

    board.BuildConnectivity()
    assert pcbnew.ZONE_FILLER(board).Fill(board.Zones())
    own = [each for each in _on(scene.read(), "copper") if each.is_own]
    (pour,) = (each for each in _on(scene.read(), "copper") if not each.is_own)
    assert [_box(each) for each in own] == [(-1.0, -0.5, 1.0, 0.5)]
    assert (pour.outline.kind, pour.width_nm, pour.is_filled) == ("polygon", 0, True)
    left, top, right, bottom = _box(pour)
    # 5 mm around the pad, whose box KiCad may draw a little larger.
    assert (left, top) == pytest.approx((-6.0, -5.5), abs=0.1)
    assert (right, bottom) == pytest.approx((6.0, 5.5), abs=0.1)
    points = [(x / MM - 100, y / MM - 100) for x, y in pour.outline.points_nm]
    inner = [(x, y) for x, y in points if abs(x) < 3 and abs(y) < 3]
    assert inner, "the pad has clearance"
    assert all(abs(x) > 1.0 or abs(y) > 0.5 for x, y in inner)


def test_the_boards_own_drawings_are_read(scene: SimpleNamespace) -> None:
    """On the layers of the side and the edge, filled or not; a text has no shape."""
    pcbnew, board = scene.pcbnew, scene.board
    for layer, kind, is_filled in (
        (pcbnew.F_SilkS, pcbnew.SHAPE_T_CIRCLE, True),
        (pcbnew.Edge_Cuts, pcbnew.SHAPE_T_SEGMENT, False),
        (pcbnew.B_SilkS, pcbnew.SHAPE_T_SEGMENT, False),
        (pcbnew.Dwgs_User, pcbnew.SHAPE_T_SEGMENT, False),
    ):
        shape = pcbnew.PCB_SHAPE(board)
        shape.SetShape(kind)
        shape.SetStart(scene.at(100, 101))
        shape.SetEnd(scene.at(102, 101))
        shape.SetFilled(is_filled)
        shape.SetWidth(MM // 10)
        shape.SetLayer(layer)
        board.Add(shape)
    corners = [(99, 99), (101, 99), (100, 98)]
    polygon = pcbnew.PCB_SHAPE(board)
    polygon.SetShape(pcbnew.SHAPE_T_POLY)
    polygon.SetPolyPoints(pcbnew.VECTOR_VECTOR2I([scene.at(*at) for at in corners]))
    polygon.SetFilled(True)
    polygon.SetWidth(0)
    polygon.SetLayer(pcbnew.F_Cu)
    board.Add(polygon)
    text = pcbnew.PCB_TEXT(board)
    text.SetText("note")
    text.SetPosition(scene.at(100, 100))
    text.SetLayer(pcbnew.F_SilkS)
    board.Add(text)

    # The footprint's turn is not that of a polygon on the board.
    scene.footprint.SetOrientationDegrees(90)
    found = {
        each.layer: (each.outline.kind, _box(each), each.width_nm, each.is_filled)
        for each in scene.read()
    }
    assert found == {
        "silkscreen": ("circle", (0.0, 1.0, 2.0, 1.0), MM // 10, True),
        "edge": ("line", (0.0, 1.0, 2.0, 1.0), MM // 10, False),
        "copper": ("polygon", (-1.0, -2.0, 1.0, -1.0), 0, True),
    }
    assert len(scene.read()) == 3


def test_a_flipped_footprint_is_seen_with_the_back_layers(
    scene: SimpleNamespace,
) -> None:
    """Its pads and what is beside them on the back, in the board's own frame."""
    pcbnew, board = scene.pcbnew, scene.board
    pad = _pad(scene, pcbnew.PAD.SMDMask())
    pad.SetPosition(scene.at(102, 100))
    scene.footprint.SetLayerAndFlip(pcbnew.B_Cu)
    for layer in (pcbnew.F_Cu, pcbnew.B_Cu):
        track = pcbnew.PCB_TRACK(board)
        track.SetStart(scene.at(100, 100))
        track.SetEnd(scene.at(101, 100))
        track.SetWidth(int(layer == pcbnew.F_Cu) * MM + MM)
        track.SetLayer(layer)
        board.Add(track)
    copper = _on(scene.read(), "copper")
    assert [each.width_nm for each in copper if not each.is_own] == [MM]
    ((left, _top, right, _bottom),) = (_box(each) for each in copper if each.is_own)
    x = pad.GetPosition().x / MM - 100
    assert (left, right) == pytest.approx((x - 1, x + 1))
