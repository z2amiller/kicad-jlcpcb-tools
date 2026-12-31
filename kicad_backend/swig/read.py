"""Read the board open in KiCad's PCB editor into records.

The snapshot's reads of the board and its footprints are made here, and
nothing returned holds a SWIG object. What differs between KiCad majors is
read through the caller's dialect, and design variants through ``variants``. Code outside the backend still makes its
own SWIG reads for what the records do not hold yet.
"""

from collections import Counter
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from contextlib import suppress
import hashlib
from inspect import getattr_static
import math
from typing import Any, Optional

from .. import BoardChanged
from ..records import (
    BoardInfo,
    BoardLayer,
    BoardLayers,
    BoardSnapshot,
    ComponentRecord,
    ComponentState,
    CourtyardShape,
    OutlineShape,
    PadRecord,
    VariantDefinition,
    component_state,
    footprint_keys,
    footprint_revision,
)
from .dialects import Dialect
from .variants import read_definitions, read_variant_state

# FOOTPRINT_ATTR_T bits, the same in KiCad 7 to 10. KiCad 10 moved FP_DNP,
# so the dialect reads DNP instead.
_EXCLUDE_FROM_POS = 0x04
_EXCLUDE_FROM_BOM = 0x08
_CORNER_PIECES = 18  # of a rectangle's round corner
# PAD_ATTRIB values: PTH=0, SMD=1, CONN=2, NPTH=3.
_PAD_KINDS = ("pth", "smd", "conn", "npth")
# PAD_SHAPE values, the same in KiCad 7 to 10; any other reads as "".
_PAD_SHAPES = (
    "circle",
    "rect",
    "oval",
    "trapezoid",
    "roundrect",
    "chamfered_rect",
    "custom",
)
# KiCad's own names for the courtyard layers, the same in KiCad 7 to 10. Their
# IDs changed in KiCad 9 (47 and 46 before, 31 and 29 after), so the layers are
# found by name, never by number.
_COURTYARD_NAMES = frozenset({"F.Courtyard", "B.Courtyard"})
_FABRICATION_NAMES = frozenset({"F.Fab", "B.Fab"})
# SHAPE_T values, the same in KiCad 7 to 10.
_SEGMENT, _RECTANGLE, _ARC, _CIRCLE, _POLYGON, _BEZIER = range(6)


def unguarded() -> None:
    """Allow every read, for a caller whose board stays open meanwhile."""


def board_identity(board: Any, guard: Callable[[], None] = unguarded) -> str:
    """Identify an open board without keeping a native handle.

    The identity includes the native address, the board UUID and the file
    name. KiCad can return several SWIG proxies for one board. Its saved UUID
    alone cannot distinguish a board reopened in the editor, and Save As
    changes the project whose settings and output paths the plugin must use.
    Objects that are not SWIG proxies fall back to Python identity.

    ``guard`` runs before the first read and after every one, as for the
    backend's ``info``.
    """
    guard()
    if board is None:
        raise BoardChanged("The PCB editor no longer has an open board")
    pointer = board
    seen: set[int] = set()
    for _ in range(8):
        if getattr_static(pointer, "this", None) is None or id(pointer) in seen:
            break
        seen.add(id(pointer))
        pointer = pointer.this
        guard()
    address = id(board)
    if seen:
        with suppress(TypeError, ValueError):
            address = int(pointer)
    uuid = getattr(board, "m_Uuid", None)
    guard()
    uuid_text = uuid.AsString() if callable(getattr(uuid, "AsString", None)) else ""
    guard()
    filename = str(board.GetFileName())
    guard()
    parts = (address, str(uuid_text), filename)
    return hashlib.sha256(repr(parts).encode("utf-8")).hexdigest()


def _info(
    board: Any, has_variants: bool, guard: Callable[[], None] = unguarded
) -> BoardInfo:
    """Identify the open board and its file."""
    token = board_identity(board, guard)
    filename = str(board.GetFileName())
    guard()
    return BoardInfo(token, filename, has_variants)


def read_info(board: Any, dialect: Dialect, guard: Callable[[], None]) -> BoardInfo:
    """Identify the open board and its file, and say whether it has design variants."""
    guard()
    has_variants = (
        dialect.holds_variants and len(tuple(board.GetVariantNamesForUI())) > 1
    )
    return _info(board, has_variants, guard)


def _pad_shape(value: int) -> str:
    """Return a PAD_SHAPE value's name, or "" for a value this reader does not know."""
    return _PAD_SHAPES[value] if 0 <= value < len(_PAD_SHAPES) else ""


def xy(point: Any) -> tuple[int, int]:
    """Return a KiCad point's coordinates."""
    return int(point.x), int(point.y)


def box_of(item: Any, *options: bool) -> tuple[int, int, int, int]:
    """Return the left, top, right and bottom of the box KiCad draws around an item.

    ``options`` go to KiCad: a footprint's say whether its texts count, and those
    that are hidden.
    """
    box = item.GetBoundingBox(*options)
    return (
        int(box.GetLeft()),
        int(box.GetTop()),
        int(box.GetRight()),
        int(box.GetBottom()),
    )


def _pad(pad: Any, side_copper: Optional[int]) -> PadRecord:  # noqa: UP045
    """Read one pad as KiCad has it on the board.

    Where pads have padstacks, the size and shape are the land on
    ``side_copper``, the copper layer of the footprint's own side. Without a
    layer KiCad's bindings read front copper, and flipping a footprint to the
    back swaps its front and back lands, so a pad whose lands differ would
    read differently on each side. ``None`` reads a KiCad whose pads have one
    land.
    """
    if side_copper is None:
        size, shape = pad.GetSize(), pad.GetShape()
    else:
        size, shape = pad.GetSize(side_copper), pad.GetShape(side_copper)
    return PadRecord(
        _PAD_KINDS[int(pad.GetAttribute())],
        bool(pad.HasHole()),
        str(pad.GetNumber()),
        xy(pad.GetPosition()),
        xy(size),
        float(pad.GetOrientation().AsDegrees()),
        _pad_shape(int(shape)),
        str(pad.GetPinFunction()),
        bool(pad.IsOnCopperLayer()),
        box_of(pad),
    )


class _Layers:
    """Tell which of a board's layers have one of ``names``, KiCad's own.

    ``GetStandardLayerName`` gives KiCad's name, which a user's layer names
    never replace, and is asked once per layer.
    """

    def __init__(self, board: Any, names: Collection[str]) -> None:
        self._board = board
        self._names = names
        self._known: dict[int, bool] = {}

    def __contains__(self, layer: int) -> bool:
        """Return whether ``layer`` is one of them."""
        if layer not in self._known:
            name = str(self._board.GetStandardLayerName(layer))
            self._known[layer] = name in self._names
        return self._known[layer]


def board_layer(board: Any, layer: int) -> BoardLayer:
    """Name one of KiCad's layer numbers, which changed in KiCad 9."""
    return BoardLayer(
        str(board.GetStandardLayerName(layer)), str(board.GetLayerName(layer))
    )


def read_layers(board: Any) -> BoardLayers:
    """Read which layers a board has and what it calls them."""
    return BoardLayers(
        int(board.GetCopperLayerCount()),
        tuple(board_layer(board, layer) for layer in board.GetEnabledLayers().Seq()),
    )


def drawn_shapes(footprint: Any, layers: _Layers, shape_class: str) -> Iterator[Any]:
    """Yield the shapes on the footprint's ``layers``, in KiCad's order.

    The graphic items are read by index, as base items, and only those on one
    of the layers are cast to their own class. Most of a footprint's graphics
    are silkscreen and fabrication drawing, and on a detailed board casting
    every one costs more than the rest of the snapshot. Indexing also works
    where iterating does not: KiCad's ``__iter__`` for its drawings containers
    calls the ``next()`` that SWIG 4.5 removed, so a KiCad older than 10.0.7
    built with SWIG 4.5 raises on iterating them.

    Only drawn shapes count, the items whose class is ``shape_class``: a
    footprint's graphic items also hold texts, text boxes, dimensions, tables
    and barcodes, and a text on a courtyard layer bounds nothing and has no
    stroke width.
    """
    graphics = footprint.GraphicalItems()
    for index in range(len(graphics)):
        base = graphics[index]
        if int(base.GetLayer()) not in layers:
            continue
        item = base.Cast()
        if str(item.GetClass()) == shape_class:
            yield item


def _courtyard(
    footprint: Any, layers: _Layers, shape_class: str
) -> tuple[CourtyardShape, ...]:
    """Read the shapes on the footprint's courtyard layers."""
    return tuple(
        CourtyardShape(box_of(item), int(item.GetWidth()))
        for item in drawn_shapes(footprint, layers, shape_class)
    )


def polygon_shapes(polygons: Any) -> Iterator[OutlineShape]:
    """Read the corners of KiCad's polygons, which have no holes."""
    for index in range(polygons.OutlineCount()):
        corners = polygons.Outline(index)
        points = (corners.CPoint(at) for at in range(corners.PointCount()))
        if corners.PointCount():  # KiCad opens a file that has one without any
            yield OutlineShape("polygon", tuple(map(xy, points)))


def _rounded(
    corners: Sequence[tuple[int, int]], radius: int
) -> tuple[tuple[int, int], ...]:
    """Return the points of a rectangle with round corners, as straight pieces."""
    points = []
    for at, corner in enumerate(corners):
        # Unit steps along the sides, to the corner before this one and to the next.
        before, after = (
            [
                (there - here) / (math.dist(other, corner) or 1)
                for there, here in zip(other, corner)
            ]
            for other in (corners[at - 1], corners[(at + 1) % len(corners)])
        )
        for step in range(_CORNER_PIECES + 1):
            turn = math.pi / 2 * step / _CORNER_PIECES
            points.append(
                tuple(
                    round(
                        here
                        + radius * back * (1 - math.sin(turn))
                        + radius * on * (1 - math.cos(turn))
                    )
                    for here, back, on in zip(corner, before, after)
                )
            )
    return tuple(points)


def outline_shapes(
    footprint: Optional[Any],  # noqa: UP045
    item: Any,
    dialect: Dialect,
) -> Iterator[OutlineShape]:
    """Read a drawn shape's points. One of a kind KiCad adds later is left out.

    ``footprint`` is the one it is part of, None for one drawn on the board itself.
    """
    shape = int(item.GetShape())
    if shape == _POLYGON:
        yield from polygon_shapes(
            item.GetPolyShape()
            if footprint is None
            else dialect.polygons_on_board(footprint, item)
        )
        return
    start, end = xy(item.GetStart()), xy(item.GetEnd())
    if shape == _SEGMENT:
        yield OutlineShape("line", (start, end))
    elif shape == _RECTANGLE:
        # In KiCad 7 one can lie across the board's axes; later ones make it a polygon.
        corners = tuple(map(xy, item.GetRectCorners()))
        radius = dialect.corner_radius(item)
        yield OutlineShape("polygon", _rounded(corners, radius) if radius else corners)
    elif shape == _ARC:
        yield OutlineShape("arc", (start, xy(item.GetArcMid()), end))
    elif shape == _CIRCLE:
        yield OutlineShape("circle", (start, end))
    elif shape == _BEZIER:
        controls = xy(item.GetBezierC1()), xy(item.GetBezierC2())
        yield OutlineShape("curve", (start, *controls, end))


def read_outlines(
    board: Any, dialect: Dialect, keys: Collection[str]
) -> dict[str, tuple[OutlineShape, ...]]:
    """Read the fabrication layers of the footprints with these keys, by key."""
    layers = _Layers(board, _FABRICATION_NAMES)
    return {
        key: tuple(
            shape
            for item in drawn_shapes(footprint, layers, dialect.footprint_shape_class)
            for shape in outline_shapes(footprint, item, dialect)
        )
        for key, footprint in footprints_by_key(board, keys).items()
    }


def read_state(footprint: Any, dialect: Dialect) -> ComponentState:
    """Read a footprint's own fields and flags: its Default state."""
    attributes = int(footprint.GetAttributes())
    return component_state(
        dialect.fields(footprint),
        dnp=dialect.is_dnp(footprint),
        exclude_from_bom=bool(attributes & _EXCLUDE_FROM_BOM),
        exclude_from_pos=bool(attributes & _EXCLUDE_FROM_POS),
    )


def footprints_by_key(board: Any, keys: Iterable[str]) -> dict[str, Any]:
    """Return the board's footprints with these keys, by key.

    Footprints are keyed as a snapshot keys them (``footprint_keys``), in
    board order.
    """
    return {key: footprint for key, (footprint, _count) in targets(board, keys).items()}


def targets(board: Any, keys: Iterable[str]) -> dict[str, tuple[Any, int]]:
    """Return the board's footprints with these keys, by key, as edits find them.

    Each comes with how many of the board's footprints share its UUID.
    """
    wanted = set(keys)
    footprints = list(board.GetFootprints())
    uuids = [str(footprint.m_Uuid.AsString()) for footprint in footprints]
    counts = Counter(uuids)
    return {
        key: (footprint, counts[uuid])
        for key, footprint, uuid in zip(footprint_keys(uuids), footprints, uuids)
        if key in wanted
    }


def _identity(footprint: Any) -> tuple[str, str, str, str]:
    """Read a footprint's UUID, package, schematic symbol and side."""
    return (
        str(footprint.m_Uuid.AsString()),
        str(footprint.GetFPIDAsString()),
        str(footprint.GetPath().AsString()),
        "bottom" if footprint.IsFlipped() else "top",
    )


def live_revision(footprint: Any, uuid_count: int, state: ComponentState) -> str:
    """Return ``ComponentRecord.revision`` for a footprint read in this state.

    ``uuid_count`` is how many of the board's footprints share its UUID.
    """
    uuid, footprint_lib_id, schematic_path, side = _identity(footprint)
    return footprint_revision(
        uuid, uuid_count, footprint_lib_id, schematic_path, side, state
    )


def _component(
    footprint: Any,
    dialect: Dialect,
    courtyard_layers: _Layers,
    variants: tuple[str, ...],
) -> ComponentRecord:
    """Read one footprint with its Default state and its state in each of ``variants``."""
    state = read_state(footprint, dialect)
    states = {"": state}
    for name in variants:
        states[name] = read_variant_state(footprint, name, state)
    uuid, footprint_lib_id, schematic_path, side = _identity(footprint)
    # A footprint's layer is its side's copper, F.Cu or B.Cu.
    side_copper = int(footprint.GetLayer()) if dialect.padstacks else None
    return ComponentRecord(
        uuid,
        str(footprint.GetReference()),
        footprint_lib_id,
        schematic_path,
        side,
        xy(footprint.GetPosition()),
        float(footprint.GetOrientation().AsDegrees()),
        tuple(_pad(pad, side_copper) for pad in footprint.Pads()),
        _courtyard(footprint, courtyard_layers, dialect.footprint_shape_class),
        states,
    )


def read_snapshot(board: Any, dialect: Dialect) -> BoardSnapshot:
    """Read every footprint of the open board in every design variant it has.

    ``dialect`` is the running KiCad's, from ``dialects.select``. A KiCad
    without design variants has Default only.
    """
    if dialect.holds_variants:
        definitions = read_definitions(board)
        current = str(board.GetCurrentVariant())
    else:
        definitions, current = (VariantDefinition("", "Default"),), ""
    named = tuple(definition.name for definition in definitions[1:])
    layers = _Layers(board, _COURTYARD_NAMES)
    components = tuple(
        _component(footprint, dialect, layers, named)
        for footprint in board.GetFootprints()
    )
    return BoardSnapshot(
        _info(board, bool(named)),
        definitions,
        components,
        xy(board.GetDesignSettings().GetAuxOrigin()),
        current,
    )
