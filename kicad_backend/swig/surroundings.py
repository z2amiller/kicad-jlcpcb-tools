"""Read what the board has around one of its footprints, on the footprint's side.

Lines keep their points and their width, which every KiCad gives alike. Pads and
copper pours come as the polygons KiCad makes of them.
"""

from collections.abc import Iterator
import math
from typing import Any, Optional

from ..records import DrawnShape, OutlineShape, Surroundings, footprint_keys
from .board_items import collection_items, container_items
from .dialects import Dialect
from .read import box_of, drawn_shapes, outline_shapes, polygon_shapes, xy

# What the layers of a side have, by the end of KiCad's own names for them.
_SIDE_LAYERS = {
    "Cu": "copper",
    "Mask": "mask",
    "Silkscreen": "silkscreen",
    "Fab": "fabrication",
    "Courtyard": "courtyard",
}


def _circle(centre: tuple[int, int], diameter: int) -> OutlineShape:
    return OutlineShape("circle", (centre, (centre[0] + diameter // 2, centre[1])))


class _Area:
    """A box on the board (nm), and the layers that are seen from one side."""

    def __init__(
        self, board: Any, dialect: Dialect, footprint: Any, reach_nm: int
    ) -> None:
        self.dialect = dialect
        self.copper = int(footprint.GetLayer())  # its side's, F.Cu or B.Cu
        # A KiCad whose pads have a land for each copper layer is asked for this one's.
        self.on_copper = (self.copper,) if dialect.padstacks else ()
        side, other = "BF" if footprint.IsFlipped() else "FB"
        kinds = {f"{side}.{name}": kind for name, kind in _SIDE_LAYERS.items()}
        kinds["Edge.Cuts"] = "edge"
        names = {
            str(board.GetStandardLayerName(layer)): int(layer)
            for layer in board.GetEnabledLayers().Seq()
        }
        self.layers = {
            names[name]: kind for name, kind in kinds.items() if name in names
        }
        self.far_copper = names.get(f"{other}.Cu", self.copper)
        # Without its texts, which can lie anywhere.
        left, top, right, bottom = box_of(footprint, False, False)
        self.box = left - reach_nm, top - reach_nm, right + reach_nm, bottom + reach_nm

    def touches(self, item: Any) -> bool:
        """Return whether the box KiCad draws around an item touches this one."""
        left, top, right, bottom = box_of(item)
        return (
            left <= self.box[2]
            and right >= self.box[0]
            and top <= self.box[3]
            and bottom >= self.box[1]
        )

    def drawing(
        self,
        footprint: Optional[Any],
        item: Any,
        is_own: bool,  # noqa: UP045
    ) -> Iterator[DrawnShape]:
        """Read a line, arc, circle, rectangle or polygon that someone has drawn."""
        width = max(int(item.GetWidth()), 0)
        is_filled = self.dialect.is_filled(item)
        for shape in outline_shapes(footprint, item, self.dialect):
            is_area = is_filled and shape.kind in ("polygon", "circle")
            for layer, kind in self.layers.items():
                if layer == int(item.GetLayer()):
                    yield DrawnShape(kind, shape, width, is_area, is_own)
                elif kind == "mask" and item.IsOnLayer(layer):
                    # Copper that is drawn can have an opening of its own over it.
                    wider = width + 2 * int(item.GetSolderMaskExpansion())
                    yield DrawnShape(kind, shape, max(wider, 0), is_area, is_own)

    def pad(self, pad: Any, is_own: bool) -> Iterator[DrawnShape]:
        """Read a pad's copper, its opening in the mask and its hole."""
        hole = xy(pad.GetDrillSize()) if pad.HasHole() else (0, 0)
        if is_own and pad.IsOnLayer(self.far_copper) and not pad.IsOnLayer(self.copper):
            on_copper = (self.far_copper,) if self.on_copper else ()
            for shape in polygon_shapes(pad.GetEffectivePolygon(*on_copper)):
                yield DrawnShape("far copper", shape, 0, True, is_own)
        for layer, kind in self.layers.items():
            if kind not in ("copper", "mask") or not pad.IsOnLayer(layer):
                continue
            # A bare hole has a land of its own size, and a pad can have a ring only
            # on the layers where something is connected.
            if kind == "copper" and not pad.FlashLayer(layer):
                continue
            land = pad.GetEffectivePolygon(*self.on_copper)
            if kind == "mask":
                margin = int(
                    pad.GetSolderMaskExpansion(*((layer,) if self.on_copper else ()))
                )
                if margin:
                    land = self.dialect.grown(land, margin)
            for shape in polygon_shapes(land):
                yield DrawnShape(kind, shape, 0, True, is_own)
        if any(hole):
            yield self._hole(pad, hole, is_own)

    def _hole(self, pad: Any, size: tuple[int, int], is_own: bool) -> DrawnShape:
        """Read the hole of a pad. An oblong one is a line as wide as the tool."""
        (x, y), (across, along) = xy(pad.GetPosition()), size
        if across == along:
            return DrawnShape("hole", _circle((x, y), across), 0, True, is_own)
        turn = float(pad.GetOrientation().AsRadians())
        if along > across:
            turn += math.pi / 2
        reach = abs(across - along) / 2
        right, down = reach * math.cos(turn), -reach * math.sin(turn)
        ends = (
            (round(x - right), round(y - down)),
            (round(x + right), round(y + down)),
        )
        line = OutlineShape("line", ends)
        return DrawnShape("hole", line, min(size), False, is_own)

    def track(self, item: Any) -> Iterator[DrawnShape]:
        """Read a track, straight or bent, or a via with its hole."""
        kind = str(item.GetClass())
        if kind == "PCB_VIA":
            centre = xy(item.GetPosition())
            sizes = {"hole": int(item.GetDrillValue())}
            if item.FlashLayer(self.copper):
                sizes["copper"] = int(item.GetWidth(*self.on_copper))
            for layer, diameter in sizes.items():
                yield DrawnShape(layer, _circle(centre, diameter), 0, True, False)
            return
        points = [xy(item.GetStart()), xy(item.GetEnd())]
        if kind == "PCB_ARC":
            points.insert(1, xy(item.GetMid()))
        shape = OutlineShape("arc" if kind == "PCB_ARC" else "line", tuple(points))
        yield DrawnShape("copper", shape, int(item.GetWidth()), False, False)

    def pour(self, zone: Any, is_own: bool) -> Iterator[DrawnShape]:
        """Read what a filled zone has on these layers, as far as the box goes."""
        for layer, kind in self.layers.items():
            # Asking for a layer the zone was not filled on ends KiCad.
            if not zone.IsOnLayer(layer) or not zone.HasFilledPolysForLayer(layer):
                continue
            filled = self.dialect.within(zone.GetFilledPolysList(layer), self.box)
            for shape in polygon_shapes(filled):
                yield DrawnShape(kind, shape, 0, True, is_own)

    def footprint(self, footprint: Any, is_own: bool) -> Iterator[DrawnShape]:
        """Read a footprint's drawings, pads and zones."""
        shape_class = self.dialect.footprint_shape_class
        for item in drawn_shapes(footprint, self.layers, shape_class):
            if self.touches(item):
                yield from self.drawing(footprint, item, is_own)
        for pad in footprint.Pads():
            if self.touches(pad):
                yield from self.pad(pad, is_own)
        for zone in container_items(footprint.Zones()):
            yield from self.pour(zone, is_own)

    def board(self, board: Any) -> Iterator[DrawnShape]:
        """Read what is on the board itself."""
        for zone in collection_items(board, "Zones"):
            if self.touches(zone):
                yield from self.pour(zone, False)
        for item in collection_items(board, "GetTracks"):
            if item.IsOnLayer(self.copper) and self.touches(item):
                yield from self.track(item)
        for item in collection_items(board, "GetDrawings"):
            if (
                str(item.GetClass()) == "PCB_SHAPE"
                and int(item.GetLayer()) in self.layers
                and self.touches(item)
            ):
                yield from self.drawing(None, item, False)


def read_surroundings(
    board: Any, dialect: Dialect, key: str, reach_nm: int
) -> Optional[Surroundings]:  # noqa: UP045
    """Read what ``BoardBackend.surroundings`` describes, None without the footprint."""
    footprints = list(board.GetFootprints())
    keys = footprint_keys(str(each.m_Uuid.AsString()) for each in footprints)
    by_key = dict(zip(keys, footprints))
    wanted = by_key.get(key)
    if wanted is None:
        return None
    area = _Area(board, dialect, wanted, reach_nm)
    shapes = list(area.board(board))
    for each, footprint in by_key.items():
        if each == key or area.touches(footprint):
            shapes.extend(area.footprint(footprint, each == key))
    return Surroundings(
        xy(wanted.GetPosition()),
        float(wanted.GetOrientation().AsDegrees()),
        "bottom" if wanted.IsFlipped() else "top",
        tuple(shapes),
    )
