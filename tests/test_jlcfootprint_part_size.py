"""Tests for the size caveat: JLC's part is smaller, or larger, than the footprint is drawn for."""

from __future__ import annotations

from typing import Optional

import pytest

from jlcfootprint.geometry import Pad
from jlcfootprint.outline import Box, part_box
from jlcfootprint.records import DrawingMarks
from jlcfootprint.resolver import SHARED_CENTRE_NOTE, Verdict, resolve

from .test_jlcfootprint_resolver_beyond_pad_numbers import resolve_library


def around(width: float, height: float, x: float = 0.0, y: float = 0.0) -> Box:
    """Return a box of this size about a point."""
    return x - width / 2, y - height / 2, x + width / 2, y + height / 2


def fitted(
    yours: Optional[Box],
    theirs: Optional[Box],
    *,
    turned: bool = False,
    whole: bool = True,
) -> Verdict:
    """Return the verdict on two alike pads with these outlines, JLC's drawn a quarter turn round."""
    lying = [Pad("1", -1.0, 0.0, 1.0, 1.0), Pad("2", 1.0, 0.0, 1.0, 1.0)]
    upright = [Pad("1", 0.0, 1.0, 1.0, 1.0), Pad("2", 0.0, -1.0, 1.0, 1.0)]
    return resolve(
        lying,
        "Resistor_SMD:R_0805_2012Metric",
        "ok",
        "R0805",
        upright if turned else lying,
        [],
        marks=DrawingMarks(body_box=theirs, is_body_whole=whole),
        kicad_outline=yours,
    )


@pytest.mark.parametrize(
    ("theirs", "off"),
    [
        ((1.6, 0.8), -0.2),  # an 0603 on an 0805 footprint
        ((3.2, 1.6), 0.28),  # a 1206 on it
        ((2.0, 1.25), None),
        ((2.29, 1.43), None),
        ((2.31, 1.45), 0.16),
        ((1.71, 1.07), None),
        ((1.69, 1.05), -0.16),
        ((1.6999, 1.0625), None),  # 15 % but for the rounding
        ((2.0, 0.5), None),  # off in one direction
        ((2.2, 0.5), None),
        ((3.0, 0.8), None),  # longer and narrower
        ((1.6, 2.5), None),
    ],
)
def test_a_part_of_another_size_is_off_the_same_way_in_both_directions(
    theirs: tuple[float, float], off: Optional[float]
) -> None:
    """By more than 15 %; the direction that is closer counts, and the turn stands."""
    verdict = fitted(around(2.0, 1.25), around(*theirs))
    assert verdict.size_off == (None if off is None else pytest.approx(off, abs=1e-9))
    assert (verdict.status, verdict.rotation) == ("green", 0)
    assert ("JLC's part is" in verdict.note_text) == (off is not None)


def test_the_note_has_both_sizes_as_your_footprint_lies() -> None:
    """Where the drawings are a quarter turn apart, width is compared with height."""
    yours, note = around(2.0, 1.25), "your footprint is drawn for 2 x 1.25 mm"
    verdict = fitted(yours, around(0.8, 1.6, 5.0, 3.0), turned=True)
    assert verdict.rotation in (90, 270)
    assert verdict.notes == [f"JLC's part is 1.6 x 0.8 mm, {note}"]
    assert fitted(yours, around(1.25, 2.0), turned=True).notes == []


@pytest.mark.parametrize(
    ("yours", "theirs", "whole"),
    [
        (None, around(1.0, 0.5), True),
        (around(2.0, 1.25), None, True),
        (around(2.0, 1.25), around(1.0, 0.5), False),
        (around(2.0, 0.0), around(3.0, 1.0), True),
        (around(0.0, 1.25), around(1.0, 3.0), True),
        (around(0.0, 0.0), around(1.0, 3.0), True),
        (around(2.0, 1.25), around(1.0, 0.0), True),
    ],
)
def test_nothing_is_said_without_two_whole_outlines(
    yours: Optional[Box], theirs: Optional[Box], whole: bool
) -> None:
    """A body read in part may be larger than its box, and a line has no size."""
    verdict = fitted(yours, theirs, whole=whole)
    assert (verdict.status, verdict.size_off, verdict.notes) == ("green", None, [])


@pytest.mark.parametrize(("inset", "off"), [(0.0, None), (0.5, -0.24)])
def test_a_footprint_drawn_with_its_leads_is_not_measured(
    inset: float, off: Optional[float]
) -> None:
    """KiCad's axial resistors have their leads on the fabrication layer, JLC's only the body.

    A line that ends elsewhere than on a pad is taken for a part of the body.
    """
    pads = [Pad("1", 0.0, 0.0, 1.6, 1.6), Pad("2", 7.62, 0.0, 1.6, 1.6)]
    body = ((0.66, -1.25), (6.96, -1.25), (6.96, 1.25), (0.66, 1.25), (0.66, -1.25))
    leads = (((inset, 0.0), (0.66, 0.0)), ((7.62 - inset, 0.0), (6.96, 0.0)))
    verdict = resolve(
        pads,
        "Resistor_THT:R_Axial_DIN0207_L6.3mm_D2.5mm_P7.62mm_Horizontal",
        "ok",
        "RES-TH",
        [pad._replace(x=pad.x - 3.81) for pad in pads],
        [],
        marks=DrawingMarks(body_box=around(5.0, 1.6)),
        kicad_outline=part_box((body, *leads), pads),
    )
    assert verdict.rotation is not None
    assert verdict.size_off == (None if off is None else pytest.approx(off))


def test_a_part_round_a_shared_centre_is_measured_too() -> None:
    """A coin cell's + tabs lie either side of its - pad."""
    pads = [
        Pad("1", -5.0, 0.0, 2.0, 3.0),
        Pad("1", 5.0, 0.0, 2.0, 3.0),
        Pad("2", 0.0, 0.0, 4.0, 4.0),
    ]
    verdict = resolve(
        pads,
        "Battery:BatteryHolder_Coin",
        "ok",
        "X",
        pads,
        [],
        marks=DrawingMarks(body_box=around(8.0, 8.0)),
        kicad_outline=around(10.0, 10.0),
    )
    assert SHARED_CENTRE_NOTE in verdict.notes
    assert verdict.size_off == pytest.approx(-0.2)


def test_a_part_without_a_turn_gets_no_caveat() -> None:
    """Its note says already what is wrong with it."""
    near = [Pad("1", -1.0, 0.0, 1.0, 1.0), Pad("2", 1.0, 0.0, 1.0, 1.0)]
    far = [Pad("1", -6.0, 0.0, 1.0, 1.0), Pad("2", 6.0, 0.0, 1.0, 1.0)]
    marks = DrawingMarks(body_box=around(10.0, 5.0))
    verdict = resolve(
        near, "R_0805", "ok", "R", far, [], marks, None, around(2.0, 1.25)
    )
    assert (verdict.status, verdict.size_off) == ("red", None)


def test_a_can_on_the_pads_of_a_smaller_one_gets_both_remarks() -> None:
    """C88744 is 6.6 mm square; CP_Elec_4x5.8 is drawn for 4.3 mm, inside its courtyard."""
    outlines = {"CP_Elec_4x5.8": around(4.3, 4.3), "CP_Elec_6.3x5.9": around(6.6, 6.6)}
    small, right = (
        resolve_library("Capacitor_SMD", name, "C88744", outline=outline)
        for name, outline in outlines.items()
    )
    assert small.size_off == pytest.approx(0.53)
    assert small.notes[-2:] == [
        "fits, JLC body 0.9 mm larger than the KiCad courtyard",
        "JLC's part is 6.6 x 6.6 mm, your footprint is drawn for 4.3 x 4.3 mm",
    ]
    assert (right.size_off, right.body_excess_mm) == (None, None)
