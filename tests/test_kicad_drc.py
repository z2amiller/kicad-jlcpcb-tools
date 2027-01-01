"""The DRC counter returns KiCad's error violations with their messages."""

from collections.abc import Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from .wx_harness import load_siblings

REPORT = """** Drc report for board.kicad_pcb **
** Created on 2026-10-10T09:00:00+0000 **

** Found 3 DRC violations **
[clearance]: Clearance violation (netclass 'Default' clearance 0.2000 mm; actual 0.1500 mm)
    Rule: netclass 'Default'; error
    @(10.0000 mm, 20.0000 mm): Track [GND] on F.Cu, length 5.0000 mm
    @(10.1500 mm, 20.0000 mm): Pad 1 [+3V3] of C3 on F.Cu
[silk_overlap]: Silkscreen overlap
    Rule: board setup constraints silk; warning
    @(12.0000 mm, 21.0000 mm): Reference field of R4 on F.Silkscreen
[courtyards_overlap]: Courtyards overlap
    Local override; error
    @(30.0000 mm, 40.0000 mm): Footprint U2
    @(31.0000 mm, 40.0000 mm): Footprint C9

** Found 0 unconnected pads **

** End of Report **
"""


@pytest.fixture
def kicad_drc() -> Iterator[ModuleType]:
    """Load the real DRC helpers as a plugin sibling."""
    with load_siblings("kicad_drc_tests", ("kicad_drc",), {}) as loaded:
        yield loaded["kicad_drc"]


def _pcbnew(report: str, written: list[Path], *, succeeds: bool = True) -> Any:
    """Write the given report text wherever KiCad is asked to write one."""
    board = SimpleNamespace(GetFileName=lambda: "board.kicad_pcb")

    def write_report(_board: Any, path: str, _units: int, _all: bool) -> bool:
        written.append(Path(path))
        Path(path).write_text(report, encoding="utf-8")
        return succeeds

    return SimpleNamespace(
        GetBoard=lambda: board, EDA_UNITS_MM=1, WriteDRCReport=write_report
    )


def test_error_violations_return_count_and_messages(
    kicad_drc: ModuleType, tmp_path: Path
) -> None:
    """Only error-severity blocks count, each with its code and message."""
    written: list[Path] = []
    counter = kicad_drc.DRCViolationCounter(_pcbnew(REPORT, written), str(tmp_path))

    assert counter.get_error_violations("board.kicad_pcb") == (
        2,
        [
            "[clearance]: Clearance violation (netclass 'Default' clearance "
            "0.2000 mm; actual 0.1500 mm)",
            "[courtyards_overlap]: Courtyards overlap",
        ],
    )
    assert written and not any(path.exists() for path in written)


def test_clean_report_returns_no_violations(
    kicad_drc: ModuleType, tmp_path: Path
) -> None:
    """A report with no violations returns a zero count and no messages."""
    report = "** Found 0 DRC violations **\n\n** End of Report **\n"
    counter = kicad_drc.DRCViolationCounter(_pcbnew(report, []), str(tmp_path))

    assert counter.get_error_violations("board.kicad_pcb") == (0, [])


def test_report_without_severities_counts_every_violation(
    kicad_drc: ModuleType, tmp_path: Path
) -> None:
    """Without per-item severity the total is returned, with no messages."""
    report = "** Found 4 DRC violations **\n\n** End of Report **\n"
    counter = kicad_drc.DRCViolationCounter(_pcbnew(report, []), str(tmp_path))

    assert counter.get_error_violations("board.kicad_pcb") == (4, [])


UNLABELLED = """** Found 3 DRC violations **
[clearance]: Clearance violation (netclass 'Default' clearance 0.2000 mm; actual 0.1500 mm)
    Rule: netclass 'Default'
    @(10.0000 mm, 20.0000 mm): Track [GND] on F.Cu, length 5.0000 mm
[silk_overlap]: Silkscreen overlap
    Rule: board setup constraints silk; warning
[hole_clearance]: Hole clearance violation
    @(30.0000 mm, 40.0000 mm): Via [GND]

** End of Report **
"""


def test_a_violation_without_a_severity_counts_as_an_error(kicad_drc, tmp_path):
    """A block KiCad gives no severity is never taken for a clean board."""
    written: list[Path] = []
    counter = kicad_drc.DRCViolationCounter(_pcbnew(UNLABELLED, written), str(tmp_path))

    assert counter.get_error_violations("board.kicad_pcb") == (
        2,
        [
            "[clearance]: Clearance violation (netclass 'Default' clearance "
            "0.2000 mm; actual 0.1500 mm)",
            "[hole_clearance]: Hole clearance violation",
        ],
    )


# An excerpt of the report KiCad 7.0.11 writes for a board with one clearance
# error: KiCad 7 writes "Severity: error" where KiCad 8 and later write "error".
KICAD7_REPORT = """** Drc report for /tmp/violation.kicad_pcb **
** Created on 2026-10-12 20:51:21 **

** Found 3 DRC violations **
[lib_footprint_issues]: The current configuration does not include the library 'UserPaths'.
    Local override; Severity: warning
    @(108.0000 mm, 108.0000 mm): Footprint R1
[clearance]: Clearance violation (netclass 'Default' clearance 0.2000 mm; actual 0.1500 mm)
    Rule: netclass 'Default'; Severity: error
    @(104.0000 mm, 126.0000 mm): Track [A] on F.Cu, length 8.0000 mm
    @(104.0000 mm, 126.3500 mm): Track [B] on F.Cu, length 8.0000 mm
[track_dangling]: Track has unconnected end
    Local override; Severity: warning
    @(104.0000 mm, 126.0000 mm): Track [A] on F.Cu, length 8.0000 mm

** Found 0 unconnected pads **

** Found 0 Footprint errors **

** End of Report **
"""


@pytest.mark.parametrize(
    "report, expected",
    [
        pytest.param(
            KICAD7_REPORT,
            (
                1,
                [
                    "[clearance]: Clearance violation (netclass 'Default' clearance "
                    "0.2000 mm; actual 0.1500 mm)"
                ],
            ),
            id="error",
        ),
        pytest.param(
            KICAD7_REPORT.replace("Severity: error", "Severity: warning"),
            (0, []),
            id="warnings-only",
        ),
    ],
)
def test_kicad7_warnings_are_not_errors(
    kicad_drc: ModuleType, tmp_path: Path, report: str, expected: Any
) -> None:
    """KiCad 7's errors count and its warnings do not, as on later KiCads."""
    counter = kicad_drc.DRCViolationCounter(_pcbnew(report, []), str(tmp_path))

    assert counter.get_error_violations("board.kicad_pcb") == expected


def test_failed_report_raises_and_removes_the_report(
    kicad_drc: ModuleType, tmp_path: Path
) -> None:
    """A KiCad failure raises instead of returning a count."""
    written: list[Path] = []
    pcbnew = _pcbnew(REPORT, written, succeeds=False)
    counter = kicad_drc.DRCViolationCounter(pcbnew, str(tmp_path))

    with pytest.raises(RuntimeError, match="WriteDRCReport returned failure"):
        counter.get_error_violations("board.kicad_pcb")
    assert written and not any(path.exists() for path in written)


class _ExcludingBoard:
    """An open board with an excluded and a plain DRC marker.

    Each marker has its exclusion comment, or None. `listed` is what the settings
    hold, which KiCad brings in line with the markers only when it records them.
    """

    def __init__(self, listed: set[str]) -> None:
        self.markers = {"clearance|1": "on purpose", "courtyards_overlap|2": None}
        self.settings = SimpleNamespace(
            m_DrcExclusions=set(listed),
            m_DrcExclusionComments=dict.fromkeys(listed, "on purpose"),
        )

    def GetFileName(self) -> str:
        return "board.kicad_pcb"

    def GetDesignSettings(self) -> Any:
        return self.settings

    def Add(self, marker: tuple[str, str]) -> None:
        self.markers.update([marker])

    def RecordDRCExclusions(self) -> None:
        """Refill the settings from the excluded markers."""
        excluded = {text: note for text, note in self.markers.items() if note}
        for saved in (
            self.settings.m_DrcExclusions,
            self.settings.m_DrcExclusionComments,
        ):
            saved.clear()
            saved.update(excluded)

    def ResolveDRCExclusions(self, create: bool) -> list[tuple[str, str]]:
        """Return a marker for each listed exclusion that has none."""
        missing = self.settings.m_DrcExclusions - set(self.markers)
        notes = self.settings.m_DrcExclusionComments
        return [(text, notes[text]) for text in sorted(missing)] * create


@pytest.mark.parametrize("outcome", ["written", "refused", "raised"])
@pytest.mark.parametrize("erases", [True, False], ids=["kicad-8-to-10.0.1", "10.0.2"])
@pytest.mark.parametrize(
    "listed",
    [{"clearance|1"}, set(), {"clearance|1", "clearance|3"}],
    ids=["in-step", "only-marked", "one-deleted"],
)
def test_drc_keeps_the_projects_exclusions(
    kicad_drc: ModuleType, listed: set[str], erases: bool, outcome: str
) -> None:
    """Excluded markers and their comments stay, and deleted ones stay deleted."""
    board = _ExcludingBoard(listed)
    if not erases:
        board.ResolveDRCExclusions = None  # Nothing was lost, so nothing to restore.

    def write_report(*_args: Any) -> bool:
        if erases:
            board.markers.clear()
            board.RecordDRCExclusions()
        if outcome == "raised":
            raise RuntimeError("DRC stopped")
        return outcome == "written"

    pcbnew = SimpleNamespace(
        GetBoard=lambda: board, EDA_UNITS_MM=1, WriteDRCReport=write_report
    )
    if outcome == "raised":
        with pytest.raises(RuntimeError, match="DRC stopped"):
            kicad_drc.run_drc(pcbnew, "board.kicad_pcb", "drc.rpt")
    else:
        written = kicad_drc.run_drc(pcbnew, "board.kicad_pcb", "drc.rpt")
        assert written is (outcome == "written")

    plain = {} if erases else {"courtyards_overlap|2": None}
    assert board.markers == {"clearance|1": "on purpose", **plain}
    assert board.settings.m_DrcExclusions == {"clearance|1"}
    assert board.settings.m_DrcExclusionComments == {"clearance|1": "on purpose"}
