"""Open the window, or perform the board edit an open window queued.

KiCad reloads its action plugins when a PCB editor starts, whenever the
Footprint Editor opens, and on Refresh Plugins. Its loader forgets only the
modules imported while the plugin's package loaded, and registers a new
plugin instance. plugin.py imports this module from Run(), so this module and
the window, board backend and dispatcher it imports stay loaded until KiCad
exits, and every instance KiCad registers in that time shares them. A window
opened before a reload then queues its edits where the instance KiCad runs
next looks for them, and catches the errors its dispatcher raises.
"""

from functools import partial
from typing import Any

import wx

from .core.plugin_version import plugin_version
from .kicad_backend import Unsupported
from .kicad_backend.swig.commit import ActionDispatcher
from .kicad_backend.swig.dialects import select

# After a PCM update this module, and every module it imported, stays the old
# version's until KiCad restarts; plugin.py checks this before using it.
LOADED_VERSION = plugin_version()

# One per plugin, kept across KiCad's reloads.
_DISPATCHERS: dict[str, ActionDispatcher] = {}


def run_pending(name: str) -> bool:
    """Perform the write an open window queued; say whether one was queued.

    ``name`` is the plugin's. KiCad's action wrapper is open around this.
    """
    actions = _DISPATCHERS.get(name)
    return actions is not None and actions.run_pending()


def open_window(pcbnew: Any, name: str) -> None:
    """Open the modeless window for the board in the PCB editor.

    ``pcbnew`` is KiCad's module, which the plugin hands on; ``name`` is the
    plugin's, which labels its menu command.
    """
    try:
        select(pcbnew)
    except Unsupported as error:
        wx.MessageBox(str(error), "Unsupported KiCad version", wx.OK | wx.ICON_ERROR)
        return

    actions = _DISPATCHERS.get(name)
    if actions is None:
        actions = _DISPATCHERS[name] = ActionDispatcher(pcbnew, name)

    from .mainwindow import JLCPCBTools  # noqa: PLC0415

    try:
        frames = [
            frame
            for frame in wx.GetTopLevelWindows()
            if frame
            and not frame.IsBeingDeleted()
            and hasattr(frame, "GetMenuBar")
            and actions.menu_id(frame) is not None
        ]
        if len(frames) != 1:
            raise RuntimeError(
                "Unable to identify the PCB editor's JLCPCB Tools command"
            )
        context = (frames[0], actions.board_id())
        with actions.opening():
            dialog = JLCPCBTools(None, commit=partial(actions.run, context=context))
            dialog.Center()
            dialog.Show()
    except Exception as exc:
        wx.MessageBox(str(exc), "JLCPCB Tools", wx.OK | wx.ICON_ERROR)
