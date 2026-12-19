"""Contains the Action Plugin."""

import os
import sys

import pcbnew  # pylint: disable=import-error
import wx

from .core.plugin_version import plugin_version

# Read when KiCad loads the plugin, which it does again after a PCM update.
VERSION = plugin_version()


class JLCPCBPlugin(pcbnew.ActionPlugin):
    """JLCPCBPlugin instance of ActionPlugin.

    KiCad registers a new instance each time it reloads its plugins, and
    forgets the modules the last load imported. So this module imports only
    its version check while loading, and Run() imports the rest, which every
    later instance then shares; plugin_run.py says why.
    """

    def defaults(self) -> None:
        """Define defaults."""
        # pylint: disable=attribute-defined-outside-init
        self.name = "JLCPCB Tools"
        self.category = "Fabrication data generation"
        self.description = (
            "Generate JLCPCB-compatible Gerber, Excellon, BOM and CPL files"
        )
        self.show_toolbar_button = True
        path, _ = os.path.split(os.path.abspath(__file__))
        self.icon_file_name = os.path.join(path, "jlcpcb-icon.png")

    def Run(self) -> None:
        """Open the modeless window or execute one native menu-dispatched edit."""
        # After a PCM update in a running KiCad, the files, the plugin and the
        # modules an earlier Run() imported can be from different versions.
        # KiCad's reload keeps those modules, and a PCB editor started on its
        # own doesn't reload the plugin at all. Using kept modules of another
        # version, or importing new files into old ones, would bind two
        # versions' code, so check first. Builds before plugin_run.py kept
        # only the window.
        run = sys.modules.get(f"{__package__}.plugin_run")
        window = sys.modules.get(f"{__package__}.mainwindow")
        # A write an open window queued runs in that window's code; this calls
        # only plugin_run, so plugin_run alone must be this version.
        if (
            run is not None
            and getattr(run, "LOADED_VERSION", None) == VERSION
            and run.run_pending(self.name)
        ):
            return
        installed = plugin_version()
        if installed == VERSION and all(
            getattr(module, "LOADED_VERSION", None) == VERSION
            for module in (run, window)
            if module is not None
        ):
            from . import plugin_run  # noqa: PLC0415

            # plugin_run reads VERSION again when it first loads, and an
            # update can land in between.
            if plugin_run.LOADED_VERSION == VERSION:
                plugin_run.open_window(pcbnew, self.name)
                return
            installed = plugin_run.LOADED_VERSION
        wx.MessageBox(
            f"JLCPCB Tools {installed} was installed while KiCad was running. "
            "Restart KiCad to use it.",
            "JLCPCB Tools",
            wx.OK | wx.ICON_INFORMATION,
        )
