"""After a PCM update in a running KiCad, the plugin asks for a restart (#956).

After the Plugin and Content Manager updates a plugin, KiCad reloads it
with LoadPluginModule from its pcbnew.py, which forgets the modules the
plugin's last load imported and imports the package again. plugin.py
imports the window only when its toolbar button runs, so KiCad keeps the
window module loaded before the update, and the new plugin.py would open
the old window. KiCad doesn't reload a PCB editor started on its own at
all, and there the old plugin.py would open the new window. KiCad also
reloads plugins whenever the Footprint Editor opens, when nothing has
changed. A window open across such a reload keeps working: while loading,
the plugin imports nothing it shares with the window, so the reload
replaces none of it, and the instance the reload registers runs the
window's edits.
"""

from collections.abc import Callable, Iterator
import importlib
from pathlib import Path
import shutil
import sys
from types import SimpleNamespace
from typing import Any

import pytest

from tests.wx_harness import module, temporary_modules, wx_stubs

ROOT = Path(__file__).resolve().parents[1]
NAME = "_plugin_reload_test"

# The real stamp, as mainwindow.py records it; builds before #956 have none.
_STAMP = """
from .core.plugin_version import plugin_version

LOADED_VERSION = plugin_version()
"""

_WINDOW = """
{stamp}

# Bound to the backend loaded first, as the real window's imports are.
from . import kicad_backend

OPENED = []


class JLCPCBTools:
    def __init__(self, parent, commit, **kwargs):
        self.commit = commit
        OPENED.append(self)

    def Center(self):
        pass

    def Show(self):
        pass
"""


def _install(plugins: Path, version: str, *, stamped: bool = True) -> None:
    """Replace the plugin with one version of it, as the PCM's update does."""
    package = plugins / NAME
    shutil.rmtree(package, ignore_errors=True)
    package.mkdir()
    for name in ("__init__.py", "plugin.py", "plugin_run.py"):
        shutil.copy(ROOT / name, package / name)
    (package / "core").mkdir()
    shutil.copy(ROOT / "core" / "plugin_version.py", package / "core")
    shutil.copytree(
        ROOT / "kicad_backend",
        package / "kicad_backend",
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    (package / "VERSION").write_text(f"{version}\n", encoding="utf-8")
    window = _WINDOW.format(stamp=_STAMP if stamped else "")
    (package / "mainwindow.py").write_text(window, encoding="utf-8")
    importlib.invalidate_caches()


class _KiCad:
    """A running KiCad: its plugin loader, its registered actions, its messages."""

    def __init__(
        self, plugins: Path, load: Callable[[], None], registered: list[Any]
    ) -> None:
        self.plugins = plugins
        self.load = load
        self.registered = registered
        self.messages: list[str] = []
        self.board = SimpleNamespace(
            GetFileName=lambda: str(plugins / "reload.kicad_pcb")
        )
        self.running = False
        self.version = "10.0"

    def press_button(self) -> None:
        """Run the action the latest load registered, as the toolbar does.

        KiCad runs it inside its action wrapper, which records the board for
        undo first and marks it modified afterwards.
        """
        self.running = True
        try:
            self.registered[-1].Run()
        finally:
            self.running = False

    def editor(self) -> Any:
        """Return the PCB editor frame, whose menu holds the plugin's one command.

        KiCad's reload action rebuilds the menu, so the command runs the
        action the latest load registered. The Reload button in Preferences
        doesn't until the dialog closes with OK, and until then KiCad runs
        nothing for the command.
        """
        command = SimpleNamespace(
            GetSubMenu=lambda: None,
            GetItemLabelText=lambda: "JLCPCB Tools",
            GetId=lambda: 71,
        )
        menu = SimpleNamespace(GetMenuItems=lambda: [command])

        def process_event(event: Any) -> bool:
            self.press_button()
            return True

        return SimpleNamespace(
            IsBeingDeleted=lambda: False,
            IsEnabled=lambda: True,
            GetMenuBar=lambda: SimpleNamespace(GetMenus=lambda: [(menu, "Tools")]),
            GetEventHandler=lambda: SimpleNamespace(ProcessEvent=process_event),
        )

    def opened(self) -> list[Any]:
        """Return the windows the loaded window module has opened."""
        return sys.modules[NAME + ".mainwindow"].OPENED


def _replica(plugins: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_KiCad]:
    """KiCad's LoadPluginModule, reduced to what it does to sys.modules.

    KiCad 7 to 10 share this code in their pcbnew.py. Doubles stand in
    for pcbnew and wx.
    """
    registered: list[Any] = []
    dependencies: dict[str, list[str]] = {}

    class ActionPlugin:
        def __init__(self) -> None:
            self.defaults()

        def defaults(self) -> None:
            """Let the real plugin's defaults override run."""

        def register(self) -> None:
            registered.append(self)

    def load() -> None:
        before = set(sys.modules)
        if NAME in dependencies:
            for dependency in dependencies[NAME]:
                sys.modules.pop(dependency, None)
            before = set(sys.modules)
        importlib.import_module(NAME)
        added = set(sys.modules) - before
        dependencies[NAME] = [name for name in added if name.startswith(NAME)]

    kicad = _KiCad(plugins, load, registered)
    doubles = {
        "pcbnew": module(
            "pcbnew",
            ActionPlugin=ActionPlugin,
            GetMajorMinorVersion=lambda: kicad.version,
            GetBoard=lambda: kicad.board,
            IsActionRunning=lambda: kicad.running,
        ),
        **wx_stubs(
            submodules=(),
            MessageBox=lambda message, *_args: kicad.messages.append(message),
            GetTopLevelWindows=lambda: [kicad.editor()],
            EVT_MENU=SimpleNamespace(typeId=10019),
            CommandEvent=lambda event_type, item_id: SimpleNamespace(
                event_type=event_type, item_id=item_id
            ),
        ),
    }
    with temporary_modules(doubles):
        yield kicad


def _kicad(plugins: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_KiCad]:
    """KiCad's own LoadPluginModule, with its registry kept to this test."""
    pcbnew = pytest.importorskip("pcbnew", reason="KiCad pcbnew is unavailable")
    wx = pytest.importorskip("wx", reason="KiCad's wxPython is unavailable")
    registered: list[Any] = []
    monkeypatch.setattr(pcbnew, "KICAD_PLUGINS", {})
    # KiCad's own list of action plugins is not readable from Python.
    monkeypatch.setattr(
        pcbnew.PYTHON_ACTION_PLUGINS, "register_action", registered.append
    )

    def load() -> None:
        monkeypatch.setattr(pcbnew, "NOT_LOADED_WIZARDS", "")
        monkeypatch.setattr(pcbnew, "FULL_BACK_TRACE", "")
        pcbnew.LoadPluginModule(str(plugins), NAME, NAME)
        assert pcbnew.FULL_BACK_TRACE == ""

    kicad = _KiCad(plugins, load, registered)
    monkeypatch.setattr(pcbnew, "GetBoard", lambda: kicad.board)
    monkeypatch.setattr(pcbnew, "GetMajorMinorVersion", lambda: kicad.version)
    monkeypatch.setattr(pcbnew, "IsActionRunning", lambda: kicad.running)
    monkeypatch.setattr(
        wx, "MessageBox", lambda message, *_args: kicad.messages.append(message)
    )
    monkeypatch.setattr(wx, "GetTopLevelWindows", lambda: [kicad.editor()])
    yield kicad


@pytest.fixture(
    params=[
        pytest.param(_replica, id="replica"),
        pytest.param(_kicad, id="kicad", marks=pytest.mark.native_kicad),
    ]
)
def kicad(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[_KiCad]:
    """Return a running KiCad whose plugins folder is empty."""
    plugins = tmp_path / "plugins"
    plugins.mkdir()
    monkeypatch.setattr(sys, "path", [str(plugins), *sys.path])
    # Each version is written in the same second, which a cached .pyc misses.
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    with temporary_modules({}, namespaces=(NAME,)):
        yield from request.param(plugins, monkeypatch)


RESTART = (
    "JLCPCB Tools new was installed while KiCad was running. Restart KiCad to use it."
)


@pytest.mark.parametrize("stamped", [True, False], ids=["stamped", "before-956"])
def test_an_update_in_a_running_kicad_asks_for_a_restart(
    kicad: _KiCad, stamped: bool
) -> None:
    """The window was opened once before the update, which loaded its module."""
    _install(kicad.plugins, "old", stamped=stamped)
    kicad.load()
    # As opening the window does; builds before #956 checked nothing.
    importlib.import_module(NAME + ".mainwindow")

    _install(kicad.plugins, "new")
    kicad.load()
    kicad.press_button()

    assert kicad.messages == [RESTART]
    assert kicad.opened() == []


def test_a_plugin_not_reloaded_after_an_update_asks_for_a_restart(
    kicad: _KiCad,
) -> None:
    """KiCad doesn't tell a PCB editor started on its own to reload plugins."""
    _install(kicad.plugins, "old")
    kicad.load()

    _install(kicad.plugins, "new")
    kicad.press_button()

    assert kicad.messages == [RESTART]
    # Importing the new window would bind it to the old plugin's modules.
    assert NAME + ".mainwindow" not in sys.modules


def test_a_plugin_not_reloaded_after_an_update_runs_an_open_windows_edit(
    kicad: _KiCad,
) -> None:
    """The window and the plugin are both the old version; only a new window waits."""
    _install(kicad.plugins, "old")
    kicad.load()
    kicad.press_button()
    window = kicad.opened()[0]

    _install(kicad.plugins, "new")
    edits: list[bool] = []
    window.commit(lambda: edits.append(kicad.running))
    kicad.press_button()

    assert edits == [True]
    assert kicad.opened() == [window]
    assert kicad.messages == [RESTART]


def test_files_changed_while_the_plugin_loads_its_code_ask_for_a_restart(
    kicad: _KiCad, monkeypatch: pytest.MonkeyPatch
) -> None:
    """plugin_run reads VERSION again as it loads, and a PCM install can land between."""
    _install(kicad.plugins, "old")
    kicad.load()
    _install(kicad.plugins, "new")
    # The plugin's own read came before the install.
    monkeypatch.setattr(sys.modules[NAME + ".plugin"], "plugin_version", lambda: "old")

    kicad.press_button()

    assert kicad.messages == [RESTART]
    assert NAME + ".mainwindow" not in sys.modules


def test_an_open_window_edits_whatever_its_own_module_read_of_version(
    kicad: _KiCad, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The window module reads VERSION as it loads too; only a new window waits."""
    _install(kicad.plugins, "same")
    kicad.load()
    kicad.press_button()
    window = kicad.opened()[0]
    # Its read came after an install.
    monkeypatch.setattr(sys.modules[NAME + ".mainwindow"], "LOADED_VERSION", "new")

    edits: list[bool] = []
    window.commit(lambda: edits.append(kicad.running))
    kicad.press_button()

    assert edits == [True]
    assert kicad.opened() == [window]
    assert len(kicad.messages) == 1


def test_an_update_after_kicad_was_refused_asks_for_a_restart(kicad: _KiCad) -> None:
    """A refused KiCad leaves plugin_run loaded without the window."""
    _install(kicad.plugins, "old")
    kicad.load()
    kicad.version = "6.0"
    kicad.press_button()
    kicad.messages.clear()
    # As if the update added support for this KiCad.
    kicad.version = "10.0"

    _install(kicad.plugins, "new")
    kicad.load()
    kicad.press_button()

    assert kicad.messages == [RESTART]
    assert NAME + ".mainwindow" not in sys.modules


def test_refreshing_plugins_after_that_restart_message_opens_the_new_window(
    kicad: _KiCad,
) -> None:
    """Refresh Plugins reloads the plugin, and the window it opens matches it."""
    _install(kicad.plugins, "old")
    kicad.load()
    _install(kicad.plugins, "new")
    kicad.press_button()
    kicad.messages.clear()

    kicad.load()
    kicad.press_button()

    assert kicad.messages == []
    assert len(kicad.opened()) == 1
    window = sys.modules[NAME + ".mainwindow"]
    assert window.kicad_backend is sys.modules[NAME + ".kicad_backend"]


def test_a_reload_without_an_update_opens_the_window(kicad: _KiCad) -> None:
    """Opening the Footprint Editor reloads every plugin from unchanged files."""
    _install(kicad.plugins, "same")
    kicad.load()
    kicad.press_button()

    kicad.load()
    kicad.press_button()

    assert kicad.messages == []
    assert len(kicad.opened()) == 2
    # The reload replaced no module the window shares with the plugin.
    window = sys.modules[NAME + ".mainwindow"]
    assert window.kicad_backend is sys.modules[NAME + ".kicad_backend"]


def test_loading_the_plugin_imports_only_its_version_check(kicad: _KiCad) -> None:
    """A reload forgets only these, so it never splits what an open window uses."""
    _install(kicad.plugins, "same")
    kicad.load()

    loaded = {name for name in sys.modules if name.split(".")[0] == NAME}

    assert loaded == {
        NAME,
        f"{NAME}.plugin",
        f"{NAME}.core",
        f"{NAME}.core.plugin_version",
    }


def test_an_open_window_edits_the_board_after_a_reload(kicad: _KiCad) -> None:
    """The menu command runs the plugin instance the reload registered."""
    _install(kicad.plugins, "same")
    kicad.load()
    kicad.press_button()
    window = kicad.opened()[0]

    kicad.load()
    edits: list[bool] = []
    window.commit(lambda: edits.append(kicad.running))

    # Run inside KiCad's action wrapper, which gives the edit its undo step.
    assert edits == [True]
    assert kicad.opened() == [window]
    assert kicad.messages == []


def test_a_window_opened_after_a_reload_knows_its_board_was_replaced(
    kicad: _KiCad,
) -> None:
    """Its edits raise the window's own BoardChanged, which trips its board lock."""
    _install(kicad.plugins, "same")
    kicad.load()
    kicad.press_button()
    kicad.load()
    kicad.press_button()
    window = kicad.opened()[-1]
    kicad.board = SimpleNamespace(
        GetFileName=lambda: str(kicad.plugins / "other.kicad_pcb")
    )

    with pytest.raises(RuntimeError) as raised:
        window.commit(lambda: None)

    backend = sys.modules[NAME + ".mainwindow"].kicad_backend
    assert isinstance(raised.value, backend.BoardChanged)
    assert backend.BoardLock().note(raised.value)


def test_an_open_windows_edit_after_an_update_asks_for_a_restart(
    kicad: _KiCad,
) -> None:
    """The new plugin doesn't run a write the old version's window queued."""
    _install(kicad.plugins, "old")
    kicad.load()
    kicad.press_button()
    window = kicad.opened()[0]

    _install(kicad.plugins, "new")
    kicad.load()
    edits: list[bool] = []
    with pytest.raises(RuntimeError, match="did not execute"):
        window.commit(lambda: edits.append(True))

    assert edits == []
    assert kicad.messages == [RESTART]


def test_the_window_module_records_the_version_it_was_loaded_from() -> None:
    """mainwindow.py records the stamp the window double above copies."""
    source = (ROOT / "mainwindow.py").read_text(encoding="utf-8").splitlines()
    for line in filter(None, _STAMP.splitlines()):
        assert line in source
