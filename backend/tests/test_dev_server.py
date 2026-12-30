"""A hot reload restarts the backend and leaves everything else in the terminal alone."""

import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

DEV_SERVER = Path(__file__).parents[1] / "scripts" / "dev_server.py"

# Notes the flag that tells the real app's open event streams to end.
APP = """
import os
import signal

async def app(scope, receive, send):
    for _ in ("startup", "shutdown"):
        event = (await receive())["type"]
        stopping = signal.getsignal(signal.SIGTERM).__self__.should_exit
        with open("events.txt", "a") as events:
            events.write(f"{event} {os.getpid()} {stopping}\\n")
        await send({"type": f"{event}.complete"})
"""

# Shares a terminal with the backend, like dev.ps1. Its exit code is the number of
# Ctrl+C presses that reached it before it pressed Ctrl+C itself.
LAUNCHER = """
import os
import signal
import subprocess
import sys
import time

if os.name == "nt":
    import ctypes
    # The program that runs the tests may have switched Ctrl+C off for its children.
    ctypes.windll.kernel32.SetConsoleCtrlHandler(None, False)
presses = []
signal.signal(signal.SIGINT, lambda *_: presses.append(1))
backend = subprocess.Popen([sys.executable, "-m", "scripts.dev_server", "--port", "0"])
while not os.path.exists("press-ctrl-c"):
    time.sleep(0.05)
received = len(presses)
os.kill(0, signal.CTRL_C_EVENT if os.name == "nt" else signal.SIGINT)
backend.wait()
sys.exit(received)
"""


def test_reload_restarts_only_the_backend(tmp_path):
    (tmp_path / "scripts").mkdir()
    shutil.copy(DEV_SERVER, tmp_path / "scripts")
    (tmp_path / "app").mkdir()
    (tmp_path / "app" / "__init__.py").touch()
    main = tmp_path / "app" / "main.py"
    main.write_text(APP)
    log = tmp_path / "events.txt"

    def events():
        return [tuple(line.split()) for line in log.read_text().splitlines()] if log.exists() else []

    def wait_for(count):
        deadline = time.monotonic() + 20
        while len(events()) < count:
            assert time.monotonic() < deadline, events()
            time.sleep(0.05)

    # On Windows this is a real terminal without a window. Its programs write to it, as in daily use.
    own_terminal = {"creationflags": subprocess.CREATE_NO_WINDOW} if os.name == "nt" else {"start_new_session": True}
    launcher = subprocess.Popen([sys.executable, "-c", LAUNCHER], cwd=tmp_path, **own_terminal)
    try:
        wait_for(1)
        time.sleep(1)  # The reloader starts watching files shortly after it starts the server.
        main.write_text(APP + "# changed\n")
        wait_for(3)
        time.sleep(0.5)
        assert len(events()) == 3, "The new server must keep running"
        (tmp_path / "press-ctrl-c").touch()
        assert launcher.wait(timeout=20) == 0, "The reload must not send Ctrl+C to the terminal"
    finally:
        if launcher.poll() is None:
            if os.name == "nt":
                subprocess.run(["taskkill", "/PID", str(launcher.pid), "/T", "/F"], capture_output=True)
            else:
                os.killpg(launcher.pid, signal.SIGKILL)

    old, new = events()[0][1], events()[2][1]
    assert old != new
    assert events() == [
        ("lifespan.startup", old, "False"), ("lifespan.shutdown", old, "True"),
        ("lifespan.startup", new, "False"), ("lifespan.shutdown", new, "True"),
    ]
