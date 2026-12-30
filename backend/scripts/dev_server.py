"""Serve the API with hot reload, for dev-backend.ps1.

To reload on Windows, `uvicorn --reload` sends Ctrl+C to every program in the
terminal. That also stops the launcher and the frontend. This reloader asks
only its own server process to stop.
"""

from __future__ import annotations

import argparse

import uvicorn
from uvicorn._subprocess import get_subprocess, spawn
from uvicorn.supervisors import ChangeReload


class Server(uvicorn.Server):
    """A server that also stops when its reloader asks."""

    def __init__(self, config: uvicorn.Config) -> None:
        super().__init__(config)
        self.stop = spawn.Event()

    async def on_tick(self, counter: int) -> bool:
        # Ctrl+C sets this too. Open event streams end when they see it.
        self.should_exit = self.should_exit or self.stop.is_set()
        return await super().on_tick(counter)


class Reloader(ChangeReload):
    def __init__(self, server: Server) -> None:
        super().__init__(server.config, target=server.run, sockets=[server.config.bind_socket()])
        self.stop = server.stop

    def restart(self) -> None:
        self.stop.set()
        self.process.join()
        self.stop.clear()
        self.process = get_subprocess(self.config, self.target, self.sockets)
        self.process.start()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Serve the API and reload it when backend/app changes.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8001)
    args = parser.parse_args()
    config = uvicorn.Config(
        "app.main:app",
        host=args.host,
        port=args.port,
        reload=True,
        # Keep test and migration edits from interrupting polling and SSE clients.
        reload_dirs=["app"],
        timeout_graceful_shutdown=5,
    )
    Reloader(Server(config)).run()
