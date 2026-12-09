import os
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest


@unittest.skipUnless(shutil.which("pwsh"), "PowerShell unavailable")
class CleanupTests(unittest.TestCase):
    def test_cleanup_skips_linked_source_tree(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        external = Path(self.enterContext(TemporaryDirectory()))
        script = shutil.copy(Path(__file__).resolve().parents[2] / "clean-local.ps1", root)
        coverage = external / "coverage.xml"
        coverage.write_text("external", encoding="utf-8")
        # Windows directory junctions work without the file-symlink privilege.
        link_type = "Junction" if os.name == "nt" else "SymbolicLink"
        subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-Command",
                        "New-Item -ItemType " + link_type + " -Path backend -Target $env:CACHE_TEST_EXTERNAL"],
                       cwd=root, env={**os.environ, "CACHE_TEST_EXTERNAL": str(external)}, check=True, timeout=30)
        subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-File", script], check=True, timeout=30)
        self.assertTrue(coverage.is_file())

    def test_cleanup_preserves_research_and_only_resets_dependencies_on_request(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        script = shutil.copy(Path(__file__).resolve().parents[2] / "clean-local.ps1", root)
        research = root / ".tmp" / "realtime-research" / "observations.jsonl"
        nested = root / "tools" / ".tmp" / "__pycache__" / "capture"
        dependency = root / "backend" / ".venv" / "__pycache__" / "installed"
        frontend_dependency = root / "frontend" / "node_modules" / "package" / "index.js"
        cache = root / "backend" / "app" / "__pycache__" / "cached.pyc"
        for path in (research, nested, dependency, frontend_dependency, cache):
            path.parent.mkdir(parents=True)
            path.write_text("fixture", encoding="utf-8")

        command = ["pwsh", "-NoProfile", "-NonInteractive", "-File", script]
        subprocess.run([*command, "-WhatIf", "-Dependencies"], check=True, timeout=30)
        self.assertTrue(cache.is_file() and dependency.is_file() and frontend_dependency.is_file())
        subprocess.run(command, check=True, timeout=30)
        self.assertFalse(cache.parent.exists())
        self.assertTrue(dependency.is_file() and frontend_dependency.is_file())
        subprocess.run([*command, "-Dependencies"], check=True, timeout=30)
        self.assertFalse(dependency.exists() or frontend_dependency.exists())
        self.assertTrue(research.is_file() and nested.is_file())
