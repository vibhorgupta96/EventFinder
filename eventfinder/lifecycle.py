"""Mac-local launchd lifecycle wrapper for the isolated EventFinder service."""

from __future__ import annotations

import argparse
import os
import plistlib
import subprocess
from pathlib import Path

from eventfinder.config import get_file_config

LABEL = "com.eventfinder.app"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOG_DIR = Path.home() / "Library" / "Logs" / "EventFinder"
LAUNCH_AGENTS = Path.home() / "Library" / "LaunchAgents"
PLIST_PATH = LAUNCH_AGENTS / f"{LABEL}.plist"


def _venv_python() -> Path:
    return PROJECT_ROOT / ".venv" / "bin" / "python"


def _plist() -> dict:
    python = _venv_python()
    return {
        "Label": LABEL,
        "ProgramArguments": ["/usr/bin/caffeinate", "-i", str(python), "-m", "eventfinder.main"],
        "WorkingDirectory": str(PROJECT_ROOT),
        "RunAtLoad": True,
        "KeepAlive": {"SuccessfulExit": False},
        "ProcessType": "Background",
        "StandardOutPath": str(LOG_DIR / "stdout.log"),
        "StandardErrorPath": str(LOG_DIR / "stderr.log"),
        "EnvironmentVariables": {"PATH": f"{PROJECT_ROOT / '.venv' / 'bin'}:/usr/bin:/bin"},
    }


def _domain_target() -> str:
    return f"gui/{os.getuid()}/{LABEL}"


def install() -> None:
    if not _venv_python().exists():
        raise RuntimeError("Missing .venv. Run `make install` before starting EventFinder.")
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    LAUNCH_AGENTS.mkdir(parents=True, exist_ok=True)
    with PLIST_PATH.open("wb") as stream:
        plistlib.dump(_plist(), stream, sort_keys=False)
    print(f"Installed {PLIST_PATH}")


def _launchctl(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["launchctl", *args], text=True, check=check, capture_output=True)


def _loaded() -> bool:
    result = _launchctl("print", _domain_target(), check=False)
    if result.returncode == 0:
        return True
    message = (result.stderr or "").lower()
    if "could not find service" in message or "not found" in message:
        return False
    raise RuntimeError(f"Unable to inspect launch agent: {result.stderr.strip()}")


def start() -> None:
    if _loaded():
        print(f"{LABEL} is already loaded")
        return
    install()
    _launchctl("bootstrap", f"gui/{os.getuid()}", str(PLIST_PATH))
    server = get_file_config().server
    print(f"Started {LABEL}; dashboard: http://{server.host}:{server.port}")


def stop() -> None:
    if not _loaded():
        print(f"{LABEL} was not loaded")
        return
    _launchctl("bootout", _domain_target())
    print(f"Stopped {LABEL}")


def restart() -> None:
    stop()
    start()


def status() -> None:
    result = _launchctl("print", _domain_target(), check=False)
    print(result.stdout or result.stderr or f"{LABEL} is not loaded")
    print(f"Logs: {LOG_DIR}")


def logs() -> None:
    for path in (LOG_DIR / "stdout.log", LOG_DIR / "stderr.log"):
        print(f"\n== {path} ==")
        if path.exists():
            with path.open("rb") as stream:
                stream.seek(0, os.SEEK_END)
                position = stream.tell()
                chunks = []
                lines = 0
                remaining = 256 * 1024
                while position and lines <= 100 and remaining:
                    size = min(8192, position, remaining)
                    remaining -= size
                    position -= size
                    stream.seek(position)
                    chunk = stream.read(size)
                    chunks.append(chunk)
                    lines += chunk.count(b"\n")
                tail = b"".join(reversed(chunks)).decode("utf-8", errors="replace")
                if position and not remaining:
                    print("(log tail limited to 256 KiB)")
                print("".join(tail.splitlines(keepends=True)[-100:]), end="")
        else:
            print("(no log yet)")


def main() -> None:
    parser = argparse.ArgumentParser(description="EventFinder launchd lifecycle")
    parser.add_argument("command", choices=("start", "stop", "restart", "status", "logs"))
    args = parser.parse_args()
    globals()[args.command]()


if __name__ == "__main__":
    main()
