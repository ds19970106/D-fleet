"""Fast Herdr Unix-socket client and CLI control wrapper."""

from __future__ import annotations

from pathlib import Path
import json
import os
import re
import socket
import subprocess
import sys
import time
from typing import Any


class HerdrError(RuntimeError):
    """Raised when a Herdr command or socket RPC fails."""


def default_socket_path() -> Path:
    env_sock = os.environ.get("HERDR_SOCKET_PATH")
    if env_sock:
        return Path(env_sock)
    return Path.home() / ".config" / "herdr" / "herdr.sock"


def snapshot_via_socket(socket_path: Path | None = None, timeout: float = 0.8) -> dict[str, Any] | None:
    """Read live session snapshot directly from Herdr's Unix socket (<10ms)."""
    sock_path = socket_path or default_socket_path()
    if not sock_path.exists():
        return None
    req = {
        "id": f"fleet:{int(time.time() * 1000)}",
        "method": "api.snapshot",
        "params": {},
    }
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(timeout)
            client.connect(str(sock_path))
            client.sendall((json.dumps(req) + "\n").encode("utf-8"))
            chunks: list[bytes] = []
            while True:
                data = client.recv(65536)
                if not data:
                    break
                chunks.append(data)
                if b"\n" in data:
                    break
        raw = b"".join(chunks).decode("utf-8").splitlines()[0]
        parsed = json.loads(raw)
        if "result" in parsed and isinstance(parsed["result"], dict):
            snap = parsed["result"].get("snapshot")
            if isinstance(snap, dict):
                return snap
    except Exception:
        return None
    return None


class HerdrClient:
    """Thin wrapper over Herdr CLI + fast Unix socket snapshot."""

    def __init__(self, binary: str = "herdr", socket_path: Path | None = None):
        self.binary = binary
        self.socket_path = socket_path or default_socket_path()

    def _run(self, args: list[str], *, check: bool = True, timeout: float = 60.0) -> dict[str, Any]:
        cmd = [self.binary, *args]
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        stdout = (proc.stdout or "").strip()
        stderr = (proc.stderr or "").strip()
        if proc.returncode != 0:
            if check:
                raise HerdrError(f"herdr {' '.join(args)} failed ({proc.returncode}): {stderr or stdout}")
            return {"error": stderr or stdout, "returncode": proc.returncode}
        if not stdout:
            return {}
        try:
            return json.loads(stdout)
        except json.JSONDecodeError:
            return {"raw": stdout}

    def snapshot(self) -> dict[str, Any]:
        snap = snapshot_via_socket(self.socket_path)
        if snap is not None:
            return snap
        res = self._run(["api", "snapshot"], timeout=5.0)
        return (res.get("result") or {}).get("snapshot") or {}

    def workspace_create(
        self,
        *,
        cwd: Path,
        label: str,
        env: dict[str, str] | None = None,
        focus: bool = False,
    ) -> tuple[str, str, str]:
        """Create workspace and return (workspace_id, tab_id, pane_id)."""
        args = ["workspace", "create", "--cwd", str(cwd), "--label", label]
        for k, v in (env or {}).items():
            args.extend(["--env", f"{k}={v}"])
        args.append("--focus" if focus else "--no-focus")
        res = self._run(args)
        ws_id, tab_id, pane_id = _extract_location_ids(res)
        if not ws_id or not pane_id:
            snap = self.snapshot()
            for ws in snap.get("workspaces", []):
                if ws.get("label") == label:
                    ws_id = ws_id or ws.get("workspace_id", "")
            for p in snap.get("panes", []):
                if p.get("workspace_id") == ws_id:
                    tab_id = tab_id or p.get("tab_id", "")
                    pane_id = pane_id or p.get("pane_id", "")
                    break
        if not ws_id or not pane_id:
            raise HerdrError(f"Could not resolve workspace/pane IDs from response: {res}")
        return ws_id, tab_id, pane_id

    def workspace_close(self, workspace_id: str) -> None:
        self._run(["workspace", "close", workspace_id], check=False)

    def workspace_report_metadata(
        self,
        workspace_id: str,
        tokens: dict[str, str],
        *,
        source: str = "herdr-fleet",
    ) -> None:
        args = ["workspace", "report-metadata", "--source", source, workspace_id]
        for k, v in tokens.items():
            args.extend(["--token", f"{k}={v}"])
        self._run(args, check=False)

    def tab_create(
        self,
        *,
        workspace_id: str,
        cwd: Path,
        label: str,
        env: dict[str, str] | None = None,
        focus: bool = False,
    ) -> tuple[str, str]:
        """Create tab in workspace and return (tab_id, pane_id)."""
        args = [
            "tab",
            "create",
            "--workspace",
            workspace_id,
            "--cwd",
            str(cwd),
            "--label",
            label,
        ]
        for k, v in (env or {}).items():
            args.extend(["--env", f"{k}={v}"])
        args.append("--focus" if focus else "--no-focus")
        res = self._run(args)
        _, tab_id, pane_id = _extract_location_ids(res)
        if not tab_id or not pane_id:
            snap = self.snapshot()
            for t in reversed(snap.get("tabs", [])):
                if t.get("workspace_id") == workspace_id and t.get("label") == label:
                    tab_id = tab_id or t.get("tab_id", "")
                    break
            for p in snap.get("panes", []):
                if p.get("tab_id") == tab_id:
                    pane_id = pane_id or p.get("pane_id", "")
                    break
        if not tab_id or not pane_id:
            raise HerdrError(f"Could not resolve tab/pane IDs from response: {res}")
        return tab_id, pane_id

    def tab_close(self, tab_id: str) -> None:
        self._run(["tab", "close", tab_id], check=False)

    def pane_close(self, pane_id: str) -> None:
        self._run(["pane", "close", pane_id], check=False)

    def pane_send_keys(self, pane_id: str, *keys: str) -> None:
        if not pane_id or not keys:
            return
        self._run(["pane", "send-keys", pane_id, *keys], check=False, timeout=5.0)

    def pane_read(self, pane_id: str, *, lines: int = 30, timeout: float = 2.0) -> str:
        """Read recent plain-text terminal output from a pane (best-effort, never raises)."""
        if not pane_id:
            return ""
        try:
            proc = subprocess.run(
                [self.binary, "pane", "read", pane_id, "--lines", str(lines)],
                capture_output=True,
                text=True,
                timeout=timeout,
            )
            if proc.returncode != 0:
                return ""
            return proc.stdout or ""
        except Exception:
            return ""

    def pane_report_metadata(
        self,
        pane_id: str,
        *,
        tokens: dict[str, str] | None = None,
        title: str | None = None,
        display_agent: str | None = None,
        source: str = "herdr-fleet",
    ) -> None:
        args = ["pane", "report-metadata", "--source", source, pane_id]
        if title:
            args.extend(["--title", title])
        if display_agent:
            args.extend(["--display-agent", display_agent])
        for k, v in (tokens or {}).items():
            args.extend(["--token", f"{k}={v}"])
        self._run(args, check=False)

    def agent_start(
        self,
        *,
        name: str,
        kind: str,
        pane_id: str,
        agent_args: list[str] | None = None,
        timeout_ms: int = 60000,
    ) -> dict[str, Any]:
        args = [
            "agent",
            "start",
            name,
            "--kind",
            kind,
            "--pane",
            pane_id,
            "--timeout",
            str(timeout_ms),
        ]
        if agent_args:
            args.append("--")
            args.extend(agent_args)
        return self._run(args, timeout=(timeout_ms / 1000.0) + 15.0)

    def agent_prompt(self, target: str, text: str) -> dict[str, Any]:
        return self._run(["agent", "prompt", target, text], timeout=30.0)

    def agent_focus(
        self,
        target: str,
        *,
        pane_id: str = "",
        activate_app: bool = False,
    ) -> dict[str, Any]:
        """Focus an agent or pane in Herdr (with pane/tab/workspace fallback) and optionally raise its terminal app."""
        res = self._run(["agent", "focus", target], check=False, timeout=10.0)
        focused = not res.get("error")

        if not focused and pane_id and pane_id != target:
            res2 = self._run(["agent", "focus", pane_id], check=False, timeout=10.0)
            if not res2.get("error"):
                res = res2
                focused = True

        if not focused:
            # Fallback: resolve workspace/tab from live snapshot and focus them directly
            snap = self.snapshot()
            matched_ws = ""
            matched_tab = ""
            for a in snap.get("agents") or []:
                if (target and (a.get("name") == target or a.get("pane_id") == target)) or (
                    pane_id and a.get("pane_id") == pane_id
                ):
                    matched_ws = str(a.get("workspace_id") or "")
                    matched_tab = str(a.get("tab_id") or "")
                    break
            if not matched_tab:
                for p in snap.get("panes") or []:
                    if (pane_id and p.get("pane_id") == pane_id) or (target and p.get("pane_id") == target):
                        matched_ws = str(p.get("workspace_id") or "")
                        matched_tab = str(p.get("tab_id") or "")
                        break
            if matched_ws:
                self._run(["workspace", "focus", matched_ws], check=False, timeout=10.0)
            if matched_tab:
                tab_res = self._run(["tab", "focus", matched_tab], check=False, timeout=10.0)
                if not tab_res.get("error"):
                    res = tab_res
                    focused = True

        if not focused:
            raise HerdrError(f"无法聚焦到终端 {target or pane_id}：{res.get('error') or '未找到活跃面板'}")

        app_name = activate_herdr_terminal_app() if activate_app else None
        return {"result": res, "activated_app": app_name}


_TERMINAL_APP_CACHE: dict[str, Any] = {"path": None, "ts": 0.0}
_TERMINAL_APP_TTL_SEC = 30.0


def detect_herdr_terminal_app() -> str | None:
    """On macOS, walk the parent process tree of the TTY-attached `herdr` client to find its `.app` bundle."""
    if sys.platform != "darwin":
        return None
    now = time.monotonic()
    cached = _TERMINAL_APP_CACHE["path"]
    if cached and (now - float(_TERMINAL_APP_CACHE["ts"])) < _TERMINAL_APP_TTL_SEC:
        return str(cached)
    try:
        out = subprocess.check_output(
            ["/bin/ps", "-eo", "pid=,ppid=,tty=,comm="],
            text=True,
            timeout=5.0,
        )
    except Exception:
        return str(cached) if cached else None

    procs: dict[int, tuple[int, str, str]] = {}
    herdr_clients: list[int] = []
    for line in out.splitlines():
        parts = line.strip().split(None, 3)
        if len(parts) < 4:
            continue
        try:
            pid = int(parts[0])
            ppid = int(parts[1])
        except ValueError:
            continue
        tty, comm = parts[2], parts[3]
        procs[pid] = (ppid, tty, comm)
        if comm.rsplit("/", 1)[-1] == "herdr" and tty not in ("??", "?"):
            herdr_clients.append(pid)

    for pid in herdr_clients:
        cur = pid
        visited: set[int] = set()
        while cur > 1 and cur not in visited:
            visited.add(cur)
            info = procs.get(cur)
            if not info:
                break
            ppid, _tty, comm = info
            m = re.search(r"^(.*?\.app)/Contents/", comm)
            if m:
                app_path = m.group(1)
                _TERMINAL_APP_CACHE["path"] = app_path
                _TERMINAL_APP_CACHE["ts"] = now
                return app_path
            cur = ppid
    return str(cached) if cached else None


def activate_herdr_terminal_app() -> str | None:
    """Bring the macOS terminal application hosting Herdr (e.g. Ghostty / iTerm2 / Terminal) to the foreground."""
    app_path = detect_herdr_terminal_app()
    if not app_path:
        return None
    try:
        proc = subprocess.run(
            ["/usr/bin/open", "-a", app_path],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5.0,
        )
        if proc.returncode == 0:
            return Path(app_path).stem
    except Exception:
        pass
    return None


def _extract_location_ids(payload: dict[str, Any]) -> tuple[str, str, str]:
    """Recursively look for workspace_id, tab_id, pane_id in Herdr JSON responses."""
    ws_id = ""
    tab_id = ""
    pane_id = ""

    def walk(obj: Any) -> None:
        nonlocal ws_id, tab_id, pane_id
        if isinstance(obj, dict):
            if not ws_id and isinstance(obj.get("workspace_id"), str):
                ws_id = obj["workspace_id"]
            if not tab_id and isinstance(obj.get("tab_id"), str):
                tab_id = obj["tab_id"]
            if not pane_id and isinstance(obj.get("pane_id"), str):
                pane_id = obj["pane_id"]
            for v in obj.values():
                walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(payload)
    return ws_id, tab_id, pane_id
