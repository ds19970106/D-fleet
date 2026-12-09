"""Dynamic host resource admission guard for macOS (memory_pressure, disk, loadavg)."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import re
import shutil
import subprocess


@dataclass
class GuardThresholds:
    enabled: bool = True
    min_free_mem_pct: int = 15
    min_free_disk_gb: float = 20.0
    max_load_per_core: float = 3.5


@dataclass
class HostResourceSnapshot:
    free_mem_pct: int | None
    free_disk_gb: float
    load_1m: float
    cpu_count: int
    admitted: bool
    reasons: list[str]

    @property
    def load_per_core(self) -> float:
        return self.load_1m / max(1, self.cpu_count)

    def summary_line(self) -> str:
        mem = f"{self.free_mem_pct}%" if self.free_mem_pct is not None else "n/a"
        status = "OK" if self.admitted else f"THROTTLED({'; '.join(self.reasons)})"
        return (
            f"Host Guard [{status}]: "
            f"MemFree={mem} | DiskFree={self.free_disk_gb:.1f}GB | "
            f"Load={self.load_1m:.2f}/{self.cpu_count}c"
        )


_MEM_PCT_RE = re.compile(r"System-wide memory free percentage:\s*(\d+)%")


def read_macos_free_memory_pct() -> int | None:
    """Query macOS `memory_pressure` for exact free+reclaimable memory percentage."""
    try:
        proc = subprocess.run(
            ["memory_pressure"],
            capture_output=True,
            text=True,
            timeout=2.0,
        )
        m = _MEM_PCT_RE.search(proc.stdout or "")
        if m:
            return int(m.group(1))
    except Exception:
        pass
    return None


def probe_host_resources(
    thresholds: GuardThresholds,
    *,
    disk_path: Path = Path.home(),
    mem_pct_override: int | None = None,
    disk_gb_override: float | None = None,
    load_1m_override: float | None = None,
    cpu_count_override: int | None = None,
) -> HostResourceSnapshot:
    """Evaluate whether the host has enough headroom to launch another Agent."""
    free_mem_pct = mem_pct_override if mem_pct_override is not None else read_macos_free_memory_pct()
    if disk_gb_override is not None:
        free_disk_gb = disk_gb_override
    else:
        usage = shutil.disk_usage(str(disk_path))
        free_disk_gb = usage.free / (1024 ** 3)

    cpu_count = cpu_count_override if cpu_count_override is not None else (os.cpu_count() or 1)
    if load_1m_override is not None:
        load_1m = load_1m_override
    else:
        try:
            load_1m = os.getloadavg()[0]
        except OSError:
            load_1m = 0.0

    reasons: list[str] = []
    if thresholds.enabled:
        if free_mem_pct is not None and free_mem_pct < thresholds.min_free_mem_pct:
            reasons.append(f"mem_free {free_mem_pct}% < {thresholds.min_free_mem_pct}%")
        if free_disk_gb < thresholds.min_free_disk_gb:
            reasons.append(f"disk_free {free_disk_gb:.1f}GB < {thresholds.min_free_disk_gb:.0f}GB")
        if (load_1m / max(1, cpu_count)) > thresholds.max_load_per_core:
            reasons.append(
                f"load {load_1m:.1f}/{cpu_count}c > {thresholds.max_load_per_core:.1f}x"
            )

    return HostResourceSnapshot(
        free_mem_pct=free_mem_pct,
        free_disk_gb=free_disk_gb,
        load_1m=load_1m,
        cpu_count=cpu_count,
        admitted=len(reasons) == 0,
        reasons=reasons,
    )
