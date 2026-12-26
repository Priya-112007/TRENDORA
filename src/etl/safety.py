"""Disk-space, transaction-log, memory, and path safety checks for TRENDORA ETL."""

from __future__ import annotations

import ctypes
import logging
import shutil
from pathlib import Path

from src.etl import config as etl_config


class SafetyAbortError(RuntimeError):
    """Raised when a hard disk-space, log-space, or path safety threshold is breached."""


class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_ulong),
        ("PageFaultCount", ctypes.c_ulong),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def get_process_memory_mib() -> dict[str, float]:
    """Return current and peak Working Set RSS in MiB (Win64-safe handle types)."""
    try:
        kernel32 = ctypes.windll.kernel32
        psapi = ctypes.windll.psapi
        kernel32.GetCurrentProcess.restype = ctypes.c_void_p
        psapi.GetProcessMemoryInfo.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(_PROCESS_MEMORY_COUNTERS),
            ctypes.c_ulong,
        ]
        psapi.GetProcessMemoryInfo.restype = ctypes.c_int
        pmc = _PROCESS_MEMORY_COUNTERS()
        pmc.cb = ctypes.sizeof(_PROCESS_MEMORY_COUNTERS)
        if psapi.GetProcessMemoryInfo(kernel32.GetCurrentProcess(), ctypes.byref(pmc), pmc.cb):
            return {
                "rss_mib": round(pmc.WorkingSetSize / 1024**2, 1),
                "peak_rss_mib": round(pmc.PeakWorkingSetSize / 1024**2, 1),
            }
    except Exception:
        pass
    return {"rss_mib": -1.0, "peak_rss_mib": -1.0}


def get_drive_free_gib(drive_path: str) -> float:
    """Return free space on ``drive_path`` (e.g. ``'D:\\'``) in GiB."""
    return shutil.disk_usage(drive_path).free / (1024**3)


def assert_backup_path_not_on_c(backup_path: Path | str) -> None:
    """Guardrail prohibiting backups from targeting the C: drive default location."""
    resolved = str(Path(backup_path).resolve()).upper()
    if resolved.startswith("C:\\"):
        raise SafetyAbortError(
            f"Refusing backup path on C: ({backup_path}). "
            f"Use {etl_config.DEFAULT_BACKUP_DIR} instead."
        )


def check_disk_safety(
    min_d_gib: float = etl_config.MIN_FREE_SPACE_D_GIB,
    min_c_gib: float = etl_config.MIN_FREE_SPACE_C_GIB,
    logger: logging.Logger | None = None,
) -> dict[str, float]:
    """Check D: and C: free space and raise ``SafetyAbortError`` if below thresholds."""
    free_d = get_drive_free_gib("D:\\")
    free_c = get_drive_free_gib("C:\\")

    if free_d < min_d_gib:
        msg = f"DISK SAFETY ABORT: D: free={free_d:.2f} GiB < threshold {min_d_gib:.2f} GiB"
        if logger:
            logger.error(msg)
        raise SafetyAbortError(msg)

    if free_c < min_c_gib:
        msg = f"DISK SAFETY ABORT: C: free={free_c:.2f} GiB < threshold {min_c_gib:.2f} GiB"
        if logger:
            logger.error(msg)
        raise SafetyAbortError(msg)

    return {"free_d_gib": round(free_d, 2), "free_c_gib": round(free_c, 2)}


def check_log_space_safety(
    used_log_mb: float,
    max_log_mb: float = etl_config.MAX_LOG_USED_MB,
    logger: logging.Logger | None = None,
) -> None:
    """Raise ``SafetyAbortError`` if transaction-log usage exceeds ``max_log_mb``."""
    if used_log_mb > max_log_mb:
        msg = (
            f"LOG SAFETY ABORT: used_log_mb={used_log_mb:.2f} MB "
            f"> threshold {max_log_mb:.2f} MB"
        )
        if logger:
            logger.error(msg)
        raise SafetyAbortError(msg)


def run_all_safety_checks(
    log_stats: dict[str, object],
    min_d_gib: float = etl_config.MIN_FREE_SPACE_D_GIB,
    min_c_gib: float = etl_config.MIN_FREE_SPACE_C_GIB,
    max_log_mb: float = etl_config.MAX_LOG_USED_MB,
    logger: logging.Logger | None = None,
) -> dict[str, object]:
    """Run disk and transaction-log safety checks together."""
    disk = check_disk_safety(min_d_gib=min_d_gib, min_c_gib=min_c_gib, logger=logger)
    used_log_mb = float(log_stats["used_log_mb"])
    check_log_space_safety(used_log_mb=used_log_mb, max_log_mb=max_log_mb, logger=logger)
    return {**disk, **log_stats}
