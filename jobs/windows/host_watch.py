"""Windows-side lab keeper: low memory, bounded logs, no credentials or UI."""
import ctypes
from ctypes import wintypes
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

ROOT = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(os.environ["LOCALAPPDATA"]) / "BigData025"
ROOT.mkdir(parents=True, exist_ok=True)
LOG = ROOT / "host-health.jsonl"
LATEST = ROOT / "host-health-latest.json"
NO_WINDOW = subprocess.CREATE_NO_WINDOW


class MemoryStatus(ctypes.Structure):
    _fields_ = [("length", wintypes.DWORD), ("load", wintypes.DWORD),
                ("total", ctypes.c_ulonglong), ("available", ctypes.c_ulonglong),
                ("total_page", ctypes.c_ulonglong), ("available_page", ctypes.c_ulonglong),
                ("total_virtual", ctypes.c_ulonglong), ("available_virtual", ctypes.c_ulonglong),
                ("extended", ctypes.c_ulonglong)]


class PowerStatus(ctypes.Structure):
    _fields_ = [("line", ctypes.c_ubyte), ("flag", ctypes.c_ubyte), ("percent", ctypes.c_ubyte),
                ("saving", ctypes.c_ubyte), ("remaining", wintypes.DWORD), ("full", wintypes.DWORD)]


def wsl(*args, timeout=150):
    result = subprocess.run(["wsl.exe", *args], capture_output=True, timeout=timeout,
                            creationflags=NO_WINDOW)
    encoding = "utf-16-le" if b"\0" in result.stdout[:100] else "utf-8"
    return result.returncode, result.stdout.decode(encoding, errors="replace")


def write(data):
    if LOG.exists() and LOG.stat().st_size > 10_000_000:
        os.replace(LOG, LOG.with_suffix(".previous.jsonl"))
    encoded = json.dumps(data, ensure_ascii=False)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(encoded + "\n")
    temporary = LATEST.with_suffix(".tmp")
    temporary.write_text(encoded, encoding="utf-8")
    os.replace(temporary, LATEST)


def main():
    kernel = ctypes.windll.kernel32
    kernel.CreateMutexW.restype = wintypes.HANDLE
    mutex = kernel.CreateMutexW(None, True, "Local\\BigData025HostWatch")
    if kernel.GetLastError() == 183:
        return
    (ROOT / "host-watch.pid").write_text(str(os.getpid()))
    keeper = None
    critical = False
    try:
        while not (ROOT / "stop-host-watch").exists():
            sample = dict(ts=datetime.now(timezone.utc).isoformat(), pid=os.getpid())
            try:
                memory = MemoryStatus()
                memory.length = ctypes.sizeof(memory)
                kernel.GlobalMemoryStatusEx(ctypes.byref(memory))
                free_mib = memory.available / 1024**2
                if free_mib < 350:
                    critical = True
                elif free_mib > 700:
                    critical = False
                power = PowerStatus()
                kernel.GetSystemPowerStatus(ctypes.byref(power))
                sample.update(available_memory_mib=round(free_mib, 1), memory_load_percent=memory.load,
                              ac_power=power.line == 1, battery_percent=power.percent,
                              free_e_gib=round(shutil.disk_usage("E:/").free / 1024**3, 2),
                              free_c_gib=round(shutil.disk_usage("C:/").free / 1024**3, 2))
                if keeper is None or keeper.poll() is not None:
                    keeper = subprocess.Popen(["wsl.exe", "-d", "BigData-025", "-u", "student",
                                               "--exec", "/bin/sleep", "infinity"], creationflags=NO_WINDOW,
                                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                code, output = wsl("-d", "BigData-025", "-u", "root", "--exec", "python3",
                                   "/home/student/stand/jobs/health_lr1.py", "--pressure",
                                   "critical" if critical else "normal")
                sample["keeper_pid"] = keeper.pid
                sample["health_exit_code"] = code
                if code == 0:
                    health = json.loads(output)
                    sample["lab"] = health
                    finished = (ROOT / "review-complete.json").exists()
                    # Keep awake through the real observation AND final review/delivery.
                    # Retain normal low-battery protection.
                    stay_awake = not finished and not (power.line == 0 and power.percent < 20)
                    sample["awake_request_succeeded"] = bool(kernel.SetThreadExecutionState(0x80000001 if stay_awake else 0x80000000))
                    sample["system_awake_request"] = stay_awake
                    reboot = health.get("wsl_reboot_check", {})
                    if health.get("request_wsl_restart") or (
                            reboot.get("phase") == "prepared" and reboot.get("before_boot_id") == health.get("boot_id")):
                        write(dict(sample, action="automatic_lab_only_wsl_restart_test"))
                        wsl("--terminate", "BigData-025", timeout=90)
                        if keeper.poll() is None:
                            keeper.wait(timeout=30)
                        keeper = None
                else:
                    sample["health_error"] = "Inspect lab journal; no configuration values logged here"
                    kernel.SetThreadExecutionState(0x80000001)
            except Exception as exc:
                sample["watch_error"] = type(exc).__name__
            write(sample)
            time.sleep(60)
    finally:
        kernel.SetThreadExecutionState(0x80000000)
        kernel.CloseHandle(mutex)


if __name__ == "__main__":
    main()
