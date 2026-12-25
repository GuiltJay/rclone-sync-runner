#!/usr/bin/env python3
"""Silent, zero-leak rclone transfer orchestrator for public GitHub Actions.

Privacy guarantee:
- Never prints remote names, paths, filenames, sizes, speeds, errors, or repo names
  to stdout/stderr or GITHUB_STEP_SUMMARY.
- Captures all rclone JSONL logs, drive usage stats, and HTML/MD/JSON reports inside
  a mode-0700 temp directory and pushes them strictly to the private reports repo.
- Securely wipes all temp files (config, logs, cloned repo) in a finally block.
"""
import base64
import configparser
import html
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

ALLOWED_MODES = {"copy", "sync", "move"}
REPO_ROOT = Path(__file__).resolve().parent.parent
PROFILES_PATH = REPO_ROOT / "profiles.json"


def say(msg: str) -> None:
    """Emit ONLY opaque non-sensitive stage messages."""
    sys.stdout.write(msg + "\n")
    sys.stdout.flush()


def write_summary(msg: str) -> None:
    """Intentionally a no-op so nothing appears in the public Actions UI summary."""
    return None


def fmt_bytes(n: float) -> str:
    n = float(n or 0)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if abs(n) < 1024 or unit == "PiB":
            return f"{n:,.2f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return f"{n:.2f} PiB"


def fmt_speed(bytes_per_sec: float) -> str:
    bps = float(bytes_per_sec or 0)
    mb_s = bps / (1024 * 1024)
    mbps = (bps * 8) / 1e6
    if mbps >= 1000:
        return f"{mbps / 1000:.2f} Gbps ({mb_s:.1f} MB/s)"
    return f"{mbps:.1f} Mbps ({mb_s:.1f} MB/s)"


def load_profiles(path: Path = PROFILES_PATH) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def parse_remote_types(conf_path: Path) -> dict[str, str]:
    cp = configparser.ConfigParser(interpolation=None)
    cp.read(conf_path, encoding="utf-8")
    out = {}
    for sec in cp.sections():
        out[sec] = cp.get(sec, "type", fallback="default").strip().lower()
    return out


def extract_remote_name(spec: str) -> str:
    if ":" not in spec:
        return ""
    return spec.split(":", 1)[0].strip()


def build_rclone_flags(profiles: dict, src_type: str, dst_type: str, extra_flags: list[str] | None = None) -> list[str]:
    """Dynamically combine global + source + destination backend tuning flags."""
    default_p = profiles["default"]
    backends = profiles.get("backends", {})
    sp = backends.get(src_type, default_p)
    dp = backends.get(dst_type, default_p)

    transfers = min(int(sp.get("transfers", default_p["transfers"])), int(dp.get("transfers", default_p["transfers"])))
    checkers = min(int(sp.get("checkers", default_p["checkers"])), int(dp.get("checkers", default_p["checkers"])))

    flags = list(profiles.get("global", []))
    flags += ["--transfers", str(transfers), "--checkers", str(checkers)]

    # Use conservative non-zero TPS limit across the pair
    tps_vals = [int(p.get("tpslimit", 0)) for p in (sp, dp) if int(p.get("tpslimit", 0)) > 0]
    if tps_vals:
        tps = min(tps_vals)
        burst_vals = [int(p.get("tpslimit_burst", tps * 2)) for p in (sp, dp) if int(p.get("tpslimit_burst", 0)) > 0]
        burst = min(burst_vals) if burst_vals else tps * 2
        flags += ["--tpslimit", str(tps), "--tpslimit-burst", str(burst)]

    if sp.get("fast_list") or dp.get("fast_list"):
        flags.append("--fast-list")

    # Add backend-specific flags without duplicates
    seen_flags = set()
    for p in (sp, dp):
        arr = p.get("flags", [])
        i = 0
        while i < len(arr):
            tok = arr[i]
            if tok.startswith("--"):
                key = tok.split("=", 1)[0]
                if "=" in tok:
                    if key not in seen_flags:
                        flags.append(tok)
                        seen_flags.add(key)
                    i += 1
                elif i + 1 < len(arr) and not arr[i + 1].startswith("--"):
                    if key not in seen_flags:
                        flags.extend([tok, arr[i + 1]])
                        seen_flags.add(key)
                    i += 2
                else:
                    if key not in seen_flags:
                        flags.append(tok)
                        seen_flags.add(key)
                    i += 1
            else:
                i += 1

    # Server-side Google Drive cross-config copy when both remotes are drive
    if src_type == "drive" and dst_type == "drive":
        flags.append("--drive-server-side-across-configs")

    if extra_flags:
        flags.extend(str(x) for x in extra_flags)

    return flags


def parse_rclone_jsonl(log_path: Path) -> dict:
    """Parse rclone --use-json-log output for exact bytes, files, speeds, and errors."""
    last_stats = {}
    peak_speed = 0.0
    errors = []
    seen_err = set()

    if not log_path.is_file():
        return {
            "bytes": 0,
            "totalBytes": 0,
            "transfers": 0,
            "checks": 0,
            "deletes": 0,
            "errors": 0,
            "avgSpeedBps": 0.0,
            "peakSpeedBps": 0.0,
            "elapsedSeconds": 0.0,
            "errorMessages": [],
        }

    with open(log_path, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except Exception:
                continue
            level = (ev.get("level") or "").lower()
            stats = ev.get("stats")
            if isinstance(stats, dict):
                last_stats = stats
                spd = float(stats.get("speed") or 0.0)
                if spd > peak_speed:
                    peak_speed = spd
            if level in ("error", "critical", "fatal"):
                msg = (ev.get("msg") or "").strip()
                obj = (ev.get("object") or "").strip()
                entry = f"{obj}: {msg}" if obj else msg
                if entry and entry not in seen_err and len(errors) < 200:
                    seen_err.add(entry)
                    errors.append(entry[:500])

    b = int(last_stats.get("bytes") or 0)
    elapsed = float(last_stats.get("elapsedTime") or 0.0)
    avg_spd = float(last_stats.get("speed") or 0.0)
    if elapsed > 0 and b > 0 and avg_spd == 0:
        avg_spd = b / elapsed

    return {
        "bytes": b,
        "totalBytes": int(last_stats.get("totalBytes") or b),
        "transfers": int(last_stats.get("transfers") or 0),
        "checks": int(last_stats.get("checks") or 0),
        "deletes": int(last_stats.get("deletes") or 0),
        "errors": max(int(last_stats.get("errors") or 0), len(errors)),
        "avgSpeedBps": avg_spd,
        "peakSpeedBps": peak_speed,
        "elapsedSeconds": elapsed,
        "errorMessages": errors,
    }


def run_silent(cmd: list[str], timeout: int | None = None, cwd: Path | None = None, env: dict | None = None) -> subprocess.CompletedProcess:
    """Run a command with stdout/stderr completely suppressed from the runner console."""
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
        check=False,
    )


def check_remote_usage(rclone_bin: str, conf_path: Path, remote_name: str, remote_type: str) -> dict:
    """Run rclone about for a remote, falling back to rclone size when about returns n/a (e.g., b2)."""
    info = {
        "remote": remote_name,
        "type": remote_type,
        "aboutSupported": False,
        "usageSource": None,
        "fileCount": None,
        "total": None,
        "used": None,
        "free": None,
        "trashed": None,
        "other": None,
    }
    try:
        res = run_silent([rclone_bin, "--config", str(conf_path), "about", f"{remote_name}:", "--json"], timeout=90)
        if res.returncode == 0 and res.stdout.strip():
            d = json.loads(res.stdout.decode("utf-8", "ignore"))
            info["aboutSupported"] = True
            for k in ("total", "used", "free", "trashed", "other"):
                if k in d and d[k] is not None:
                    info[k] = int(d[k])
            if info["used"] is not None:
                info["usageSource"] = "about"
    except Exception:
        pass

    # Fallback to rclone size whenever about is unsupported or reports n/a used space (especially b2).
    if not info["aboutSupported"] or info["used"] is None:
        use_fast = remote_type in {"b2", "s3", "drive", "crypt", "onedrive"}
        sz = check_path_size(rclone_bin, conf_path, f"{remote_name}:", fast_list=use_fast, timeout=300)
        if sz["ok"]:
            info["used"] = sz["bytes"]
            info["fileCount"] = sz["count"]
            info["usageSource"] = "size"
    return info


def check_path_size(rclone_bin: str, conf_path: Path, spec: str, fast_list: bool = False, timeout: int = 300) -> dict:
    """Run rclone size on a remote:path specification."""
    out = {"target": spec, "ok": False, "count": 0, "bytes": 0}
    cmd = [rclone_bin, "--config", str(conf_path), "size", spec, "--json"]
    if fast_list:
        cmd.append("--fast-list")
    try:
        res = run_silent(cmd, timeout=timeout)
        if res.returncode == 0 and res.stdout.strip():
            d = json.loads(res.stdout.decode("utf-8", "ignore"))
            out["ok"] = True
            out["count"] = int(d.get("count") or 0)
            out["bytes"] = int(d.get("bytes") or 0)
    except Exception:
        pass
    return out


def dash_post(dash_url: str, ingest_key: str, endpoint: str, payload: dict) -> None:
    """Silently POST live telemetry or run snapshot to the private CF Worker dashboard."""
    if not dash_url or not ingest_key:
        return
    try:
        url = dash_url.rstrip("/") + endpoint
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {ingest_key}",
                "Content-Type": "application/json",
                "User-Agent": "rclone-sync-runner/1.0",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            resp.read()
    except Exception:
        pass


class LiveMultiTelemetryPusher:
    """Daemon thread polling all active concurrent jobs and pushing combined + per-source live stats every 15s."""

    def __init__(self, dash_url: str, ingest_key: str, interval: float = 15.0):
        self.dash_url = dash_url
        self.ingest_key = ingest_key
        self.interval = interval
        self._lock = threading.Lock()
        self._active: dict[str, dict] = {}
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def register(self, jid: str, log_path: Path, job_label: str, route: str, dry_run: bool, stage: str = "copy") -> None:
        with self._lock:
            self._active[jid] = {
                "jid": jid,
                "log_path": log_path,
                "jobLabel": job_label,
                "route": route,
                "dryRun": dry_run,
                "stage": stage,
            }

    def unregister(self, jid: str) -> None:
        with self._lock:
            self._active.pop(jid, None)

    def start(self) -> None:
        if self.dash_url and self.ingest_key:
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=4)

    def _loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                snapshot = list(self._active.values())
            if snapshot:
                active_jobs = []
                tot_b = tot_tb = tot_tr = tot_err = 0
                tot_spd = tot_peak = 0.0
                for item in snapshot:
                    p = parse_rclone_jsonl(item["log_path"])
                    rem = max(0, p["totalBytes"] - p["bytes"])
                    eta = (rem / p["avgSpeedBps"]) if rem > 0 and p["avgSpeedBps"] > 0 else None
                    active_jobs.append({
                        "id": item["jid"],
                        "jobLabel": item["jobLabel"],
                        "route": item["route"],
                        "stage": item["stage"],
                        "dryRun": item["dryRun"],
                        "bytes": p["bytes"],
                        "totalBytes": p["totalBytes"],
                        "speedBps": p["avgSpeedBps"],
                        "peakSpeedBps": p["peakSpeedBps"],
                        "etaSeconds": eta,
                        "transfers": p["transfers"],
                        "errors": p["errors"],
                    })
                    tot_b += p["bytes"]
                    tot_tb += p["totalBytes"]
                    tot_tr += p["transfers"]
                    tot_err += p["errors"]
                    tot_spd += p["avgSpeedBps"]
                    tot_peak += p["peakSpeedBps"]

                rem_all = max(0, tot_tb - tot_b)
                eta_all = (rem_all / tot_spd) if rem_all > 0 and tot_spd > 0 else None
                dash_post(self.dash_url, self.ingest_key, "/api/live", {
                    "active": True,
                    "jobLabel": ", ".join(j["jobLabel"] for j in active_jobs),
                    "route": f"{len(active_jobs)} concurrent sources",
                    "stage": "copy",
                    "dryRun": all(j["dryRun"] for j in active_jobs),
                    "bytes": tot_b,
                    "totalBytes": tot_tb,
                    "speedBps": tot_spd,
                    "peakSpeedBps": tot_peak,
                    "etaSeconds": eta_all,
                    "transfers": tot_tr,
                    "errors": tot_err,
                    "activeJobs": active_jobs,
                })
            self._stop.wait(self.interval)


def run_rclone_with_budget(cmd: list[str], deadline_mono: float) -> tuple[int, bool]:
    """Run rclone silently, stopping cleanly with SIGTERM when total run budget expires."""
    import signal
    remaining = deadline_mono - time.monotonic()
    if remaining <= 30:
        return 0, True
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    timed_out = False
    while True:
        rc = proc.poll()
        if rc is not None:
            return rc, timed_out
        if time.monotonic() >= deadline_mono:
            timed_out = True
            try:
                proc.send_signal(signal.SIGTERM)
            except Exception:
                pass
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                try:
                    proc.kill()
                    proc.wait(timeout=5)
                except Exception:
                    pass
            return proc.returncode if proc.returncode is not None else -15, True
        time.sleep(2)


def run_verify(rclone_bin: str, conf_path: Path, src: str, dst: str, flags: list[str], log_path: Path, dry_run: bool) -> dict:
    """Cross-verify transferred data using rclone check --one-way."""
    if dry_run:
        return {"ran": False, "skippedReason": "dry_run", "exitCode": None, "matches": 0, "differences": 0, "errors": 0, "errorMessages": []}
    # Keep only check-safe flags (checkers, tpslimit, fast-list, retries, timeouts, logging)
    keep_value = {"--checkers", "--tpslimit", "--tpslimit-burst", "--retries", "--retries-sleep", "--low-level-retries", "--timeout", "--contimeout", "--drive-pacer-min-sleep", "--drive-pacer-burst"}
    keep_bool = {"--fast-list", "--use-json-log", "--use-mmap", "--onedrive-delta", "--drive-server-side-across-configs"}
    chk_flags = []
    i = 0
    while i < len(flags):
        tok = flags[i]
        if tok in keep_bool:
            chk_flags.append(tok)
            i += 1
        elif tok in keep_value and i + 1 < len(flags):
            chk_flags.extend([tok, flags[i + 1]])
            i += 2
        elif tok.startswith("--log-level"):
            chk_flags.extend([tok, flags[i + 1]] if "=" not in tok and i + 1 < len(flags) else [tok])
            i += 2 if "=" not in tok else 1
        else:
            i += 1
    if "--use-json-log" not in chk_flags:
        chk_flags.append("--use-json-log")

    cmd = [rclone_bin, "--config", str(conf_path), "check", src, dst, "--one-way", "--log-file", str(log_path), *chk_flags]
    proc = run_silent(cmd)
    matches = 0
    diffs = 0
    errs = []
    seen = set()
    if log_path.is_file():
        with open(log_path, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                try:
                    ev = json.loads(line)
                except Exception:
                    continue
                msg = (ev.get("msg") or "").strip()
                obj = (ev.get("object") or "").strip()
                lvl = (ev.get("level") or "").lower()
                if "matching files" in msg.lower():
                    import re
                    m = re.search(r"(\d+)\s+matching files", msg, re.I)
                    if m:
                        matches = int(m.group(1))
                elif "differences found" in msg.lower():
                    import re
                    m = re.search(r"(\d+)\s+differences found", msg, re.I)
                    if m:
                        diffs = int(m.group(1))
                if lvl in ("error", "critical", "fatal"):
                    e = f"{obj}: {msg}" if obj else msg
                    if e and e not in seen and len(errs) < 100:
                        seen.add(e)
                        errs.append(e[:400])
    return {
        "ran": True,
        "skippedReason": None,
        "exitCode": proc.returncode,
        "matches": matches,
        "differences": diffs,
        "errors": len(errs),
        "errorMessages": errs,
    }


def render_html_dashboard(history: list[dict], latest: dict) -> str:
    esc = html.escape
    total_all_bytes = sum(int(r.get("totalBytes", 0)) for r in history)
    total_all_files = sum(int(r.get("totalFiles", 0)) for r in history)
    total_all_errors = sum(int(r.get("totalErrors", 0)) for r in history)

    usage_rows = ""
    for u in latest.get("remoteUsage", []):
        is_size = u.get("usageSource") == "size"
        tot = fmt_bytes(u["total"]) if u.get("total") is not None else "n/a"
        used = (fmt_bytes(u["used"]) + (" (size)" if is_size else "")) if u.get("used") is not None else "n/a"
        free = fmt_bytes(u["free"]) if u.get("free") is not None else "n/a"
        if u.get("total") and u.get("used") is not None:
            pct = f"{(u['used']/u['total']*100):.1f}%" + (" (size)" if is_size else "")
        elif is_size:
            cnt = u.get("fileCount")
            pct = f"size ({cnt:,} files)" if cnt is not None else "size"
        else:
            pct = "-"
        usage_rows += (
            f"<tr><td class='mono'><strong>{esc(u['remote'])}</strong></td>"
            f"<td><span class='badge'>{esc(u['type'])}</span></td>"
            f"<td class='mono'>{esc(used)}</td><td class='mono'>{esc(free)}</td>"
            f"<td class='mono'>{esc(tot)}</td><td class='mono'>{esc(pct)}</td></tr>"
        )

    job_rows = ""
    err_blocks = ""
    for j in latest.get("jobs", []):
        st_cls = "ok" if j["exitCode"] == 0 and j["errors"] == 0 else "bad"
        st_lbl = "OK" if j["exitCode"] == 0 and j["errors"] == 0 else f"EXIT {j['exitCode']} / {j['errors']} err"
        src_sz = fmt_bytes(j["srcSize"]["bytes"]) + f" ({j['srcSize']['count']} files)" if j.get("srcSize", {}).get("ok") else "n/a"
        dst_sz = fmt_bytes(j["dstSize"]["bytes"]) + f" ({j['dstSize']['count']} files)" if j.get("dstSize", {}).get("ok") else "n/a"
        v = j.get("verify") or {}
        if v.get("ran"):
            v_lbl = f"✓ {v.get('matches',0)} match" if v.get("exitCode") == 0 and v.get("differences", 0) == 0 else f"✗ {v.get('differences',0)} diff / {v.get('errors',0)} err"
        else:
            v_lbl = "skipped (dry)" if v.get("skippedReason") == "dry_run" else "-"
        job_rows += (
            f"<tr><td class='mono'><strong>{esc(j['label'])}</strong></td>"
            f"<td class='mono'>{esc(j['mode'])}{' (dry)' if j.get('dryRun') else ''}</td>"
            f"<td class='mono'>{esc(j['src'])} ({esc(j['srcType'])}) → {esc(j['dst'])} ({esc(j['dstType'])})</td>"
            f"<td class='mono'>{esc(fmt_bytes(j['bytes']))} / {j['transfers']}</td>"
            f"<td class='mono'>{esc(fmt_speed(j['avgSpeedBps']))}<br><span class='muted'>peak {esc(fmt_speed(j['peakSpeedBps']))}</span></td>"
            f"<td class='mono muted'>{esc(src_sz)}<br>→ {esc(dst_sz)}</td>"
            f"<td class='mono muted'>{esc(v_lbl)}</td>"
            f"<td><span class='badge {st_cls}'>{esc(st_lbl)}</span></td></tr>"
        )
        if j.get("errorMessages"):
            items = "\n".join(j["errorMessages"][:30])
            err_blocks += f"<div class='card' style='margin-bottom:10px'><h3>{esc(j['label'])} ({len(j['errorMessages'])} errors)</h3><pre>{esc(items)}</pre></div>"

    hist_rows = ""
    for r in reversed(history[-50:]):
        st_cls = "ok" if r.get("totalErrors", 0) == 0 and not r.get("hadFailure") else "bad"
        hist_rows += (
            f"<tr><td class='mono'>{esc(r['timestamp'][:19].replace('T',' '))}</td>"
            f"<td class='mono'>{len(r.get('jobs', []))}</td>"
            f"<td class='mono'>{esc(fmt_bytes(r.get('totalBytes', 0)))}</td>"
            f"<td class='mono'>{r.get('totalFiles', 0)}</td>"
            f"<td class='mono'>{esc(fmt_speed(r.get('avgSpeedBps', 0)))}</td>"
            f"<td class='mono'>{r.get('wallSeconds', 0):.1f}s</td>"
            f"<td><span class='badge {st_cls}'>{r.get('totalErrors', 0)} err</span></td></tr>"
        )

    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0">
<meta name="robots" content="noindex,nofollow"><title>Rclone Sync Reports</title>
<style>
:root{{--bg:#0a0a0d;--surface:#121217;--surface-2:#191920;--border:#24242d;--text:#f2f2f5;--muted:#9696a5;--ok:#34d399;--bad:#f87171;--mono:ui-monospace,SFMono-Regular,Menlo,Monaco,Consolas,monospace;--sans:-apple-system,BlinkMacSystemFont,"Inter","Segoe UI",Roboto,sans-serif;}}
[data-theme="light"]{{--bg:#f6f6f3;--surface:#fff;--surface-2:#efefea;--border:#e1e1da;--text:#151518;--muted:#5a5a64;--ok:#059669;--bad:#dc2626;}}
*{{box-sizing:border-box;margin:0;padding:0;}}
body{{font-family:var(--sans);background:var(--bg);color:var(--text);padding:32px 18px 64px;line-height:1.5;}}
.wrap{{max-width:1120px;margin:0 auto;}}
header{{display:flex;justify-content:space-between;align-items:flex-start;gap:12px;margin-bottom:24px;flex-wrap:wrap;}}
h1{{font-size:28px;font-weight:650;letter-spacing:-.02em;}}
h2{{font-size:17px;font-weight:600;margin:28px 0 10px;}}
h3{{font-size:14px;font-weight:600;margin-bottom:8px;color:var(--bad);}}
.sub{{font-family:var(--mono);font-size:12px;color:var(--muted);margin-top:4px;}}
.btn{{font-family:var(--mono);font-size:11.5px;padding:6px 12px;border-radius:999px;border:1px solid var(--border);background:var(--surface);color:var(--text);cursor:pointer;}}
.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(175px,1fr));gap:12px;margin-bottom:22px;}}
.kpi{{background:var(--surface);border:1px solid var(--border);border-radius:14px;padding:16px 18px;}}
.k{{font-family:var(--mono);font-size:10.5px;color:var(--muted);text-transform:uppercase;}}
.v{{font-size:23px;font-weight:700;margin-top:4px;}}
.card{{background:var(--surface);border:1px solid var(--border);border-radius:14px;padding:14px 16px;overflow-x:auto;}}
table{{width:100%;border-collapse:collapse;font-size:12.5px;}}
th,td{{text-align:left;padding:9px 8px;border-bottom:1px solid var(--border);vertical-align:top;}}
th{{font-family:var(--mono);font-size:10.5px;color:var(--muted);text-transform:uppercase;}}
tr:last-child td{{border-bottom:none;}}
.mono{{font-family:var(--mono);}} .muted{{color:var(--muted);font-size:11.5px;}}
.badge{{font-family:var(--mono);font-size:10.5px;padding:2px 8px;border-radius:999px;border:1px solid var(--border);color:var(--muted);white-space:nowrap;}}
.badge.ok{{color:var(--ok);border-color:rgba(52,211,153,.35);}}
.badge.bad{{color:var(--bad);border-color:rgba(248,113,113,.35);}}
pre{{background:var(--bg);border:1px solid var(--border);border-radius:8px;padding:10px;font-family:var(--mono);font-size:11px;white-space:pre-wrap;word-break:break-word;}}
</style></head><body><div class="wrap">
<header><div><h1>Rclone Sync Dashboard (Private)</h1><div class="sub">{esc(latest.get('reportLabel') or 'Run Report')} · Latest run: {esc(latest['timestamp'])} · {len(history)} total runs archived</div></div>
<button class="btn" id="tb" type="button">light</button></header>
<section class="kpis">
  <div class="kpi"><div class="k">Latest Transferred</div><div class="v">{esc(fmt_bytes(latest.get('totalBytes', 0)))}</div><div class="sub">{latest.get('totalFiles', 0)} files</div></div>
  <div class="kpi"><div class="k">Latest Avg Speed</div><div class="v">{esc(fmt_speed(latest.get('avgSpeedBps', 0)))}</div><div class="sub">peak {esc(fmt_speed(latest.get('peakSpeedBps', 0)))}</div></div>
  <div class="kpi"><div class="k">All-Time Transferred</div><div class="v">{esc(fmt_bytes(total_all_bytes))}</div><div class="sub">{total_all_files} files</div></div>
  <div class="kpi"><div class="k">Latest / Total Errors</div><div class="v" style="color:var(--{'ok' if latest.get('totalErrors',0)==0 else 'bad'})">{latest.get('totalErrors', 0)} / {total_all_errors}</div></div>
</section>
<h2>Latest Run — Transfer Jobs</h2>
<div class="card"><table><thead><tr><th>Job</th><th>Mode</th><th>Route</th><th>Transferred / Files</th><th>Speed</th><th>Size Check (Src → Dst)</th><th>Verify</th><th>Status</th></tr></thead><tbody>{job_rows or "<tr><td colspan='8' class='muted'>No jobs</td></tr>"}</tbody></table></div>
<h2>Drive Usage (about / size fallback)</h2>
<div class="card"><table><thead><tr><th>Remote</th><th>Type</th><th>Used</th><th>Free</th><th>Total</th><th>%</th></tr></thead><tbody>{usage_rows or "<tr><td colspan='6' class='muted'>No usage data</td></tr>"}</tbody></table></div>
{"<h2>Errors in Latest Run</h2>" + err_blocks if err_blocks else ""}
<h2>Run History (Last 50)</h2>
<div class="card"><table><thead><tr><th>Timestamp (UTC)</th><th>Jobs</th><th>Transferred</th><th>Files</th><th>Avg Speed</th><th>Wall Time</th><th>Errors</th></tr></thead><tbody>{hist_rows}</tbody></table></div>
</div><script>
const b=document.getElementById('tb'),s=localStorage.getItem('rc_t')||'dark';
function set(t){{document.documentElement.setAttribute('data-theme',t);b.textContent=t==='dark'?'light':'dark';}}
set(s);b.onclick=()=>{{const n=document.documentElement.getAttribute('data-theme')==='dark'?'light':'dark';localStorage.setItem('rc_t',n);set(n);}};
</script></body></html>"""


def render_md_summary(history: list[dict], latest: dict) -> str:
    lines = [
        "# Rclone Sync Reports (Private)",
        "",
        f"_**{latest.get('reportLabel') or 'Run Report'}** · Latest run: **{latest['timestamp']}** · Total runs: **{len(history)}**_",
        "",
        "## Latest Run Summary",
        f"- **Transferred:** {fmt_bytes(latest.get('totalBytes', 0))} ({latest.get('totalFiles', 0)} files)",
        f"- **Avg / Peak Speed:** {fmt_speed(latest.get('avgSpeedBps', 0))} / {fmt_speed(latest.get('peakSpeedBps', 0))}",
        f"- **Wall Time:** {latest.get('wallSeconds', 0):.1f}s",
        f"- **Errors:** {latest.get('totalErrors', 0)}",
        "",
        "| Job | Route | Mode | Transferred | Speed | Errors |",
        "|---|---|---|---|---|---:|",
    ]
    for j in latest.get("jobs", []):
        lines.append(
            f"| {j['label']} | `{j['src']}` ({j['srcType']}) → `{j['dst']}` ({j['dstType']}) | "
            f"{j['mode']} | {fmt_bytes(j['bytes'])} ({j['transfers']}) | {fmt_speed(j['avgSpeedBps'])} | {j['errors']} |"
        )
    lines += ["", "## Drive Usage", "", "| Remote | Type | Used | Free | Total |", "|---|---|---|---|---|"]
    for u in latest.get("remoteUsage", []):
        is_size = u.get("usageSource") == "size"
        used = (fmt_bytes(u["used"]) + (" (size)" if is_size else "")) if u.get("used") is not None else "n/a"
        free = fmt_bytes(u["free"]) if u.get("free") is not None else "n/a"
        tot = fmt_bytes(u["total"]) if u.get("total") is not None else "n/a"
        lines.append(f"| `{u['remote']}` | {u['type']} | {used} | {free} | {tot} |")
    lines += ["", "Open [`docs/index.html`](docs/index.html) for the full interactive HTML dashboard."]
    return "\n".join(lines) + "\n"


def secure_wipe(path: Path) -> None:
    if not path.exists():
        return
    if shutil.which("shred"):
        for p in path.rglob("*"):
            if p.is_file():
                run_silent(["shred", "-u", "-n", "1", str(p)])
    shutil.rmtree(path, ignore_errors=True)


def push_private_report(reports_repo: str, reports_token: str, work_dir: Path, run_stamp: str, latest: dict, log_files: dict[str, Path]) -> None:
    clone_dir = work_dir / "reports_repo"
    git_env = {
        **os.environ,
        "GIT_TERMINAL_PROMPT": "0",
        "REPORTS_PUSH_TOKEN": reports_token,
    }
    cred_cfg = [
        "-c", "credential.helper=",
        "-c", 'credential.helper=!f() { echo username=x-access-token; echo password=$REPORTS_PUSH_TOKEN; }; f',
    ]
    repo_url = f"https://github.com/{reports_repo}.git"

    res = run_silent(["git", *cred_cfg, "clone", "--depth", "1", repo_url, str(clone_dir)], env=git_env, timeout=120)
    if res.returncode != 0:
        raise RuntimeError("E_CLONE")

    (clone_dir / "data" / "runs").mkdir(parents=True, exist_ok=True)
    (clone_dir / "logs" / run_stamp).mkdir(parents=True, exist_ok=True)
    (clone_dir / "docs").mkdir(parents=True, exist_ok=True)

    hist_path = clone_dir / "data" / "history.json"
    history = []
    if hist_path.is_file():
        try:
            history = json.loads(hist_path.read_text(encoding="utf-8"))
            if not isinstance(history, list):
                history = []
        except Exception:
            history = []

    compact = {k: v for k, v in latest.items()}
    history.append(compact)
    # Keep last 250 runs in rolling history.json
    history = history[-250:]

    (clone_dir / "data" / "runs" / f"{run_stamp}.json").write_text(json.dumps(latest, indent=2), encoding="utf-8")
    hist_path.write_text(json.dumps(history, indent=2), encoding="utf-8")
    (clone_dir / "docs" / "index.html").write_text(render_html_dashboard(history, latest), encoding="utf-8")
    (clone_dir / "README.md").write_text(render_md_summary(history, latest), encoding="utf-8")

    for jid, lp in log_files.items():
        if lp.is_file():
            shutil.copyfile(lp, clone_dir / "logs" / run_stamp / f"{jid}.jsonl")

    run_silent(["git", "config", "user.name", "rclone-sync-bot"], cwd=clone_dir, env=git_env)
    run_silent(["git", "config", "user.email", "actions@users.noreply.github.com"], cwd=clone_dir, env=git_env)
    run_silent(["git", "add", "-A"], cwd=clone_dir, env=git_env)
    diff = run_silent(["git", "diff", "--cached", "--quiet"], cwd=clone_dir, env=git_env)
    if diff.returncode != 0:
        cm = run_silent(["git", "commit", "-m", f"chore(report): {run_stamp}"], cwd=clone_dir, env=git_env)
        if cm.returncode != 0:
            raise RuntimeError("E_COMMIT")
        pu = run_silent(["git", *cred_cfg, "push", "origin", "HEAD"], cwd=clone_dir, env=git_env, timeout=120)
        if pu.returncode != 0:
            raise RuntimeError("E_PUSH")


def main() -> int:
    os.umask(0o077)
    base_tmp = os.environ.get("RUNNER_TEMP") or tempfile.gettempdir()
    work_dir = Path(tempfile.mkdtemp(prefix="rcsync_", dir=base_tmp))
    os.chmod(work_dir, 0o700)

    try:
        conf_b64 = os.environ.get("RCLONE_CONFIG_B64", "").strip()
        jobs_b64 = os.environ.get("JOBS_CONFIG_B64", "").strip()
        reports_repo = os.environ.get("REPORTS_REPO", "").strip()
        reports_token = os.environ.get("REPORTS_TOKEN", "").strip()
        force_dry = os.environ.get("FORCE_DRY_RUN", "false").lower() == "true"
        skip_about = os.environ.get("SKIP_ABOUT", "false").lower() == "true"
        dash_url = os.environ.get("DASH_URL", "").strip()
        dash_ingest_key = os.environ.get("DASH_INGEST_KEY", "").strip()
        max_run_seconds = int(os.environ.get("MAX_RUN_SECONDS", "18000"))  # 5h default (40m before 340m kill)
        max_concurrent = max(1, min(6, int(os.environ.get("MAX_CONCURRENT_JOBS", "2"))))
        deadline_mono = time.monotonic() + max_run_seconds
        report_label = os.environ.get("REPORT_LABEL", "").strip() or ("Dry Run" if force_dry else "Scheduled Run")
        rclone_bin = shutil.which("rclone") or "rclone"

        if not conf_b64 or not jobs_b64 or not reports_repo or not reports_token:
            say("status=error code=E_MISSING_SECRET")
            write_summary("Run aborted: missing required secret(s).")
            return 1

        conf_path = work_dir / "rclone.conf"
        conf_path.write_bytes(base64.b64decode(conf_b64))
        os.chmod(conf_path, 0o600)

        jobs = json.loads(base64.b64decode(jobs_b64).decode("utf-8"))
        if not isinstance(jobs, list) or not jobs:
            say("status=error code=E_BAD_JOBS")
            write_summary("Run aborted: invalid jobs configuration.")
            return 1

        profiles = load_profiles()
        remote_types = parse_remote_types(conf_path)
        logs_dir = work_dir / "logs"
        logs_dir.mkdir(mode=0o700, parents=True, exist_ok=True)

        say(f"stage=init ok jobs={len(jobs)}")

        ts = datetime.now(timezone.utc)
        run_stamp = ts.strftime("%Y%m%dT%H%M%SZ")
        wall_t0 = time.perf_counter()

        job_results = []
        log_files: dict[str, Path] = {}
        log_lock = threading.Lock()
        had_failure = False
        budget_hit = False

        pusher = LiveMultiTelemetryPusher(dash_url, dash_ingest_key, interval=2.0)
        pusher.start()

        def execute_one_job(idx: int, job: dict) -> tuple[dict, bool, bool]:
            if time.monotonic() >= deadline_mono - 60:
                return None, False, True
            jid = f"job_{idx:02d}"
            label = str(job.get("id") or job.get("label") or jid)
            src = str(job.get("src") or "").strip()
            dst = str(job.get("dst") or "").strip()
            mode = str(job.get("mode") or "copy").strip().lower()
            if mode not in ALLOWED_MODES:
                mode = "copy"
            dry_run = force_dry or bool(job.get("dry_run", False))
            check_sz = bool(job.get("check_size", True))
            do_verify = bool(job.get("verify", False))
            extra_flags = job.get("extra_flags") or []

            src_remote = extract_remote_name(src)
            dst_remote = extract_remote_name(dst)
            src_type = remote_types.get(src_remote, "default")
            dst_type = remote_types.get(dst_remote, "default")

            flags = build_rclone_flags(profiles, src_type, dst_type, extra_flags)
            if dry_run:
                flags.append("--dry-run")

            log_path = logs_dir / f"{jid}.jsonl"
            with log_lock:
                log_files[jid] = log_path
            cmd = [rclone_bin, "--config", str(conf_path), mode, src, dst, "--log-file", str(log_path), *flags]

            pusher.register(jid, log_path, label, f"{src} → {dst}", dry_run, stage=mode)
            jt0 = time.perf_counter()
            try:
                rc, hit = run_rclone_with_budget(cmd, deadline_mono)
            finally:
                pusher.unregister(jid)
            jwall = time.perf_counter() - jt0

            parsed = parse_rclone_jsonl(log_path)
            failed_here = (not hit and rc != 0)

            verify_res = {"ran": False, "skippedReason": None, "exitCode": None, "matches": 0, "differences": 0, "errors": 0, "errorMessages": []}
            if do_verify and mode == "copy" and not hit and time.monotonic() < deadline_mono - 120:
                vlog_path = logs_dir / f"{jid}_verify.jsonl"
                with log_lock:
                    log_files[f"{jid}_verify"] = vlog_path
                verify_res = run_verify(rclone_bin, conf_path, src, dst, flags, vlog_path, dry_run)
                if verify_res.get("ran") and verify_res.get("exitCode") != 0:
                    failed_here = True

            check_now = check_sz and not hit and time.monotonic() < deadline_mono - 120
            src_size = check_path_size(rclone_bin, conf_path, src) if check_now else {"ok": False, "count": 0, "bytes": 0}
            dst_size = check_path_size(rclone_bin, conf_path, dst) if check_now else {"ok": False, "count": 0, "bytes": 0}

            result = {
                "id": jid,
                "label": label,
                "mode": mode,
                "dryRun": dry_run,
                "src": src,
                "dst": dst,
                "srcType": src_type,
                "dstType": dst_type,
                "exitCode": 0 if hit else rc,
                "budgetStopped": hit,
                "wallSeconds": round(jwall, 2),
                "flagsUsed": flags,
                "srcSize": src_size,
                "dstSize": dst_size,
                "verify": verify_res,
                **parsed,
            }
            say(f"stage=job_{idx:02d} done status={'budget' if hit else ('ok' if rc == 0 else 'warn')}")
            return result, failed_here, hit

        try:
            with ThreadPoolExecutor(max_workers=max_concurrent) as ex:
                futs = [ex.submit(execute_one_job, idx, job) for idx, job in enumerate(jobs, 1)]
                for fut in as_completed(futs):
                    res_obj, f_here, hit_here = fut.result()
                    if res_obj is not None:
                        job_results.append(res_obj)
                    if f_here:
                        had_failure = True
                    if hit_here:
                        budget_hit = True
        finally:
            pusher.stop()

        job_results.sort(key=lambda x: x["id"])

        remote_usage = []
        if not skip_about:
            for rname, rtype in sorted(remote_types.items()):
                remote_usage.append(check_remote_usage(rclone_bin, conf_path, rname, rtype))
            say("stage=about ok")

        wall_total = time.perf_counter() - wall_t0
        total_bytes = sum(j["bytes"] for j in job_results)
        total_files = sum(j["transfers"] for j in job_results)
        total_errors = sum(j["errors"] for j in job_results)
        peak_speed = max((j["peakSpeedBps"] for j in job_results), default=0.0)
        sum_elapsed = sum(j["elapsedSeconds"] for j in job_results) or wall_total
        avg_speed = (total_bytes / sum_elapsed) if sum_elapsed > 0 else 0.0

        final_label = f"{report_label} (partial — resumed next run)" if budget_hit else report_label
        latest = {
            "timestamp": ts.isoformat().replace("+00:00", "Z"),
            "runStamp": run_stamp,
            "reportLabel": final_label,
            "budgetStopped": budget_hit,
            "dryRun": bool(force_dry) or (bool(job_results) and all(j.get("dryRun") for j in job_results)),
            "wallSeconds": round(wall_total, 2),
            "totalBytes": total_bytes,
            "totalFiles": total_files,
            "totalErrors": total_errors,
            "avgSpeedBps": avg_speed,
            "peakSpeedBps": peak_speed,
            "hadFailure": had_failure,
            "remoteUsage": remote_usage,
            "jobs": job_results,
        }

        # Always push dashboard snapshot FIRST so it never misses a run even if git push is slow
        dash_post(dash_url, dash_ingest_key, "/api/run", latest)
        push_private_report(reports_repo, reports_token, work_dir, run_stamp, latest, log_files)
        say("stage=push ok")
        write_summary("Sync finished. Private report pushed to reports repository.")
        return 0 if not had_failure else 2

    except RuntimeError as e:
        code = str(e) if str(e).startswith("E_") else "E_RUNTIME"
        say(f"status=error code={code}")
        write_summary(f"Run ended with status code: `{code}` (details withheld from public logs).")
        return 1
    except Exception:
        say("status=error code=E_UNEXPECTED")
        write_summary("Run ended with unexpected error (details withheld from public logs).")
        return 1
    finally:
        secure_wipe(work_dir)


if __name__ == "__main__":
    raise SystemExit(main())
