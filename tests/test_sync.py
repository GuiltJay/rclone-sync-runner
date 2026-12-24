#!/usr/bin/env python3
"""Unit and zero-leak tests for scripts/run_sync.py."""
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import run_sync  # noqa: E402


def test_dynamic_profiles():
    profiles = run_sync.load_profiles()

    # b2 -> b2: max concurrency (32/64)
    f_b2 = run_sync.build_rclone_flags(profiles, "b2", "b2")
    assert f_b2[f_b2.index("--transfers") + 1] == "32"
    assert f_b2[f_b2.index("--checkers") + 1] == "64"
    assert "--b2-upload-concurrency" in f_b2

    # drive -> drive: server-side cross config enabled
    f_gd = run_sync.build_rclone_flags(profiles, "drive", "drive")
    assert "--drive-server-side-across-configs" in f_gd
    assert f_gd[f_gd.index("--transfers") + 1] == "16"
    assert "--drive-skip-dangling-shortcuts" in f_gd

    # b2 -> mega: bottlenecked to mega-safe 4 transfers while retaining b2 & mega backend flags
    f_bm = run_sync.build_rclone_flags(profiles, "b2", "mega")
    assert f_bm[f_bm.index("--transfers") + 1] == "4"
    assert f_bm[f_bm.index("--checkers") + 1] == "8"
    assert "--b2-chunk-size" in f_bm
    assert "--mega-hard-delete=false" in f_bm

    # dropbox -> onedrive: lowest tpslimit (10) and OneDrive chunk size valid multiple of 320Ki
    f_do = run_sync.build_rclone_flags(profiles, "dropbox", "onedrive")
    assert f_do[f_do.index("--tpslimit") + 1] == "10"
    assert "--onedrive-chunk-size" in f_do
    assert "--dropbox-batch-mode" in f_do
    assert "--drive-server-side-across-configs" not in f_do

    # pcloud -> s3
    f_ps = run_sync.build_rclone_flags(profiles, "pcloud", "s3")
    assert f_ps[f_ps.index("--transfers") + 1] == "8"
    assert f_ps[f_ps.index("--tpslimit") + 1] == "8"
    assert "--s3-upload-concurrency" in f_ps

    print("PASS: test_dynamic_profiles")


def test_parse_jsonl_and_reports():
    with tempfile.TemporaryDirectory() as td:
        lp = Path(td) / "job_01.jsonl"
        events = [
            {"level": "info", "msg": "Transferred", "stats": {"bytes": 52428800, "totalBytes": 104857600, "transfers": 1, "checks": 5, "errors": 0, "speed": 52428800.0, "elapsedTime": 1.0}},
            {"level": "error", "object": "secret_dir/video.mp4", "msg": "upload failed: quota exceeded"},
            {"level": "info", "msg": "Transferred", "stats": {"bytes": 104857600, "totalBytes": 104857600, "transfers": 2, "checks": 10, "errors": 1, "speed": 41943040.0, "elapsedTime": 2.5}},
        ]
        lp.write_text("\n".join(json.dumps(e) for e in events), encoding="utf-8")
        parsed = run_sync.parse_rclone_jsonl(lp)
        assert parsed["bytes"] == 104857600
        assert parsed["transfers"] == 2
        assert parsed["checks"] == 10
        assert parsed["errors"] == 1
        assert parsed["peakSpeedBps"] == 52428800.0
        assert len(parsed["errorMessages"]) == 1
        assert "quota exceeded" in parsed["errorMessages"][0]

        latest = {
            "timestamp": "2026-12-22T17:10:00Z",
            "runStamp": "20261222T171000Z",
            "wallSeconds": 3.0,
            "totalBytes": parsed["bytes"],
            "totalFiles": parsed["transfers"],
            "totalErrors": parsed["errors"],
            "avgSpeedBps": parsed["avgSpeedBps"],
            "peakSpeedBps": parsed["peakSpeedBps"],
            "hadFailure": True,
            "remoteUsage": [{"remote": "mygd", "type": "drive", "used": 1024, "free": 2048, "total": 3072}],
            "jobs": [{
                "id": "job_01", "label": "backup", "mode": "copy", "dryRun": False,
                "src": "mygd:src", "dst": "myb2:dst", "srcType": "drive", "dstType": "b2",
                "exitCode": 1, "srcSize": {"ok": True, "count": 2, "bytes": 104857600},
                "dstSize": {"ok": True, "count": 2, "bytes": 104857600}, **parsed,
            }],
        }
        html_out = run_sync.render_html_dashboard([latest], latest)
        md_out = run_sync.render_md_summary([latest], latest)
        assert "Rclone Sync Dashboard (Private)" in html_out
        assert "quota exceeded" in html_out
        assert "mygd" in md_out
        print("PASS: test_parse_jsonl_and_reports")


def test_parse_remote_types():
    with tempfile.TemporaryDirectory() as td:
        cf = Path(td) / "rclone.conf"
        cf.write_text("[Alpha]\ntype = drive\n\n[Beta]\ntype = b2\n\n[Gamma]\ntype = mega\n", encoding="utf-8")
        rt = run_sync.parse_remote_types(cf)
        assert rt == {"Alpha": "drive", "Beta": "b2", "Gamma": "mega"}
        print("PASS: test_parse_remote_types")


def test_zero_leak_on_missing_secrets():
    import io, contextlib, os
    buf_out, buf_err = io.StringIO(), io.StringIO()
    old = dict(os.environ)
    try:
        for k in ("RCLONE_CONFIG_B64", "JOBS_CONFIG_B64", "REPORTS_REPO", "REPORTS_TOKEN"):
            os.environ.pop(k, None)
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            rc = run_sync.main()
        assert rc == 1
        assert buf_out.getvalue().strip() == "status=error code=E_MISSING_SECRET"
        assert buf_err.getvalue() == ""
        print("PASS: test_zero_leak_on_missing_secrets")
    finally:
        os.environ.clear()
        os.environ.update(old)


if __name__ == "__main__":
    test_dynamic_profiles()
    test_parse_jsonl_and_reports()
    test_parse_remote_types()
    test_zero_leak_on_missing_secrets()
    print("ALL TESTS PASSED")
