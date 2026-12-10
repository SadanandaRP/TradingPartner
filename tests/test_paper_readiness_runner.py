from pathlib import Path

from scripts.paper_readiness import junit_counts


def test_junit_counts_reads_testsuite(tmp_path: Path):
    report = tmp_path / "junit.xml"
    report.write_text(
        '<testsuite tests="8" failures="1" errors="0" skipped="2"/>',
        encoding="utf-8",
    )
    assert junit_counts(report) == {
        "available": True, "tests": 8, "failures": 1, "errors": 0, "skipped": 2
    }


def test_junit_counts_reads_testsuites(tmp_path: Path):
    report = tmp_path / "junit.xml"
    report.write_text(
        '<testsuites><testsuite tests="3" failures="0" errors="0" skipped="1"/>'
        '<testsuite tests="4" failures="1" errors="0" skipped="0"/></testsuites>',
        encoding="utf-8",
    )
    assert junit_counts(report) == {
        "available": True, "tests": 7, "failures": 1, "errors": 0, "skipped": 1
    }


def test_junit_counts_missing_file_is_not_available(tmp_path: Path):
    assert junit_counts(tmp_path / "missing.xml")["available"] is False

def test_project_root_is_added_for_script_imports(tmp_path: Path, monkeypatch):
    import sys
    from scripts.paper_readiness import _ensure_project_root_on_path

    project_root = str(tmp_path.resolve())
    monkeypatch.setattr(sys, "path", ["/python/scripts"])
    _ensure_project_root_on_path(tmp_path)
    assert sys.path[0] == project_root
