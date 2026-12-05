from pathlib import Path
import xml.etree.ElementTree as ET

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
