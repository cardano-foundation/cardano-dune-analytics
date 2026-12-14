"""Tests for the pipeline summary message (notify.py)."""

from datetime import datetime, timezone

from yaci_s3.notify import _chunks, build_message, html_to_slack, merge_reports

NOW = datetime(2026, 12, 7, 15, 7, tzinfo=timezone.utc)


def _detail(exporter, partition, status, **kw):
    return {"exporter": exporter, "partition": partition, "partition_type": kw.pop("ptype", "daily"),
            "status": status, "summary": kw.pop("summary", ""), "verified": kw.pop("verified", []),
            "reasons": kw.pop("reasons", []), "warnings": kw.pop("warnings", []), **kw}


def test_merge_keeps_latest_state_per_partition():
    first = {"summaries": [{"exporter": "block", "details": [
        _detail("block", "2026-12-06", "held", reasons=["partial export"]),
        _detail("transaction", "2026-12-06", "uploaded")]}], "expected": [], "pending": 1}
    second = {"summaries": [{"exporter": "block", "details": [
        _detail("block", "2026-12-06", "uploaded")]}], "expected": [], "pending": 0}
    merged = merge_reports([first, second])
    states = {(d["exporter"], d["status"]) for d in merged["details"]}
    assert states == {("block", "uploaded"), ("transaction", "uploaded")}
    assert merged["attempts"] == 2


def test_message_all_good():
    merged = merge_reports([{"summaries": [{"exporter": "block", "details": [
        _detail("block", "2026-12-06", "uploaded", summary="4,367 blocks #14,291,474–#14,295,840",
                verified=["all blocks + tx counts match Koios"])]}],
        "expected": [{"exporter": "block", "partition": "2026-12-06", "state": "uploaded"}]}])
    text = build_message(merged, [("DRep profile", "1,696 profiles")], "7m 4s", now=NOW)
    assert text.startswith("✅")
    assert "All new data verified and uploaded" in text
    assert "<b>block</b> 2026-12-06: 4,367 blocks #14,291,474–#14,295,840 · Koios ✓" in text
    assert "epoch 672" in text
    assert "DRep profile: 1,696 profiles" in text


def test_message_held_missing_and_errors():
    merged = merge_reports([{"summaries": [
        {"exporter": "transaction", "details": [
            _detail("transaction", "2026-12-06", "held",
                    reasons=["partial export: file written 2026-12-06 10:17 UTC, before the day ended",
                             "incomplete: 10,336 of 26,525 tx (Koios)"])]},
        {"exporter": "tx_input", "error": "[Errno 5] Input/output error"},
    ], "expected": [
        {"exporter": "transaction", "partition": "2026-12-06", "state": "held"},
        {"exporter": "address_utxo", "partition": "2026-12-06", "state": "missing_on_server",
         "reason": "not exported by the source yet"},
    ]}])
    text = build_message(merged, [], now=NOW)
    assert text.startswith("❌")
    assert "Held back, NOT uploaded (1)" in text
    assert "10,336 of 26,525 tx" in text
    # held partitions are not listed twice under "expected"
    assert "Expected but not in S3 (1)" in text
    assert "address_utxo</b> 2026-12-06: not exported by the source yet" in text
    assert "Input/output error" in text


def test_html_is_escaped_and_converted_for_slack():
    merged = merge_reports([{"summaries": [{"exporter": "x", "error": "bad <file> & stuff"}], "expected": []}])
    text = build_message(merged, [], now=NOW)
    assert "bad &lt;file&gt; &amp; stuff" in text
    slack = html_to_slack(text)
    assert "bad <file> & stuff" in slack and "*Cardano → S3 daily upload*" in slack


def test_chunks_respect_limit():
    text = "\n".join(f"line {i} " + "x" * 50 for i in range(200))
    parts = _chunks(text, limit=1000)
    assert all(len(p) <= 1000 for p in parts)
    assert "\n".join(parts) == text
