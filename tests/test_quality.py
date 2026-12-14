"""Tests for the pre-upload data checks (quality.py).

The scenarios mirror real incidents:
- 25 Nov / 6 Dec 2026: a day was exported while still in progress (partial).
- 5 Dec 2026: 0-byte parquet files next to the real export.
"""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from yaci_s3.koios import KoiosUnavailable
from yaci_s3.models import ExporterDef, PartitionInfo
from yaci_s3.quality import check_partition, epoch_at, epoch_start
from yaci_s3.scanner import scan_exporter

DAY = "2026-12-06"
DAY_START = datetime(2026, 12, 6, tzinfo=timezone.utc)
DAY_END = DAY_START + timedelta(days=1)
NOW = DAY_END + timedelta(hours=15)          # the daily run, next day 15:00 UTC
WRITTEN_OK = DAY_END + timedelta(hours=13)   # normal export time
WRITTEN_PARTIAL = DAY_START + timedelta(hours=10, minutes=17)

# 6 blocks, one every 4h, 2 tx each
BLOCKS = {100 + i: 2 for i in range(6)}
BLOCK_TIMES = {100 + i: DAY_START + timedelta(hours=4 * i, minutes=1) for i in range(6)}
BLOCK_TIMES[105] = DAY_START + timedelta(hours=23, minutes=59)


class FakeKoios:
    def __init__(self, blocks=None, epoch_info=None, totals=None, down=False):
        self.blocks = BLOCKS if blocks is None else blocks
        self._epoch_info = epoch_info or {}
        self._totals = totals or {}
        self.down = down

    def blocks_for_day(self, day):
        if self.down:
            raise KoiosUnavailable("HTTP 504")
        return self.blocks

    def epoch_info(self, epoch):
        if self.down:
            raise KoiosUnavailable("HTTP 504")
        return self._epoch_info.get(epoch)

    def totals(self, epoch):
        if self.down:
            raise KoiosUnavailable("HTTP 504")
        return self._totals.get(epoch)


def _exp(name, ptype="daily", sparse=False):
    return ExporterDef(name=name, pg_table=name, slot_column="slot", partition_type=ptype, sparse=sparse)


def _write(tmp_path, name, table, partition=DAY, written=WRITTEN_OK, ptype="daily"):
    folder = tmp_path / name / (f"date={partition}" if ptype == "daily" else f"epoch={partition}")
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "ducklake-0001.parquet"
    pq.write_table(table, path)
    os.utime(path, (written.timestamp(), written.timestamp()))
    return PartitionInfo(exporter=name, partition_value=partition, partition_type=ptype,
                         file_path=str(path), file_size=path.stat().st_size, file_mtime=written)


def _ts(values):
    return pa.array(values, type=pa.timestamp("us", tz="UTC"))


def block_table(heights):
    return pa.table({
        "number": pa.array(heights, type=pa.int64()),
        "no_of_txs": pa.array([BLOCKS[h] for h in heights], type=pa.int32()),
        "block_time": _ts([BLOCK_TIMES[h] for h in heights]),
    })


def tx_table(heights):
    rows = [(h, f"tx{h}_{i}") for h in heights for i in range(BLOCKS[h])]
    return pa.table({
        "block": pa.array([r[0] for r in rows], type=pa.int64()),
        "tx_hash": pa.array([r[1] for r in rows]),
        "block_time": _ts([BLOCK_TIMES[r[0]] for r in rows]),
    })


# --------------------------------------------------------------------------- daily

def test_complete_block_day_passes(tmp_path):
    p = _write(tmp_path, "block", block_table(list(BLOCKS)))
    r = check_partition(p, _exp("block"), FakeKoios(), now=NOW)
    assert r.ok, r.reasons
    assert r.rows == 6
    assert "6 blocks #100–#105" in r.summary
    assert r.verified


def test_partial_export_written_before_day_end_is_held(tmp_path):
    # 6 Dec: exported at 10:17 while the day was running
    p = _write(tmp_path, "block", block_table([100, 101, 102]), written=WRITTEN_PARTIAL)
    r = check_partition(p, _exp("block"), FakeKoios(), now=NOW)
    assert not r.ok
    text = " ".join(r.reasons)
    assert "partial export" in text
    assert "missing 3 of 6 blocks" in text
    assert "data stops at" in text


def test_missing_blocks_held_even_if_written_late(tmp_path):
    p = _write(tmp_path, "block", block_table([100, 101, 102, 103, 105]))
    r = check_partition(p, _exp("block"), FakeKoios(), now=NOW)
    assert not r.ok
    assert any("missing 1 of 6 blocks" in x and "#104" in x for x in r.reasons)


def test_transaction_count_mismatch_is_held(tmp_path):
    p = _write(tmp_path, "transaction", tx_table([100, 101, 102, 103, 104]).append_column(
        "x", pa.array([0] * 10)).drop(["x"]))
    r = check_partition(p, _exp("transaction"), FakeKoios(), now=NOW)
    assert not r.ok
    assert any("10 of 12 tx" in x for x in r.reasons)


def test_complete_transactions_pass(tmp_path):
    p = _write(tmp_path, "transaction", tx_table(list(BLOCKS)))
    r = check_partition(p, _exp("transaction"), FakeKoios(), now=NOW)
    assert r.ok, r.reasons
    assert r.summary.startswith("12 tx")


def test_tx_input_coverage(tmp_path):
    full = tx_table(list(BLOCKS))
    table = pa.table({
        "spent_tx_hash": full["tx_hash"],
        "spent_at_block": full["block"],
        "spent_block_time": full["block_time"],
    })
    r = check_partition(_write(tmp_path, "tx_input", table), _exp("tx_input"), FakeKoios(), now=NOW)
    assert r.ok, r.reasons
    assert "inputs of 12/12 tx" in r.summary

    half = table.slice(0, 6)
    r = check_partition(_write(tmp_path, "tx_input", half, partition="2026-12-05"),
                        _exp("tx_input"), FakeKoios(), now=NOW + timedelta(days=1))
    assert not r.ok


def test_dense_table_stopping_early_is_held(tmp_path):
    t = pa.table({
        "block": pa.array([100, 101], type=pa.int64()),
        "block_time": _ts([BLOCK_TIMES[100], BLOCK_TIMES[101]]),
    })
    r = check_partition(_write(tmp_path, "transaction_scripts", t), _exp("transaction_scripts"),
                        FakeKoios(), now=NOW)
    assert not r.ok
    assert any("data stops at 04:01" in x for x in r.reasons)


def test_sparse_table_may_end_early_and_be_empty(tmp_path):
    t = pa.table({"block": pa.array([101], type=pa.int64()), "block_time": _ts([BLOCK_TIMES[101]])})
    r = check_partition(_write(tmp_path, "voting_procedure", t), _exp("voting_procedure", sparse=True),
                        FakeKoios(), now=NOW)
    assert r.ok, r.reasons


def test_day_not_finished_is_held(tmp_path):
    p = _write(tmp_path, "block", block_table(list(BLOCKS)))
    r = check_partition(p, _exp("block"), FakeKoios(), now=DAY_START + timedelta(hours=12))
    assert not r.ok
    assert "not finished" in r.reasons[0]


def test_koios_down_falls_back_to_structural_checks(tmp_path):
    p = _write(tmp_path, "block", block_table(list(BLOCKS)))
    r = check_partition(p, _exp("block"), FakeKoios(down=True), now=NOW)
    assert r.ok
    assert any("not verified against Koios" in w for w in r.warnings)

    partial = _write(tmp_path, "block", block_table([100, 101]), partition="2026-12-05",
                     written=datetime(2026, 12, 5, 10, tzinfo=timezone.utc))
    r = check_partition(partial, _exp("block"), FakeKoios(down=True), now=NOW)
    assert not r.ok, "a partial export must be held even when Koios is down"


def test_empty_and_ambiguous_files_are_held(tmp_path):
    p = _write(tmp_path, "block", block_table(list(BLOCKS)))
    empty = PartitionInfo(**{**p.__dict__, "file_size": 0})
    assert "empty" in check_partition(empty, _exp("block"), FakeKoios(), now=NOW).reasons[0]
    two = PartitionInfo(**{**p.__dict__, "candidate_count": 2})
    assert "2 non-empty parquet files" in check_partition(two, _exp("block"), FakeKoios(), now=NOW).reasons[0]


# --------------------------------------------------------------------------- epoch

def test_epoch_math():
    assert epoch_start(672) == datetime.fromtimestamp(1796507091, timezone.utc)
    assert epoch_at(datetime(2026, 12, 6, 12, tzinfo=timezone.utc)) == 672


def test_reward_total_vs_koios(tmp_path):
    t = pa.table({"amount": pa.array([5, 7], type=pa.int64()), "type": ["member", "leader"]})
    written = epoch_start(672) + timedelta(hours=10)
    p = _write(tmp_path, "reward", t, partition="670", written=written, ptype="epoch")
    ok = check_partition(p, _exp("reward", "epoch"), FakeKoios(epoch_info={670: {"total_rewards": "12"}}))
    assert ok.ok and ok.verified
    bad = check_partition(p, _exp("reward", "epoch"), FakeKoios(epoch_info={670: {"total_rewards": "99"}}))
    assert not bad.ok
    unknown = check_partition(p, _exp("reward", "epoch"), FakeKoios(epoch_info={670: {"total_rewards": None}}))
    assert unknown.ok and unknown.warnings


def test_epoch_stake_compares_with_active_stake_two_epochs_later(tmp_path):
    t = pa.table({"amount": pa.array([10, 20], type=pa.int64())})
    p = _write(tmp_path, "epoch_stake", t, partition="670", written=epoch_start(671) + timedelta(hours=1),
               ptype="epoch")
    r = check_partition(p, _exp("epoch_stake", "epoch"), FakeKoios(epoch_info={672: {"active_stake": "30"}}))
    assert r.ok and "epoch 672" in r.verified[0]


def test_adapot_vs_koios_totals(tmp_path):
    t = pa.table({k: pa.array([v], type=pa.int64()) for k, v in
                  {"treasury": 1, "reserves": 2, "fees": 3, "deposits_stake": 4}.items()})
    p = _write(tmp_path, "adapot", t, partition="672", written=epoch_start(672) + timedelta(hours=1),
               ptype="epoch")
    good = {672: {"treasury": "1", "reserves": "2", "fees": "3", "deposits_stake": "4"}}
    assert check_partition(p, _exp("adapot", "epoch"), FakeKoios(totals=good)).ok
    bad = {672: {"treasury": "1", "reserves": "2", "fees": "9", "deposits_stake": "4"}}
    r = check_partition(p, _exp("adapot", "epoch"), FakeKoios(totals=bad))
    assert not r.ok and "fees" in r.reasons[0]


# --------------------------------------------------------------------------- scanner

def test_scanner_ignores_zero_byte_files(tmp_path):
    folder = tmp_path / "voting_procedure" / "date=2026-12-03"
    folder.mkdir(parents=True)
    for name in ["ducklake-a.parquet", "ducklake-b.parquet", "ducklake-c.parquet"]:
        (folder / name).write_bytes(b"")
    (folder / "ducklake-z.parquet").write_bytes(b"real data")
    parts = scan_exporter(str(tmp_path), _exp("voting_procedure"))
    assert len(parts) == 1
    assert parts[0].file_path.endswith("ducklake-z.parquet")
    assert parts[0].candidate_count == 1
    assert parts[0].file_mtime is not None


def test_scanner_counts_multiple_real_files(tmp_path):
    folder = tmp_path / "block" / "date=2017-09-30"
    folder.mkdir(parents=True)
    (folder / "ducklake-a.parquet").write_bytes(b"big")
    (folder / "ducklake-b.parquet").write_bytes(b"tiny")
    parts = scan_exporter(str(tmp_path), _exp("block"))
    assert parts[0].candidate_count == 2


def test_scanner_keeps_partition_with_only_empty_files(tmp_path):
    folder = tmp_path / "block" / "date=2026-12-04"
    folder.mkdir(parents=True)
    (folder / "ducklake-a.parquet").write_bytes(b"")
    parts = scan_exporter(str(tmp_path), _exp("block"))
    assert len(parts) == 1 and parts[0].file_size == 0
