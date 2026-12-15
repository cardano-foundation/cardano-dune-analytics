"""Pre-upload data checks: never upload a partial or empty partition.

Every partition the uploader is about to send to S3 goes through
`check_partition`. A partition is *held* (not uploaded, retried on the next
run) when any blocking check fails. Checks that need Koios degrade to
warnings when Koios is unreachable; the structural checks still run.

Why these checks exist:
- 25 Nov / 6 Dec 2026: the source exported a day while it was still in
  progress and the uploader sent the partial files to S3.
- 5 Dec 2026: the source left 0-byte parquet files next to the real one and
  the uploader picked an empty file.
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

import duckdb

from .koios import KoiosClient, KoiosUnavailable
from .models import ExporterDef, PartitionInfo

logger = logging.getLogger("yaci_s3.quality")

# Mainnet Shelley epoch arithmetic: epoch 208 started 2020-07-29 21:44:51 UTC,
# every epoch lasts 432,000 s (5 days).
SHELLEY_START_EPOCH = 208
SHELLEY_START_TIME = 1596059091
EPOCH_LENGTH = 432000

# Rows in these tables are timestamped by this column (all others: block_time).
TIME_COLUMN = {"tx_input": "spent_block_time"}
# Block-number column per table, where one exists.
BLOCK_COLUMN = {
    "block": "number",
    "tx_input": "spent_at_block",
    "transaction": "block",
    "transaction_scripts": "block",
    "transaction_metadata": "block",
    "assets": "block",
    "voting_procedure": "block",
    "gov_action_proposal": "block",
}
# Tables with rows every few minutes: the last row must fall in the final
# hour of the day (observed: last row is always within the final 4 blocks).
DENSE_TABLES = {"block", "transaction", "tx_input", "address_utxo",
                "transaction_scripts", "transaction_metadata"}
# Every transaction of the day appears in these tables (observed ratio >= 0.9999).
TX_COVERAGE = {
    "tx_input": ("spent_tx_hash", "inputs"),
    "address_utxo": ("tx_hash", "outputs"),
}
TX_COVERAGE_MIN_RATIO = 0.999
DENSE_LAST_ROW_WINDOW = timedelta(hours=1)


def epoch_start(epoch: int) -> datetime:
    return datetime.fromtimestamp(
        SHELLEY_START_TIME + (epoch - SHELLEY_START_EPOCH) * EPOCH_LENGTH, timezone.utc)


def epoch_at(ts: datetime) -> int:
    return SHELLEY_START_EPOCH + int((ts.timestamp() - SHELLEY_START_TIME) // EPOCH_LENGTH)


def day_bounds(day: str):
    start = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return start, start + timedelta(days=1)


@dataclass
class QualityResult:
    exporter: str
    partition_value: str
    rows: Optional[int] = None
    summary: str = ""                                   # what the file contains
    verified: List[str] = field(default_factory=list)   # checks that passed against Koios
    reasons: List[str] = field(default_factory=list)    # blocking problems -> hold
    warnings: List[str] = field(default_factory=list)   # non-blocking notes

    @property
    def ok(self) -> bool:
        return not self.reasons

    def to_dict(self) -> dict:
        return {
            "rows": self.rows,
            "summary": self.summary,
            "verified": self.verified,
            "reasons": self.reasons,
            "warnings": self.warnings,
        }


def _fmt(n) -> str:
    return f"{n:,}" if isinstance(n, int) else str(n)


def _rows(n: int) -> str:
    return f"{n:,} row" if n == 1 else f"{n:,} rows"


def _hhmm(ts: Optional[datetime]) -> str:
    return ts.astimezone(timezone.utc).strftime("%H:%M") if ts else "?"


def _connect():
    conn = duckdb.connect()
    conn.execute("SET threads=1")
    conn.execute("SET memory_limit='300MB'")
    conn.execute("SET TimeZone='UTC'")
    return conn


def check_partition(
    partition: PartitionInfo,
    exporter: ExporterDef,
    koios: Optional[KoiosClient],
    now: Optional[datetime] = None,
) -> QualityResult:
    """Run all checks for one partition. Never raises."""
    now = now or datetime.now(timezone.utc)
    result = QualityResult(exporter=exporter.name, partition_value=partition.partition_value)

    if partition.candidate_count > 1:
        result.reasons.append(
            f"{partition.candidate_count} non-empty parquet files in the folder "
            f"(expected 1, cannot tell which is complete)")
        return result
    if partition.file_size == 0:
        result.reasons.append("file is empty (0 bytes)")
        return result

    try:
        conn = _connect()
    except Exception as e:  # pragma: no cover - duckdb init failure
        result.reasons.append(f"cannot start DuckDB: {e}")
        return result
    try:
        if exporter.partition_type == "daily":
            _check_daily(conn, partition, exporter, koios, now, result)
        else:
            _check_epoch(conn, partition, exporter, koios, now, result)
    except Exception as e:
        logger.exception("Quality check crashed for %s/%s", exporter.name, partition.partition_value)
        result.reasons.append(f"could not read parquet: {e}")
    finally:
        conn.close()
    return result


# --------------------------------------------------------------------------- daily

def _check_daily(conn, partition, exporter, koios, now, result: QualityResult):
    day = partition.partition_value
    start, end = day_bounds(day)
    path = partition.file_path.replace("'", "''")
    src = f"read_parquet('{path}')"

    if now < end:
        result.reasons.append(f"day {day} has not finished yet")
        return

    written = partition.file_mtime
    if written is not None and written < end:
        result.reasons.append(
            f"partial export: file written {written:%Y-%m-%d %H:%M} UTC, before the day ended")

    tcol = TIME_COLUMN.get(exporter.name, "block_time")
    # epoch() -> seconds as DOUBLE: returning TIMESTAMPTZ to Python needs pytz.
    rows, tmin, tmax = conn.execute(
        f"SELECT count(*), epoch(min({tcol})), epoch(max({tcol})) FROM {src}").fetchone()
    result.rows = rows
    tmin = datetime.fromtimestamp(tmin, timezone.utc) if tmin is not None else None
    tmax = datetime.fromtimestamp(tmax, timezone.utc) if tmax is not None else None

    if rows == 0:
        if exporter.sparse:
            result.summary = "0 rows"
            result.warnings.append("no rows for this day")
        else:
            result.reasons.append("file has 0 rows")
        return

    result.summary = f"{_rows(rows)}, {_hhmm(tmin)}–{_hhmm(tmax)} UTC"
    if tmin < start or tmax >= end:
        result.reasons.append(
            f"rows outside {day}: {tmin:%Y-%m-%d %H:%M}–{tmax:%Y-%m-%d %H:%M} UTC")
    if exporter.name in DENSE_TABLES and tmax < end - DENSE_LAST_ROW_WINDOW:
        result.reasons.append(f"data stops at {_hhmm(tmax)} UTC (expected rows until ~23:59)")

    try:
        koios_blocks = koios.blocks_for_day(day) if koios else None
    except KoiosUnavailable as e:
        koios_blocks = None
        result.warnings.append(f"not verified against Koios ({e})")
    if koios_blocks is None:
        return

    koios_tx = sum(koios_blocks.values())
    if exporter.name == "block":
        _check_blocks(conn, src, koios_blocks, result)
    elif exporter.name == "transaction":
        _check_transactions(conn, src, koios_blocks, koios_tx, result)
    elif exporter.name in TX_COVERAGE:
        col, verb = TX_COVERAGE[exporter.name]
        covered = conn.execute(f"SELECT count(DISTINCT {col}) FROM {src}").fetchone()[0]
        ratio = covered / koios_tx if koios_tx else 1.0
        text = f"{verb} of {_fmt(covered)}/{_fmt(koios_tx)} tx"
        if ratio < TX_COVERAGE_MIN_RATIO:
            result.reasons.append(f"only {text} (Koios), {ratio:.1%}")
        else:
            result.summary += f"; {text}"
            result.verified.append("tx coverage vs Koios")

    bcol = BLOCK_COLUMN.get(exporter.name)
    if bcol and exporter.name not in ("block", "transaction"):
        lo, hi = min(koios_blocks), max(koios_blocks)
        bmin, bmax = conn.execute(f"SELECT min({bcol}), max({bcol}) FROM {src}").fetchone()
        if bmin < lo or bmax > hi:
            result.reasons.append(
                f"block range #{_fmt(bmin)}–#{_fmt(bmax)} outside the day's blocks "
                f"#{_fmt(lo)}–#{_fmt(hi)} (Koios)")


def _check_blocks(conn, src, koios_blocks: Dict[int, int], result: QualityResult):
    ours = dict(conn.execute(f"SELECT number, no_of_txs FROM {src}").fetchall())
    missing = sorted(set(koios_blocks) - set(ours))
    extra = sorted(set(ours) - set(koios_blocks))
    tx_diff = [h for h in koios_blocks if h in ours and ours[h] != koios_blocks[h]]
    lo, hi = min(koios_blocks), max(koios_blocks)
    result.summary = (f"{_fmt(len(ours))} blocks #{_fmt(min(ours))}–#{_fmt(max(ours))}, "
                      f"{result.summary.split(', ', 1)[1]}")
    if missing:
        result.reasons.append(
            f"missing {_fmt(len(missing))} of {_fmt(len(koios_blocks))} blocks "
            f"(first missing #{_fmt(missing[0])}, last #{_fmt(missing[-1])}; day is #{_fmt(lo)}–#{_fmt(hi)})")
    if extra:
        result.reasons.append(f"{_fmt(len(extra))} blocks not on this day per Koios (e.g. #{_fmt(extra[0])})")
    if tx_diff:
        result.reasons.append(f"tx count differs from Koios in {_fmt(len(tx_diff))} blocks (e.g. #{_fmt(tx_diff[0])})")
    if not (missing or extra or tx_diff):
        result.verified.append("all blocks + tx counts match Koios")


def _check_transactions(conn, src, koios_blocks, koios_tx, result: QualityResult):
    per_block = dict(conn.execute(f"SELECT block, count(*) FROM {src} GROUP BY 1").fetchall())
    dups = conn.execute(f"SELECT count(*) - count(DISTINCT tx_hash) FROM {src}").fetchone()[0]
    ours = sum(per_block.values())
    diff_blocks = [h for h, n in koios_blocks.items() if per_block.get(h, 0) != n]
    result.summary = f"{_fmt(ours)} tx, {result.summary.split(', ', 1)[1]}"
    if ours != koios_tx or diff_blocks:
        detail = f"{_fmt(ours)} of {_fmt(koios_tx)} tx (Koios)"
        if diff_blocks:
            detail += f", {_fmt(len(diff_blocks))} blocks differ (first #{_fmt(min(diff_blocks))})"
        result.reasons.append(f"incomplete: {detail}")
    if dups:
        result.reasons.append(f"{_fmt(dups)} duplicate tx_hash rows")
    if not result.reasons:
        result.verified.append("tx per block match Koios")


# --------------------------------------------------------------------------- epoch

def _check_epoch(conn, partition, exporter, koios, now, result: QualityResult):
    epoch = int(partition.partition_value)
    path = partition.file_path.replace("'", "''")
    src = f"read_parquet('{path}')"

    started = epoch_start(epoch)
    written = partition.file_mtime
    if written is not None and written < started:
        result.reasons.append(
            f"file written {written:%Y-%m-%d %H:%M} UTC, before epoch {epoch} started "
            f"({started:%Y-%m-%d %H:%M} UTC)")

    rows = conn.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    result.rows = rows
    result.summary = _rows(rows)
    if rows == 0 and not exporter.sparse:
        result.reasons.append("file has 0 rows")
        return

    try:
        if exporter.name == "adapot":
            _check_adapot(conn, src, epoch, koios, result)
        elif exporter.name == "reward":
            total = int(conn.execute(f"SELECT coalesce(sum(amount), 0) FROM {src}").fetchone()[0])
            info = koios.epoch_info(epoch) if koios else None
            _compare_total(result, "rewards", total, info and info.get("total_rewards"),
                           f"Koios total_rewards for epoch {epoch}")
        elif exporter.name == "epoch_stake":
            # A stake snapshot taken in epoch N becomes the active stake of epoch N+2.
            total = int(conn.execute(f"SELECT coalesce(sum(amount), 0) FROM {src}").fetchone()[0])
            info = koios.epoch_info(epoch + 2) if koios else None
            _compare_total(result, "stake", total, info and info.get("active_stake"),
                           f"Koios active_stake of epoch {epoch + 2}")
    except KoiosUnavailable as e:
        result.warnings.append(f"not verified against Koios ({e})")


def _compare_total(result: QualityResult, label: str, ours: int, koios_value, source: str):
    if koios_value is None:
        result.warnings.append(f"{source} not published yet, total not verified")
        return
    koios_value = int(koios_value)
    ada = ours / 1_000_000
    result.summary += f", {label} {ada:,.0f} ADA"
    if ours != koios_value:
        result.reasons.append(
            f"{label} total {_fmt(ours)} ≠ {source} {_fmt(koios_value)} lovelace")
    else:
        result.verified.append(f"{label} total = {source}")


def _check_adapot(conn, src, epoch: int, koios, result: QualityResult):
    totals = koios.totals(epoch) if koios else None
    if totals is None:
        result.warnings.append(f"Koios totals for epoch {epoch} not available, not verified")
        return
    fields = ["treasury", "reserves", "fees", "deposits_stake"]
    row = conn.execute(f"SELECT {', '.join(fields)} FROM {src} LIMIT 1").fetchone()
    bad = [f"{name} {_fmt(int(ours))} ≠ Koios {_fmt(int(totals.get(name, 0)))}"
           for name, ours in zip(fields, row) if int(ours) != int(totals.get(name, 0))]
    if bad:
        result.reasons.append("ADA pots differ from Koios: " + "; ".join(bad))
    else:
        result.verified.append("treasury/reserves/fees/deposits match Koios")
