"""Orchestrator: scan -> validate -> upload -> track."""

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

from .config import AppConfig
from .db import TrackingDB
from .koios import KoiosClient
from .models import ExporterDef, PartitionInfo, UploadRecord
from .quality import check_partition, day_bounds
from .scanner import scan_exporter
from .uploader import S3Uploader, UPLOAD_MAX_RETRIES
from .validator import validate_partition

logger = logging.getLogger("yaci_s3.orchestrator")


def _fmt_duration(seconds: float) -> str:
    """Format duration as human-readable string."""
    if seconds < 1:
        return f"{seconds * 1000:.0f}ms"
    if seconds < 60:
        return f"{seconds:.1f}s"
    minutes = int(seconds // 60)
    secs = seconds % 60
    return f"{minutes}m{secs:.1f}s"


def process_exporter(
    exporter: ExporterDef,
    config: AppConfig,
    db: TrackingDB,
    uploader: S3Uploader,
    dry_run: bool = False,
    skip_validation: bool = False,
    partition_filter: Optional[set] = None,
    koios: Optional[KoiosClient] = None,
    quality_checks: bool = True,
    force: bool = False,
    now: Optional[datetime] = None,
) -> dict:
    """Process a single exporter: scan, check, validate, upload, track.

    quality_checks: run the pre-upload data checks (quality.py) and hold back
        any partition that is partial, empty or does not match Koios.
    force: re-upload partitions even if they were uploaded before (replaces
        the S3 object). Only meaningful together with a partition filter.

    Returns a summary dict with counts, timing and per-partition details.
    """
    exporter_start = time.monotonic()
    now = now or datetime.now(timezone.utc)

    summary = {
        "exporter": exporter.name,
        "partition_type": exporter.partition_type,
        "scanned": 0,
        "skipped_existing": 0,
        "skipped_unfinished": 0,
        "validated": 0,
        "validation_errors": 0,
        "held": 0,
        "uploaded": 0,
        "upload_errors": 0,
        "details": [],
        "timings": {},
    }

    # Step 1: Scan
    t0 = time.monotonic()
    partitions = scan_exporter(config.base_data_path, exporter)
    summary["scanned"] = len(partitions)
    scan_dur = time.monotonic() - t0
    summary["timings"]["scan"] = scan_dur
    logger.info("[%s] Scan: found %d partitions (%s)", exporter.name, len(partitions), _fmt_duration(scan_dur))

    # Step 1b: Apply partition filter if specified
    if partition_filter:
        partitions = [p for p in partitions if p.partition_value in partition_filter]
        logger.info("[%s] Partition filter: %d matched from %s", exporter.name, len(partitions), partition_filter)

    # Step 2: Filter already uploaded
    t0 = time.monotonic()
    uploaded_set = set() if force else db.get_uploaded_partitions(exporter.name)
    new_partitions = [p for p in partitions if p.partition_value not in uploaded_set]
    summary["skipped_existing"] = len(partitions) - len(new_partitions)

    # Never consider a day that has not finished yet (the source exports the
    # current day while it is still in progress).
    if exporter.partition_type == "daily":
        finished = [p for p in new_partitions if day_bounds(p.partition_value)[1] <= now]
        summary["skipped_unfinished"] = len(new_partitions) - len(finished)
        new_partitions = finished
    filter_dur = time.monotonic() - t0
    summary["timings"]["filter"] = filter_dur
    logger.info(
        "[%s] Filter: %d new, %d already uploaded (%s)",
        exporter.name, len(new_partitions), summary["skipped_existing"], _fmt_duration(filter_dur),
    )

    if not new_partitions:
        total_dur = time.monotonic() - exporter_start
        summary["timings"]["total"] = total_dur
        logger.info("[%s] No new partitions, done (%s total)", exporter.name, _fmt_duration(total_dur))
        return summary

    total_validate_dur = 0.0
    total_upload_dur = 0.0

    total_quality_dur = 0.0

    for i, partition in enumerate(new_partitions, 1):
        part_label = f"{exporter.name}/{partition.partition_value}"
        detail = {
            "exporter": exporter.name,
            "partition": partition.partition_value,
            "partition_type": exporter.partition_type,
            "file": Path(partition.file_path).name,
            "file_size": partition.file_size,
            "forced": force,
        }

        # Step 2b: Data checks (partial / empty / Koios) -> hold back on failure
        if quality_checks:
            t0 = time.monotonic()
            q = check_partition(partition, exporter, koios, now=now)
            total_quality_dur += time.monotonic() - t0
            detail.update(q.to_dict())
            if not q.ok:
                logger.warning("[%s] HOLD %s: %s", exporter.name, partition.partition_value, "; ".join(q.reasons))
                if not dry_run:
                    db.record_quality_hold(exporter.name, partition.partition_value, q.rows, "; ".join(q.reasons))
                summary["held"] += 1
                summary["details"].append({**detail, "status": "held"})
                continue
            logger.info("[%s] OK checks %s: %s%s", exporter.name, partition.partition_value, q.summary,
                        f" | warnings: {'; '.join(q.warnings)}" if q.warnings else "")

        # Step 3: Validate
        if not skip_validation:
            t0 = time.monotonic()
            result = validate_partition(partition, exporter, config)
            v_dur = time.monotonic() - t0
            total_validate_dur += v_dur
            summary["validated"] += 1

            if not result.is_valid:
                logger.warning(
                    "[%s] FAIL validate %s: %s (%s)",
                    exporter.name, partition.partition_value, result.error_details, _fmt_duration(v_dur),
                )
                if not dry_run:
                    db.record_validation_error(result)
                summary["validation_errors"] += 1
                summary["details"].append({**detail, "status": "held",
                                           "reasons": [f"PG validation: {result.error_details}"]})
                continue

            logger.info(
                "[%s] OK validate %s: rows=%d, slots=[%s,%s] (%s)",
                exporter.name, partition.partition_value,
                result.pq_stats.row_count,
                result.pq_stats.min_slot, result.pq_stats.max_slot,
                _fmt_duration(v_dur),
            )
            pq_stats = result.pq_stats
        else:
            pq_stats = None

        # Step 4: Upload
        t0 = time.monotonic()
        s3_key = uploader.upload(partition, dry_run=dry_run)
        u_dur = time.monotonic() - t0
        total_upload_dur += u_dur

        if s3_key is None:
            logger.error("[%s] FAIL upload %s (%s)", exporter.name, partition.partition_value, _fmt_duration(u_dur))
            db.record_upload_error(
                exporter=exporter.name,
                partition_value=partition.partition_value,
                file_path=partition.file_path,
                file_size=partition.file_size,
                error_details=f"Upload failed after {UPLOAD_MAX_RETRIES} attempts ({_fmt_duration(u_dur)})",
                attempts=UPLOAD_MAX_RETRIES,
            )
            summary["upload_errors"] += 1
            summary["details"].append({**detail, "status": "upload_failed"})
            continue

        size_mb = partition.file_size / (1024 * 1024)
        logger.info(
            "[%s] OK upload %s [%d/%d]: %.1fMB -> %s (%s)",
            exporter.name, partition.partition_value,
            i, len(new_partitions), size_mb, s3_key, _fmt_duration(u_dur),
        )

        # Step 5: Record in tracking DB (skip in dry-run)
        if not dry_run:
            row_count = pq_stats.row_count if pq_stats else (detail.get("rows") or 0)
            min_slot = pq_stats.min_slot if pq_stats else None
            max_slot = pq_stats.max_slot if pq_stats else None

            db.record_upload(UploadRecord(
                exporter=exporter.name,
                partition_value=partition.partition_value,
                s3_key=s3_key,
                file_name=Path(partition.file_path).name,
                row_count=row_count,
                min_slot=min_slot,
                max_slot=max_slot,
                file_size=partition.file_size,
            ))
        summary["uploaded"] += 1
        if not dry_run:
            db.clear_errors_for_partition(exporter.name, partition.partition_value)
        summary["details"].append({**detail, "status": "dry_run" if dry_run else "uploaded", "s3_key": s3_key})

    total_dur = time.monotonic() - exporter_start
    summary["timings"]["checks"] = total_quality_dur
    summary["timings"]["validate"] = total_validate_dur
    summary["timings"]["upload"] = total_upload_dur
    summary["timings"]["total"] = total_dur

    logger.info(
        "[%s] Complete: %d uploaded, %d held, %d errors, %d validation failures | "
        "scan=%s, checks=%s, validate=%s, upload=%s, total=%s",
        exporter.name,
        summary["uploaded"], summary["held"], summary["upload_errors"], summary["validation_errors"],
        _fmt_duration(scan_dur),
        _fmt_duration(total_quality_dur),
        _fmt_duration(total_validate_dur),
        _fmt_duration(total_upload_dur),
        _fmt_duration(total_dur),
    )

    return summary


def run(
    config: AppConfig,
    exporter_names: Optional[List[str]] = None,
    parallel: int = 1,
    dry_run: bool = False,
    skip_validation: bool = False,
    partition_filter: Optional[set] = None,
    quality_checks: bool = True,
    force: bool = False,
):
    """Run the upload pipeline for specified exporters."""
    pipeline_start = time.monotonic()
    now = datetime.now(timezone.utc)

    db = TrackingDB(config.sqlite_path)
    uploader = S3Uploader(config.s3_bucket, aws_profile=config.aws_profile)
    koios = KoiosClient() if quality_checks else None
    opts = dict(koios=koios, quality_checks=quality_checks, force=force, now=now)

    if exporter_names:
        exporters = []
        for name in exporter_names:
            if name not in config.exporters:
                logger.error("Unknown exporter: '%s'", name)
                continue
            exporters.append(config.exporters[name])
    else:
        exporters = list(config.exporters.values())

    if not exporters:
        logger.error("No exporters to process")
        return

    if partition_filter:
        logger.info(
            "Starting pipeline: %d exporters, partitions=%s, dry_run=%s, skip_validation=%s",
            len(exporters), partition_filter, dry_run, skip_validation,
        )
    else:
        logger.info(
            "Starting pipeline: %d exporters, parallel=%d, dry_run=%s, skip_validation=%s",
            len(exporters), parallel, dry_run, skip_validation,
        )

    summaries = []

    if parallel <= 1:
        for exp in exporters:
            try:
                s = process_exporter(exp, config, db, uploader, dry_run, skip_validation, partition_filter, **opts)
            except Exception as e:
                logger.error("Exporter '%s' failed: %s", exp.name, e)
                s = {"exporter": exp.name, "error": str(e)}
            summaries.append(s)
    else:
        with ThreadPoolExecutor(max_workers=parallel) as pool:
            futures = {
                pool.submit(
                    process_exporter, exp, config,
                    db, uploader, dry_run, skip_validation, partition_filter, **opts,
                ): exp.name
                for exp in exporters
            }
            for future in as_completed(futures):
                name = futures[future]
                try:
                    s = future.result()
                    summaries.append(s)
                except Exception as e:
                    logger.error("Exporter '%s' failed: %s", name, e)
                    summaries.append({"exporter": name, "error": str(e)})

    expected = expected_partitions(config, db, [e.name for e in exporters], now, summaries)
    db.close()

    pipeline_dur = time.monotonic() - pipeline_start

    # Print summary
    logger.info("=" * 70)
    logger.info("Pipeline complete in %s. Summary:", _fmt_duration(pipeline_dur))
    logger.info("-" * 70)
    for s in sorted(summaries, key=lambda x: x["exporter"]):
        if "error" in s:
            logger.info("  %-30s FAILED: %s", s["exporter"], s["error"])
        else:
            timings = s.get("timings", {})
            logger.info(
                "  %-30s scanned=%-3d new=%-3d validated=%-3d errors=%-3d held=%-3d uploaded=%-3d  [%s]",
                s["exporter"],
                s["scanned"],
                s["scanned"] - s["skipped_existing"],
                s["validated"],
                s["validation_errors"],
                s.get("held", 0),
                s["uploaded"],
                _fmt_duration(timings.get("total", 0)),
            )
    pending = [e for e in expected if e["state"] != "uploaded"]
    for e in pending:
        logger.info("  PENDING %s %s: %s", e["exporter"], e["partition"], e["state"])
    logger.info("=" * 70)

    return {
        "started_at": now.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "dry_run": dry_run,
        "quality_checks": quality_checks,
        "summaries": summaries,
        "expected": expected,
        "pending": len(pending),
    }


# Epoch tables appear with a lag behind the current epoch: a stake snapshot
# taken in epoch N is exported as epoch_stake N during epoch N+1, rewards
# earned in N during N+2.
EPOCH_LAG = {"adapot": 0, "gov_action_proposal_status": 0, "epoch_stake": 1, "reward": 2}


def expected_partitions(config: AppConfig, db: TrackingDB, exporter_names: List[str],
                        now: datetime, summaries: List[dict]) -> List[dict]:
    """What should be in S3 by now: yesterday for daily tables, the latest
    finished snapshot for epoch tables. Sparse tables are not expected.

    state: uploaded | held | missing_on_server | error
    """
    from datetime import timedelta
    from .quality import epoch_at

    details = [d for s in summaries for d in s.get("details", [])]
    held = {(d["exporter"], d["partition"]): d for d in details
            if d.get("status") in ("held", "upload_failed")}
    done_now = {(d["exporter"], d["partition"]) for d in details
                if d.get("status") in ("uploaded", "dry_run")}
    errors = {s["exporter"]: s["error"] for s in summaries if "error" in s}
    yesterday = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    current_epoch = epoch_at(now)

    expected = []
    for name in exporter_names:
        exp = config.exporters.get(name)
        if exp is None or exp.group != "dune" or exp.sparse:
            continue
        if exp.partition_type == "daily":
            partition = yesterday
        elif name in EPOCH_LAG:
            partition = str(current_epoch - EPOCH_LAG[name])
        else:
            continue

        entry = {"exporter": name, "partition": partition, "partition_type": exp.partition_type}
        if (name, partition) in done_now or partition in db.get_uploaded_partitions(name):
            entry["state"] = "uploaded"
        elif name in errors:
            entry["state"] = "error"
            entry["reason"] = errors[name]
        elif (name, partition) in held:
            entry["state"] = "held"
            entry["reason"] = "; ".join(held[(name, partition)].get("reasons", [])) or held[(name, partition)]["status"]
        else:
            folder = Path(config.base_data_path) / name / (
                f"date={partition}" if exp.partition_type == "daily" else f"epoch={partition}")
            try:
                present = folder.is_dir() and any(folder.glob("*.parquet"))
            except OSError as e:
                present = False
                entry["reason"] = f"cannot read {folder}: {e}"
            entry["state"] = "missing_on_server" if not present else "held"
            entry.setdefault("reason", "not exported by the source yet" if not present
                             else "file present but not uploaded")
        expected.append(entry)
    return expected


def retry_failed(
    config: AppConfig,
    exporter_filter: Optional[str] = None,
    dry_run: bool = False,
    skip_validation: bool = False,
):
    """Retry all failed uploads and validation errors.

    Reads from upload_errors and validation_errors tables, groups by exporter,
    and re-runs the pipeline for those specific partitions.
    """
    pipeline_start = time.monotonic()

    db = TrackingDB(config.sqlite_path)
    failures = db.get_failed_partitions(exporter_filter)

    if not failures:
        logger.info("No failed partitions to retry")
        db.close()
        return

    total_partitions = sum(len(parts) for parts in failures.values())
    logger.info(
        "Retrying %d failed partitions across %d exporters",
        total_partitions, len(failures),
    )
    for exp_name, parts in sorted(failures.items()):
        logger.info("  %s: %s", exp_name, sorted(parts))

    uploader = S3Uploader(config.s3_bucket, aws_profile=config.aws_profile)
    koios = KoiosClient()
    summaries = []

    for exporter_name, partition_values in sorted(failures.items()):
        if exporter_name not in config.exporters:
            logger.warning("Skipping unknown exporter in error records: '%s'", exporter_name)
            continue

        exporter = config.exporters[exporter_name]
        s = process_exporter(
            exporter, config, db, uploader,
            dry_run=dry_run,
            skip_validation=skip_validation,
            partition_filter=partition_values,
            koios=koios,
        )
        summaries.append(s)

        # Clear error records for successfully uploaded partitions
        if not dry_run:
            for pv in partition_values:
                uploaded = db.get_uploaded_partitions(exporter_name)
                if pv in uploaded:
                    db.clear_errors_for_partition(exporter_name, pv)
                    logger.info("[%s] Cleared error records for %s after successful retry", exporter_name, pv)

    db.close()

    pipeline_dur = time.monotonic() - pipeline_start
    logger.info("=" * 70)
    logger.info("Retry complete in %s. Summary:", _fmt_duration(pipeline_dur))
    logger.info("-" * 70)
    for s in sorted(summaries, key=lambda x: x["exporter"]):
        if "error" in s:
            logger.info("  %-30s FAILED: %s", s["exporter"], s["error"])
        else:
            timings = s.get("timings", {})
            logger.info(
                "  %-30s uploaded=%-3d errors=%-3d validation_errors=%-3d  [%s]",
                s["exporter"],
                s["uploaded"], s["upload_errors"], s["validation_errors"],
                _fmt_duration(timings.get("total", 0)),
            )
    logger.info("=" * 70)

    return summaries


def run_external(
    config: AppConfig,
    exporter_names: List[str],
    dry_run: bool = False,
    rebuild: bool = False,
):
    """Run external API-based exporters."""
    from .external import EXTERNAL_EXPORTERS

    pipeline_start = time.monotonic()
    db = TrackingDB(config.sqlite_path)
    uploader = S3Uploader(config.s3_bucket, aws_profile=config.aws_profile)

    summaries = []
    for name in exporter_names:
        if name not in EXTERNAL_EXPORTERS:
            logger.error("Unknown external exporter: '%s'. Available: %s",
                         name, list(EXTERNAL_EXPORTERS.keys()))
            continue

        exporter_cls = EXTERNAL_EXPORTERS[name]
        exporter = exporter_cls(config, db, uploader)
        # Pass rebuild to exporters that support it
        if rebuild and hasattr(exporter, 'run') and 'rebuild' in exporter.run.__code__.co_varnames:
            summary = exporter.run(dry_run=dry_run, rebuild=rebuild)
        else:
            summary = exporter.run(dry_run=dry_run)
        summaries.append(summary)

    db.close()

    pipeline_dur = time.monotonic() - pipeline_start
    logger.info("=" * 70)
    logger.info("External pipeline complete in %s. Summary:", _fmt_duration(pipeline_dur))
    logger.info("-" * 70)
    for s in summaries:
        status = s.get("status", "unknown")
        if status == "failed":
            logger.info("  %-30s FAILED: %s", s["exporter"], s.get("error", ""))
        else:
            logger.info(
                "  %-30s fetched=%-5d exported=%-5d",
                s["exporter"], s["records_fetched"], s["records_exported"],
            )
    logger.info("=" * 70)

    return summaries


def run_internal(
    config: AppConfig,
    job_name: str,
    rebuild: bool = False,
    dates: Optional[List[str]] = None,
    dry_run: bool = False,
):
    """Run an internal job (e.g., drep_profile)."""
    from .internal import INTERNAL_JOBS

    if job_name not in INTERNAL_JOBS:
        logger.error("Unknown internal job: '%s'. Available: %s",
                      job_name, list(INTERNAL_JOBS.keys()))
        return None

    pipeline_start = time.monotonic()
    job_cls = INTERNAL_JOBS[job_name]
    job = job_cls(config)
    summary = job.run(rebuild=rebuild, dates=dates, dry_run=dry_run)

    pipeline_dur = time.monotonic() - pipeline_start
    logger.info("=" * 70)
    logger.info("Internal job '%s' complete in %s", job_name, _fmt_duration(pipeline_dur))
    if summary:
        for k, v in summary.items():
            if k not in ("job",):
                logger.info("  %-25s %s", k, v)
    logger.info("=" * 70)

    return summary


def run_hybrid(
    config: AppConfig,
    exporter_names: List[str],
    dry_run: bool = False,
    partition_filter: Optional[set] = None,
):
    """Run hybrid exporters."""
    from .hybrid import HYBRID_EXPORTERS

    pipeline_start = time.monotonic()
    db = TrackingDB(config.sqlite_path)
    uploader = S3Uploader(config.s3_bucket, aws_profile=config.aws_profile)

    summaries = []
    for name in exporter_names:
        if name not in HYBRID_EXPORTERS:
            logger.error("Unknown hybrid exporter: '%s'. Available: %s",
                          name, list(HYBRID_EXPORTERS.keys()))
            continue

        exporter_cls = HYBRID_EXPORTERS[name]
        exporter = exporter_cls(config, db, uploader)
        summary = exporter.run(dry_run=dry_run, partition_filter=partition_filter)
        summaries.append(summary)

    db.close()

    pipeline_dur = time.monotonic() - pipeline_start
    logger.info("=" * 70)
    logger.info("Hybrid pipeline complete in %s. Summary:", _fmt_duration(pipeline_dur))
    logger.info("-" * 70)
    for s in summaries:
        status = s.get("status", "unknown")
        if status == "failed":
            logger.info("  %-30s FAILED: %s", s["exporter"], s.get("error", ""))
        else:
            logger.info(
                "  %-30s scanned=%-3d enriched=%-3d uploaded=%-3d errors=%-3d",
                s["exporter"], s["scanned"], s["enriched"], s["uploaded"], s["errors"],
            )
    logger.info("=" * 70)

    return summaries


def rebuild_tracking(config: AppConfig):
    """Rebuild SQLite tracking DB from S3 bucket contents."""
    t0 = time.monotonic()
    db = TrackingDB(config.sqlite_path)
    uploader = S3Uploader(config.s3_bucket, aws_profile=config.aws_profile)
    objects = uploader.list_all_objects()
    db.rebuild_from_s3(objects)
    db.close()
    dur = time.monotonic() - t0
    logger.info("Tracking database rebuilt with %d records (%s)", len(objects), _fmt_duration(dur))
