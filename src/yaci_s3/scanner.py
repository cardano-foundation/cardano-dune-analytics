"""Filesystem scanner for discovering local parquet partitions."""

import logging
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import List

from .models import ExporterDef, PartitionInfo

logger = logging.getLogger("yaci_s3.scanner")

DATE_RE = re.compile(r"^date=(\d{4}-\d{2}-\d{2})$")
EPOCH_RE = re.compile(r"^epoch=(\d+)$")


def scan_exporter(base_path: str, exporter: ExporterDef) -> List[PartitionInfo]:
    """Discover all partitions for a given exporter under base_path/{exporter.name}/."""
    exporter_dir = Path(base_path) / exporter.name
    if not exporter_dir.is_dir():
        logger.warning("Exporter directory not found: %s", exporter_dir)
        return []

    partitions = []
    for entry in sorted(exporter_dir.iterdir()):
        if not entry.is_dir():
            continue

        if exporter.partition_type == "daily":
            m = DATE_RE.match(entry.name)
            if not m:
                continue
            partition_value = m.group(1)
            expected_file = f"{exporter.name}-{partition_value}.parquet"
        elif exporter.partition_type == "epoch":
            m = EPOCH_RE.match(entry.name)
            if not m:
                continue
            partition_value = m.group(1)
            expected_file = f"{exporter.name}-epoch-{partition_value}.parquet"
        else:
            continue

        parquet_path = entry / expected_file
        candidate_count = 1
        if not parquet_path.is_file():
            # yaci-store names files ducklake-<uuid>.parquet. The source can leave
            # 0-byte files from failed exports next to the real one, so ignore
            # empty files; if none is non-empty, keep an empty one so the quality
            # check reports it instead of the partition silently disappearing.
            parquet_files = sorted(entry.glob("*.parquet"))
            if not parquet_files:
                logger.debug("No parquet file in %s", entry)
                continue
            non_empty = [p for p in parquet_files if p.stat().st_size > 0]
            candidate_count = len(non_empty)
            parquet_path = non_empty[0] if non_empty else parquet_files[0]

        stat = parquet_path.stat()
        partitions.append(PartitionInfo(
            exporter=exporter.name,
            partition_value=partition_value,
            partition_type=exporter.partition_type,
            file_path=str(parquet_path),
            file_size=stat.st_size,
            candidate_count=max(candidate_count, 1),
            file_mtime=datetime.fromtimestamp(stat.st_mtime, timezone.utc),
        ))

    logger.info("Found %d partitions for exporter '%s'", len(partitions), exporter.name)
    return partitions
