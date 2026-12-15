"""Data models for yaci-s3."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


@dataclass
class ExporterDef:
    """Definition of a parquet exporter."""
    name: str
    pg_table: str
    slot_column: str
    partition_type: str  # "daily" or "epoch"
    group: str = "dune"
    # Sparse tables may legitimately have no rows (or no file) for a day/epoch,
    # e.g. no governance votes that day.
    sparse: bool = False


@dataclass
class PartitionInfo:
    """A discovered local partition."""
    exporter: str
    partition_value: str  # "2024-01-15" for daily, "500" for epoch
    partition_type: str   # "daily" or "epoch"
    file_path: str
    file_size: int = 0
    # Non-empty parquet files found in the partition folder. More than one means
    # the source left several exports behind and we cannot tell which is complete.
    candidate_count: int = 1
    # When the source wrote the file (UTC). A daily file written before the day
    # ended is a partial export.
    file_mtime: Optional[datetime] = None


@dataclass
class ParquetStats:
    """Stats read from a parquet file via DuckDB."""
    row_count: int
    min_slot: Optional[int] = None
    max_slot: Optional[int] = None


@dataclass
class PgStats:
    """Stats read from PostgreSQL."""
    row_count: int
    min_slot: Optional[int] = None
    max_slot: Optional[int] = None


@dataclass
class ValidationResult:
    """Result of validating a partition."""
    exporter: str
    partition_value: str
    is_valid: bool
    pq_stats: Optional[ParquetStats] = None
    pg_stats: Optional[PgStats] = None
    error_details: Optional[str] = None


@dataclass
class UploadRecord:
    """Record of a successful upload."""
    exporter: str
    partition_value: str
    s3_key: str
    file_name: str
    row_count: int
    min_slot: Optional[int]
    max_slot: Optional[int]
    file_size: int
    status: str = "completed"
