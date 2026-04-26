"""
Storage layer — S3 Parquet writer with in-memory buffer + Athena manager.
Buffers records in memory, flushes to S3 as Parquet every N records or T seconds.
"""
import io
import logging
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)


class S3ParquetWriter:
    """
    Buffers records per (symbol, data_type) and flushes to S3 as Parquet.
    Partition layout: s3://{bucket}/{data_type}/symbol={symbol}/date={YYYY-MM-DD}/
    """

    def __init__(
        self,
        bucket: str,
        prefix: str = "crypto",
        flush_records: int = 1000,
        flush_seconds: float = 60.0,
        region: str = "us-east-1",
    ):
        self._bucket        = bucket
        self._prefix        = prefix
        self._flush_records = flush_records
        self._flush_seconds = flush_seconds
        self._s3            = boto3.client("s3", region_name=region)
        self._buffers: dict[tuple, list] = defaultdict(list)
        self._last_flush:  dict[tuple, float] = defaultdict(float)

    def write(self, data_type: str, symbol: str, record: dict) -> None:
        """Buffer a record; flush if thresholds are met."""
        key = (data_type, symbol)
        self._buffers[key].append(record)

        count = len(self._buffers[key])
        age   = time.time() - self._last_flush[key]

        if count >= self._flush_records or age >= self._flush_seconds:
            self._flush(data_type, symbol)

    def _flush(self, data_type: str, symbol: str) -> None:
        key     = (data_type, symbol)
        records = self._buffers.pop(key, [])
        if not records:
            return

        self._last_flush[key] = time.time()
        now = datetime.now(timezone.utc)
        s3_key = (
            f"{self._prefix}/{data_type}/"
            f"symbol={symbol}/"
            f"date={now.strftime('%Y-%m-%d')}/"
            f"{now.strftime('%H%M%S')}_{int(now.timestamp())}.parquet"
        )

        try:
            df    = pd.DataFrame(records)
            table = pa.Table.from_pandas(df)
            buf   = io.BytesIO()
            pq.write_table(table, buf, compression="snappy")
            buf.seek(0)
            self._s3.put_object(Bucket=self._bucket, Key=s3_key, Body=buf.read())
            logger.info(f"Flushed {len(records)} {data_type} records for {symbol} → s3://{self._bucket}/{s3_key}")
        except Exception as e:
            logger.error(f"S3 flush failed for {symbol}/{data_type}: {e}")
            # Re-buffer on failure (best-effort)
            self._buffers[key].extend(records)

    def flush_all(self) -> None:
        """Force-flush all buffers (call on shutdown)."""
        for data_type, symbol in list(self._buffers.keys()):
            self._flush(data_type, symbol)


class AthenaManager:
    """Create/repair Athena tables for the crypto data lake."""

    def __init__(self, database: str, workgroup: str = "primary", region: str = "us-east-1"):
        self._db        = database
        self._workgroup = workgroup
        self._athena    = boto3.client("athena", region_name=region)

    def _run(self, sql: str) -> str:
        r = self._athena.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": self._db},
            WorkGroup=self._workgroup,
        )
        return r["QueryExecutionId"]

    def repair_partitions(self, table: str) -> str:
        return self._run(f"MSCK REPAIR TABLE {table}")

    def query(self, sql: str) -> str:
        return self._run(sql)
