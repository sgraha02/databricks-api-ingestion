"""
Incremental load tracking using Delta tables
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp, max as spark_max
from datetime import datetime
from typing import Optional, Any
import logging

logger = logging.getLogger(__name__)


class IncrementalTracker:
    """
    Tracks incremental load state using Delta tables
    """

    def __init__(self, spark: SparkSession, checkpoint_table: str, source_name: str):
        """
        Initialize incremental tracker

        Args:
            spark: SparkSession instance
            checkpoint_table: Fully qualified checkpoint table name
            source_name: Unique identifier for the data source
        """
        self.spark = spark
        self.checkpoint_table = checkpoint_table
        self.source_name = source_name
        self._ensure_checkpoint_table()

    def _ensure_checkpoint_table(self):
        """
        Create checkpoint table if it doesn't exist
        """
        try:
            # Check if table exists
            self.spark.sql(f"DESCRIBE TABLE {self.checkpoint_table}")
            logger.info(f"Checkpoint table exists: {self.checkpoint_table}")
        except Exception:
            # Create checkpoint table
            logger.info(f"Creating checkpoint table: {self.checkpoint_table}")
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {self.checkpoint_table} (
                    source_name STRING,
                    last_load_timestamp TIMESTAMP,
                    last_load_date DATE,
                    records_loaded BIGINT,
                    status STRING,
                    error_message STRING,
                    updated_at TIMESTAMP
                )
                USING DELTA
                PARTITIONED BY (source_name)
            """)

    def get_last_load_timestamp(self) -> Optional[datetime]:
        """
        Get the timestamp of the last successful load

        Returns:
            Last load timestamp or None if no previous load
        """
        try:
            result = self.spark.sql(f"""
                SELECT MAX(last_load_timestamp) as max_timestamp
                FROM {self.checkpoint_table}
                WHERE source_name = '{self.source_name}'
                AND status = 'SUCCESS'
            """).collect()

            if result and result[0]['max_timestamp']:
                last_timestamp = result[0]['max_timestamp']
                logger.info(f"Last successful load timestamp: {last_timestamp}")
                return last_timestamp
            else:
                logger.info("No previous successful load found")
                return None
        except Exception as e:
            logger.warning(f"Error retrieving last load timestamp: {e}")
            return None

    def get_last_load_value(self, field_name: str, target_table: str) -> Optional[Any]:
        """
        Get the maximum value of a specific field from the target table
        Useful for incremental loads based on ID or timestamp fields

        Args:
            field_name: Name of the field to get max value from
            target_table: Fully qualified target table name

        Returns:
            Maximum value or None if table is empty
        """
        try:
            # Check if target table exists
            self.spark.sql(f"DESCRIBE TABLE {target_table}")

            result = self.spark.sql(f"""
                SELECT MAX({field_name}) as max_value
                FROM {target_table}
            """).collect()

            if result and result[0]['max_value']:
                max_value = result[0]['max_value']
                logger.info(f"Last {field_name} value: {max_value}")
                return max_value
            else:
                logger.info(f"No data found in {target_table}")
                return None
        except Exception as e:
            logger.warning(f"Error retrieving last value from {target_table}: {e}")
            return None

    def record_load_start(self) -> datetime:
        """
        Record the start of a load operation

        Returns:
            Start timestamp
        """
        start_time = datetime.now()
        logger.info(f"Recording load start for {self.source_name} at {start_time}")

        data = [(
            self.source_name,
            start_time,
            start_time.date(),
            0,
            "IN_PROGRESS",
            None,
            start_time
        )]

        columns = [
            "source_name",
            "last_load_timestamp",
            "last_load_date",
            "records_loaded",
            "status",
            "error_message",
            "updated_at"
        ]

        df = self.spark.createDataFrame(data, columns)
        df.write.format("delta").mode("append").saveAsTable(self.checkpoint_table)

        return start_time

    def record_load_success(self, start_time: datetime, records_loaded: int):
        """
        Record successful completion of a load operation

        Args:
            start_time: Start timestamp of the load
            records_loaded: Number of records loaded
        """
        logger.info(f"Recording load success for {self.source_name}: {records_loaded} records")

        end_time = datetime.now()
        data = [(
            self.source_name,
            end_time,
            end_time.date(),
            records_loaded,
            "SUCCESS",
            None,
            end_time
        )]

        columns = [
            "source_name",
            "last_load_timestamp",
            "last_load_date",
            "records_loaded",
            "status",
            "error_message",
            "updated_at"
        ]

        df = self.spark.createDataFrame(data, columns)
        df.write.format("delta").mode("append").saveAsTable(self.checkpoint_table)

        duration = (end_time - start_time).total_seconds()
        logger.info(f"Load completed successfully in {duration:.2f} seconds")

    def record_load_failure(self, start_time: datetime, error_message: str):
        """
        Record failed load operation

        Args:
            start_time: Start timestamp of the load
            error_message: Error message describing the failure
        """
        logger.error(f"Recording load failure for {self.source_name}: {error_message}")

        end_time = datetime.now()
        data = [(
            self.source_name,
            end_time,
            end_time.date(),
            0,
            "FAILED",
            error_message[:500],  # Truncate to avoid very long error messages
            end_time
        )]

        columns = [
            "source_name",
            "last_load_timestamp",
            "last_load_date",
            "records_loaded",
            "status",
            "error_message",
            "updated_at"
        ]

        df = self.spark.createDataFrame(data, columns)
        df.write.format("delta").mode("append").saveAsTable(self.checkpoint_table)

    def get_load_history(self, limit: int = 10):
        """
        Get recent load history

        Args:
            limit: Number of records to return

        Returns:
            DataFrame with load history
        """
        return self.spark.sql(f"""
            SELECT *
            FROM {self.checkpoint_table}
            WHERE source_name = '{self.source_name}'
            ORDER BY last_load_timestamp DESC
            LIMIT {limit}
        """)
