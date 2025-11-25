"""
Main orchestrator for API data ingestion
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, BooleanType, TimestampType
from datetime import datetime
from typing import Dict, Any, List, Optional
import logging

from .api_client import APIClient
from .config_manager import ConfigManager
from .incremental_tracker import IncrementalTracker

logger = logging.getLogger(__name__)


class IngestionOrchestrator:
    """
    Orchestrates the complete data ingestion pipeline from API to Delta table
    """

    def __init__(self, spark: SparkSession, config: ConfigManager):
        """
        Initialize ingestion orchestrator

        Args:
            spark: SparkSession instance
            config: ConfigManager instance
        """
        self.spark = spark
        self.config = config
        self.source_config = config.get_source_config()
        self.destination_config = config.get_destination_config()
        self.pagination_config = config.get_pagination_config()
        self.incremental_config = config.get_incremental_config()

        # Initialize API client
        auth_config = config.get_auth_config()
        bearer_token = auth_config.get("bearer_token")

        # Bearer token is optional - only used if provided
        if bearer_token:
            logger.info("Using bearer token authentication")
        else:
            logger.info("No authentication configured - using public API access")

        self.api_client = APIClient(
            base_url=self.source_config["base_url"],
            bearer_token=bearer_token,
            headers=auth_config.get("additional_headers"),
            timeout=self.source_config.get("timeout", 30)
        )

        # Initialize incremental tracker if enabled
        self.tracker = None
        if config.is_incremental_enabled():
            checkpoint_table = config.get_checkpoint_table_name()
            source_name = self.source_config.get("name", self.source_config["endpoint"])
            self.tracker = IncrementalTracker(spark, checkpoint_table, source_name)

    def _prepare_incremental_params(self, base_params: Dict[str, Any]) -> Dict[str, Any]:
        """
        Add incremental load parameters to request

        Args:
            base_params: Base query parameters

        Returns:
            Parameters with incremental filters added
        """
        if not self.tracker or not self.config.is_incremental_enabled():
            return base_params

        params = base_params.copy()
        incremental_field = self.incremental_config.get("field")
        incremental_type = self.incremental_config.get("type", "timestamp")

        if not incremental_field:
            logger.warning("Incremental enabled but no field specified")
            return params

        # Get last load value
        if incremental_type == "timestamp":
            last_value = self.tracker.get_last_load_timestamp()
        else:
            target_table = self.config.get_full_table_name()
            last_value = self.tracker.get_last_load_value(incremental_field, target_table)

        if last_value:
            # Add filter parameter based on configuration
            filter_param = self.incremental_config.get("filter_param", incremental_field)
            params[filter_param] = str(last_value)
            logger.info(f"Incremental load: filtering by {filter_param} > {last_value}")

        return params

    def _fetch_data(self) -> List[Dict[str, Any]]:
        """
        Fetch data from API with pagination

        Returns:
            List of records from API
        """
        endpoint = self.source_config["endpoint"]
        base_params = self.source_config.get("params", {})

        # Add incremental parameters if enabled
        params = self._prepare_incremental_params(base_params)

        logger.info(f"Fetching data from {endpoint}")

        # Fetch data with pagination
        data = self.api_client.fetch_paginated(
            endpoint=endpoint,
            params=params,
            pagination_strategy=self.pagination_config["strategy"],
            data_key=self.pagination_config["data_key"],
            next_page_key=self.pagination_config.get("next_page_key"),
            page_param=self.pagination_config["page_param"],
            page_size_param=self.pagination_config["page_size_param"],
            page_size=self.pagination_config["page_size"],
            max_pages=self.pagination_config.get("max_pages"),
            next_token_key=self.pagination_config.get("next_token_key")
        )

        return data

    def _infer_schema_from_data(self, data: List[Dict[str, Any]]) -> StructType:
        """
        Infer Spark schema from sample data

        Args:
            data: List of records

        Returns:
            StructType schema
        """
        if not data:
            raise ValueError("Cannot infer schema from empty data")

        # Take first record as sample
        sample = data[0]
        fields = []

        for key, value in sample.items():
            if isinstance(value, bool):
                field_type = BooleanType()
            elif isinstance(value, int):
                field_type = LongType()
            elif isinstance(value, float):
                field_type = DoubleType()
            else:
                field_type = StringType()

            fields.append(StructField(key, field_type, nullable=True))

        return StructType(fields)

    def _create_dataframe(self, data: List[Dict[str, Any]]):
        """
        Create Spark DataFrame from API data with improved type handling

        Args:
            data: List of records

        Returns:
            Spark DataFrame
        """
        if not data:
            logger.warning("No data to create DataFrame")
            return None

        # Let Spark infer schema from data
        df = self.spark.createDataFrame(data)

        # Auto-detect and convert date/timestamp columns
        df = self._convert_date_columns(df)

        # Add ingestion metadata
        from pyspark.sql.functions import current_timestamp
        df = df.withColumn("_ingestion_timestamp", current_timestamp())

        logger.info(f"Created DataFrame with {df.count()} rows and {len(df.columns)} columns")
        return df

    def _convert_date_columns(self, df):
        """
        Auto-detect and convert string columns that look like dates/timestamps

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with converted date columns
        """
        from pyspark.sql.functions import col, to_timestamp, to_date
        from pyspark.sql.types import StringType

        # Common date/timestamp column name patterns
        date_patterns = ['date', 'time', 'timestamp', 'created', 'updated', 'modified']

        for field in df.schema.fields:
            # Only process string columns
            if not isinstance(field.dataType, StringType):
                continue

            col_name = field.name.lower()

            # Check if column name suggests it's a date/timestamp
            is_date_column = any(pattern in col_name for pattern in date_patterns)

            if is_date_column:
                # Try to convert to timestamp (handles both date and datetime)
                try:
                    # Attempt conversion - if it fails, keep original
                    df = df.withColumn(
                        field.name,
                        to_timestamp(col(field.name))
                    )
                    logger.info(f"Converted column '{field.name}' to timestamp type")
                except Exception as e:
                    logger.debug(f"Could not convert '{field.name}' to timestamp: {e}")
                    # Keep original column as-is
                    pass

        return df

    def _write_to_delta(self, df, mode: str = "append"):
        """
        Write DataFrame to Delta table with schema evolution

        Args:
            df: Spark DataFrame
            mode: Write mode (append, overwrite)
        """
        target_table = self.config.get_full_table_name()
        write_mode = self.destination_config.get("write_mode", mode)

        logger.info(f"Writing data to {target_table} in {write_mode} mode")

        # Enable schema evolution
        self.spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

        # Write with merge schema option
        df.write \
            .format("delta") \
            .mode(write_mode) \
            .option("mergeSchema", "true") \
            .saveAsTable(target_table)

        logger.info(f"Successfully wrote data to {target_table}")

    def _optimize_table(self):
        """
        Run OPTIMIZE on the target table
        """
        if not self.destination_config.get("optimize", True):
            return

        target_table = self.config.get_full_table_name()
        logger.info(f"Optimizing table {target_table}")

        try:
            self.spark.sql(f"OPTIMIZE {target_table}")
            logger.info("Table optimization completed")
        except Exception as e:
            logger.warning(f"Table optimization failed: {e}")

    def run(self) -> Dict[str, Any]:
        """
        Execute the complete ingestion pipeline

        Returns:
            Dictionary with execution results
        """
        start_time = datetime.now()
        records_loaded = 0

        try:
            # Record load start if tracking enabled
            if self.tracker:
                self.tracker.record_load_start()

            # Fetch data from API
            logger.info("=" * 80)
            logger.info("Starting API data ingestion")
            logger.info("=" * 80)

            data = self._fetch_data()

            if not data:
                logger.info("No data fetched from API")
                if self.tracker:
                    self.tracker.record_load_success(start_time, 0)
                return {
                    "status": "SUCCESS",
                    "records_loaded": 0,
                    "message": "No new data to load"
                }

            records_loaded = len(data)

            # Create DataFrame
            df = self._create_dataframe(data)

            if df is None:
                raise ValueError("Failed to create DataFrame from API data")

            # Write to Delta table
            self._write_to_delta(df)

            # Optimize table
            self._optimize_table()

            # Record success
            if self.tracker:
                self.tracker.record_load_success(start_time, records_loaded)

            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()

            logger.info("=" * 80)
            logger.info(f"Ingestion completed successfully")
            logger.info(f"Records loaded: {records_loaded}")
            logger.info(f"Duration: {duration:.2f} seconds")
            logger.info("=" * 80)

            return {
                "status": "SUCCESS",
                "records_loaded": records_loaded,
                "duration_seconds": duration,
                "target_table": self.config.get_full_table_name()
            }

        except Exception as e:
            error_message = str(e)
            logger.error(f"Ingestion failed: {error_message}", exc_info=True)

            if self.tracker:
                self.tracker.record_load_failure(start_time, error_message)

            return {
                "status": "FAILED",
                "records_loaded": records_loaded,
                "error": error_message
            }
