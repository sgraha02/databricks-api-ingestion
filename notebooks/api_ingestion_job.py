# Databricks notebook source
# MAGIC %md
# MAGIC # API Data Ingestion Job
# MAGIC
# MAGIC This notebook ingests data from HTTP/REST APIs into Delta tables with support for:
# MAGIC - Bearer Token authentication
# MAGIC - Automatic pagination
# MAGIC - Incremental loading
# MAGIC - Schema evolution
# MAGIC
# MAGIC ## Parameters
# MAGIC - `config_path`: Path to YAML configuration file (optional if using config_json)
# MAGIC - `config_json`: JSON configuration string (optional if using config_path)
# MAGIC - `bearer_token`: Bearer token for API authentication (overrides config)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup Parameters

# COMMAND ----------

dbutils.widgets.text("config_path", "", "Configuration File Path")
dbutils.widgets.text("config_json", "", "Configuration JSON")
dbutils.widgets.text("bearer_token", "", "Bearer Token (optional)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import Libraries and Initialize

# COMMAND ----------

import sys
import json
import logging
from pathlib import Path

# Add the source directory to path
sys.path.append("/Workspace/path/to/src")  # Update this path based on where you install the framework

from api_ingestion import ConfigManager, IngestionOrchestrator

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Configuration

# COMMAND ----------

# Get parameters
config_path = dbutils.widgets.get("config_path")
config_json = dbutils.widgets.get("config_json")
bearer_token_override = dbutils.widgets.get("bearer_token")

# Load configuration
if config_json:
    logger.info("Loading configuration from JSON parameter")
    config_dict = json.loads(config_json)
    config = ConfigManager(config_dict=config_dict)
elif config_path:
    logger.info(f"Loading configuration from file: {config_path}")
    config = ConfigManager(config_path=config_path)
else:
    raise ValueError("Either config_path or config_json parameter must be provided")

# Override bearer token if provided as parameter
if bearer_token_override:
    logger.info("Using bearer token from parameter")
    if "auth" not in config.config:
        config.config["auth"] = {}
    config.config["auth"]["bearer_token"] = bearer_token_override

# COMMAND ----------

# MAGIC %md
# MAGIC ## Display Configuration

# COMMAND ----------

# Display configuration (masking sensitive data)
config_display = config.config.copy()
if "auth" in config_display and "bearer_token" in config_display["auth"]:
    token = config_display["auth"]["bearer_token"]
    config_display["auth"]["bearer_token"] = f"{token[:10]}...{token[-4:]}" if len(token) > 14 else "***"

print("Configuration:")
print(json.dumps(config_display, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Ingestion

# COMMAND ----------

# Initialize orchestrator
orchestrator = IngestionOrchestrator(spark, config)

# Run ingestion
result = orchestrator.run()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Display Results

# COMMAND ----------

print("\n" + "=" * 80)
print("INGESTION RESULTS")
print("=" * 80)
print(json.dumps(result, indent=2, default=str))
print("=" * 80)

# Return result for downstream tasks
dbutils.notebook.exit(json.dumps(result, default=str))

# COMMAND ----------

# MAGIC %md
# MAGIC ## View Loaded Data (Optional)

# COMMAND ----------

# Uncomment to view loaded data
# target_table = config.get_full_table_name()
# display(spark.table(target_table).limit(100))

# COMMAND ----------

# MAGIC %md
# MAGIC ## View Load History (Optional)

# COMMAND ----------

# Uncomment to view load history
# if config.is_incremental_enabled():
#     checkpoint_table = config.get_checkpoint_table_name()
#     display(spark.sql(f"SELECT * FROM {checkpoint_table} ORDER BY last_load_timestamp DESC LIMIT 20"))
