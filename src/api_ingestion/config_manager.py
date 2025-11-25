"""
Configuration management for API ingestion
"""

import yaml
from typing import Dict, Any, Optional
from pathlib import Path
import logging

logger = logging.getLogger(__name__)


class ConfigManager:
    """
    Manages configuration for API ingestion jobs
    """

    def __init__(self, config_path: Optional[str] = None, config_dict: Optional[Dict[str, Any]] = None):
        """
        Initialize configuration manager

        Args:
            config_path: Path to YAML configuration file
            config_dict: Configuration as dictionary (alternative to file)
        """
        if config_path:
            self.config = self._load_from_file(config_path)
        elif config_dict:
            self.config = config_dict
        else:
            raise ValueError("Either config_path or config_dict must be provided")

        self._validate_config()

    def _load_from_file(self, config_path: str) -> Dict[str, Any]:
        """
        Load configuration from YAML file

        Args:
            config_path: Path to YAML file

        Returns:
            Configuration dictionary
        """
        path = Path(config_path)
        if not path.exists():
            raise FileNotFoundError(f"Configuration file not found: {config_path}")

        with open(path, 'r') as f:
            config = yaml.safe_load(f)

        logger.info(f"Loaded configuration from {config_path}")
        return config

    def _validate_config(self):
        """
        Validate required configuration fields
        """
        required_fields = ["source", "destination"]

        for field in required_fields:
            if field not in self.config:
                raise ValueError(f"Missing required configuration field: {field}")

        # Validate source configuration
        source = self.config["source"]
        required_source_fields = ["base_url", "endpoint"]

        for field in required_source_fields:
            if field not in source:
                raise ValueError(f"Missing required source field: {field}")

        # Validate destination configuration
        destination = self.config["destination"]
        required_dest_fields = ["catalog", "schema", "table"]

        for field in required_dest_fields:
            if field not in destination:
                raise ValueError(f"Missing required destination field: {field}")

    def get_source_config(self) -> Dict[str, Any]:
        """
        Get source API configuration

        Returns:
            Source configuration dictionary
        """
        return self.config["source"]

    def get_destination_config(self) -> Dict[str, Any]:
        """
        Get destination table configuration

        Returns:
            Destination configuration dictionary
        """
        return self.config["destination"]

    def get_ingestion_config(self) -> Dict[str, Any]:
        """
        Get ingestion-specific configuration

        Returns:
            Ingestion configuration dictionary
        """
        return self.config.get("ingestion", {})

    def get_auth_config(self) -> Dict[str, Any]:
        """
        Get authentication configuration

        Returns:
            Authentication configuration dictionary
        """
        return self.config.get("auth", {})

    def get_pagination_config(self) -> Dict[str, Any]:
        """
        Get pagination configuration

        Returns:
            Pagination configuration dictionary with defaults
        """
        defaults = {
            "strategy": "page_number",
            "data_key": "data",
            "page_size": 100,
            "page_param": "page",
            "page_size_param": "page_size"
        }

        pagination = self.config.get("pagination", {})
        return {**defaults, **pagination}

    def get_incremental_config(self) -> Dict[str, Any]:
        """
        Get incremental load configuration

        Returns:
            Incremental configuration dictionary
        """
        return self.config.get("incremental", {})

    def is_incremental_enabled(self) -> bool:
        """
        Check if incremental loading is enabled

        Returns:
            True if incremental loading is enabled
        """
        incremental = self.get_incremental_config()
        return incremental.get("enabled", False)

    def get_full_table_name(self) -> str:
        """
        Get fully qualified destination table name

        Returns:
            Table name in format: catalog.schema.table
        """
        dest = self.get_destination_config()
        return f"{dest['catalog']}.{dest['schema']}.{dest['table']}"

    def get_checkpoint_table_name(self) -> str:
        """
        Get checkpoint table name for incremental loads

        Returns:
            Checkpoint table name
        """
        dest = self.get_destination_config()
        checkpoint_table = dest.get("checkpoint_table", f"{dest['table']}_checkpoint")
        return f"{dest['catalog']}.{dest['schema']}.{checkpoint_table}"
