"""
API Ingestion Framework for Databricks
Supports HTTP/REST API data ingestion with pagination, incremental loading, and schema evolution
"""

__version__ = "1.0.0"

from .api_client import APIClient
from .config_manager import ConfigManager
from .ingestion_orchestrator import IngestionOrchestrator
from .incremental_tracker import IncrementalTracker

__all__ = [
    "APIClient",
    "ConfigManager",
    "IngestionOrchestrator",
    "IncrementalTracker",
]
