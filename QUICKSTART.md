# Quick Start Guide

Get started with the Databricks API Ingestion Framework in 5 minutes.

## Prerequisites

- Databricks workspace with access to create tables
- API endpoint with Bearer Token authentication
- Python 3.8+ environment

## Step 1: Install the Framework

### Option A: Install from source

```bash
cd databricks-api-ingestion
pip install -r requirements.txt
```

### Option B: Install as package

```bash
pip install -e .
```

## Step 2: Upload to Databricks

1. In Databricks workspace, navigate to **Workspace** → **Shared**
2. Create a folder: `api_ingestion`
3. Upload the `src/api_ingestion/` directory to this folder
4. Upload the `notebooks/api_ingestion_job.py` notebook

Your structure should look like:
```
/Workspace/Shared/api_ingestion/
├── src/api_ingestion/
│   ├── __init__.py
│   ├── api_client.py
│   ├── config_manager.py
│   ├── incremental_tracker.py
│   └── ingestion_orchestrator.py
└── notebooks/
    └── api_ingestion_job.py
```

## Step 3: Create a Configuration File

Create a YAML file for your API source (e.g., `my_api_config.yaml`):

```yaml
source:
  name: "my_first_api"
  base_url: "https://api.example.com"
  endpoint: "/v1/data"
  timeout: 30

auth:
  bearer_token: "your-bearer-token-here"  # Replace with actual token

pagination:
  strategy: "page_number"
  data_key: "data"
  page_size: 100
  page_param: "page"
  page_size_param: "per_page"

destination:
  catalog: "main"
  schema: "bronze"
  table: "my_api_data"
  write_mode: "append"
  optimize: true

ingestion:
  description: "My first API ingestion"
```

## Step 4: Store Your Bearer Token Securely

### Using Databricks Secrets (Recommended)

```bash
# Create a secret scope
databricks secrets create-scope --scope api_tokens

# Store your token
databricks secrets put --scope api_tokens --key my_api_token
```

Update your config to reference the secret:

```yaml
auth:
  bearer_token: "{{secrets/api_tokens/my_api_token}}"
```

## Step 5: Test the Ingestion

### Option A: Test in a Notebook

Create a new notebook and run:

```python
# Import framework
import sys
sys.path.append("/Workspace/Shared/api_ingestion/src")

from pyspark.sql import SparkSession
from api_ingestion import ConfigManager, IngestionOrchestrator

# Initialize
spark = SparkSession.builder.getOrCreate()

# Load config (upload your YAML to DBFS first)
config = ConfigManager(config_path="/dbfs/path/to/my_api_config.yaml")

# Run ingestion
orchestrator = IngestionOrchestrator(spark, config)
result = orchestrator.run()

# Display results
print(result)
```

### Option B: Use the Pre-built Notebook

1. Open the `notebooks/api_ingestion_job.py` notebook
2. Update the `sys.path.append()` line (cell 4) to:
   ```python
   sys.path.append("/Workspace/Shared/api_ingestion/src")
   ```
3. Set the notebook parameters:
   - `config_path`: `/dbfs/path/to/my_api_config.yaml`
   - `bearer_token`: (optional if using secrets in config)
4. Run the notebook

## Step 6: Verify the Data

Query your newly created table:

```sql
SELECT * FROM main.bronze.my_api_data LIMIT 10;
```

Check the load history:

```sql
SELECT * FROM main.bronze.my_api_data_checkpoint
ORDER BY last_load_timestamp DESC;
```

## Step 7: Schedule as a Job

1. Go to **Workflows** → **Jobs** → **Create Job**
2. Add Task:
   - **Type**: Notebook
   - **Path**: `/Workspace/Shared/api_ingestion/notebooks/api_ingestion_job.py`
   - **Cluster**: Select or create a cluster
3. Configure Parameters:
   - `config_path`: `/dbfs/configs/my_api_config.yaml`
4. Set Schedule (e.g., hourly, daily)
5. Save and Run

## Next Steps

### Enable Incremental Loading

Update your config to load only new data:

```yaml
incremental:
  enabled: true
  type: "timestamp"
  field: "updated_at"  # Field in your API data
  filter_param: "updated_since"  # Parameter your API accepts
```

### Handle Different Pagination

For cursor-based pagination:

```yaml
pagination:
  strategy: "cursor"
  data_key: "results"
  page_param: "cursor"
  page_size_param: "limit"
  page_size: 100
  next_token_key: "next_cursor"
```

For offset-based pagination:

```yaml
pagination:
  strategy: "offset"
  data_key: "items"
  page_size: 50
```

### Add Custom Headers

```yaml
auth:
  bearer_token: "your-token"
  additional_headers:
    X-Custom-Header: "value"
    X-API-Version: "v2"
```

## Troubleshooting

### Issue: Module Not Found

**Solution**: Verify the `sys.path.append()` path matches your installation location.

### Issue: Authentication Failed

**Solution**:
1. Verify token is valid
2. Check token has correct permissions
3. Ensure token format is correct (should not include "Bearer" prefix in config)

### Issue: No Data Returned

**Solution**:
1. Test API endpoint directly (using curl or Postman)
2. Verify `data_key` matches your API response structure
3. Check pagination parameters match your API

### Issue: Schema Mismatch

**Solution**: The framework handles schema evolution automatically. If you see errors:
1. Ensure Delta table exists or can be created
2. Check that `mergeSchema` is enabled (default)

## Example API Responses

The framework expects API responses in this format:

### Page Number Pagination
```json
{
  "data": [
    {"id": 1, "name": "Item 1"},
    {"id": 2, "name": "Item 2"}
  ],
  "page": 1,
  "per_page": 100,
  "has_more": true
}
```

### Cursor Pagination
```json
{
  "results": [
    {"id": 1, "name": "Item 1"},
    {"id": 2, "name": "Item 2"}
  ],
  "next_cursor": "abc123"
}
```

## Getting Help

- Check the main [README.md](README.md) for detailed documentation
- Review example configurations in the `configs/` directory
- Review the module source code in `src/api_ingestion/`

## Common Patterns

### Full Refresh Daily
```yaml
destination:
  write_mode: "overwrite"
# No incremental section
```

### Incremental Hourly
```yaml
destination:
  write_mode: "append"
incremental:
  enabled: true
  type: "timestamp"
  field: "updated_at"
  filter_param: "since"
```

### Large Dataset with Limits
```yaml
pagination:
  page_size: 1000
  max_pages: 100  # Limit to 100,000 records per run
```
