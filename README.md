# Databricks API Ingestion Framework

A flexible, production-ready framework for ingesting data from HTTP/REST APIs into Databricks Delta tables.

## Features

- **Bearer Token Authentication**: Secure API authentication
- **Automatic Pagination**: Supports multiple pagination strategies (page number, cursor, offset)
- **Incremental Loading**: Track and load only new/updated records
- **Schema Evolution**: Automatically handle schema changes in Delta tables
- **Retry Logic**: Built-in retry mechanism for failed API calls
- **Load Tracking**: Track ingestion history and monitor data quality
- **Databricks Jobs Ready**: Parameterized notebooks for easy job scheduling

## Project Structure

```
databricks-api-ingestion/
├── src/
│   └── api_ingestion/
│       ├── __init__.py
│       ├── api_client.py              # HTTP client with pagination
│       ├── config_manager.py          # Configuration management
│       ├── incremental_tracker.py     # Incremental load tracking
│       └── ingestion_orchestrator.py  # Main orchestration logic
├── notebooks/
│   └── api_ingestion_job.py           # Databricks job notebook
├── configs/
│   ├── example_basic.yaml             # Basic configuration example
│   ├── example_incremental.yaml       # Incremental load example
│   └── example_offset_pagination.yaml # Offset pagination example
├── tests/
├── requirements.txt
└── README.md
```

## Installation

### 1. Install Dependencies

On your Databricks cluster, install the required packages:

```bash
pip install -r requirements.txt
```

Or configure your cluster to install these libraries:
- requests>=2.31.0
- pyspark>=3.4.0
- delta-spark>=2.4.0
- pyyaml>=6.0
- python-dateutil>=2.8.2
- tenacity>=8.2.3

### 2. Deploy the Framework

Upload the `src/` directory to your Databricks workspace:

```
/Workspace/
└── Shared/
    └── api_ingestion/
        └── src/
            └── api_ingestion/
                ├── __init__.py
                ├── api_client.py
                ├── config_manager.py
                ├── incremental_tracker.py
                └── ingestion_orchestrator.py
```

### 3. Upload Notebooks

Upload the `notebooks/api_ingestion_job.py` notebook to your workspace.

Update the notebook's `sys.path.append()` line to point to your deployed location:
```python
sys.path.append("/Workspace/Shared/api_ingestion/src")
```

## Configuration

Create a YAML configuration file for your data source. See `configs/` directory for examples.

### Basic Configuration

```yaml
source:
  name: "my_api_source"
  base_url: "https://api.example.com"
  endpoint: "/v1/data"

auth:
  bearer_token: "${BEARER_TOKEN}"

pagination:
  strategy: "page_number"
  data_key: "data"
  page_size: 100

destination:
  catalog: "main"
  schema: "bronze"
  table: "my_table"
```

### Configuration Options

#### Source Configuration

- `name`: Unique identifier for this data source
- `base_url`: Base URL of the API
- `endpoint`: API endpoint path
- `timeout`: Request timeout in seconds (default: 30)
- `params`: Additional query parameters to include in all requests

#### Authentication Configuration

- `bearer_token`: Bearer token for API authentication
  - Can reference Databricks secrets: `${SECRET_SCOPE/SECRET_KEY}`
  - Can reference environment variables: `${ENV_VAR_NAME}`
- `additional_headers`: Optional additional HTTP headers

#### Pagination Configuration

- `strategy`: Pagination type - `page_number`, `cursor`, or `offset`
- `data_key`: Key in API response containing the data array
- `page_size`: Number of records per page
- `page_param`: Parameter name for page/cursor (default: "page")
- `page_size_param`: Parameter name for page size (default: "page_size")
- `next_page_key`: Optional key indicating if there are more pages
- `next_token_key`: Key for next page token (cursor pagination)
- `max_pages`: Optional limit on maximum pages to fetch

#### Destination Configuration

- `catalog`: Databricks catalog name
- `schema`: Schema/database name
- `table`: Table name
- `write_mode`: Write mode - `append` or `overwrite` (default: append)
- `optimize`: Run OPTIMIZE after writing (default: true)
- `checkpoint_table`: Custom checkpoint table name (default: `{table}_checkpoint`)

#### Incremental Configuration

- `enabled`: Enable incremental loading (default: false)
- `type`: Incremental type - `timestamp` or `id`
- `field`: Field name in API data to track
- `filter_param`: Parameter name to send to API for filtering

## Usage

### Running from Notebook

```python
from pyspark.sql import SparkSession
from api_ingestion import ConfigManager, IngestionOrchestrator

# Initialize
spark = SparkSession.builder.getOrCreate()
config = ConfigManager(config_path="/path/to/config.yaml")

# Run ingestion
orchestrator = IngestionOrchestrator(spark, config)
result = orchestrator.run()

print(result)
```

### Running as Databricks Job

1. Create a new Databricks Job
2. Add the `notebooks/api_ingestion_job.py` notebook as a task
3. Configure parameters:
   - `config_path`: Path to your YAML configuration file
   - OR `config_json`: JSON configuration string
   - `bearer_token`: Optional override for bearer token

4. Schedule the job to run on your desired schedule

### Using Databricks Secrets

Store your bearer token securely in Databricks secrets:

```bash
databricks secrets create-scope --scope api_credentials
databricks secrets put --scope api_credentials --key example_api_token
```

Reference in configuration:
```yaml
auth:
  bearer_token: "{{secrets/api_credentials/example_api_token}}"
```

Or pass as notebook parameter using secret notation.

## Pagination Strategies

### Page Number Pagination

API returns pages numbered 1, 2, 3, etc.

```yaml
pagination:
  strategy: "page_number"
  data_key: "data"
  page_param: "page"
  page_size_param: "per_page"
  page_size: 100
  next_page_key: "has_more"  # Optional
```

Example API call: `GET /api/data?page=1&per_page=100`

### Cursor Pagination

API returns a cursor/token for the next page.

```yaml
pagination:
  strategy: "cursor"
  data_key: "results"
  page_param: "cursor"
  page_size_param: "limit"
  page_size: 100
  next_token_key: "next_cursor"
```

Example API call: `GET /api/data?cursor=abc123&limit=100`

### Offset Pagination

API uses offset and limit parameters.

```yaml
pagination:
  strategy: "offset"
  data_key: "items"
  page_size: 50
```

Example API call: `GET /api/data?offset=0&limit=50`

## Incremental Loading

The framework supports two types of incremental loading:

### Timestamp-based

Tracks the last load time and fetches only records updated since then.

```yaml
incremental:
  enabled: true
  type: "timestamp"
  field: "updated_at"
  filter_param: "updated_since"
```

### ID-based

Tracks the maximum ID loaded and fetches only records with higher IDs.

```yaml
incremental:
  enabled: true
  type: "id"
  field: "id"
  filter_param: "min_id"
```

## Schema Evolution

The framework automatically handles schema changes:

- New columns in API response are automatically added to Delta table
- Existing columns are preserved
- Schema merge is enabled by default
- Delta table properties ensure schema compatibility

## Monitoring and Troubleshooting

### View Load History

```python
from api_ingestion import IncrementalTracker

tracker = IncrementalTracker(
    spark,
    checkpoint_table="main.bronze.my_table_checkpoint",
    source_name="my_api_source"
)

# View recent loads
tracker.get_load_history(limit=20).show()
```

### Check Last Load Timestamp

```python
last_load = tracker.get_last_load_timestamp()
print(f"Last successful load: {last_load}")
```

### View Target Table

```sql
SELECT * FROM main.bronze.my_table
ORDER BY _ingestion_timestamp DESC
LIMIT 100;
```

### View Checkpoint Table

```sql
SELECT * FROM main.bronze.my_table_checkpoint
ORDER BY last_load_timestamp DESC;
```

## Best Practices

1. **Security**: Always use Databricks secrets for bearer tokens
2. **Incremental Loading**: Enable for large datasets to improve performance
3. **Monitoring**: Regularly check checkpoint table for failed loads
4. **Schema Changes**: Test schema evolution with sample data first
5. **Rate Limiting**: The framework includes automatic delays between requests
6. **Error Handling**: Failed loads are logged in checkpoint table with error messages
7. **Optimization**: Enable table optimization for better query performance

## Advanced Usage

### Custom Transformations

Extend the `IngestionOrchestrator` class to add custom transformations:

```python
from api_ingestion import IngestionOrchestrator

class CustomOrchestrator(IngestionOrchestrator):
    def _create_dataframe(self, data):
        df = super()._create_dataframe(data)
        # Add custom transformations
        df = df.withColumn("processed_field", transform_udf(col("field")))
        return df
```

### Multiple Endpoints

Create separate configuration files for each endpoint and schedule multiple jobs.

### Error Notifications

Add error handling and notifications in the notebook:

```python
result = orchestrator.run()

if result["status"] == "FAILED":
    # Send notification (email, Slack, etc.)
    send_alert(f"Ingestion failed: {result['error']}")
```

## Troubleshooting

### Common Issues

1. **Authentication Errors**: Verify bearer token is valid and has required permissions
2. **Timeout Errors**: Increase `timeout` value in source configuration
3. **Schema Conflicts**: Check that `mergeSchema` is enabled
4. **Empty Results**: Verify API endpoint and parameters are correct
5. **Rate Limiting**: Adjust page size or add custom delays if hitting API limits

## Contributing

To extend this framework:

1. Add new features to appropriate modules in `src/api_ingestion/`
2. Update configuration schema in `config_manager.py`
3. Add example configurations in `configs/`
4. Update this README with new features

## License

This framework is provided as-is for use in Databricks environments.
