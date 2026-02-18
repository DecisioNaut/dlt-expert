# dlt Destinations Guide

This guide covers destination configuration and usage in dlt pipelines.

## Overview

dlt supports 40+ destinations for loading data. Common categories:
- **Data Warehouses** - BigQuery, Snowflake, Redshift
- **Databases** - Postgres, MySQL, MSSQL
- **Data Lakes** - S3, GCS, Azure Blob
- **Local Storage** - DuckDB, SQLite, Parquet files
- **Vector Stores** - Weaviate, Qdrant, ChromaDB

## Quick Start

### Local Development with DuckDB

```python
import dlt

pipeline = dlt.pipeline(
    pipeline_name="dev_pipeline",
    destination="duckdb",
    dataset_name="test_data"
)

pipeline.run(source)
```

**Why DuckDB:**
- Fast local testing
- No infrastructure needed
- SQL query support
- Easy inspection

### Configuration

#### In Code

```python
pipeline = dlt.pipeline(
    pipeline_name="my_pipeline",
    destination="bigquery",
    dataset_name="production_data",
    credentials=dlt.secrets["bigquery_credentials"]
)
```

#### In .dlt/config.toml

```toml
[destination]
name = "bigquery"
dataset_name = "production_data"

[destination.credentials]
project_id = "my-project"
```

#### In .dlt/secrets.toml

```toml
[destination.bigquery.credentials]
project_id = "my-project"
private_key = "..."
client_email = "..."
```

## Common Destinations

### DuckDB

**Use for:** Local development, testing, small datasets

```python
# File-based
pipeline = dlt.pipeline(
    destination="duckdb",
    dataset_name="my_data"
)

# In-memory
pipeline = dlt.pipeline(
    destination="duckdb:///:memory:",
    dataset_name="temp_data"
)

# Custom path
pipeline = dlt.pipeline(
    destination="duckdb:///path/to/my_database.duckdb",
    dataset_name="my_data"
)
```

**Querying data:**
```python
# Get connection
conn = pipeline.sql_client()

# Query
result = conn.execute("SELECT COUNT(*) FROM users").fetchone()
print(f"Total users: {result[0]}")
```

### BigQuery

**Use for:** Google Cloud data warehouse, large-scale analytics

```python
pipeline = dlt.pipeline(
    destination="bigquery",
    dataset_name="production",
    credentials={
        "project_id": dlt.secrets["project_id"],
        "private_key": dlt.secrets["private_key"],
        "client_email": dlt.secrets["client_email"]
    }
)
```

**Configuration (.dlt/secrets.toml):**
```toml
[destination.bigquery.credentials]
project_id = "my-gcp-project"
private_key = "-----BEGIN PRIVATE KEY-----\n..."
client_email = "service-account@project.iam.gserviceaccount.com"
location = "US"  # Optional: dataset location
```

**Features:**
- Automatic table creation
- Schema evolution
- Partitioning support
- Cost tracking

### Snowflake

**Use for:** Enterprise data warehouse

```python
pipeline = dlt.pipeline(
    destination="snowflake",
    dataset_name="PRODUCTION",
    credentials={
        "account": dlt.secrets["snowflake_account"],
        "user": dlt.secrets["snowflake_user"],
        "password": dlt.secrets["snowflake_password"],
        "warehouse": dlt.secrets["snowflake_warehouse"],
        "database": dlt.secrets["snowflake_database"]
    }
)
```

**Configuration (.dlt/secrets.toml):**
```toml
[destination.snowflake.credentials]
account = "xy12345.us-east-1"
user = "DLT_USER"
password = "secret_password"
warehouse = "COMPUTE_WH"
database = "DLT_DATABASE"
schema = "PUBLIC"
role = "DLT_ROLE"  # Optional
```

### Postgres

**Use for:** PostgreSQL database, on-prem or cloud

```python
pipeline = dlt.pipeline(
    destination="postgres",
    dataset_name="public",
    credentials="postgresql://user:password@host:5432/database"
)
```

**Configuration (.dlt/secrets.toml):**
```toml
[destination.postgres.credentials]
database = "dlt_db"
username = "dlt_user"
password = "secret"
host = "localhost"
port = 5432
connect_timeout = 15  # Optional
```

### Redshift

**Use for:** AWS data warehouse

```python
pipeline = dlt.pipeline(
    destination="redshift",
    dataset_name="public",
    credentials={
        "host": dlt.secrets["redshift_host"],
        "port": 5439,
        "database": dlt.secrets["redshift_db"],
        "username": dlt.secrets["redshift_user"],
        "password": dlt.secrets["redshift_password"]
    }
)
```

### Filesystem (S3, GCS, Azure)

**Use for:** Data lakes, file storage

```python
# S3
pipeline = dlt.pipeline(
    destination="filesystem",
    dataset_name="data",
    credentials={
        "aws_access_key_id": dlt.secrets["aws_key"],
        "aws_secret_access_key": dlt.secrets["aws_secret"]
    },
    destination_options={
        "bucket_url": "s3://my-bucket/data"
    }
)

# GCS
pipeline = dlt.pipeline(
    destination="filesystem",
    dataset_name="data",
    credentials={
        "project_id": dlt.secrets["gcp_project"],
        "private_key": dlt.secrets["gcp_key"]
    },
    destination_options={
        "bucket_url": "gs://my-bucket/data"
    }
)

# Azure
pipeline = dlt.pipeline(
    destination="filesystem",
    dataset_name="data",
    credentials={
        "azure_storage_account_name": dlt.secrets["account"],
        "azure_storage_account_key": dlt.secrets["key"]
    },
    destination_options={
        "bucket_url": "az://my-container/data"
    }
)
```

### Weaviate (Vector Store)

**Use for:** Vector search, AI/ML applications

```python
pipeline = dlt.pipeline(
    destination="weaviate",
    dataset_name="MyData",
    credentials={
        "url": dlt.secrets["weaviate_url"],
        "api_key": dlt.secrets["weaviate_key"]
    }
)
```

## Destination Options

### Write Disposition

Controls how data is loaded:

```python
@dlt.resource(write_disposition="merge")  # or "append", "replace"
def my_data():
    pass
```

See main SKILL.md for disposition details.

### Table and Column Hints

```python
@dlt.resource(
    table_name="users",
    write_disposition="merge",
    primary_key="user_id",
    columns={
        "user_id": {"data_type": "bigint", "nullable": False},
        "email": {"data_type": "text", "unique": True},
        "created_at": {"data_type": "timestamp"}
    }
)
def users():
    pass
```

### Schema Evolution

```python
@dlt.source(schema=dlt.Schema("my_source"))
def my_source():
    pass

# Configure evolution
pipeline = dlt.pipeline(
    destination="bigquery",
    schema_evolution="strict"  # or "relaxed" (default)
)
```

## Loader Configuration

### Parallel Loading

```python
# Control parallelism
pipeline = dlt.pipeline(
    destination="bigquery",
    loader_workers=4  # Number of parallel workers
)
```

### Batch Size

```python
# Configure batch size
pipeline = dlt.pipeline(
    destination="postgres",
    destination_options={
        "batch_size": 10000  # Records per batch
    }
)
```

### File Format (for file-based destinations)

```python
# Write as Parquet
pipeline = dlt.pipeline(
    destination="filesystem",
    destination_options={
        "bucket_url": "s3://bucket",
        "layout": "{table_name}/{load_id}.parquet"
    }
)

# Write as JSONL
pipeline = dlt.pipeline(
    destination="filesystem",
    destination_options={
        "bucket_url": "s3://bucket",
        "layout ": "{table_name}/{load_id}.jsonl"
    }
)
```

## Multiple Destinations

Load to multiple destinations in parallel:

```python
import dlt

# Define source
@dlt.source
def my_source():
    return [users(), events()]

# Load to DuckDB for local analysis
duckdb_pipeline = dlt.pipeline(
    pipeline_name="local_pipeline",
    destination="duckdb"
)
duckdb_pipeline.run(my_source())

# Load to BigQuery for production
bigquery_pipeline = dlt.pipeline(
    pipeline_name="prod_pipeline",
    destination="bigquery"
)
bigquery_pipeline.run(my_source())
```

## Destination-Specific Features

### BigQuery Partitioning

```python
@dlt.resource(
    table_name="events",
    write_disposition="append",
    columns={
        "event_timestamp": {
            "data_type": "timestamp",
            "partition": True  # Partition by this column
        }
    }
)
def events():
    pass
```

### Snowflake Clustering

```python
@dlt.resource(
    table_name="users",
    columns={
        "user_id": {"cluster": True}  # Cluster by this column
    }
)
def users():
    pass
```

### PostgreSQLindexes

```python
@dlt.resource(
    table_name="users",
    columns={
        "email": {"unique": True, "index": True}
    }
)
def users():
    pass
```

## State Management

dlt stores pipeline state in the destination:

```python
# State stored in _dlt_pipeline_state table
# Automatic for all destinations

# Access state
state = pipeline.state
print(state)

# Reset state
pipeline.drop()  # Drops data and state
```

## Data Inspection

### CLI Commands

```bash
# List pipelines
dlt pipeline --list

# Show pipeline info
dlt pipeline my_pipeline info

# Show schema
dlt pipeline my_pipeline schema

# Show data
dlt pipeline my_pipeline show
```

### Programmatic Access

```python
# Get SQL client
conn = pipeline.sql_client()

# Query tables
tables = conn.execute("""
    SELECT table_name 
    FROM information_schema.tables 
    WHERE table_schema = 'my_dataset'
""").fetchall()

# Query data
users = conn.execute("SELECT * FROM users LIMIT 10").fetchall()
```

## Best Practices

1. **Use DuckDB for development** - Fast and easy
2. **Configure credentials in secrets.toml** - Never commit secrets
3. **Test with small datasets first** - Verify schema and transformations
4. **Monitor costs** - Especially for cloud data warehouses
5. **Use appropriate write dispositions** - Match data mutability
6. **Set primary keys for merge** - Required for upsert operations
7. **Consider partitioning** - For large time-series data
8. **Plan for schema evolution** - Design flexible schemas
9. **Use staging for production** - Test in non-prod environment first
10. **Monitor pipeline runs** - Set up alerting for failures

## Troubleshooting

**Problem:** Connection timeout  
**Solution:** Check network connectivity, verify credentials, increase timeout

**Problem:** Permission denied  
**Solution:** Verify IAM roles, check user permissions, grant required access

**Problem:** Table already exists  
**Solution:** Use `replace` disposition or drop existing table

**Problem:** Schema mismatch  
**Solution:** Enable schema evolution or align data with existing schema

**Problem:** Out of memory  
**Solution:** Reduce batch size, increase worker resources

**Problem:** Slow loading  
**Solution:** Increase parallel workers, optimize batch size, check network

## Destination Comparison

| Feature | DuckDB | BigQuery | Snowflake | Postgres | S3/GCS |
|---------|--------|----------|-----------|----------|--------|
| Local development | ✅ | ❌ | ❌ | ➖ | ❌ |
| Cloud-native | ❌ | ✅ | ✅ | ➖ | ✅ |
| SQL queries | ✅ | ✅ | ✅ | ✅ | ❌ |
| Automatic schema | ✅ | ✅ | ✅ | ✅ | N/A |
| Cost | Free | Pay-per-query | Pay-per-compute | Varies | Storage only |
| Scale | GB | PB | PB | TB | Unlimited |
| Setup complexity | Low | Medium | Medium | Medium | Low |

## Migration Between Destinations

```python
# Read from source destination
source_pipeline = dlt.pipeline(
    pipeline_name="source",
    destination="postgres"
)

# Get data
conn = source_pipeline.sql_client()
data = conn.execute("SELECT * FROM users").fetchall()

# Write to target destination
target_pipeline = dlt.pipeline(
    pipeline_name="target",
    destination="bigquery"
)

@dlt.resource
def migrated_users():
    yield data

target_pipeline.run(migrated_users())
```

## Related References

- [BEST_PRACTICES.md](BEST_PRACTICES.md) - General best practices
- [SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md) - Schema management
- [DEPLOYMENT.md](DEPLOYMENT.md) - Production deployment patterns
