# Incremental Loading in dlt

This guide covers strategies for loading only new or changed data, rather than reprocessing entire datasets.

## Overview

Incremental loading allows pipelines to:
- Load only new or modified records
- Maintain state between runs
- Reduce API calls and processing time
- Handle large datasets efficiently

**Key Benefits:**
- **Efficiency** - Process only new/changed data
- **Cost savings** - Fewer API calls and less compute
- **Faster pipelines** - Quicker execution times
- **State management** - dlt tracks last processed values automatically

## Core Concepts

### Write Dispositions

| Disposition | With Incremental | Behavior |
|-------------|------------------|----------|
| `append` | Standard pattern | Add new records, no deduplication |
| `merge` | Update pattern | Upsert based on primary key |
| `replace` | Not incremental | Full reload each time |

### Incremental Parameters

```python
@dlt.resource(
    write_disposition="append",
    primary_key="id"
)
def events(
    updated_at=dlt.sources.incremental(
        "updated_at",                    # Field name in data
        initial_value="2024-01-01",      # Starting point
        primary_key="id",                # Optional, for deduplication
        end_value=None                   # Optional, stop condition
    )
):
    # Use updated_at.last_value in API calls
    pass
```

## Basic Incremental Loading

### Append Pattern (Immutable Data)

For data that doesn't change after creation (logs, events, transactions):

```python
import dlt
from dlt.sources.helpers.rest_client import RESTClient

@dlt.resource(
    write_disposition="append",
    primary_key="id"
)
def events(
    created_at=dlt.sources.incremental("created_at", initial_value="2024-01-01T00:00:00Z")
):
    client = RESTClient(base_url="https://api.example.com")
    
    # Use last_value to fetch only new records
    for page in client.paginate(
        "/events",
        params={"created_since": created_at.last_value}
    ):
        yield page
```

**How it works:**
1. First run: Loads records from `2024-01-01` onwards
2. dlt saves last `created_at` value (e.g., `2024-02-15T10:30:00`)
3. Second run: Loads records from `2024-02-15T10:30:00` onwards
4. Continues incrementally on each run

### Merge Pattern (Mutable Data)

For data that can be updated (users, orders, status changes):

```python
@dlt.resource(
    write_disposition="merge",
    primary_key="id"
)
def users(
    updated_at=dlt.sources.incremental("updated_at", initial_value="2024-01-01")
):
    client = RESTClient(base_url="https://api.example.com")
    
    for page in client.paginate(
        "/users",
        params={"updated_since": updated_at.last_value}
    ):
        yield page
```

**How it works:**
1. Fetches only records updated since last run
2. `merge` disposition updates existing records based on `primary_key`
3. New records are inserted, existing records are updated
4. State tracks last `updated_at` value

## Advanced Patterns

### Multiple Incremental Fields

Track multiple cursors:

```python
@dlt.resource(
    write_disposition="append",
    primary_key="id"
)
def events(
    created_at=dlt.sources.incremental("created_at"),
    updated_at=dlt.sources.incremental("updated_at")
):
    client = RESTClient(base_url="https://api.example.com")
    
    for page in client.paginate(
        "/events",
        params={
            "created_since": created_at.last_value,
            "updated_since": updated_at.last_value
        }
    ):
        yield page
```

### Incremental with End Value

Load data within a specific range:

```python
@dlt.resource(
    write_disposition="append",
    primary_key="id"
)
def historical_events(
    created_at=dlt.sources.incremental(
        "created_at",
        initial_value="2020-01-01",
        end_value="2023-12-31"  # Stop at this date
    )
):
    client = RESTClient(base_url="https://api.example.com")
    
    for page in client.paginate(
        "/events",
        params={
            "created_since": created_at.last_value,
            "created_before": "2023-12-31"
        }
    ):
        yield page
```

### Incremental with Deduplication

Handle potential duplicates:

```python
@dlt.resource(
    write_disposition="append",
    primary_key="id"  # Ensures deduplication
)
def events(
    updated_at=dlt.sources.incremental("updated_at")
):
    client = RESTClient(base_url="https://api.example.com")
    
    # Fetch with overlap to catch updates
    for page in client.paginate(
        "/events",
        params={"updated_since": updated_at.last_value}
    ):
        yield page
```

### Composite Incremental Keys

Use multiple fields for incremental logic:

```python
@dlt.resource(
    write_disposition="merge",
    primary_key=["user_id", "event_id"]
)
def user_events(
    timestamp=dlt.sources.incremental("timestamp")
):
    # Composite key prevents duplicates for user-event combinations
    client = RESTClient(base_url="https://api.example.com")
    
    for page in client.paginate(
        "/events",
        params={"since": timestamp.last_value}
    ):
        yield page
```

## Incremental Loading by Source Type

### REST APIs

```python
@dlt.resource(
    write_disposition="append",
    primary_key="id"
)
def api_data(
    updated_at=dlt.sources.incremental("updated_at")
):
    client = RESTClient(base_url="https://api.example.com")
    
    for page in client.paginate(
        "/data",
        params={"updated_since": updated_at.last_value}
    ):
        yield page
```

### SQL Databases

```python
import dlt
from dlt.sources.sql_database import sql_table

@dlt.resource
def incremental_table(
    updated_at=dlt.sources.incremental("updated_at")
):
    # Query only new/updated rows
    yield sql_table(
        connection="mysql://...",
        table="users",
        incremental=updated_at
    )
```

### Cloud Storage

```python
from dlt.sources.filesystem import filesystem, read_csv

@dlt.resource
def incremental_files(
    modified_at=dlt.sources.incremental("modified")
):
    # Load only new files
    files = filesystem(
        bucket_url="s3://bucket",
        file_glob="*.csv"
    )
    
    for file_info in files:
        if file_info["modified"] > modified_at.last_value:
            yield read_csv(file_info["file_url"])
```

## State Management

### Inspecting State

```python
# After pipeline run
pipeline = dlt.pipeline(...)
pipeline.run(source)

# Check state
state = pipeline.state
print(state["sources"]["my_source"]["resources"]["events"]["incremental"])
```

### Resetting State

```python
# Reset to reload all data
pipeline = dlt.pipeline(...)
pipeline.drop()  # Drops state and data

# Or reset specific resource state programmatically
import dlt
pipeline = dlt.pipeline(...)
pipeline.state["sources"]["my_source"]["resources"]["events"] = {}
pipeline.sync_destination()
```

### Custom State Management

```python
@dlt.resource
def custom_state_resource():
    # Get current state
    state = dlt.current.source_state()
    last_id = state.get("last_processed_id", 0)
    
    # Fetch data
    client = RESTClient(base_url="https://api.example.com")
    response = client.get("/data", params={"since_id": last_id})
    data = response.json()
    
    # Update state
    if data:
        state["last_processed_id"] = max(item["id"] for item in data)
    
    yield data
```

## Best Practices

### 1. Choose Appropriate Incremental Field

```python
# Good - timestamp field that updates on changes
updated_at=dlt.sources.incremental("updated_at")

# Good - auto-incrementing ID for append-only data
id=dlt.sources.incremental("id")

# Avoid - fields that don't consistently increase
status=dlt.sources.incremental("status")  # Bad if status cycles
```

### 2. Set Reasonable Initial Values

```python
# Good - specific start date
initial_value="2024-01-01T00:00:00Z"

# Good - relative start (30 days ago)
from datetime import datetime, timedelta
initial_value=(datetime.now() - timedelta(days=30)).isoformat()

# Avoid - too far in past for large datasets
initial_value="2000-01-01"  # May load millions of records
```

### 3. Handle Timezone Consistency

```python
from datetime import datetime, timezone

@dlt.resource
def timezone_aware(
    updated_at=dlt.sources.incremental(
        "updated_at",
        initial_value=datetime.now(timezone.utc).isoformat()
    )
):
    # Always use UTC for consistency
    pass
```

### 4. Test Incremental Logic

```python
# Test first run
pipeline = dlt.pipeline(destination="duckdb", dataset_name="test")
info = pipeline.run(events())
assert info.load_packages[0].state == "loaded"

# Test subsequent run (should load only new data)
info = pipeline.run(events())
# Verify fewer records loaded
```

### 5. Monitor State Storage

```python
# State stored in destination database by default
# Check _dlt_pipeline_state table

# Or use filesystem state
pipeline = dlt.pipeline(
    destination="duckdb",
    state_provider="filesystem"  # Store state in .dlt/state/
)
```

## Patterns and Examples

### Pattern 1: Daily Batch with Incremental

```python
from datetime import datetime, timedelta

@dlt.resource(write_disposition="append")
def daily_batch(
    date=dlt.sources.incremental(
        "date",
        initial_value=(datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
    )
):
    client = RESTClient(base_url="https://api.example.com")
    
    # Load one day at a time
    current_date = datetime.fromisoformat(date.last_value)
    next_date = current_date + timedelta(days=1)
    
    response = client.get(
        "/data",
        params={
            "start_date": current_date.strftime("%Y-%m-%d"),
            "end_date": next_date.strftime("%Y-%m-%d")
        }
    )
    
    yield response.json()
```

### Pattern 2: Backfill Historical Data

```python
@dlt.resource(write_disposition="append")
def backfill(
    created_at=dlt.sources.incremental(
        "created_at",
        initial_value="2020-01-01",
        end_value="2024-01-01"  # Stop at cutoff
    )
):
    # Loads historical data up to end_value
    # Then stops (doesn't continue incrementally)
    pass

# After backfill completes, switch to regular incremental
@dlt.resource(write_disposition="append")
def ongoing(
    created_at=dlt.sources.incremental(
        "created_at",
        initial_value="2024-01-01"  # Start where backfill ended
    )
):
    # Regular incremental loading
    pass
```

### Pattern 3: Modified + Created Timestamps

```python
@dlt.resource(write_disposition="merge", primary_key="id")
def comprehensive_sync(
    created_at=dlt.sources.incremental("created_at"),
    modified_at=dlt.sources.incremental("modified_at")
):
    client = RESTClient(base_url="https://api.example.com")
    
    # Fetch records created OR modified since last run
    for page in client.paginate(
        "/records",
        params={
            "created_since": created_at.last_value,
            "modified_since": modified_at.last_value
        }
    ):
        yield page
```

### Pattern 4: Cursor-based Incremental

For APIs using cursor tokens:

```python
@dlt.resource(write_disposition="append")
def cursor_based():
    state = dlt.current.source_state()
    cursor = state.get("cursor", None)
    
    client = RESTClient(base_url="https://api.example.com")
    
    params = {}
    if cursor:
        params["cursor"] = cursor
    
    response = client.get("/data", params=params)
    data = response.json()
    
    # Save cursor for next run
    if "next_cursor" in data:
        state["cursor"] = data["next_cursor"]
    
    yield data["results"]
```

## Troubleshooting

**Problem:** Duplicate records appearing  
**Solution:** Ensure `primary_key` is set or use `merge` disposition

**Problem:** No new data loaded after first run  
**Solution:** Verify incremental field name matches data, check state storage

**Problem:** State not persisting  
**Solution:** Check destination connection, verify `_dlt_pipeline_state` table exists

**Problem:** Loading old data repeatedly  
**Solution:** Verify `last_value` is being used correctly in API params

**Problem:** Incremental field has NULL values  
**Solution:** Filter out NULLs or provide default value in data transformation

**Problem:** Timezones causing issues  
**Solution:** Standardize on UTC, ensure consistent timezone handling

## Performance Tips

1. **Batch size** - Adjust page size for optimal performance
2. **Parallel loading** - Use multiple resources for independent data
3. **State frequency** - State saved after each resource completes
4. **Checkpoint frequency** - Consider chunking very large incremental loads
5. **Index incremental fields** - Ensure DB indexes on timestamp/ID columns
6. **Monitor lag** - Track time between last record and current time

## Incremental Loading Checklist

- [ ] Incremental field exists and increases monotonically
- [ ] Initial value set appropriately for first run
- [ ] Write disposition matches data mutability (append/merge)
- [ ] Primary key set for merge disposition
- [ ] API supports filtering by incremental field
- [ ] Timezone handling is consistent
- [ ] State persistence verified
- [ ] Tested with multiple runs
- [ ] Duplicate handling strategy in place
- [ ] Monitoring/alerting for incremental lag

## Related References

- [REST_API.md](REST_API.md) - REST API patterns
- [PAGINATION.md](PAGINATION.md) - Combine with pagination
- [BEST_PRACTICES.md](BEST_PRACTICES.md) - General best practices
- [DESTINATIONS.md](DESTINATIONS.md) - State storage in destinations
