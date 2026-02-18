# Best Practices for dlt Pipelines

Comprehensive best practices based on dlt principles and production experience.

## dlt Core Principles

### 1. Multiply, Don't Add
dlt does more work so you do less. Leverage built-in features rather than reimplementing:

**✅ Good:**
```python
# Use built-in paginator
from dlt.sources.rest_api import rest_api_source

source = rest_api_source({
    "client": {"base_url": "https://api.example.com"},
    "resources": [{
        "name": "users",
        "endpoint": {"path": "users", "paginator": "json_link"}
    }]
})
```

**❌ Avoid:**
```python
# Don't reimplement pagination manually
def manual_pagination():
    page = 1
    while True:
        response = requests.get(f"https://api.example.com/users?page={page}")
        if not response.json():
            break
        yield response.json()
        page += 1
```

### 2. No Black Boxes
Everything should be transparent and inspectable:

**✅ Good:**
```python
# Inspect pipeline state
state = pipeline.state
print(state)

# Inspect schema
pipeline.schema

# Query loaded data
conn = pipeline.sql_client()
conn.execute("SELECT * FROM users LIMIT 5").fetchall()
```

### 3. Respect Existing Workflows
dlt integrates with your existing tools:

```python
# Works with Airflow
def airflow_task():
    pipeline = dlt.pipeline(...)
    return pipeline.run(source)

# Works with Jupyter notebooks
import dlt
pipeline = dlt.pipeline(destination="duckdb")

# Works with any Python environment
# No special infrastructure required
```

## Pipeline Design

### Start Simple, Iterate

**Phase 1: Proof of Concept**
```python
# Use DuckDB, no auth, simple resource
pipeline = dlt.pipeline(destination="duckdb")

@dlt.resource
def users():
    yield [{"id": 1, "name": "Test"}]

pipeline.run(users())
```

**Phase 2: Add Real Data**
```python
# Connect to real API, still use DuckDB
from dlt.sources.helpers.rest_client import RESTClient

@dlt.resource
def users():
    client = RESTClient(base_url="https://api.example.com")
    for page in client.paginate("/users"):
        yield page
```

**Phase 3: Add Incremental Loading**
```python
@dlt.resource(write_disposition="append")
def users(updated_at=dlt.sources.incremental("updated_at")):
    client = RESTClient(base_url="https://api.example.com")
    for page in client.paginate(
        "/users",
        params={"updated_since": updated_at.last_value}
    ):
        yield page
```

**Phase 4: Production Ready**
```python
# Switch to production destination, add monitoring
pipeline = dlt.pipeline(
    destination="bigquery",
    dataset_name="production"
)
```

### Resource Organization

**✅ Good: One resource per API endpoint/table**
```python
@dlt.source
def api_source():
    return [
        users(),
        posts(),
        comments()
    ]
```

**❌ Avoid: Mixing unrelated data in one resource**
```python
@dlt.resource
def everything():
    yield fetch_users()
    yield fetch_posts()  # Should be separate resource
    yield fetch_comments()  # Should be separate resource
```

### Naming Conventions

```python
# Use clear, descriptive names
@dlt.resource(table_name="github_users")
def users():
    pass

# Not: user_data, data1, resource_abc

# Source name matches API/service
@dlt.source(name="github_api")
def github_source():
    pass
```

## Authentication & Secrets

### Never Hardcode Credentials

**✅ Good:**
```python
# In .dlt/secrets.toml
# [sources.api]
# api_key = "secret_key_here"

client = RESTClient(
    base_url="https://api.example.com",
    headers={"Authorization": f"Bearer {dlt.secrets['api_key']}"}
)
```

**❌ Never:**
```python
# Don't hardcode!
client = RESTClient(
    headers={"Authorization": "Bearer sk-1234567890"}
)
```

### Provide Example Secrets File

```toml
# .dlt/secrets.toml.example
# Copy to secrets.toml and fill in your values

[sources.github]
token = "your_github_token_here"

[sources.stripe]
secret_key = "your_stripe_secret_key"

[destination.bigquery.credentials]
project_id = "your_gcp_project"
```

### Use Environment Variables in Production

```bash
# In production, use env vars
export SOURCES__GITHUB__TOKEN=ghp_xxxxx
export SOURCES__STRIPE__SECRET_KEY=sk_live_xxxxx
```

## Data Loading Patterns

### Choose Appropriate Write Disposition

| Data Type | Disposition | Primary Key | Example |
|-----------|-------------|-------------|---------|
| Immutable logs | `append` | Optional | Event logs, transactions |
| Mutable records | `merge` | Required | Users, orders |
| Snapshots | `replace` | Not applicable | Daily reports |

**✅ Immutable data:**
```python
@dlt.resource(write_disposition="append", primary_key="event_id")
def events():
    pass  # Events never change after creation
```

**✅ Mutable data:**
```python
@dlt.resource(write_disposition="merge", primary_key="user_id")
def users():
    pass  # User records can be updated
```

**✅ Snapshots:**
```python
@dlt.resource(write_disposition="replace")
def daily_report():
    pass  # Full refresh each day
```

### Use Incremental Loading

**✅ For large datasets:**
```python
@dlt.resource(
    write_disposition="append",
    primary_key="id"
)
def large_dataset(
    created_at=dlt.sources.incremental("created_at", initial_value="2024-01-01")
):
    # Only load new records
    pass
```

**❌ Avoid full reloads:**
```python
@dlt.resource(write_disposition="replace")
def inefficient():
    # Loads millions of records every time
    yield fetch_all_historical_data()
```

## Error Handling

### Let dlt Handle Retries

dlt automatically handles:
- Rate limiting (429 errors)
- Transient failures (5xx errors)
- Network timeouts

**✅ Let dlt retry:**
```python
# dlt handles retries automatically
client = RESTClient(base_url="https://api.example.com")
for page in client.paginate("/data"):
    yield page
```

**❌ Don't override unnecessarily:**
```python
# Usually not needed
try:
    client.paginate("/data")
except HTTPError:
    # dlt already retries
    pass
```

### Handle Business Logic Errors

**✅ Handle expected errors:**
```python
@dlt.resource
def data_with_validation():
    for item in fetch_data():
        if not is_valid(item):
            # Log and skip invalid items
            print(f"Skipping invalid item: {item}")
            continue
        yield item
```

## Testing

### Test Locally with DuckDB

```python
def test_pipeline():
    # Use DuckDB for fast local testing
    pipeline = dlt.pipeline(
        pipeline_name="test",
        destination="duckdb",
        dataset_name="test_data"
    )
    
    # Test with limited data
    info = pipeline.run(source.with_limit(10))
    
    # Verify
    assert info.load_packages[0].state == "loaded"
    
    # Query and inspect
    conn = pipeline.sql_client()
    count = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
    assert count == 10
```

### Test Incremental Loading

```python
def test_incremental():
    pipeline = dlt.pipeline(destination="duckdb")
    
    # First run
    info1 = pipeline.run(incremental_source())
    count1 = get_record_count(pipeline, "users")
    
    # Second run (should load only new data)
    info2 = pipeline.run(incremental_source())
    count2 = get_record_count(pipeline, "users")
    
    # Verify only new records loaded
    assert count2 > count1
```

### Test Schema Evolution

```python
def test_schema_changes():
    pipeline = dlt.pipeline(destination="duckdb")
    
    # Initial schema
    @dlt.resource
    def users_v1():
        yield [{"id": 1, "name": "Alice"}]
    
    pipeline.run(users_v1())
    
    # Add column
    @dlt.resource
    def users_v2():
        yield [{"id": 2, "name": "Bob", "email": "bob@example.com"}]
    
    pipeline.run(users_v2())
    
    # Verify schema evolved
    schema = pipeline.default_schema
    assert "email" in schema.get_table("users")["columns"]
```

## Performance Optimization

### Use Appropriate Batch Sizes

```python
# For REST APIs
client.paginate("/data", params={"limit": 100})  # Adjust based on API

# For destinations
pipeline = dlt.pipeline(
    destination="postgres",
    destination_options={"batch_size": 10000}  # Records per batch
)
```

### Parallel Resource Loading

```python
@dlt.source
def parallel_source():
    # These load in parallel
    return [
        users(),      # Independent resource
        products(),   # Independent resource
        orders()      # Independent resource
    ]
```

### Minimize Data Transformations

```python
# ✅ Do heavy transformations in destination
@dlt.resource
def users():
    # Yield raw data
    yield fetch_users()

# Then use dbt or SQL for transformations

# ❌ Avoid heavy Python transformations in pipeline
@dlt.resource
def slow_users():
    for user in fetch_users():
        user["computed_field"] = expensive_computation(user)  # Slow!
        yield user
```

## Monitoring & Observability

### Log Pipeline Runs

```python
import logging

logger = logging.getLogger(__name__)

def run_pipeline():
    pipeline = dlt.pipeline(...)
    
    try:
        info = pipeline.run(source)
        logger.info(f"Pipeline completed: {info}")
        logger.info(f"Loaded {info.load_packages[0].metrics}")
    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        raise
```

### Track Metrics

```python
def run_with_metrics():
    start_time = time.time()
    
    info = pipeline.run(source)
    
    duration = time.time() - start_time
    record_count = info.load_packages[0].metrics.get("records", 0)
    
    # Log to monitoring service
    metrics.gauge("pipeline.duration", duration)
    metrics.gauge("pipeline.records", record_count)
```

### Alert on Failures

```python
def run_with_alerting():
    try:
        pipeline.run(source)
    except Exception as e:
        # Send alert to PagerDuty, Slack, etc.
        send_alert(f"Pipeline failed: {e}")
        raise
```

## Code Organization

### Structure for Maintainability

```
my_project/
├── sources/
│   ├── __init__.py
│   ├── github.py        # GitHub source
│   └── stripe.py        # Stripe source
├── pipelines/
│   ├── __init__.py
│   ├── daily_sync.py    # Daily pipeline
│   └── backfill.py      # Backfill pipeline
├── tests/
│   ├── test_sources.py
│   └── test_pipelines.py
├── .dlt/
│   ├── config.toml
│   ├── secrets.toml     # In .gitignore!
│   └── secrets.toml.example
└── requirements.txt
```

### Reusable Components

```python
# sources/github.py
@dlt.source
def github_source(api_key: str = dlt.secrets.value):
    return [repos(), issues(), pull_requests()]

# pipelines/daily_sync.py
from sources.github import github_source

def run_daily_sync():
    pipeline = dlt.pipeline(...)
    pipeline.run(github_source())
```

## Documentation

### Document Your Sources

```python
@dlt.source
def api_source():
    """
    Loads data from Example API.
    
    Requires:
        - API key in .dlt/secrets.toml under sources.example.api_key
        - Internet access to api.example.com
    
    Returns:
        - users: User profiles with metadata
        - events: User events with timestamps
    """
    return [users(), events()]
```

### Provide Usage Examples

```python
"""
Example usage:

    # Basic usage
    pipeline = dlt.pipeline(destination="duckdb")
    pipeline.run(api_source())
    
    # Production usage
    pipeline = dlt.pipeline(
        destination="bigquery",
        dataset_name="production"
    )
    pipeline.run(api_source())
    
    # With custom configuration
    source = api_source()
    source.max_parallel_items = 10
    pipeline.run(source)
"""
```

## Deployment Best Practices

1. **Use environment (not dev) variables for credentials**
2. **pin dlt version** - `dlt~=1.0` (allow patch updates only)
3. **Test in staging** before production
4. **Monitor pipeline runs** with logging/alerting
5. **Set up failure notifications**
6. **Document deployment process**
7. **Use CI/CD** for automated testing
8. **Backup critical data** before major changes
9. **Plan for schema evolution**
10. **Version control** all pipeline code

## Common Anti-Patterns

### ❌ Don't Mix Concerns

```python
# Bad: Business logic in pipeline
@dlt.resource
def users_with_analytics():
    users = fetch_users()
    # Don't compute analytics here
    for user in users:
        user["lifetime_value"] = compute_ltv(user)
    yield users
```

### ❌ Don't Ignore Schema Evolution

```python
# Bad: Rigid schema assumptions
def process_data(record):
    # Fails when API adds new fields
    return {
        "id": record["id"],
        "name": record["name"]
        # Missing: handle optional fields
    }
```

### ❌ Don't Create Dependencies Between Resources

```python
# Bad: Resource B depends on Resource A completing
@dlt.resource
def resource_a():
    yield data_a
    # Don't trigger resource_b here!
```

### ❌ Don't Reinvent Built-in Features

```python
# Bad: Manual pagination
# Bad: Custom retry logic
# Bad: Manual schema management
# Use dlt's built-in features instead!
```

## Checklist for Production

- [ ] Credentials in secrets.toml or environment variables
- [ ] .gitignore includes .dlt/secrets.toml
- [ ] Appropriate write dispositions set
- [ ] Primary keys defined for merge disposition
- [ ] Incremental loading for large datasets
- [ ] Error handling and logging implemented
- [ ] Tests written and passing
- [ ] Documentation provided
- [ ] Monitoring/alerting configured
- [ ] Tested in staging environment
- [ ] Deployment process documented
- [ ] Backup/rollback plan in place

## Related References

- [TDD_WORKFLOW.md](TDD_WORKFLOW.md) - Test-driven development workflow
- [DEPLOYMENT.md](DEPLOYMENT.md) - Deployment patterns
- [REST_API.md](REST_API.md) - REST API best practices
- [AUTHENTICATION.md](AUTHENTICATION.md) - Secrets management
