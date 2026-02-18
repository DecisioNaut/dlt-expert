# REST API Patterns in dlt

This guide covers the two primary approaches for working with REST APIs in dlt: `rest_api_source()` (declarative) and `RESTClient` (programmatic).

## Decision Matrix

Choose the right approach based on your API characteristics:

| Use Case | Approach | When to Use |
|----------|----------|-------------|
| **Standard REST APIs** | `rest_api_source()` | API with predictable structure, standard pagination, simple auth |
| **Complex/Custom APIs** | `RESTClient` | Custom pagination logic, complex authentication flows, non-standard responses |

## rest_api_source() - Declarative Approach

### Overview

The declarative approach uses a configuration dictionary to define your API source. Best for standard REST APIs with predictable patterns.

### Basic Configuration

```python
from dlt.sources.rest_api import rest_api_source

source = rest_api_source({
    "client": {
        "base_url": "https://api.example.com",
        "auth": {
            "type": "bearer",
            "token": dlt.secrets.value
        }
    },
    "resources": [
        {
            "name": "users",
            "endpoint": {
                "path": "users",
                "paginator": "json_link",
                "data_selector": "data"
            }
        }
    ]
})
```

### Configuration Structure

```python
{
    "client": {
        "base_url": "https://api.example.com",
        "auth": { ... },  # See AUTHENTICATION.md
        "headers": {      # Optional custom headers
            "X-Custom-Header": "value"
        }
    },
    "resources": [
        {
            "name": "resource_name",
            "endpoint": {
                "path": "api/resource",
                "method": "GET",  # Optional, defaults to GET
                "params": {       # Query parameters
                    "limit": 100
                },
                "paginator": {    # See PAGINATION.md
                    "type": "json_link",
                    "next_url_path": "pagination.next"
                },
                "data_selector": "data"  # JSON path to data array
            },
            "write_disposition": "merge",  # or "replace", "append"
            "primary_key": "id"
        }
    ]
}
```

### Multiple Resources

```python
source = rest_api_source({
    "client": {
        "base_url": "https://api.example.com",
        "auth": {"type": "bearer", "token": dlt.secrets.value}
    },
    "resources": [
        {
            "name": "users",
            "endpoint": {"path": "users"}
        },
        {
            "name": "posts",
            "endpoint": {"path": "posts"}
        },
        {
            "name": "comments",
            "endpoint": {"path": "comments"}
        }
    ]
})
```

### Data Selectors

Extract data from nested API responses:

```python
# API Response:
{
    "status": "success",
    "data": {
        "items": [
            {"id": 1, "name": "Item 1"},
            {"id": 2, "name": "Item 2"}
        ]
    }
}

# Configuration:
"data_selector": "data.items"
```

### Request Parameters

#### Static Parameters

```python
"endpoint": {
    "path": "users",
    "params": {
        "status": "active",
        "limit": 100
    }
}
```

#### Dynamic Parameters

```python
from dlt.sources.helpers import requests

def get_users_by_status(status: str):
    source = rest_api_source({
        "client": {"base_url": "https://api.example.com"},
        "resources": [{
            "name": f"users_{status}",
            "endpoint": {
                "path": "users",
                "params": {"status": status}
            }
        }]
    })
    return source
```

## RESTClient - Programmatic Approach

### Overview

The programmatic approach gives you full control over API interactions. Use when you need custom logic, complex transformations, or non-standard API patterns.

### Basic Usage

```python
from dlt.sources.helpers.rest_client import RESTClient, paginate
from dlt.sources.helpers.rest_client.paginators import JSONResponsePaginator

@dlt.resource(write_disposition="replace")
def users():
    client = RESTClient(base_url="https://api.example.com")
    
    for page in client.paginate(
        "/users",
        paginator=JSONResponsePaginator(next_url_path="pagination.next")
    ):
        yield page
```

### Client Configuration

```python
client = RESTClient(
    base_url="https://api.example.com",
    headers={
        "Authorization": f"Bearer {dlt.secrets['token']}",
        "X-Custom-Header": "value"
    },
    params={
        "api_key": dlt.secrets["api_key"]
    },
    auth=HTTPBasicAuth(username, password),  # Optional separate auth
    timeout=30  # Request timeout in seconds
)
```

### Making Requests

#### Single Request

```python
@dlt.resource
def single_user(user_id: int):
    client = RESTClient(base_url="https://api.example.com")
    response = client.get(f"/users/{user_id}")
    yield response.json()
```

#### Paginated Requests

```python
@dlt.resource
def all_users():
    client = RESTClient(base_url="https://api.example.com")
    
    for page in client.paginate(
        "/users",
        params={"limit": 100},
        paginator=OffsetPaginator(limit=100)
    ):
        yield page
```

#### POST Requests

```python
@dlt.resource
def create_user(user_data: dict):
    client = RESTClient(base_url="https://api.example.com")
    response = client.post("/users", json=user_data)
    yield response.json()
```

### Advanced Patterns

#### Custom Response Processing

```python
@dlt.resource
def processed_users():
    client = RESTClient(base_url="https://api.example.com")
    
    for page in client.paginate("/users"):
        # Custom transformation
        users = page.get("data", [])
        for user in users:
            # Add computed fields
            user["full_name"] = f"{user['first_name']} {user['last_name']}"
            user["_loaded_at"] = datetime.now().isoformat()
            yield user
```

#### Error Handling

```python
from requests.exceptions import HTTPError

@dlt.resource
def robust_users():
    client = RESTClient(base_url="https://api.example.com")
    
    try:
        for page in client.paginate("/users"):
            yield page
    except HTTPError as e:
        if e.response.status_code == 404:
            # Handle 404 gracefully
            return
        elif e.response.status_code == 429:
            # Rate limited - dlt handles retries automatically
            raise
        else:
            # Log and re-raise
            print(f"HTTP Error: {e}")
            raise
```

#### Dependent Resources

```python
@dlt.resource
def users():
    client = RESTClient(base_url="https://api.example.com")
    for page in client.paginate("/users"):
        yield page

@dlt.resource
def user_posts(user_id: int = dlt.sources.config.value):
    client = RESTClient(base_url="https://api.example.com")
    for page in client.paginate(f"/users/{user_id}/posts"):
        yield page

@dlt.source
def my_api_source():
    # Users will be loaded first
    users_resource = users()
    
    # Then posts for each user
    for user in users_resource:
        yield user_posts(user_id=user["id"])
    
    return [users_resource]
```

#### Rate Limiting

dlt's RESTClient handles rate limiting automatically with exponential backoff:

```python
client = RESTClient(
    base_url="https://api.example.com",
    # Rate limiting is handled automatically
    # Retries on 429 (Too Many Requests)
)
```

#### Custom Headers Per Request

```python
@dlt.resource
def users_with_custom_headers():
    client = RESTClient(base_url="https://api.example.com")
    
    response = client.get(
        "/users",
        headers={"X-Request-ID": "custom-123"}
    )
    yield response.json()
```

## Combining Both Approaches

You can mix declarative and programmatic approaches in the same source:

```python
from dlt.sources.rest_api import rest_api_source
from dlt.sources.helpers.rest_client import RESTClient

@dlt.source
def hybrid_source():
    # Use declarative for simple endpoints
    simple_source = rest_api_source({
        "client": {"base_url": "https://api.example.com"},
        "resources": [
            {"name": "users", "endpoint": {"path": "users"}},
            {"name": "posts", "endpoint": {"path": "posts"}}
        ]
    })
    
    # Use RESTClient for complex custom logic
    @dlt.resource
    def custom_analytics():
        client = RESTClient(base_url="https://api.example.com")
        # Custom processing logic
        for page in client.paginate("/analytics"):
            # Complex transformation
            yield process_analytics(page)
    
    return [simple_source, custom_analytics()]
```

## Best Practices

1. **Start with rest_api_source()** - Try the declarative approach first
2. **Use RESTClient for complexity** - Switch when you need custom logic
3. **Leverage built-in features** - Don't reimplement auth, pagination, or retry logic
4. **Test with limited data** - Use `with_limit(10)` during development
5. **Handle errors gracefully** - Let dlt handle retries, catch only what you must
6. **Document your configuration** - Add comments explaining non-obvious settings
7. **Use data selectors** - Extract nested data with JSON paths
8. **Respect rate limits** - dlt handles this automatically, but be aware of API quotas
9. **Version your schemas** - Use write dispositions and primary keys appropriately
10. **Test incrementally** - Verify pagination and incremental loading work correctly

## Common Patterns

### Pattern: Polling API with Filters

```python
source = rest_api_source({
    "client": {"base_url": "https://api.example.com"},
    "resources": [{
        "name": "recent_events",
        "endpoint": {
            "path": "events",
            "params": {
                "since": "2024-01-01",
                "status": "active"
            }
        }
    }]
})
```

### Pattern: Nested Resources

```python
@dlt.resource
def users():
    client = RESTClient(base_url="https://api.example.com")
    for page in client.paginate("/users"):
        for user in page:
            yield user

@dlt.transformer(data_from=users, write_disposition="replace")
def user_details(user_item):
    client = RESTClient(base_url="https://api.example.com")
    response = client.get(f"/users/{user_item['id']}/details")
    return response.json()

@dlt.source
def api_source():
    return users() | user_details
```

### Pattern: Authentication Refresh

```python
@dlt.resource
def authenticated_resource():
    # Token refresh is handled automatically by dlt
    client = RESTClient(
        base_url="https://api.example.com",
        headers={"Authorization": f"Bearer {dlt.secrets['token']}"}
    )
    
    for page in client.paginate("/protected-resource"):
        yield page
```

## Troubleshooting

**Problem:** Response structure doesn't match data_selector  
**Solution:** Inspect actual API response, adjust data_selector path

**Problem:** Pagination not working  
**Solution:** Verify paginator type matches API pattern, check next_url_path

**Problem:** Authentication fails intermittently  
**Solution:** Check token expiration, implement token refresh if needed

**Problem:** Complex nested data structure  
**Solution:** Use RESTClient with custom processing, or create transformer resources

**Problem:** API returns non-standard status codes  
**Solution:** Use RESTClient with custom error handling

## Related References

- [AUTHENTICATION.md](AUTHENTICATION.md) - Authentication patterns
- [PAGINATION.md](PAGINATION.md) - Pagination configuration
- [INCREMENTAL_LOADING.md](INCREMENTAL_LOADING.md) - Loading only new data
- [BEST_PRACTICES.md](BEST_PRACTICES.md) - General best practices
