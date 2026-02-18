# Pagination Patterns in dlt

This guide covers pagination strategies for REST APIs in dlt.

## Overview

dlt provides built-in paginators for common pagination patterns:
- **JSONLinkPaginator** - Follows "next" links in responses
- **PageNumberPaginator** - Page-based pagination
- **OffsetPaginator** - Offset/limit pagination
- **JSONResponseCursorPaginator** - Cursor-based pagination
- **SinglePagePaginator** - Non-paginated APIs (returns one page)

## Choosing a Paginator

| Paginator Type | API Pattern | Example |
|----------------|-------------|---------|
| `JSONLinkPaginator` | Response contains next URL | `{"next": "https://api.../page2"}` |
| `PageNumberPaginator` | Uses page numbers | `?page=1`, `?page=2` |
| `OffsetPaginator` | Uses offset/limit | `?offset=0&limit=100` |
| `JSONResponseCursorPaginator` | Uses cursor tokens | `{"cursor": "abc123"}` |
| `SinglePagePaginator` | No pagination | Single response |

## JSONLinkPaginator

Follows a "next" URL in the JSON response.

### Declarative Configuration

```python
from dlt.sources.rest_api import rest_api_source

# Default - looks for "next" field
source = rest_api_source({
    "client": {"base_url": "https://api.example.com"},
    "resources": [{
        "name": "users",
        "endpoint": {
            "path": "users",
            "paginator": "json_link"  # Default next_url_path="next"
        }
    }]
})

# Custom next URL path
source = rest_api_source({
    "client": {"base_url": "https://api.example.com"},
    "resources": [{
        "name": "users",
        "endpoint": {
            "path": "users",
            "paginator": {
                "type": "json_link",
                "next_url_path": "pagination.next_page"  # Nested path
            }
        }
    }]
})
```

### Programmatic Usage

```python
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONResponsePaginator

@dlt.resource
def users():
    client = RESTClient(base_url="https://api.example.com")
    
    paginator = JSONResponsePaginator(
        next_url_path="pagination.next"  # JSON path to next URL
    )
    
    for page in client.paginate("/users", paginator=paginator):
        yield page
```

### Response Examples

```python
# Simple next link
{
    "data": [...],
    "next": "https://api.example.com/users?page=2"
}

# Nested next link
{
    "data": [...],
    "pagination": {
        "next_page": "https://api.example.com/users?page=2",
        "total_pages": 10
    }
}

# Relative next link
{
    "data": [...],
    "links": {
        "next": "/users?page=2"  # Relative URL
    }
}
```

## PageNumberPaginator

Uses page numbers in query parameters.

### Declarative Configuration

```python
source = rest_api_source({
    "client": {"base_url": "https://api.example.com"},
    "resources": [{
        "name": "users",
        "endpoint": {
            "path": "users",
            "paginator": {
                "type": "page_number",
                "page_param": "page",      # Query param name
                "page_size": 50,           # Results per page
                "total_path": "total",     # Optional: total records path
                "maximum_page": None       # Optional: max page limit
            }
        }
    }]
})
```

### Programmatic Usage

```python
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator

@dlt.resource
def users():
    client = RESTClient(base_url="https://api.example.com")
    
    paginator = PageNumberPaginator(
        page_param="page",
        page_size=50,
        total_path="pagination.total"  # Optional
    )
    
    for page in client.paginate("/users", paginator=paginator):
        yield page
```

### API Patterns

```bash
# Request sequence:
GET /users?page=1&limit=50
GET /users?page=2&limit=50
GET /users?page=3&limit=50
```

### Response Examples

```python
# With total count
{
    "data": [...],
    "total": 500,
    "page": 1,
    "per_page": 50
}

# With page info
{
    "results": [...],
    "pagination": {
        "current_page": 1,
        "total_pages": 10,
        "total": 500
    }
}
```

## OffsetPaginator

Uses offset and limit parameters.

### Declarative Configuration

```python
source = rest_api_source({
    "client": {"base_url": "https://api.example.com"},
    "resources": [{
        "name": "users",
        "endpoint": {
            "path": "users",
            "paginator": {
                "type": "offset",
                "limit": 100,                # Records per page
                "offset_param": "offset",    # Query param name
                "limit_param": "limit",      # Query param name
                "total_path": "total"        # Optional
            }
        }
    }]
})
```

### Programmatic Usage

```python
from dlt.sources.helpers.rest_client.paginators import OffsetPaginator

@dlt.resource
def users():
    client = RESTClient(base_url="https://api.example.com")
    
    paginator = OffsetPaginator(
        limit=100,
        offset_param="offset",
        limit_param="limit",
        total_path="pagination.total"
    )
    
    for page in client.paginate("/users", paginator=paginator):
        yield page
```

### API Patterns

```bash
# Request sequence:
GET /users?offset=0&limit=100
GET /users?offset=100&limit=100
GET /users?offset=200&limit=100
```

### Response Examples

```python
# With total
{
    "data": [...],
    "total": 500,
    "offset": 0,
    "limit": 100
}

# Without total (stops when data array is empty)
{
    "results": [...]  # Empty array signals end
}
```

## JSONResponseCursorPaginator

Uses cursor tokens from the response.

### Declarative Configuration

```python
source = rest_api_source({
    "client": {"base_url": "https://api.example.com"},
    "resources": [{
        "name": "users",
        "endpoint": {
            "path": "users",
            "paginator": {
                "type": "cursor",
                "cursor_path": "pagination.cursor",  # Path to cursor in response
                "cursor_param": "cursor"             # Query param name
            }
        }
    }]
})
```

### Programmatic Usage

```python
from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator

@dlt.resource
def users():
    client = RESTClient(base_url="https://api.example.com")
    
    paginator = JSONResponseCursorPaginator(
        cursor_path="meta.next_cursor",
        cursor_param="cursor"
    )
    
    for page in client.paginate("/users", paginator=paginator):
        yield page
```

### API Patterns

```bash
# Request sequence:
GET /users                          # First page
GET /users?cursor=abc123           # Second page
GET /users?cursor=def456           # Third page
```

### Response Examples

```python
# Cursor in pagination object
{
    "data": [...],
    "pagination": {
        "cursor": "abc123",
        "has_more": true
    }
}

# Cursor at root level
{
    "results": [...],
    "next_cursor": "def456"
}

# No more pages (null cursor)
{
    "data": [...],
    "pagination": {
        "cursor": null,  # Signals end
        "has_more": false
    }
}
```

## SinglePagePaginator

For APIs that return all data in one response.

### Declarative Configuration

```python
source = rest_api_source({
    "client": {"base_url": "https://api.example.com"},
    "resources": [{
        "name": "config",
        "endpoint": {
            "path": "config",
            "paginator": "single_page"  # No pagination
        }
    }]
})
```

### Programmatic Usage

```python
from dlt.sources.helpers.rest_client.paginators import SinglePagePaginator

@dlt.resource
def config():
    client = RESTClient(base_url="https://api.example.com")
    
    # SinglePagePaginator is implicit if no paginator specified
    response = client.get("/config")
    yield response.json()
```

## Advanced Pagination Patterns

### Header-based Pagination

Some APIs put pagination info in response headers:

```python
from dlt.sources.helpers.rest_client.paginators import BasePaginator

class HeaderLinkPaginator(BasePaginator):
    def update_state(self, response):
        # GitHub-style Link header
        link_header = response.headers.get("Link", "")
        # Parse Link header for next URL
        # ...
        return next_url or None

@dlt.resource
def github_repos():
    client = RESTClient(base_url="https://api.github.com")
    paginator = HeaderLinkPaginator()
    
    for page in client.paginate("/repos", paginator=paginator):
        yield page
```

### Dynamic Page Size

Adjust page size based on response:

```python
@dlt.resource
def adaptive_pagination():
    client = RESTClient(base_url="https://api.example.com")
    
    page_size = 100
    offset = 0
    
    while True:
        response = client.get(
            "/users",
            params={"offset": offset, "limit": page_size}
        )
        data = response.json()
        
        if not data.get("results"):
            break
        
        yield data["results"]
        
        # Adjust page size if rate limited
        if response.status_code == 429:
            page_size = max(10, page_size // 2)
        
        offset += page_size
```

### Multi-level Pagination

Paginate nested resources:

```python
@dlt.resource
def users():
    client = RESTClient(base_url="https://api.example.com")
    for page in client.paginate("/users"):
        yield page

@dlt.transformer(data_from=users)
def user_posts(user_item):
    client = RESTClient(base_url="https://api.example.com")
    
    # Paginate posts for each user
    for page in client.paginate(
        f"/users/{user_item['id']}/posts",
        paginator=OffsetPaginator(limit=50)
    ):
        for post in page:
            post["user_id"] = user_item["id"]
            yield post
```

### Parallel Pagination

For APIs that support range queries:

```python
from concurrent.futures import ThreadPoolExecutor

@dlt.resource
def parallel_users():
    client = RESTClient(base_url="https://api.example.com")
    
    # Get total count first
    response = client.get("/users", params={"limit": 1})
    total = response.json()["total"]
    
    # Create page ranges
    page_size = 1000
    page_ranges = [
        (offset, offset + page_size)
        for offset in range(0, total, page_size)
    ]
    
    def fetch_page(offset_range):
        start, end = offset_range
        response = client.get(
            "/users",
            params={"offset": start, "limit": page_size}
        )
        return response.json()["data"]
    
    # Fetch pages in parallel
    with ThreadPoolExecutor(max_workers=4) as executor:
        for page_data in executor.map(fetch_page, page_ranges):
            yield page_data
```

## Combining Pagination with Incremental Loading

See [INCREMENTAL_LOADING.md](INCREMENTAL_LOADING.md) for details on combining pagination with incremental patterns:

```python
@dlt.resource(
    write_disposition="append",
    primary_key="id"
)
def incremental_users(
    updated_at=dlt.sources.incremental("updated_at", initial_value="2024-01-01")
):
    client = RESTClient(base_url="https://api.example.com")
    
    for page in client.paginate(
        "/users",
        params={"updated_since": updated_at.last_value},
        paginator=OffsetPaginator(limit=100)
    ):
        yield page
```

## Troubleshooting

**Problem:** Pagination never stops  
**Solution:** Check termination condition - empty data array, null cursor, or max pages

**Problem:** Duplicate records across pages  
**Solution:** API may have inconsistent pagination, use cursor-based if available

**Problem:** Missing records  
**Solution:** Records may be added during pagination, use timestamp-based filtering

**Problem:** Rate limiting errors  
**Solution:** dlt retries automatically, but consider reducing page size

**Problem:** Incorrect page count  
**Solution:** Verify `total_path` points to correct field, inspect API response

**Problem:** Last page returns empty  
**Solution:** Normal behavior, paginator stops when data array is empty

## Best Practices

1. **Start with built-in paginators** - Don't implement custom unless necessary
2. **Test with small page sizes** - Use `limit=10` during development
3. **Verify total_path** - Helps paginator know when to stop
4. **Handle empty responses** - APIs may return empty array on last page
5. **Consider rate limits** - Smaller pages may help avoid throttling
6. **Use cursor pagination when available** - More reliable than offset
7. **Log pagination progress** - Helpful for debugging large datasets
8. **Test edge cases** - Single page, empty results, very large datasets
9. **Combine with incremental loading** - For efficiency on large datasets
10. **Monitor API quotas** - Pagination affects number of API calls

## Pagination Selection Guide

```
┌─────────────────────────────────────────────────┐
│ What pagination does the API use?              │
└─────────────────────────────────────────────────┘
                      │
    ┌─────────────────┼─────────────────┐
    │                 │                 │
    v                 v                 v
Next URL          Page Number      Offset/Limit
in response       in URL           in URL
    │                 │                 │
    v                 v                 v
JSONLinkPaginator PageNumberPaginator OffsetPaginator

            ┌─────────────┐
            │   Or uses   │
            │   cursor?   │
            └─────────────┘
                   │
                   v
        JSONResponseCursorPaginator
```

## Related References

- [REST_API.md](REST_API.md) - REST API patterns
- [INCREMENTAL_LOADING.md](INCREMENTAL_LOADING.md) - Combine with incremental loading
- [BEST_PRACTICES.md](BEST_PRACTICES.md) - General best practices
