# Schema Evolution in dlt

Guide to handling schema changes and evolution in dlt pipelines.

## Overview

dlt automatically:
- **Infers schemas** from data
- **Evolves schemas** when new fields appear
- **Normalizes nested data** into database tables
- **Handles schema conflicts** gracefully

## Core Concepts

### Schema Inference

dlt automatically determines:
- **Column names** from dictionary keys
- **Data types** from Python types
- **Nullability** from presence of None values
- **Nesting** from nested dictionaries/lists

```python
# Data
data = [
    {"id": 1, "name": "Alice", "age": 30},
    {"id": 2, "name": "Bob", "age": 25}
]

# dlt infers:
# - id: INTEGER
# - name: TEXT
# - age: INTEGER
```

### Automatic Evolution

When new fields appear, dlt adds them automatically:

```python
# First run
@dlt.resource
def users_v1():
    yield [{"id": 1, "name": "Alice"}]

# Second run - email field added
@dlt.resource
def users_v2():
    yield [{"id": 2, "name": "Bob", "email": "bob@example.com"}]

# dlt automatically adds email column!
```

## Data Type Mapping

### Python to SQL Types

| Python Type | SQL Type | Notes |
|-------------|----------|-------|
| `int` | `BIGINT` | Default for integers |
| `float` | `DOUBLE` | Floating point |
| `str` | `TEXT` | String/varchar |
| `bool` | `BOOLEAN` | True/False |
| `datetime` | `TIMESTAMP` | Date and time |
| `date` | `DATE` | Date only |
| `bytes` | `BINARY` | Binary data |
| `dict` | `JSON` | Nested object |
| `list` | Child table | Normalized to related table |
| `Decimal` | `DECIMAL` | Precise numbers |
| `None` | `NULL` | Null values |

### Type Inference Examples

```python
# Integer
{"age": 30}  # → BIGINT

# Float
{"price": 29.99}  # → DOUBLE

# String
{"name": "Alice"}  # → TEXT

# Boolean
{"is_active": True}  # → BOOLEAN

# Datetime
from datetime import datetime
{"created_at": datetime.now()}  # → TIMESTAMP

# Nested object
{"user": {"id": 1, "name": "Alice"}}  # → JSON or separate table

# List of primitives
{"tags": ["python", "dlt"]}  # → JSON or child table

# List of objects
{"posts": [{"id": 1, "title": "Post 1"}]}  # → Separate table
```

## Schema Control

### Explicit Type Hints

```python
@dlt.resource(
    columns={
        "user_id": {"data_type": "bigint", "nullable": False},
        "email": {"data_type": "text", "unique": True},
        "balance": {"data_type": "decimal", "precision": 18, "scale": 2},
        "created_at": {"data_type": "timestamp"},
        "metadata": {"data_type": "json"}
    }
)
def users():
    pass
```

### Column Constraints

```python
@dlt.resource(
    columns={
        "id": {"nullable": False, "primary_key": True},
        "email": {"nullable": False, "unique": True},
        "username": {"nullable": False, "unique": True},
        "created_at": {"nullable": False}
    }
)
def users():
    pass
```

### Schema Contracts

Control how schema changes are handled:

```python
# Strict mode - reject schema changes
@dlt.resource(
    schema_contract={
        "columns": "freeze",  # No new columns
        "data_type": "freeze"  # No type changes
    }
)
def strict_resource():
    pass

# Relax mode - allow schema evolution (default)
@dlt.resource(
    schema_contract={
        "columns": "evolve",  # Allow new columns
        "data_type": "evolve"  # Allow type widening
    }
)
def flexible_resource():
    pass
```

## Nested Data Handling

### JSON Storage

Store nested data as JSON:

```python
@dlt.resource(
    columns={
        "metadata": {"data_type": "json"}
    }
)
def users_with_json():
    yield [{
        "id": 1,
        "name": "Alice",
        "metadata": {
            "preferences": {"theme": "dark"},
            "settings": {"notifications": True}
        }
    }]
```

### Normalization to Separate Tables

dlt can normalize nested objects into separate tables:

```python
# Input data
data = [{
    "id": 1,
    "name": "Alice",
    "posts": [
        {"id": 101, "title": "Post 1"},
        {"id": 102, "title": "Post 2"}
    ]
}]

# Results in:
# users table: id, name
# users__posts table: id, title, _dlt_parent_id
```

**Control normalization:**

```python
@dlt.resource(
    max_table_nesting=0  # Store everything as JSON
)
def no_nesting():
    pass

@dlt.resource(
    max_table_nesting=1  # Normalize one level
)
def one_level():
    pass

@dlt.resource(
    max_table_nesting=None  # Normalize all levels (default)
)
def full_nesting():
    pass
```

## Schema Evolution Patterns

### Pattern 1: Graceful Field Addition

```python
# Week 1: Initial schema
@dlt.resource
def users_v1():
    yield [{"id": 1, "name": "Alice"}]

# Week 2: API adds email field
@dlt.resource
def users_v2():
    # dlt adds email column automatically
    yield [{"id": 2, "name": "Bob", "email": "bob@example.com"}]

# Week 3: Old records have NULL email, new records have values
```

### Pattern 2: Type Widening

dlt can widen types automatically:

```python
# First: age as integer
{"age": 30}  # BIGINT

# Later: age as float
{"age": 30.5}  # BIGINT → DOUBLE (widened)
```

**Supported type widening:**
- INTEGER → BIGINT → DECIMAL → DOUBLE
- VARCHAR(n) → VARCHAR(m) where m > n → TEXT

### Pattern 3: Schema Contracts for Validation

```python
@dlt.resource(
    schema_contract={
        "columns": "freeze",  # Reject new columns
        "data_type": "freeze"  # Reject type changes
    }
)
def strict_users():
    """Fails if API returns unexpected fields."""
    pass
```

### Pattern 4: Schema Versioning

```python
# Explicit schema versions
@dlt.resource(table_name="users_v1")
def users_v1():
    yield [{"id": 1, "name": "Alice"}]

@dlt.resource(table_name="users_v2")
def users_v2():
    yield [{"id": 1, "name": "Alice", "email": "alice@example.com"}]
```

## Managing Schema Changes

### Inspect Current Schema

```python
# After pipeline run
schema = pipeline.default_schema

# Get table info
table = schema.get_table("users")
print(table)

# List all tables
for table_name in schema.tables.keys():
    print(table_name)

# Get column info
columns = table["columns"]
for col_name, col_info in columns.items():
    print(f"{col_name}: {col_info['data_type']}")
```

### Export Schema

```python
# Save schema to file
schema_dict = pipeline.default_schema.to_dict()

import json
with open("schema.json", "w") as f:
    json.dump(schema_dict, f, indent=2)
```

### Apply Custom Schema

```python
# Define schema
from dlt.common.schema import Schema

schema = Schema("my_schema")
schema.get_table("users")["columns"]["email"]["unique"] = True

# Apply to pipeline
@dlt.source(schema=schema)
def my_source():
    return [users()]
```

## Schema Evolution Strategies

### Strategy 1: Let It Evolve (Default)

**Use for:** Development, exploratory data analysis

```python
@dlt.resource
def evolving_data():
    # Schema evolves automatically as data changes
    pass
```

**Pros:**
- No configuration needed
- Handles API changes gracefully
- Fast development

**Cons:**
- Unexpected schema changes
- Potential type conflicts

### Strategy 2: Freeze Schema

**Use for:** Production, strict data contracts

```python
@dlt.resource(
    schema_contract={
        "columns": "freeze",
        "data_type": "freeze"
    }
)
def frozen_data():
    # Fails if schema changes
    pass
```

**Pros:**
- Predictable schema
- Catch breaking changes early
- Data quality enforcement

**Cons:**
- Requires manual schema updates
- Less flexible

### Strategy 3: Partial Control

**Use for:** Balance between flexibility and control

```python
@dlt.resource(
    columns={
        # Core fields frozen
        "id": {"data_type": "bigint", "nullable": False},
        "email": {"data_type": "text", "nullable": False}
    },
    schema_contract={
        "columns": "evolve",  # Allow new fields
        "data_type": "freeze"  # Don't change existing
    }
)
def balanced_data():
    pass
```

## Handling Schema Conflicts

### Conflict: Type Mismatch

```python
# First load: age as integer
{"age": 30}

# Second load: age as string
{"age": "thirty"}  # ❌ Conflict!
```

**Solutions:**

1. **Transform data:**
```python
@dlt.resource
def users():
    for user in fetch_users():
        # Ensure consistent type
        user["age"] = int(user["age"]) if user["age"] else None
        yield user
```

2. **Use flexible type:**
```python
@dlt.resource(
    columns={
        "age": {"data_type": "text"}  # Store as text
    }
)
def users():
    pass
```

3. **Create versioned table:**
```python
@dlt.resource(table_name="users_v2")
def users_new_schema():
    pass
```

### Conflict: Missing Required Fields

```python
# Schema requires email
{"id": 1, "name": "Alice"}  # ❌ No email!
```

**Solutions:**

1. **Provide defaults:**
```python
@dlt.resource
def users():
    for user in fetch_users():
        user.setdefault("email", None)  # Add default
        yield user
```

2. **Skip incomplete records:**
```python
@dlt.resource
def users():
    for user in fetch_users():
        if "email" not in user:
            continue  # Skip
        yield user
```

## Best Practices

1. **Start with evolution enabled** - See what data looks like
2. **Add contracts in production** - Enforce data quality
3. **Document schema changes** - Track evolution over time
4. **Use explicit types** for critical fields
5. **Test schema evolution** - Verify handling of new fields
6. **Monitor schema changes** - Alert on unexpected changes
7. **Version breaking changes** - Use separate tables for major changes
8. **Normalize judiciously** - Balance normalization vs JSON storage
9. **Handle NULL values** - Provide defaults or skip incomplete data
10. **Export schemas** - Keep schema definitions under version control

## Schema Change Checklist

Before deploying schema changes:

- [ ] Reviewed new/changed fields
- [ ] Tested with sample data
- [ ] Verified type compatibility
- [ ] Considered backward compatibility
- [ ] Updated documentation
- [ ] Planned rollback strategy
- [ ] Tested with existing data
- [ ] Verified downstream dependencies
- [ ] Monitored for errors
- [ ] Communicated changes to team

## Advanced Topics

### Custom Data Normalizer

```python
from dlt.common.normalizers import explicit_normalizers

@dlt.resource(
    schema=dlt.Schema(
        "custom",
        normalizers=explicit_normalizers(
            naming="snake_case",  # Column naming
            max_nesting=2  # Normalization depth
        )
    )
)
def custom_normalized():
    pass
```

### Schema Merge Strategies

```python
# When multiple sources modify same table
@dlt.source
def source_a():
    return [users_from_a()]

@dlt.source
def source_b():
    return [users_from_b()]

# dlt merges schemas automatically
pipeline.run([source_a(), source_b()])
```

### Column Ordering

```python
@dlt.resource(
    columns={
        "id": {"column_order": 1},
        "name": {"column_order": 2},
        "email": {"column_order": 3}
    }
)
def ordered_users():
    pass
```

## Related References

- [BEST_PRACTICES.md](BEST_PRACTICES.md) - General best practices
- [DESTINATIONS.md](DESTINATIONS.md) - Destination-specific schema features
- [REST_API.md](REST_API.md) - Handling API schema changes
