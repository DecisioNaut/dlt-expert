# Test-Driven Development for dlt Pipelines

Guide for building dlt pipelines using Test-Driven Development (TDD) principles, based on the dlt REST API source development workflow.

## Overview

TDD for dlt pipelines follows a structured approach:
1. **Write tests first** - Define expected behavior
2. **Run tests (expect failure)** - Verify tests work
3. **Implement minimal code** - Make tests pass
4. **Verify tests pass** - Confirm implementation works
5. **Refactor** - Improve code quality

## Why TDD for dlt Pipelines

**Benefits:**
- **Correctness** - Catch bugs early
- **Documentation** - Tests serve as examples
- **Confidence** - Refactor safely
- **Design** - Think through edge cases upfront
- **Quality** - Maintain high code standards

## TDD Workflow

### Phase 0: Setup

```bash
# Create project structure
mkdir -p my_pipeline/{sources,tests,.dlt}
cd my_pipeline

# Initialize Python environment
python -m venv venv
source venv/bin/activate  # or `venv\Scripts\activate` on Windows

# Install dependencies
pip install dlt pytest

# Create test configuration
cat > tests/conftest.py << 'EOF'
import pytest
import dlt

@pytest.fixture
def test_pipeline():
    """Provide a test pipeline with DuckDB."""
    pipeline = dlt.pipeline(
        pipeline_name="test_pipeline",
        destination="duckdb",
        dataset_name="test_data",
        full_refresh=True  # Clean slate for each test
    )
    yield pipeline
    # Cleanup after test
    pipeline.drop()
EOF
```

### Phase 1: Research & Plan

Before writing code, understand the API:

```markdown
# API Research Checklist

- [ ] Base URL identified
- [ ] Authentication method documented
- [ ] Available endpoints listed
- [ ] Pagination pattern determined
- [ ] Rate limits noted
- [ ] Incremental loading fields identified
- [ ] Data structure documented
- [ ] Test/sandbox environment available
```

Example specification:

```markdown
# GitHub API Source Specification

## Authentication
- Type: Bearer token
- Header: `Authorization: Bearer {token}`

## Endpoints
1. /repos - List repositories
   - Pagination: Link header (next URL)
   - Incremental: `pushed_at` field

2. /repos/{owner}/{repo}/issues
   - Pagination: Page number
   - Incremental: `updated_at` field

## Implementation Plan
1. Test authentication
2. Test repository resource
3. Test pagination
4. Test incremental loading
5. Test issues resource
6. Test full source
```

### Phase 2: Implement with TDD

#### Step 1: Test Authentication

**Write test:**
```python
# tests/test_auth.py
import pytest
import dlt
from sources.github import github_source

def test_authentication_valid(test_pipeline):
    """Test connection with valid credentials."""
    # Arrange
    source = github_source()
    
    # Act
    info = test_pipeline.run(source.with_limit(1))
    
    # Assert
    assert info.pipeline.pipeline_name == "test_pipeline"
    assert info.has_failed_jobs == False

def test_authentication_invalid():
    """Test graceful failure with invalid credentials."""
    # Arrange
    source = github_source()
    # Temporarily use invalid token
    
    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        test_pipeline.run(source)
    assert "authentication" in str(exc_info.value).lower()
```

**Run test (expect red):**
```bash
pytest tests/test_auth.py -v
# FAILED - github_source not implemented
```

**Implement minimal code:**
```python
# sources/github.py
import dlt
from dlt.sources.helpers.rest_client import RESTClient

@dlt.source
def github_source(token: str = dlt.secrets.value):
    """GitHub API source."""
    client = RESTClient(
        base_url="https://api.github.com",
        headers={"Authorization": f"Bearer {token}"}
    )
    return []  # Empty for now
```

**Run test (expect green):**
```bash
pytest tests/test_auth.py -v
# PASSED
```

#### Step 2: Test Basic Resource

**Write test:**
```python
# tests/test_resources.py
import pytest

def test_repos_resource(test_pipeline):
    """Test repos resource returns data."""
    # Arrange
    from sources.github import repos
    
    # Act
    info = test_pipeline.run(repos().with_limit(5))
    
    # Assert
    conn = test_pipeline.sql_client()
    count = conn.execute("SELECT COUNT(*) FROM repos").fetchone()[0]
    assert count == 5

def test_repos_has_required_fields(test_pipeline):
    """Test repos have required fields."""
    # Arrange
    from sources.github import repos
    
    # Act
    test_pipeline.run(repos().with_limit(1))
    
    # Assert
    conn = test_pipeline.sql_client()
    result = conn.execute("SELECT * FROM repos LIMIT 1").fetchone()
    assert result["id"] is not None
    assert result["name"] is not None
    assert result["full_name"] is not None
```

**Run test (expect red):**
```bash
pytest tests/test_resources.py::test_repos_resource -v
# FAILED - repos not implemented
```

**Implement:**
```python
# sources/github.py
@dlt.resource(write_disposition="replace")
def repos():
    """Load GitHub repositories."""
    client = RESTClient(
        base_url="https://api.github.com",
        headers={"Authorization": f"Bearer {dlt.secrets['github_token']}"}
    )
    
    response = client.get("/user/repos")
    yield response.json()

@dlt.source
def github_source():
    return [repos()]
```

**Run test (expect green):**
```bash
pytest tests/test_resources.py::test_repos_resource -v
# PASSED
```

#### Step 3: Test Pagination

**Write test:**
```python
# tests/test_pagination.py
def test_repos_pagination(test_pipeline):
    """Test pagination loads multiple pages."""
    # Arrange
    from sources.github import repos
    
    # Act
    info = test_pipeline.run(repos().with_limit(150))  # More than one page
    
    # Assert
    conn = test_pipeline.sql_client()
    count = conn.execute("SELECT COUNT(*) FROM repos").fetchone()[0]
    assert count == 150
```

**Implement pagination:**
```python
# sources/github.py
from dlt.sources.helpers.rest_client.paginators import HeaderLinkPaginator

@dlt.resource(write_disposition="replace")
def repos():
    """Load GitHub repositories with pagination."""
    client = RESTClient(
        base_url="https://api.github.com",
        headers={"Authorization": f"Bearer {dlt.secrets['github_token']}"}
    )
    
    for page in client.paginate(
        "/user/repos",
        paginator=HeaderLinkPaginator()
    ):
        yield page
```

**Run test (expect green):**
```bash
pytest tests/test_pagination.py -v
# PASSED
```

#### Step 4: Test Incremental Loading

**Write test:**
```python
# tests/test_incremental.py
def test_incremental_loading(test_pipeline):
    """Test incremental loading only fetches new/updated records."""
    # Arrange
    from sources.github import repos_incremental
    
    # Act - First run
    info1 = test_pipeline.run(repos_incremental())
    conn = test_pipeline.sql_client()
    count1 = conn.execute("SELECT COUNT(*) FROM repos_incremental").fetchone()[0]
    
    # Act - Second run (should load fewer or zero records)
    info2 = test_pipeline.run(repos_incremental())
    count2 = conn.execute("SELECT COUNT(*) FROM repos_incremental").fetchone()[0]
    
    # Assert
    assert count2 >= count1  # Append mode
    # In real scenario with no new data, count2 == count1
```

**Implement incremental:**
```python
# sources/github.py
@dlt.resource(
    write_disposition="append",
    primary_key="id"
)
def repos_incremental(
    pushed_at=dlt.sources.incremental("pushed_at")
):
    """Load repositories incrementally."""
    client = RESTClient(
        base_url="https://api.github.com",
        headers={"Authorization": f"Bearer {dlt.secrets['github_token']}"}
    )
    
    # GitHub API supports since parameter for filtering
    params = {}
    if pushed_at.last_value:
        params["since"] = pushed_at.last_value
    
    for page in client.paginate("/user/repos", params=params):
        yield page
```

**Run test (expect green):**
```bash
pytest tests/test_incremental.py -v
# PASSED
```

#### Step 5: Test Full Pipeline

**Write integration test:**
```python
# tests/test_integration.py
def test_full_pipeline(test_pipeline):
    """Test complete pipeline execution."""
    # Arrange
    from sources.github import github_source
    
    # Act
    info = test_pipeline.run(github_source())
    
    # Assert
    assert info.has_failed_jobs == False
    
    # Verify all resources loaded
    conn = test_pipeline.sql_client()
    tables = conn.execute("""
        SELECT table_name 
        FROM information_schema.tables 
        WHERE table_schema = 'test_data'
    """).fetchall()
    
    table_names = [t[0] for t in tables]
    assert "repos" in table_names
    assert "_dlt_pipeline_state" in table_names  # State tracking
```

### Phase 3: Testing & Validation

```bash
# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ --cov=sources --cov-report=html

# Run specific test file
pytest tests/test_resources.py -v

# Run specific test
pytest tests/test_resources.py::test_repos_resource -v
```

## TDD Task Breakdown

Use this checklist for systematic implementation:

```markdown
# TDD Task List

## Phase 1: Setup
- [ ] Create project structure
- [ ] Setup test fixtures (conftest.py)
- [ ] Configure test secrets

## Phase 2: Authentication
- [ ] Write auth test
- [ ] Implement auth
- [ ] Verify test passes

## Phase 3: Basic Resources
- [ ] Write resource test
- [ ] Implement resource
- [ ] Verify test passes

## Phase 4: Pagination
- [ ] Write pagination test
- [ ] Implement pagination
- [ ] Verify test passes

## Phase 5: Incremental Loading
- [ ] Write incremental test
- [ ] Implement incremental
- [ ] Verify test passes

## Phase 6: Integration
- [ ] Write integration test
- [ ] Verify all components work together
- [ ] Verify test passes

## Phase 7: Edge Cases
- [ ] Test empty responses
- [ ] Test API errors
- [ ] Test rate limiting
```

## Test Patterns

### Pattern 1: Test with Limited Data

```python
def test_with_limit(test_pipeline):
    """Test with small dataset for speed."""
    source = my_source()
    
    # Use limit for fast testing
    info = test_pipeline.run(source.with_limit(10))
    
    conn = test_pipeline.sql_client()
    count = conn.execute("SELECT COUNT(*) FROM my_table").fetchone()[0]
    assert count == 10
```

### Pattern 2: Test Schema Evolution

```python
def test_schema_evolution(test_pipeline):
    """Test handling of new fields."""
    # Initial data
    @dlt.resource
    def data_v1():
        yield [{"id": 1, "name": "Alice"}]
    
    test_pipeline.run(data_v1())
    
    # Add field
    @dlt.resource
    def data_v2():
        yield [{"id": 2, "name": "Bob", "email": "bob@example.com"}]
    
    test_pipeline.run(data_v2())
    
    # Verify schema evolved
    schema = test_pipeline.default_schema
    table = schema.get_table("data_v2")
    assert "email" in table["columns"]
```

### Pattern 3: Test Error Handling

```python
def test_api_error_handling():
    """Test graceful handling of API errors."""
    @dlt.resource
    def failing_resource():
        client = RESTClient(base_url="https://api.example.com")
        # This should handle errors gracefully
        try:
            for page in client.paginate("/nonexistent"):
                yield page
        except Exception as e:
            # Log error and continue
            print(f"Error: {e}")
            return
    
    # Should not crash the pipeline
    pipeline = dlt.pipeline(destination="duckdb")
    info = pipeline.run(failing_resource())
    # Verify pipeline completed (even if resource returned no data)
```

### Pattern 4: Mock External APIs

```python
# tests/test_with_mocks.py
from unittest.mock import Mock, patch

def test_with_mocked_api(test_pipeline):
    """Test using mocked API responses."""
    # Mock API response
    mock_response = Mock()
    mock_response.json.return_value = [
        {"id": 1, "name": "Test User"}
    ]
    
    with patch('requests.get', return_value=mock_response):
        from sources.api import users
        info = test_pipeline.run(users())
    
    # Verify data loaded
    conn = test_pipeline.sql_client()
    count = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
    assert count == 1
```

## Best Practices

1. **Write tests first** - Define behavior before implementation
2. **Keep tests focused** - One concept per test
3. **Use descriptive names** - `test_repos_pagination` not `test_1`
4. **Test edge cases** - Empty responses, errors, limits
5. **Use fixtures** - Reuse common setup code
6. **Mock external dependencies** - Fast, reliable tests
7. **Test incrementally** - Verify each component independently
8. **Run tests frequently** - Catch issues early
9. **Maintain test coverage** - Aim for >80% coverage
10. **Document test intent** - Clear docstrings

## Common Testing Patterns

### Setup and Teardown

```python
# conftest.py
import pytest
import dlt

@pytest.fixture(scope="function")
def clean_pipeline():
    """Provide a fresh pipeline for each test."""
    pipeline = dlt.pipeline(
        pipeline_name="test",
        destination="duckdb",
        dataset_name="test_data"
    )
    
    yield pipeline
    
    # Cleanup
    pipeline.drop()

@pytest.fixture(scope="module")
def shared_pipeline():
    """Shared pipeline for all tests in module."""
    pipeline = dlt.pipeline(destination="duckdb")
    yield pipeline
    pipeline.drop()
```

### Parametrized Tests

```python
import pytest

@pytest.mark.parametrize("limit", [1, 10, 100])
def test_different_limits(test_pipeline, limit):
    """Test with various limit values."""
    source = my_source()
    test_pipeline.run(source.with_limit(limit))
    
    conn = test_pipeline.sql_client()
    count = conn.execute("SELECT COUNT(*) FROM my_table").fetchone()[0]
    assert count == limit
```

## Debugging Failed Tests

```bash
# Run with verbose output
pytest tests/ -v -s

# Run specific failing test
pytest tests/test_auth.py::test_authentication_valid -v

# Drop into debugger on failure
pytest tests/ --pdb

# Show local variables on failure
pytest tests/ -l
```

## CI/CD Integration

```yaml
# .github/workflows/test.yml
name: Test Pipeline

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    
    steps:
    - uses: actions/checkout@v2
    
    - name: Setup Python
      uses: actions/setup-python@v2
      with:
        python-version: '3.11'
    
    - name: Install dependencies
      run: |
        pip install dlt pytest pytest-cov
    
    - name: Run tests
      run: |
        pytest tests/ --cov=sources --cov-report=xml
      env:
        SOURCES__GITHUB__TOKEN: ${{ secrets.GITHUB_TOKEN }}
    
    - name: Upload coverage
      uses: codecov/codecov-action@v2
```

## Related References

- [BEST_PRACTICES.md](BEST_PRACTICES.md) - General best practices
- [REST_API.md](REST_API.md) - REST API development patterns
