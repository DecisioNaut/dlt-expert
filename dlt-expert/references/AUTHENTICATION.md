# Authentication Patterns in dlt

This guide covers authentication methods for dlt pipelines, focusing on REST APIs.

## Overview

dlt provides built-in authentication classes for common patterns:
- **API Key** - Query parameter or header-based
- **Bearer Token** - Authorization header with token
- **HTTP Basic** - Username and password
- **OAuth 2.0** - Client credentials flow

## Secrets Management

**CRITICAL:** Never hardcode credentials in code!

### Using .dlt/secrets.toml

```toml
# .dlt/secrets.toml (add to .gitignore!)

# Root level
api_key = "your_api_key_here"
bearer_token = "your_bearer_token"

# Source-specific
[sources.my_api]
api_key = "source_specific_key"
base_url = "https://api.example.com"

# Nested credentials
[sources.my_api.credentials]
client_id = "your_client_id"
client_secret = "your_client_secret"
username = "your_username"
password = "your_password"
```

### Environment Variables

dlt automatically maps environment variables using double underscore notation:

```bash
# Maps to dlt.secrets["api_key"]
export API_KEY=your_key

# Maps to dlt.secrets["sources"]["my_api"]["api_key"]
export SOURCES__MY_API__API_KEY=your_key

# Maps to dlt.secrets["sources"]["my_api"]["token"]
export SOURCES__MY_API__TOKEN=your_token
```

### Accessing Secrets in Code

```python
import dlt

# Direct access
api_key = dlt.secrets["api_key"]

# Nested access
token = dlt.secrets["sources"]["my_api"]["token"]

# Using .value for inline configuration
"token": dlt.secrets.value
```

## API Key Authentication

### Query Parameter (Declarative)

```python
from dlt.sources.rest_api import rest_api_source

source = rest_api_source({
    "client": {
        "base_url": "https://api.example.com",
        "auth": {
            "type": "api_key",
            "name": "api_key",           # Parameter name
            "api_key": dlt.secrets.value, # Value from secrets
            "location": "query"           # or "header"
        }
    },
    "resources": [...]
})
```

### Query Parameter (RESTClient)

```python
from dlt.sources.helpers.rest_client import RESTClient

@dlt.resource
def my_resource():
    client = RESTClient(
        base_url="https://api.example.com",
        params={"api_key": dlt.secrets["api_key"]}
    )
    
    for page in client.paginate("/data"):
        yield page
```

### Header-based API Key (Declarative)

```python
source = rest_api_source({
    "client": {
        "base_url": "https://api.example.com",
        "auth": {
            "type": "api_key",
            "name": "X-API-Key",          # Header name
            "api_key": dlt.secrets.value,
            "location": "header"
        }
    },
    "resources": [...]
})
```

### Header-based API Key (RESTClient)

```python
@dlt.resource
def my_resource():
    client = RESTClient(
        base_url="https://api.example.com",
        headers={"X-API-Key": dlt.secrets["api_key"]}
    )
    
    for page in client.paginate("/data"):
        yield page
```

## Bearer Token Authentication

Most common for modern REST APIs.

### Bearer Token (Declarative)

```python
source = rest_api_source({
    "client": {
        "base_url": "https://api.example.com",
        "auth": {
            "type": "bearer",
            "token": dlt.secrets.value  # Token from secrets
        }
    },
    "resources": [...]
})
```

### Bearer Token (RESTClient)

```python
@dlt.resource
def my_resource():
    client = RESTClient(
        base_url="https://api.example.com",
        headers={
            "Authorization": f"Bearer {dlt.secrets['token']}"
        }
    )
    
    for page in client.paginate("/data"):
        yield page
```

## HTTP Basic Authentication

Username and password encoded in Authorization header.

### HTTP Basic (Declarative)

```python
source = rest_api_source({
    "client": {
        "base_url": "https://api.example.com",
        "auth": {
            "type": "http_basic",
            "username": dlt.secrets.value,
            "password": dlt.secrets.value
        }
    },
    "resources": [...]
})
```

### HTTP Basic (RESTClient)

```python
from requests.auth import HTTPBasicAuth

@dlt.resource
def my_resource():
    client = RESTClient(
        base_url="https://api.example.com",
        auth=HTTPBasicAuth(
            dlt.secrets["username"],
            dlt.secrets["password"]
        )
    )
    
    for page in client.paginate("/data"):
        yield page
```

## OAuth 2.0 Client Credentials

For server-to-server authentication.

### OAuth 2.0 (Declarative)

```python
source = rest_api_source({
    "client": {
        "base_url": "https://api.example.com",
        "auth": {
            "type": "oauth2_client_credentials",
            "access_token_url": "https://api.example.com/oauth/token",
            "client_id": dlt.secrets.value,
            "client_secret": dlt.secrets.value,
            "scope": "read:data write:data"  # Optional
        }
    },
    "resources": [...]
})
```

### OAuth 2.0 (RESTClient)

For OAuth with RESTClient, use `rest_api_source()` auth or implement custom token management:

```python
import requests
from datetime import datetime, timedelta

class OAuthTokenManager:
    def __init__(self):
        self.token = None
        self.expires_at = None
    
    def get_token(self):
        if self.token and self.expires_at > datetime.now():
            return self.token
        
        # Refresh token
        response = requests.post(
            "https://api.example.com/oauth/token",
            data={
                "grant_type": "client_credentials",
                "client_id": dlt.secrets["client_id"],
                "client_secret": dlt.secrets["client_secret"]
            }
        )
        data = response.json()
        self.token = data["access_token"]
        self.expires_at = datetime.now() + timedelta(seconds=data["expires_in"])
        return self.token

@dlt.resource
def oauth_resource():
    token_manager = OAuthTokenManager()
    client = RESTClient(
        base_url="https://api.example.com",
        headers={"Authorization": f"Bearer {token_manager.get_token()}"}
    )
    
    for page in client.paginate("/data"):
        yield page
```

## Custom Authentication

### Custom Headers

```python
@dlt.resource
def custom_auth_resource():
    client = RESTClient(
        base_url="https://api.example.com",
        headers={
            "X-Custom-Auth": dlt.secrets["custom_token"],
            "X-Request-ID": "unique-id",
            "X-API-Version": "2024-01"
        }
    )
    
    for page in client.paginate("/data"):
        yield page
```

### Session-based Authentication

```python
@dlt.resource
def session_auth_resource():
    # Initial login
    session_client = RESTClient(base_url="https://api.example.com")
    login_response = session_client.post(
        "/login",
        json={
            "username": dlt.secrets["username"],
            "password": dlt.secrets["password"]
        }
    )
    session_token = login_response.json()["session_token"]
    
    # Use session for subsequent requests
    client = RESTClient(
        base_url="https://api.example.com",
        headers={"X-Session-Token": session_token}
    )
    
    for page in client.paginate("/data"):
        yield page
```

### JWT Token with Refresh

```python
import jwt
from datetime import datetime, timedelta

@dlt.resource
def jwt_resource():
    def create_jwt():
        payload = {
            "iss": dlt.secrets["client_id"],
            "sub": dlt.secrets["user_id"],
            "exp": datetime.utcnow() + timedelta(hours=1)
        }
        return jwt.encode(
            payload,
            dlt.secrets["secret_key"],
            algorithm="HS256"
        )
    
    client = RESTClient(
        base_url="https://api.example.com",
        headers={"Authorization": f"Bearer {create_jwt()}"}
    )
    
    for page in client.paginate("/data"):
        yield page
```

## Authentication Patterns by API Provider

### GitHub

```python
# Personal Access Token
source = rest_api_source({
    "client": {
        "base_url": "https://api.github.com",
        "auth": {
            "type": "bearer",
            "token": dlt.secrets.value  # GitHub PAT
        }
    },
    "resources": [...]
})
```

### Stripe

```python
# API Key in header
client = RESTClient(
    base_url="https://api.stripe.com/v1",
    auth=HTTPBasicAuth(dlt.secrets["stripe_key"], "")  # Empty password
)
```

### Google APIs

```python
# OAuth 2.0 Service Account
source = rest_api_source({
    "client": {
        "base_url": "https://www.googleapis.com",
        "auth": {
            "type": "oauth2_client_credentials",
            "access_token_url": "https://oauth2.googleapis.com/token",
            "client_id": dlt.secrets.value,
            "client_secret": dlt.secrets.value
        }
    },
    "resources": [...]
})
```

### AWS/S3

```python
# AWS Signature Version 4
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
import boto3

@dlt.resource
def s3_resource():
    session = boto3.Session(
        aws_access_key_id=dlt.secrets["aws_access_key"],
        aws_secret_access_key=dlt.secrets["aws_secret_key"]
    )
    # Use boto3 client directly with dlt
    # Or use dlt's filesystem source for S3
```

## Secrets Configuration Examples

### .dlt/secrets.toml Structure

```toml
# Simple API key
api_key = "sk-1234567890abcdef"

# Multiple services
[sources.github]
token = "ghp_xxxxxxxxxxxx"

[sources.stripe]
secret_key = "sk_live_xxxxxxxxxxxx"

[sources.google]
client_id = "123456789.apps.googleusercontent.com"
client_secret = "secret-xxxxxxxxxxxx"

[sources.database]
username = "db_user"
password = "db_password"
host = "localhost"
port = 5432
```

### .dlt/secrets.toml.example (Template)

Create this file to share configuration structure (without actual secrets):

```toml
# Example secrets configuration
# Copy to secrets.toml and fill in your values

# API Authentication
api_key = "your_api_key_here"

# OAuth Configuration
[sources.my_api.credentials]
client_id = "your_client_id"
client_secret = "your_client_secret"

# Database Credentials
[sources.database]
username = "your_username"
password = "your_password"
host = "localhost"
```

## Best Practices

1. **Never commit secrets** - Add `.dlt/secrets.toml` to `.gitignore`
2. **Use environment variables in production** - More secure than files
3. **Provide secrets.toml.example** - Help users understand required secrets
4. **Use descriptive secret names** - `stripe_secret_key` not `key1`
5. **Scope secrets appropriately** - Use source-specific sections
6. **Rotate secrets regularly** - Especially for production environments
7. **Use least privilege** - Grant minimum required permissions
8. **Handle token expiration** - Implement refresh logic for OAuth
9. **Log auth errors carefully** - Don't leak secrets in logs
10. **Test auth separately** - Verify credentials before running full pipeline

## Troubleshooting

**Problem:** "Secret not found" error  
**Solution:** Check secret path matches exactly (case-sensitive), verify `.dlt/secrets.toml` exists

**Problem:** Authentication fails intermittently  
**Solution:** Token may be expiring, implement refresh logic or use longer-lived tokens

**Problem:** 401 Unauthorized  
**Solution:** Verify secret value is correct, check auth type matches API requirements

**Problem:** 403 Forbidden  
**Solution:** Check API key has required permissions/scopes

**Problem:** Environment variables not loading  
**Solution:** Verify double-underscore format, restart shell/application

**Problem:** OAuth token expired  
**Solution:** Implement token refresh, use `rest_api_source()` OAuth handling

## Security Checklist

- [ ] `.dlt/secrets.toml` is in `.gitignore`
- [ ] No secrets hardcoded in source code
- [ ] Secrets have appropriate permissions/scopes
- [ ] Production uses environment variables
- [ ] `.toml.example` file provided (without real secrets)
- [ ] Secrets rotated on schedule
- [ ] Auth errors logged safely (no secret leakage)
- [ ] Token refresh implemented for OAuth
- [ ] HTTPS used for all API communications
- [ ] Secrets stored securely in production environment

## Related References

- [REST_API.md](REST_API.md) - REST API patterns
- [BEST_PRACTICES.md](BEST_PRACTICES.md) - General best practices
