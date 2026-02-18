# Changelog

All notable changes to the dlt-expert skill will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-02-18

### Added
- Initial release of dlt-expert skill
- Comprehensive SKILL.md with core concepts, quick start, and best practices
- 9 detailed reference files:
  - REST_API.md - REST API patterns (rest_api_source vs RESTClient)
  - AUTHENTICATION.md - Authentication methods and secrets management
  - PAGINATION.md - Pagination strategies for APIs
  - INCREMENTAL_LOADING.md - Incremental loading patterns and state management
  - DESTINATIONS.md - Destination configuration (DuckDB, BigQuery, Snowflake, etc.)
  - SCHEMA_EVOLUTION.md - Schema inference and evolution
  - DEPLOYMENT.md - Production deployment patterns (Airflow, Lambda, Kubernetes, etc.)
  - BEST_PRACTICES.md - dlt principles and production best practices
  - TDD_WORKFLOW.md - Test-driven development workflow
- Progressive disclosure design (SKILL.md under 500 lines, detailed content in references)
- Apache 2.0 license
- README.md with installation instructions and usage examples
- .gitignore for Python, dlt, and IDE files

### Features
- Supports Python 3.9-3.14
- Compatible with dlt 1.x releases
- Coverage of 40+ destinations
- REST API integration patterns
- Authentication methods (API key, Bearer token, OAuth 2.0, HTTP Basic)
- Pagination strategies (JSON links, page numbers, offsets, cursors)
- Incremental loading with state management
- Schema evolution and contracts
- Production deployment patterns

### Documentation
- Built from official dlt resources (https://github.com/dlt-hub/dlt)
- REST API source recipes (https://github.com/dlt-hub/rest_api_source_recipes)
- Community examples and demos
