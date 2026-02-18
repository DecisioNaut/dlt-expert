# dlt-expert Agent Skill

Expert guidance for building data pipelines with dlt (data load tool), the Python library that automates tedious data loading tasks.

## Overview

This skill provides comprehensive knowledge about dlt, including:
- REST API integration patterns (`rest_api_source` and `RESTClient`)
- Authentication methods and secrets management
- Pagination strategies for APIs
- Incremental loading patterns
- Schema evolution and management
- Pipeline deployment patterns
- Test-driven development workflow
- Production best practices

## When to Use

Activate this skill when:
- Building data pipelines with **dlt**
- Loading data from **REST APIs**, SQL databases, cloud storage, or Python data structures
- Working with destinations like **DuckDB**, BigQuery, Snowflake, Postgres, Redshift
- Implementing **incremental loading**, schema evolution, or data transformations
- Creating **LLM-native workflows** for data ingestion

## Installation

### For GitHub Copilot Users

1. Clone or download this repository to your local machine
2. Copy the `dlt-expert/` folder to your skills directory:
   - **macOS/Linux:** `~/.copilot/skills/`
   - **Windows:** `%USERPROFILE%\.copilot\skills\`
3. Restart VS Code or reload the window
4. The skill will automatically activate when working with dlt

### Manual Installation

If you want to use this skill in a specific project:

```bash
# Clone the repository
git clone <repository-url>

# Copy the skill folder to your project
cp -r dlt-expert ~/.copilot/skills/
```

## Quick Start with dlt

Once the skill is installed, you can start using dlt:

```bash
pip install dlt
```

### Simple Example

```python
import dlt
from dlt.sources.helpers import requests

pipeline = dlt.pipeline(
    pipeline_name='chess_pipeline',
    destination='duckdb',
    dataset_name='player_data'
)

data = []
for player in ['magnuscarlsen', 'rpragchess']:
    response = requests.get(f'https://api.chess.com/pub/player/{player}')
    response.raise_for_status()
    data.append(response.json())

pipeline.run(data, table_name='player')
```

## Structure

```
.
├── README.md                          # This file
├── LICENSE.txt                        # Apache 2.0 license
├── .gitignore                         # Git ignore patterns
└── dlt-expert/                        # Skill folder (copy this to ~/.copilot/skills/)
    ├── SKILL.md                       # Main skill file (overview, quick start)
    └── references/                    # Detailed documentation
        ├── REST_API.md                # REST API patterns
        ├── AUTHENTICATION.md          # Authentication & secrets
        ├── PAGINATION.md              # Pagination strategies
        ├── INCREMENTAL_LOADING.md     # Incremental patterns
        ├── DESTINATIONS.md            # Destination configuration
        ├── SCHEMA_EVOLUTION.md        # Schema management
        ├── DEPLOYMENT.md              # Production deployment
        ├── BEST_PRACTICES.md          # Best practices
        └── TDD_WORKFLOW.md            # Test-driven development
```

## Key Features

### Progressive Disclosure

- **SKILL.md** - Loaded when skill triggers (~445 lines)
- **Reference files** - Loaded on-demand as needed
- Efficient context window usage

### Comprehensive Coverage

- **40+ destinations** - BigQuery, Snowflake, Postgres, DuckDB, and more
- **10,100+ sources** - Pre-built integrations via dltHub
- **REST API mastery** - Declarative and programmatic patterns
- **Authentication** - API keys, Bearer tokens, OAuth 2.0, HTTP Basic
- **Pagination** - JSON links, page numbers, offsets, cursors
- **Incremental loading** - Efficient data updates
- **Schema evolution** - Automatic schema management
- **Production patterns** - Airflow, Lambda, Kubernetes, GitHub Actions

### Built for LLMs

dlt is designed from the ground up for LLM-native workflows:
- Clear, Pythonic interfaces
- Human-readable file formats
- No black boxes or side effects
- Extensive documentation

## Usage

Once installed in `~/.copilot/skills/dlt-expert/`, the skill automatically activates when you work with dlt or data pipeline tasks. Reference files are loaded on-demand based on the specific task:

- **Building REST API pipelines** → Loads REST_API.md, AUTHENTICATION.md, PAGINATION.md
- **Implementing incremental loading** → Loads INCREMENTAL_LOADING.md
- **Schema changes** → Loads SCHEMA_EVOLUTION.md
- **Production deployment** → Loads DEPLOYMENT.md
- **Best practices review** → Loads BEST_PRACTICES.md
- **TDD workflow** → Loads TDD_WORKFLOW.md

## Resources

### Official dlt Resources
- **Documentation:** https://dlthub.com/docs
- **GitHub:** https://github.com/dlt-hub/dlt
- **REST API Guide:** https://dlthub.com/docs/dlt-ecosystem/verified-sources/rest_api
- **Community Slack:** https://dlthub.com/community
- **Demos:** https://github.com/dlt-hub/dlt_demos
- **REST API Recipes:** https://github.com/dlt-hub/rest_api_source_recipes
- **LLM Workspace:** https://dlthub.com/workspace (10,100+ sources)

### Examples
- [Colab Demo](https://colab.research.google.com/drive/1NfSB1DpwbbHX9_t5vlalBTf13utwpMGx?usp=sharing)
- [WASM Playground](https://dlthub.com/docs/tutorial/playground)
- [Code Examples](https://dlthub.com/docs/examples)

## Key Concepts

### dlt Principles

1. **Multiply, don't add** - dlt does more work so users do less
2. **No black boxes** - Everything is transparent and inspectable
3. **Respect existing workflows** - Integrates seamlessly with existing code
4. **Mature and trusted** - Used by thousands of engineers in production

### Core Features

- **Schema inference** - Automatic datatype detection
- **Schema evolution** - Handles API changes gracefully
- **Data normalization** - Handles nested structures
- **Incremental loading** - Load only new/changed data
- **State management** - Tracks progress automatically
- **40+ destinations** - Load data anywhere
- **Verified sources** - Pre-built integrations

## Contributing

This skill is built from official dlt documentation and community resources. For improvements:

1. Check the official dlt documentation
2. Verify information against the GitHub repository
3. Test examples with current dlt version
4. Submit updates via the skill repository

## License

Apache 2.0 - Same as dlt library

## Compatibility

- **Python:** 3.9-3.14 (3.14 is experimental)
- **Package Manager:** pip or uv
- **dlt Version:** ~1.0 (compatible with 1.x releases)

## Acknowledgments

Built from official dlt resources:
- dlt documentation (https://dlthub.com/docs)
- dlt GitHub repository (https://github.com/dlt-hub/dlt)
- REST API source recipes (https://github.com/dlt-hub/rest_api_source_recipes)
- Community examples and demos

Special thanks to the dlt team and community for building an amazing tool and comprehensive documentation.

---

**For detailed usage, see [dlt-expert/SKILL.md](dlt-expert/SKILL.md)**
