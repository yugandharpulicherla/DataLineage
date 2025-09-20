# Data Lineage Extractor

A comprehensive Python tool for extracting data lineage from various code repositories including SQL, Python, PySpark, and Snowflake scripts. This tool analyzes code files to create both table-level and column-level lineage graphs and outputs them as JSON files for integration with visualization tools.

## Features

- **Multi-format Support**: Handles SQL, Python, PySpark, and Snowflake scripts
- **Column & Table Level Lineage**: Extracts both detailed column-level and high-level table lineage
- **Repository Access**: Works with both local directories and remote repositories (GitHub, GitLab, etc.)
- **JSON Output**: Generates standardized JSON output for visualization tools
- **Modular Architecture**: Object-oriented design with separate parsers for different file types
- **Cross-platform**: Works on Windows, macOS, and Linux

## Installation

```bash
# Clone the repository
git clone https://github.com/your-org/data-lineage-extractor.git
cd data-lineage-extractor

# Install dependencies
pip install -r requirements.txt

# Install the package
pip install -e .
```

## Usage

### Command Line Interface

```bash
# Extract lineage from a local directory
data-lineage extract --source /path/to/code --output lineage.json

# Extract lineage from a remote repository
data-lineage extract --source https://github.com/user/repo --output lineage.json

# Extract with specific file types
data-lineage extract --source /path/to/code --types sql,python --output lineage.json

# Verbose output
data-lineage extract --source /path/to/code --output lineage.json --verbose
```

### Python API

```python
from data_lineage_extractor import DataLineageExtractor

# Initialize the extractor
extractor = DataLineageExtractor()

# Extract lineage from local directory
lineage = extractor.extract_from_directory("/path/to/code")

# Extract lineage from remote repository
lineage = extractor.extract_from_repository("https://github.com/user/repo")

# Save to JSON
extractor.save_lineage(lineage, "output.json")
```

## Supported File Types

- **SQL Files** (.sql): Standard SQL, PostgreSQL, MySQL, SQL Server
- **Python Files** (.py): Data processing scripts, ETL pipelines
- **PySpark Files** (.py): Apache Spark data processing scripts
- **Snowflake Files** (.sql): Snowflake-specific SQL scripts
- **Jupyter Notebooks** (.ipynb): Data analysis notebooks

## Output Format

The tool generates JSON files with the following structure:

```json
{
  "metadata": {
    "extraction_time": "2024-01-01T00:00:00Z",
    "source": "/path/to/code",
    "total_files": 150,
    "parsed_files": 145
  },
  "lineage": {
    "tables": [
      {
        "name": "users",
        "type": "table",
        "source_files": ["create_users.sql"],
        "dependencies": ["raw_users"],
        "columns": [
          {
            "name": "user_id",
            "type": "integer",
            "source_columns": ["raw_users.id"],
            "transformations": ["cast_to_int"]
          }
        ]
      }
    ],
    "relationships": [
      {
        "source": "raw_users",
        "target": "users",
        "type": "transformation",
        "columns": [
          {
            "source": "raw_users.id",
            "target": "users.user_id"
          }
        ]
      }
    ]
  }
}
```

## Architecture

The project follows a modular, object-oriented design:

- `BaseLineageExtractor`: Abstract base class for all extractors
- `SQLLineageExtractor`: Handles SQL file parsing and lineage extraction
- `PythonLineageExtractor`: Analyzes Python scripts for data operations
- `PySparkLineageExtractor`: Specialized extractor for PySpark code
- `SnowflakeLineageExtractor`: Handles Snowflake-specific SQL
- `RepositoryManager`: Manages local and remote repository access
- `LineageGraph`: Data structure for representing lineage relationships

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## License

MIT License - see LICENSE file for details.

## Support

For issues and questions, please open an issue on GitHub or contact the development team.
