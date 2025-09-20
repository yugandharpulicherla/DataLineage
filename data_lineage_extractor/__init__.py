"""
Data Lineage Extractor

A comprehensive tool for extracting data lineage from various code repositories.
"""

from .core.extractor import DataLineageExtractor
from .core.lineage_graph import LineageGraph, LineageNode, LineageRelationship
from .parsers.base import BaseLineageExtractor
from .parsers.sql_extractor import SQLLineageExtractor
from .parsers.python_extractor import PythonLineageExtractor
from .parsers.pyspark_extractor import PySparkLineageExtractor
from .parsers.snowflake_extractor import SnowflakeLineageExtractor
from .repository.manager import RepositoryManager

__version__ = "1.0.0"
__author__ = "Data Lineage Team"

__all__ = [
    "DataLineageExtractor",
    "LineageGraph",
    "LineageNode", 
    "LineageRelationship",
    "BaseLineageExtractor",
    "SQLLineageExtractor",
    "PythonLineageExtractor",
    "PySparkLineageExtractor",
    "SnowflakeLineageExtractor",
    "RepositoryManager",
]
