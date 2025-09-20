"""
dbt lineage extractor for dbt models, macros, and tests.
"""

import json
try:
    import yaml
except ImportError:
    yaml = None
import re
from typing import List, Dict, Any, Optional, Set, Tuple
from pathlib import Path
import logging

from .base import BaseLineageExtractor
from ..core.lineage_graph import LineageGraph, LineageNode, LineageRelationship


class DBTLineageExtractor(BaseLineageExtractor):
    """Extractor for dbt models, macros, and tests."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        super().__init__(config)
        self.project_dir = self.config.get('project_dir', '.')
        self.target_schema = self.config.get('target_schema', 'dbt')
        self.include_tests = self.config.get('include_tests', True)
        self.include_macros = self.config.get('include_macros', True)
        
    def _get_supported_extensions(self) -> List[str]:
        """Return list of supported dbt file extensions."""
        return ['.sql', '.yml', '.yaml', '.py']
    
    def extract_lineage(self, file_path: Path, content: str) -> LineageGraph:
        """
        Extract lineage from dbt files.
        
        Args:
            file_path: Path to the dbt file
            content: File content
            
        Returns:
            LineageGraph containing extracted lineage information
        """
        graph = LineageGraph()
        
        try:
            if file_path.suffix in ['.sql']:
                # dbt model file
                self._extract_model_lineage(graph, file_path, content)
            elif file_path.suffix in ['.yml', '.yaml']:
                # dbt schema file
                self._extract_schema_lineage(graph, file_path, content)
            elif file_path.suffix == '.py':
                # dbt macro file
                self._extract_macro_lineage(graph, file_path, content)
                
        except Exception as e:
            self.logger.error(f"Error extracting dbt lineage from {file_path}: {str(e)}")
            # Add error node to graph
            error_node = LineageNode(
                id=f"error_{file_path.name}",
                name=f"Error in {file_path.name}",
                type="error",
                file_path=str(file_path),
                metadata={"error": str(e)}
            )
            graph.add_node(error_node)
        
        return graph
    
    def _extract_model_lineage(self, graph: LineageGraph, file_path: Path, content: str) -> None:
        """Extract lineage from dbt model files."""
        # Extract model name from file path
        model_name = file_path.stem
        
        # Parse SQL content for table references
        source_tables = self._extract_table_references(content)
        
        # Create model node
        model_node = LineageNode(
            id=f"model_{model_name}",
            name=model_name,
            type="model",
            file_path=str(file_path),
            metadata={
                "dbt_type": "model",
                "extracted_from": "dbt"
            }
        )
        graph.add_node(model_node)
        
        # Create source table nodes and relationships
        for source_table in source_tables:
            source_node = LineageNode(
                id=f"source_{source_table}",
                name=source_table,
                type="table",
                file_path=str(file_path),
                metadata={
                    "dbt_type": "source",
                    "extracted_from": "dbt"
                }
            )
            graph.add_node(source_node)
            
            # Create relationship
            rel = LineageRelationship(
                id=f"rel_{source_node.id}_{model_node.id}",
                source_id=source_node.id,
                target_id=model_node.id,
                relationship_type="transformation",
                transformation_type="dbt_model",
                metadata={"extracted_from": "dbt"}
            )
            graph.add_relationship(rel)
    
    def _extract_schema_lineage(self, graph: LineageGraph, file_path: Path, content: str) -> None:
        """Extract lineage from dbt schema files."""
        try:
            schema_data = yaml.safe_load(content)
            
            if not isinstance(schema_data, dict):
                return
            
            # Extract sources
            sources = schema_data.get('sources', [])
            for source in sources:
                source_name = source.get('name', '')
                source_tables = source.get('tables', [])
                
                for table in source_tables:
                    table_name = table.get('name', '')
                    full_name = f"{source_name}.{table_name}"
                    
                    source_node = LineageNode(
                        id=f"source_{full_name}",
                        name=full_name,
                        type="table",
                        file_path=str(file_path),
                        metadata={
                            "dbt_type": "source",
                            "source_name": source_name,
                            "table_name": table_name,
                            "extracted_from": "dbt"
                        }
                    )
                    graph.add_node(source_node)
            
            # Extract models
            models = schema_data.get('models', [])
            for model in models:
                model_name = model.get('name', '')
                model_tests = model.get('tests', [])
                
                model_node = LineageNode(
                    id=f"model_{model_name}",
                    name=model_name,
                    type="model",
                    file_path=str(file_path),
                    metadata={
                        "dbt_type": "model",
                        "extracted_from": "dbt"
                    }
                )
                graph.add_node(model_node)
                
                # Add test relationships if enabled
                if self.include_tests:
                    for test in model_tests:
                        test_name = test.get('name', '')
                        test_node = LineageNode(
                            id=f"test_{model_name}_{test_name}",
                            name=test_name,
                            type="test",
                            file_path=str(file_path),
                            metadata={
                                "dbt_type": "test",
                                "model_name": model_name,
                                "extracted_from": "dbt"
                            }
                        )
                        graph.add_node(test_node)
                        
                        # Create test relationship
                        rel = LineageRelationship(
                            id=f"rel_{model_node.id}_{test_node.id}",
                            source_id=model_node.id,
                            target_id=test_node.id,
                            relationship_type="validation",
                            transformation_type="dbt_test",
                            metadata={"extracted_from": "dbt"}
                        )
                        graph.add_relationship(rel)
                        
        except yaml.YAMLError as e:
            self.logger.warning(f"Failed to parse YAML in {file_path}: {str(e)}")
    
    def _extract_macro_lineage(self, graph: LineageGraph, file_path: Path, content: str) -> None:
        """Extract lineage from dbt macro files."""
        if not self.include_macros:
            return
            
        # Extract macro definitions
        macro_pattern = r'macro\s+(\w+)\s*\('
        macros = re.findall(macro_pattern, content, re.IGNORECASE)
        
        for macro_name in macros:
            macro_node = LineageNode(
                id=f"macro_{macro_name}",
                name=macro_name,
                type="macro",
                file_path=str(file_path),
                metadata={
                    "dbt_type": "macro",
                    "extracted_from": "dbt"
                }
            )
            graph.add_node(macro_node)
    
    def _extract_table_references(self, content: str) -> List[str]:
        """Extract table references from SQL content."""
        # Common dbt table reference patterns
        patterns = [
            r'from\s+(\w+)',  # FROM table
            r'join\s+(\w+)',  # JOIN table
            r'ref\([\'"]([^\'"]+)[\'"]\)',  # ref('table')
            r'source\([\'"]([^\'"]+)[\'"],\s*[\'"]([^\'"]+)[\'"]\)',  # source('schema', 'table')
        ]
        
        tables = set()
        for pattern in patterns:
            matches = re.findall(pattern, content, re.IGNORECASE)
            if isinstance(matches[0], tuple) if matches else False:
                # Handle source() pattern
                for match in matches:
                    tables.add(f"{match[0]}.{match[1]}")
            else:
                tables.update(matches)
        
        return list(tables)
    
    def _create_table_node(self, name: str, schema: Optional[str] = None, 
                          database: Optional[str] = None, file_path: Path = None,
                          metadata: Dict[str, Any] = None) -> LineageNode:
        """Create a table node."""
        node_id = f"table_{name}_{schema or 'default'}_{database or 'default'}"
        
        return LineageNode(
            id=node_id,
            name=name,
            type="table",
            schema=schema,
            database=database,
            file_path=str(file_path) if file_path else None,
            metadata=metadata or {}
        )
    
    def _create_relationship(self, source_id: str, target_id: str, 
                           relationship_type: str, transformation_type: str = None,
                           metadata: Dict[str, Any] = None) -> LineageRelationship:
        """Create a relationship."""
        rel_id = f"rel_{source_id}_{target_id}"
        
        return LineageRelationship(
            id=rel_id,
            source_id=source_id,
            target_id=target_id,
            relationship_type=relationship_type,
            transformation_type=transformation_type,
            metadata=metadata or {}
        )
