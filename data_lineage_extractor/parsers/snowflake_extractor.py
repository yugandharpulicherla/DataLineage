"""
Snowflake lineage extractor for Snowflake-specific SQL and operations.
"""

import re
from typing import List, Dict, Any, Optional, Set, Tuple
from pathlib import Path
import logging

try:
    import sqlglot
    from sqlglot import parse_one, exp
    from sqlglot.dialects import Snowflake
except ImportError:
    sqlglot = None
    exp = None

from .sql_extractor import SQLLineageExtractor
from ..core.lineage_graph import LineageGraph, LineageNode, LineageRelationship


class SnowflakeLineageExtractor(SQLLineageExtractor):
    """Extractor for Snowflake-specific SQL and operations."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        super().__init__(config)
        self.dialect = 'snowflake'
        self.snowflake_specific_operations = self.config.get('snowflake_operations', [
            'COPY', 'MERGE', 'CREATE STAGE', 'CREATE PIPE', 'CREATE STREAM',
            'CREATE TASK', 'CREATE WAREHOUSE', 'CREATE DATABASE', 'CREATE SCHEMA',
            'CREATE ROLE', 'CREATE USER', 'GRANT', 'REVOKE'
        ])
        self.snowflake_functions = self.config.get('snowflake_functions', [
            'GET', 'PUT', 'REMOVE', 'LIST', 'SHOW', 'DESCRIBE', 'EXPLAIN',
            'USE', 'ALTER', 'DROP', 'UNDROP', 'TRUNCATE'
        ])
    
    def _get_supported_extensions(self) -> List[str]:
        """Return list of supported Snowflake file extensions."""
        return ['.sql', '.snowflake']
    
    def extract_lineage(self, file_path: Path, content: str) -> LineageGraph:
        """
        Extract lineage from Snowflake file content.
        
        Args:
            file_path: Path to the Snowflake file
            content: Snowflake file content
            
        Returns:
            LineageGraph containing extracted lineage information
        """
        graph = LineageGraph()
        
        try:
            # Use parent SQL extractor for basic SQL operations
            basic_graph = super().extract_lineage(file_path, content)
            graph.merge(basic_graph)
            
            # Add Snowflake-specific analysis
            snowflake_info = self._extract_snowflake_specific(content, file_path)
            self._add_snowflake_lineage_to_graph(graph, snowflake_info, file_path)
            
        except Exception as e:
            self.logger.error(f"Error extracting Snowflake lineage from {file_path}: {str(e)}")
            error_node = LineageNode(
                id=f"error_{file_path.name}",
                name=f"Error in {file_path.name}",
                type="error",
                file_path=str(file_path),
                metadata={"error": str(e)}
            )
            graph.add_node(error_node)
        
        return graph
    
    def _extract_snowflake_specific(self, content: str, file_path: Path) -> Dict[str, Any]:
        """Extract Snowflake-specific operations and lineage."""
        snowflake_info = {
            'stages': [],
            'pipes': [],
            'streams': [],
            'tasks': [],
            'warehouses': [],
            'databases': [],
            'schemas': [],
            'copy_operations': [],
            'merge_operations': [],
            'grants': [],
            'functions': []
        }
        
        # Parse with Snowflake dialect
        if sqlglot:
            try:
                parsed = parse_one(content, dialect=Snowflake)
                if parsed:
                    self._analyze_snowflake_ast(parsed, snowflake_info, file_path)
            except Exception as e:
                self.logger.warning(f"Snowflake AST parsing failed: {str(e)}")
        
        # Additional regex-based extraction for Snowflake-specific patterns
        self._extract_with_regex(content, snowflake_info, file_path)
        
        return snowflake_info
    
    def _analyze_snowflake_ast(self, parsed, snowflake_info: Dict[str, Any], file_path: Path) -> None:
        """Analyze Snowflake AST for specific operations."""
        for statement in parsed.find_all(exp.Expression):
            if isinstance(statement, exp.Create):
                self._analyze_create_statement(statement, snowflake_info, file_path)
            elif isinstance(statement, exp.Copy):
                self._analyze_copy_statement(statement, snowflake_info, file_path)
            elif isinstance(statement, exp.Merge):
                self._analyze_merge_statement(statement, snowflake_info, file_path)
            elif isinstance(statement, exp.Grant):
                self._analyze_grant_statement(statement, snowflake_info, file_path)
    
    def _analyze_create_statement(self, statement, snowflake_info: Dict[str, Any], file_path: Path) -> None:
        """Analyze CREATE statements for Snowflake objects."""
        if hasattr(statement, 'this') and hasattr(statement.this, 'name'):
            object_name = statement.this.name
            object_type = statement.this.__class__.__name__.upper()
            
            if 'STAGE' in object_type:
                snowflake_info['stages'].append({
                    'name': object_name,
                    'type': 'stage',
                    'line': getattr(statement, 'line', None),
                    'file_path': str(file_path)
                })
            elif 'PIPE' in object_type:
                snowflake_info['pipes'].append({
                    'name': object_name,
                    'type': 'pipe',
                    'line': getattr(statement, 'line', None),
                    'file_path': str(file_path)
                })
            elif 'STREAM' in object_type:
                snowflake_info['streams'].append({
                    'name': object_name,
                    'type': 'stream',
                    'line': getattr(statement, 'line', None),
                    'file_path': str(file_path)
                })
            elif 'TASK' in object_type:
                snowflake_info['tasks'].append({
                    'name': object_name,
                    'type': 'task',
                    'line': getattr(statement, 'line', None),
                    'file_path': str(file_path)
                })
            elif 'WAREHOUSE' in object_type:
                snowflake_info['warehouses'].append({
                    'name': object_name,
                    'type': 'warehouse',
                    'line': getattr(statement, 'line', None),
                    'file_path': str(file_path)
                })
            elif 'DATABASE' in object_type:
                snowflake_info['databases'].append({
                    'name': object_name,
                    'type': 'database',
                    'line': getattr(statement, 'line', None),
                    'file_path': str(file_path)
                })
            elif 'SCHEMA' in object_type:
                snowflake_info['schemas'].append({
                    'name': object_name,
                    'type': 'schema',
                    'line': getattr(statement, 'line', None),
                    'file_path': str(file_path)
                })
    
    def _analyze_copy_statement(self, statement, snowflake_info: Dict[str, Any], file_path: Path) -> None:
        """Analyze COPY statements."""
        copy_info = {
            'line': getattr(statement, 'line', None),
            'file_path': str(file_path),
            'source': None,
            'target': None
        }
        
        # Extract source and target information
        if hasattr(statement, 'this'):
            copy_info['target'] = str(statement.this)
        
        if hasattr(statement, 'expression'):
            copy_info['source'] = str(statement.expression)
        
        snowflake_info['copy_operations'].append(copy_info)
    
    def _analyze_merge_statement(self, statement, snowflake_info: Dict[str, Any], file_path: Path) -> None:
        """Analyze MERGE statements."""
        merge_info = {
            'line': getattr(statement, 'line', None),
            'file_path': str(file_path),
            'target': None,
            'source': None
        }
        
        # Extract target and source information
        if hasattr(statement, 'this'):
            merge_info['target'] = str(statement.this)
        
        if hasattr(statement, 'using'):
            merge_info['source'] = str(statement.using)
        
        snowflake_info['merge_operations'].append(merge_info)
    
    def _analyze_grant_statement(self, statement, snowflake_info: Dict[str, Any], file_path: Path) -> None:
        """Analyze GRANT statements."""
        grant_info = {
            'line': getattr(statement, 'line', None),
            'file_path': str(file_path),
            'privileges': [],
            'on': None,
            'to': []
        }
        
        # Extract privilege information
        if hasattr(statement, 'privileges'):
            grant_info['privileges'] = [str(p) for p in statement.privileges]
        
        if hasattr(statement, 'this'):
            grant_info['on'] = str(statement.this)
        
        if hasattr(statement, 'to'):
            grant_info['to'] = [str(t) for t in statement.to]
        
        snowflake_info['grants'].append(grant_info)
    
    def _extract_with_regex(self, content: str, snowflake_info: Dict[str, Any], file_path: Path) -> None:
        """Extract Snowflake-specific patterns using regex."""
        
        # Extract COPY operations
        copy_pattern = r'COPY\s+INTO\s+(\w+(?:\.\w+)*)\s+FROM\s+([^\s;]+)'
        for match in re.finditer(copy_pattern, content, re.IGNORECASE | re.MULTILINE):
            snowflake_info['copy_operations'].append({
                'target': match.group(1),
                'source': match.group(2),
                'line': content[:match.start()].count('\n') + 1,
                'file_path': str(file_path)
            })
        
        # Extract MERGE operations
        merge_pattern = r'MERGE\s+INTO\s+(\w+(?:\.\w+)*)\s+USING\s+([^\s;]+)'
        for match in re.finditer(merge_pattern, content, re.IGNORECASE | re.MULTILINE):
            snowflake_info['merge_operations'].append({
                'target': match.group(1),
                'source': match.group(2),
                'line': content[:match.start()].count('\n') + 1,
                'file_path': str(file_path)
            })
        
        # Extract CREATE STAGE operations
        stage_pattern = r'CREATE\s+(?:OR\s+REPLACE\s+)?STAGE\s+(\w+(?:\.\w+)*)'
        for match in re.finditer(stage_pattern, content, re.IGNORECASE | re.MULTILINE):
            snowflake_info['stages'].append({
                'name': match.group(1),
                'type': 'stage',
                'line': content[:match.start()].count('\n') + 1,
                'file_path': str(file_path)
            })
        
        # Extract CREATE PIPE operations
        pipe_pattern = r'CREATE\s+(?:OR\s+REPLACE\s+)?PIPE\s+(\w+(?:\.\w+)*)'
        for match in re.finditer(pipe_pattern, content, re.IGNORECASE | re.MULTILINE):
            snowflake_info['pipes'].append({
                'name': match.group(1),
                'type': 'pipe',
                'line': content[:match.start()].count('\n') + 1,
                'file_path': str(file_path)
            })
        
        # Extract CREATE STREAM operations
        stream_pattern = r'CREATE\s+(?:OR\s+REPLACE\s+)?STREAM\s+(\w+(?:\.\w+)*)'
        for match in re.finditer(stream_pattern, content, re.IGNORECASE | re.MULTILINE):
            snowflake_info['streams'].append({
                'name': match.group(1),
                'type': 'stream',
                'line': content[:match.start()].count('\n') + 1,
                'file_path': str(file_path)
            })
        
        # Extract CREATE TASK operations
        task_pattern = r'CREATE\s+(?:OR\s+REPLACE\s+)?TASK\s+(\w+(?:\.\w+)*)'
        for match in re.finditer(task_pattern, content, re.IGNORECASE | re.MULTILINE):
            snowflake_info['tasks'].append({
                'name': match.group(1),
                'type': 'task',
                'line': content[:match.start()].count('\n') + 1,
                'file_path': str(file_path)
            })
    
    def _add_snowflake_lineage_to_graph(self, 
                                       graph: LineageGraph, 
                                       snowflake_info: Dict[str, Any], 
                                       file_path: Path) -> None:
        """Add Snowflake-specific lineage to the graph."""
        
        # Add Snowflake object nodes
        for obj_list, obj_type in [
            (snowflake_info['stages'], 'stage'),
            (snowflake_info['pipes'], 'pipe'),
            (snowflake_info['streams'], 'stream'),
            (snowflake_info['tasks'], 'task'),
            (snowflake_info['warehouses'], 'warehouse'),
            (snowflake_info['databases'], 'database'),
            (snowflake_info['schemas'], 'schema')
        ]:
            for obj in obj_list:
                node = LineageNode(
                    id=f"snowflake_{obj_type}_{obj['name']}",
                    name=obj['name'],
                    type=obj_type,
                    file_path=obj['file_path'],
                    line_number=obj['line'],
                    metadata={
                        'snowflake_object': True,
                        'object_type': obj_type,
                        'extracted_from': 'snowflake'
                    }
                )
                graph.add_node(node)
        
        # Add COPY operation relationships
        for copy_op in snowflake_info['copy_operations']:
            if copy_op['target'] and copy_op['source']:
                # Create source and target nodes
                source_node = self._create_snowflake_source_node(copy_op['source'], copy_op, file_path)
                target_node = self._create_snowflake_target_node(copy_op['target'], copy_op, file_path)
                
                if source_node:
                    graph.add_node(source_node)
                if target_node:
                    graph.add_node(target_node)
                
                # Create relationship
                if source_node and target_node:
                    rel = LineageRelationship(
                        id=f"snowflake_copy_{source_node.id}_{target_node.id}",
                        source_id=source_node.id,
                        target_id=target_node.id,
                        relationship_type='transformation',
                        transformation_type='copy',
                        metadata={
                            'snowflake_operation': True,
                            'operation_type': 'copy',
                            'extracted_from': 'snowflake'
                        }
                    )
                    graph.add_relationship(rel)
        
        # Add MERGE operation relationships
        for merge_op in snowflake_info['merge_operations']:
            if merge_op['target'] and merge_op['source']:
                # Create source and target nodes
                source_node = self._create_snowflake_source_node(merge_op['source'], merge_op, file_path)
                target_node = self._create_snowflake_target_node(merge_op['target'], merge_op, file_path)
                
                if source_node:
                    graph.add_node(source_node)
                if target_node:
                    graph.add_node(target_node)
                
                # Create relationship
                if source_node and target_node:
                    rel = LineageRelationship(
                        id=f"snowflake_merge_{source_node.id}_{target_node.id}",
                        source_id=source_node.id,
                        target_id=target_node.id,
                        relationship_type='transformation',
                        transformation_type='merge',
                        metadata={
                            'snowflake_operation': True,
                            'operation_type': 'merge',
                            'extracted_from': 'snowflake'
                        }
                    )
                    graph.add_relationship(rel)
    
    def _create_snowflake_source_node(self, source: str, operation: Dict[str, Any], file_path: Path) -> Optional[LineageNode]:
        """Create a source node for Snowflake operations."""
        # Parse source information
        if source.startswith('@'):
            # Stage reference
            stage_name = source[1:]  # Remove @ prefix
            return LineageNode(
                id=f"snowflake_stage_{stage_name}",
                name=stage_name,
                type='stage',
                file_path=operation['file_path'],
                line_number=operation['line'],
                metadata={
                    'snowflake_stage': True,
                    'stage_reference': source,
                    'extracted_from': 'snowflake'
                }
            )
        elif source.startswith('s3://') or source.startswith('gcs://') or source.startswith('azure://'):
            # External storage reference
            return LineageNode(
                id=f"snowflake_external_{hash(source)}",
                name=source,
                type='external_source',
                file_path=operation['file_path'],
                line_number=operation['line'],
                metadata={
                    'external_storage': True,
                    'storage_url': source,
                    'extracted_from': 'snowflake'
                }
            )
        else:
            # Table reference
            table_name, schema, database = self._parse_qualified_name(source)
            return LineageNode(
                id=f"snowflake_table_{table_name}_{schema or 'default'}_{database or 'default'}",
                name=table_name,
                type='table',
                schema=schema,
                database=database,
                file_path=operation['file_path'],
                line_number=operation['line'],
                metadata={
                    'snowflake_table': True,
                    'extracted_from': 'snowflake'
                }
            )
    
    def _create_snowflake_target_node(self, target: str, operation: Dict[str, Any], file_path: Path) -> Optional[LineageNode]:
        """Create a target node for Snowflake operations."""
        table_name, schema, database = self._parse_qualified_name(target)
        return LineageNode(
            id=f"snowflake_table_{table_name}_{schema or 'default'}_{database or 'default'}",
            name=table_name,
            type='table',
            schema=schema,
            database=database,
            file_path=operation['file_path'],
            line_number=operation['line'],
            metadata={
                'snowflake_table': True,
                'extracted_from': 'snowflake'
            }
        )
