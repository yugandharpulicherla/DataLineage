"""
PySpark lineage extractor for Apache Spark data processing scripts.
"""

import ast
import re
from typing import List, Dict, Any, Optional, Set, Tuple
from pathlib import Path
import logging

from .python_extractor import PythonLineageExtractor, PythonASTExtractor
from ..core.lineage_graph import LineageGraph, LineageNode, LineageRelationship


class PySparkLineageExtractor(PythonLineageExtractor):
    """Extractor for PySpark files with specialized Spark operations."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        super().__init__(config)
        self.spark_operations = self.config.get('spark_operations', [
            'read', 'write', 'select', 'filter', 'groupBy', 'join', 'union',
            'createDataFrame', 'createOrReplaceTempView', 'sql', 'table'
        ])
        self.spark_sources = self.config.get('spark_sources', [
            'csv', 'parquet', 'json', 'orc', 'delta', 'avro', 'jdbc'
        ])
        self.spark_sinks = self.config.get('spark_sinks', [
            'csv', 'parquet', 'json', 'orc', 'delta', 'avro', 'jdbc', 'table'
        ])
    
    def _get_supported_extensions(self) -> List[str]:
        """Return list of supported PySpark file extensions."""
        return ['.py']
    
    def extract_lineage(self, file_path: Path, content: str) -> LineageGraph:
        """
        Extract lineage from PySpark file content.
        
        Args:
            file_path: Path to the PySpark file
            content: PySpark file content
            
        Returns:
            LineageGraph containing extracted lineage information
        """
        graph = LineageGraph()
        
        try:
            # Parse Python AST
            tree = ast.parse(content, filename=str(file_path))
            
            # Extract information from AST with PySpark-specific analysis
            extractor = PySparkASTExtractor(
                file_path, 
                self.data_libraries + ['pyspark', 'spark'],
                self.sql_patterns,
                self.spark_operations,
                self.spark_sources,
                self.spark_sinks
            )
            extractor.visit(tree)
            
            # Add nodes and relationships to graph
            self._add_nodes_to_graph(graph, extractor.nodes, extractor.relationships)
            
        except SyntaxError as e:
            self.logger.error(f"Syntax error in {file_path}: {str(e)}")
            error_node = LineageNode(
                id=f"error_{file_path.name}",
                name=f"Syntax Error in {file_path.name}",
                type="error",
                file_path=str(file_path),
                metadata={"error": str(e), "line": getattr(e, 'lineno', None)}
            )
            graph.add_node(error_node)
        except Exception as e:
            self.logger.error(f"Error extracting lineage from {file_path}: {str(e)}")
            error_node = LineageNode(
                id=f"error_{file_path.name}",
                name=f"Error in {file_path.name}",
                type="error",
                file_path=str(file_path),
                metadata={"error": str(e)}
            )
            graph.add_node(error_node)
        
        return graph


class PySparkASTExtractor(PythonASTExtractor):
    """AST visitor for extracting data lineage from PySpark code."""
    
    def __init__(self, 
                 file_path: Path, 
                 data_libraries: List[str], 
                 sql_patterns: List[str],
                 spark_operations: List[str],
                 spark_sources: List[str],
                 spark_sinks: List[str]):
        super().__init__(file_path, data_libraries, sql_patterns)
        self.spark_operations = spark_operations
        self.spark_sources = spark_sources
        self.spark_sinks = spark_sinks
        self.spark_session = None
        self.dataframe_operations = {}  # Track DataFrame operations
    
    def visit_Assign(self, node):
        """Visit assignment statements with PySpark-specific analysis."""
        for target in node.targets:
            if isinstance(target, ast.Name):
                var_name = target.id
                
                # Analyze the value being assigned
                value_info = self._analyze_value(node.value)
                if value_info:
                    self.variable_assignments[var_name] = {
                        'line': self.current_line,
                        'value_info': value_info
                    }
                    
                    # Special handling for PySpark operations
                    if self._is_spark_operation(value_info):
                        self._create_spark_operation_lineage(var_name, value_info)
                    else:
                        self._create_assignment_lineage(var_name, value_info)
        
        self.generic_visit(node)
    
    def visit_Call(self, node):
        """Visit function calls with PySpark-specific analysis."""
        # Check for Spark session creation
        if self._is_spark_session_creation(node):
            self._analyze_spark_session_creation(node)
        
        # Check for DataFrame operations
        if self._is_dataframe_operation(node):
            self._analyze_dataframe_operation(node)
        
        # Check for SQL operations
        if self._is_spark_sql_operation(node):
            self._analyze_spark_sql_operation(node)
        
        self.generic_visit(node)
    
    def _is_spark_operation(self, value_info: Dict[str, Any]) -> bool:
        """Check if a value represents a Spark operation."""
        if value_info['type'] != 'data_operation':
            return False
        
        function = value_info['function']
        return any(op in function.lower() for op in self.spark_operations)
    
    def _is_spark_session_creation(self, node: ast.Call) -> bool:
        """Check if this is a Spark session creation."""
        func_name = self._get_function_name(node.func)
        return func_name and 'SparkSession' in func_name
    
    def _is_dataframe_operation(self, node: ast.Call) -> bool:
        """Check if this is a DataFrame operation."""
        if isinstance(node.func, ast.Attribute):
            attr_name = node.func.attr
            return attr_name in self.spark_operations
        return False
    
    def _is_spark_sql_operation(self, node: ast.Call) -> bool:
        """Check if this is a Spark SQL operation."""
        func_name = self._get_function_name(node.func)
        return func_name and ('sql' in func_name.lower() or 'table' in func_name.lower())
    
    def _analyze_spark_session_creation(self, node: ast.Call) -> None:
        """Analyze Spark session creation."""
        # Find the variable being assigned to
        if hasattr(node, 'parent') and isinstance(node.parent, ast.Assign):
            for target in node.parent.targets:
                if isinstance(target, ast.Name):
                    self.spark_session = target.id
                    break
    
    def _analyze_dataframe_operation(self, node: ast.Call) -> None:
        """Analyze DataFrame operations."""
        if isinstance(node.func, ast.Attribute):
            operation = node.func.attr
            dataframe_var = self._get_dataframe_variable(node.func.value)
            
            if dataframe_var and operation in self.spark_operations:
                # Track this operation
                op_id = f"spark_op_{dataframe_var}_{operation}_{self.current_line}"
                self.dataframe_operations[op_id] = {
                    'dataframe': dataframe_var,
                    'operation': operation,
                    'args': [self._get_arg_value(arg) for arg in node.args],
                    'keywords': {kw.arg: self._get_arg_value(kw.value) for kw in node.keywords if kw.arg},
                    'line': self.current_line
                }
    
    def _analyze_spark_sql_operation(self, node: ast.Call) -> None:
        """Analyze Spark SQL operations."""
        func_name = self._get_function_name(node.func)
        args = [self._get_arg_value(arg) for arg in node.args]
        
        if 'sql' in func_name.lower():
            # Extract SQL query
            sql_query = args[0] if args else None
            if sql_query and isinstance(sql_query, str):
                self._create_spark_sql_lineage(sql_query, func_name)
        elif 'table' in func_name.lower():
            # Table reference
            table_name = args[0] if args else None
            if table_name and isinstance(table_name, str):
                self._create_table_reference_lineage(table_name, func_name)
    
    def _get_dataframe_variable(self, value) -> Optional[str]:
        """Get the DataFrame variable name from an attribute access."""
        if isinstance(value, ast.Name):
            return value.id
        elif isinstance(value, ast.Attribute):
            return self._get_dataframe_variable(value.value)
        return None
    
    def _create_spark_operation_lineage(self, var_name: str, value_info: Dict[str, Any]) -> None:
        """Create lineage for Spark operations."""
        function = value_info['function']
        args = value_info['args']
        
        # Determine if this is a source or sink operation
        is_source = any(source in function.lower() for source in self.spark_sources)
        is_sink = any(sink in function.lower() for sink in self.spark_sinks)
        
        if is_source:
            self._create_spark_source_lineage(var_name, function, args)
        elif is_sink:
            self._create_spark_sink_lineage(var_name, function, args)
        else:
            # Transformation operation
            self._create_spark_transformation_lineage(var_name, function, args)
    
    def _create_spark_source_lineage(self, var_name: str, function: str, args: List[Any]) -> None:
        """Create lineage for Spark data sources."""
        # Extract source information
        source_path = None
        source_format = None
        
        for i, arg in enumerate(args):
            if isinstance(arg, str) and not arg.startswith('spark://'):
                source_path = arg
                break
        
        # Determine format from function name
        for fmt in self.spark_sources:
            if fmt in function.lower():
                source_format = fmt
                break
        
        # Create source node
        source_node = {
            'id': f"spark_source_{var_name}_{self.current_line}",
            'name': f"{var_name} (source)",
            'type': 'source',
            'file_path': str(self.file_path),
            'line_number': self.current_line,
            'metadata': {
                'function': function,
                'source_path': source_path,
                'source_format': source_format,
                'extracted_from': 'pyspark'
            }
        }
        self.nodes.append(source_node)
        
        # Create DataFrame node
        dataframe_node = {
            'id': f"dataframe_{var_name}_{self.current_line}",
            'name': var_name,
            'type': 'dataframe',
            'file_path': str(self.file_path),
            'line_number': self.current_line,
            'metadata': {
                'extracted_from': 'pyspark'
            }
        }
        self.nodes.append(dataframe_node)
        
        # Create relationship
        rel = {
            'id': f"rel_{source_node['id']}_{dataframe_node['id']}",
            'source_id': source_node['id'],
            'target_id': dataframe_node['id'],
            'relationship_type': 'transformation',
            'transformation_type': function,
            'metadata': {'extracted_from': 'pyspark'}
        }
        self.relationships.append(rel)
    
    def _create_spark_sink_lineage(self, var_name: str, function: str, args: List[Any]) -> None:
        """Create lineage for Spark data sinks."""
        # Extract sink information
        sink_path = None
        sink_format = None
        
        for i, arg in enumerate(args):
            if isinstance(arg, str) and not arg.startswith('spark://'):
                sink_path = arg
                break
        
        # Determine format from function name
        for fmt in self.spark_sinks:
            if fmt in function.lower():
                sink_format = fmt
                break
        
        # Create sink node
        sink_node = {
            'id': f"spark_sink_{var_name}_{self.current_line}",
            'name': f"{var_name} (sink)",
            'type': 'sink',
            'file_path': str(self.file_path),
            'line_number': self.current_line,
            'metadata': {
                'function': function,
                'sink_path': sink_path,
                'sink_format': sink_format,
                'extracted_from': 'pyspark'
            }
        }
        self.nodes.append(sink_node)
        
        # Find the DataFrame being written
        dataframe_var = self._get_dataframe_variable_from_context()
        if dataframe_var:
            dataframe_node = {
                'id': f"dataframe_{dataframe_var}",
                'name': dataframe_var,
                'type': 'dataframe',
                'file_path': str(self.file_path),
                'line_number': self.current_line,
                'metadata': {'extracted_from': 'pyspark'}
            }
            self.nodes.append(dataframe_node)
            
            # Create relationship
            rel = {
                'id': f"rel_{dataframe_node['id']}_{sink_node['id']}",
                'source_id': dataframe_node['id'],
                'target_id': sink_node['id'],
                'relationship_type': 'transformation',
                'transformation_type': function,
                'metadata': {'extracted_from': 'pyspark'}
            }
            self.relationships.append(rel)
    
    def _create_spark_transformation_lineage(self, var_name: str, function: str, args: List[Any]) -> None:
        """Create lineage for Spark transformation operations."""
        # Create transformation node
        transform_node = {
            'id': f"spark_transform_{var_name}_{self.current_line}",
            'name': f"{var_name} ({function})",
            'type': 'transformation',
            'file_path': str(self.file_path),
            'line_number': self.current_line,
            'metadata': {
                'function': function,
                'args': args,
                'extracted_from': 'pyspark'
            }
        }
        self.nodes.append(transform_node)
        
        # Find source DataFrames
        source_dataframes = self._find_source_dataframes(args)
        for source_df in source_dataframes:
            source_node = {
                'id': f"dataframe_{source_df}",
                'name': source_df,
                'type': 'dataframe',
                'file_path': str(self.file_path),
                'line_number': self.current_line,
                'metadata': {'extracted_from': 'pyspark'}
            }
            self.nodes.append(source_node)
            
            # Create relationship
            rel = {
                'id': f"rel_{source_node['id']}_{transform_node['id']}",
                'source_id': source_node['id'],
                'target_id': transform_node['id'],
                'relationship_type': 'transformation',
                'transformation_type': function,
                'metadata': {'extracted_from': 'pyspark'}
            }
            self.relationships.append(rel)
    
    def _create_spark_sql_lineage(self, sql_query: str, func_name: str) -> None:
        """Create lineage for Spark SQL operations."""
        # Extract table names from SQL
        tables = self._extract_tables_from_sql(sql_query)
        
        # Create table nodes
        for table_name in tables:
            table_node = self._create_table_node_from_reference(table_name)
            if table_node:
                table_node['metadata']['extracted_from'] = 'pyspark'
                self.nodes.append(table_node)
        
        # Create SQL transformation node
        transform_node = {
            'id': f"spark_sql_{func_name}_{self.current_line}",
            'name': f"SQL ({func_name})",
            'type': 'transformation',
            'file_path': str(self.file_path),
            'line_number': self.current_line,
            'metadata': {
                'function': func_name,
                'sql_query': sql_query,
                'extracted_from': 'pyspark'
            }
        }
        self.nodes.append(transform_node)
        
        # Create relationships
        for table_name in tables:
            table_node = next((n for n in self.nodes if n['name'] == table_name), None)
            if table_node:
                rel = {
                    'id': f"rel_{table_node['id']}_{transform_node['id']}",
                    'source_id': table_node['id'],
                    'target_id': transform_node['id'],
                    'relationship_type': 'transformation',
                    'transformation_type': 'spark_sql',
                    'metadata': {'extracted_from': 'pyspark'}
                }
                self.relationships.append(rel)
    
    def _create_table_reference_lineage(self, table_name: str, func_name: str) -> None:
        """Create lineage for table references."""
        table_node = self._create_table_node_from_reference(table_name)
        if table_node:
            table_node['metadata']['extracted_from'] = 'pyspark'
            self.nodes.append(table_node)
    
    def _get_dataframe_variable_from_context(self) -> Optional[str]:
        """Get DataFrame variable from current context."""
        # This is a simplified implementation
        # In a real implementation, you'd track the DataFrame chain
        return None
    
    def _find_source_dataframes(self, args: List[Any]) -> List[str]:
        """Find source DataFrame variables from arguments."""
        source_dfs = []
        for arg in args:
            if isinstance(arg, str) and arg in self.variable_assignments:
                value_info = self.variable_assignments[arg]['value_info']
                if value_info.get('type') == 'dataframe':
                    source_dfs.append(arg)
        return source_dfs
