"""
Python lineage extractor using AST analysis.
"""

import ast
import re
from typing import List, Dict, Any, Optional, Set, Tuple, Union
from pathlib import Path
import logging

from .base import BaseLineageExtractor
from ..core.lineage_graph import LineageGraph, LineageNode, LineageRelationship


class PythonLineageExtractor(BaseLineageExtractor):
    """Extractor for Python files using AST analysis."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        super().__init__(config)
        self.data_libraries = self.config.get('data_libraries', [
            'pandas', 'numpy', 'pyspark', 'spark', 'dask', 'polars'
        ])
        self.sql_patterns = self.config.get('sql_patterns', [
            r'FROM\s+(\w+)',
            r'JOIN\s+(\w+)',
            r'INSERT\s+INTO\s+(\w+)',
            r'UPDATE\s+(\w+)',
            r'DELETE\s+FROM\s+(\w+)',
            r'CREATE\s+TABLE\s+(\w+)',
            r'CREATE\s+VIEW\s+(\w+)'
        ])
    
    def _get_supported_extensions(self) -> List[str]:
        """Return list of supported Python file extensions."""
        return ['.py', '.pyx']
    
    def extract_lineage(self, file_path: Path, content: str) -> LineageGraph:
        """
        Extract lineage from Python file content.
        
        Args:
            file_path: Path to the Python file
            content: Python file content
            
        Returns:
            LineageGraph containing extracted lineage information
        """
        graph = LineageGraph()
        
        try:
            # Parse Python AST
            tree = ast.parse(content, filename=str(file_path))
            
            # Extract information from AST
            extractor = PythonASTExtractor(file_path, self.data_libraries, self.sql_patterns)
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
    
    def _is_data_operation(self, node: ast.Call) -> bool:
        """Check if a function call is a data operation."""
        func_name = self._get_function_name(node.func)
        if not func_name:
            return False
        
        # Check for common data operations
        data_operations = [
            'read_csv', 'read_parquet', 'read_json', 'read_sql',
            'to_csv', 'to_parquet', 'to_json', 'to_sql',
            'write_csv', 'write_parquet', 'write_json', 'write_sql',
            'select', 'filter', 'groupby', 'join', 'merge',
            'createDataFrame', 'create_table', 'insert_into',
            'sql', 'query'  # Add SQL-related operations
        ]
        
        return any(op in func_name.lower() for op in data_operations)
    
    def _is_data_library_function(self, func_name: str) -> bool:
        """Check if a function belongs to a data library."""
        for library in self.data_libraries:
            if func_name.startswith(f"{library}.") or func_name.startswith(f"{library}_"):
                return True
        return False
    
    def _contains_sql(self, text: str) -> bool:
        """Check if text contains SQL keywords."""
        sql_keywords = ['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'CREATE', 'DROP', 'ALTER']
        text_upper = text.upper()
        return any(keyword in text_upper for keyword in sql_keywords)
    
    def _extract_tables_from_sql(self, sql: str) -> List[str]:
        """Extract table names from SQL query."""
        tables = []
        for pattern in self.sql_patterns:
            matches = re.findall(pattern, sql, re.IGNORECASE)
            tables.extend(matches)
        return list(set(tables))
    
    def _get_function_name(self, func) -> Optional[str]:
        """Get the full name of a function."""
        if isinstance(func, ast.Name):
            return func.id
        elif isinstance(func, ast.Attribute):
            if isinstance(func.value, ast.Name):
                return f"{func.value.id}.{func.attr}"
            elif isinstance(func.value, ast.Attribute):
                return f"{self._get_function_name(func.value)}.{func.attr}"
        return None
    
    def _extract_sql_from_operation(self, node: ast.Call, transform_node: Dict[str, Any]) -> None:
        """Extract SQL tables from operation arguments."""
        # Get SQL query from arguments
        sql_query = None
        for arg in node.args:
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                sql_query = arg.value
                break
            elif isinstance(arg, ast.Name):
                # Check if this variable contains SQL
                var_name = arg.id
                if var_name in self.variable_assignments:
                    value_info = self.variable_assignments[var_name]['value_info']
                    if value_info and value_info.get('type') == 'sql_operation':
                        sql_query = value_info.get('sql_query')
                        break
        
        if sql_query and self._contains_sql(sql_query):
            # Extract tables from SQL
            tables = self._extract_tables_from_sql(sql_query)
            
            # Create table nodes
            for table_name in tables:
                table_node = self._create_table_node_from_reference(table_name)
                if table_node:
                    table_node['metadata']['extracted_from'] = 'python'
                    self.nodes.append(table_node)
                    
                    # Create relationship
                    rel = {
                        'id': f"rel_{table_node['id']}_{transform_node['id']}",
                        'source_id': table_node['id'],
                        'target_id': transform_node['id'],
                        'relationship_type': 'transformation',
                        'transformation_type': 'sql_query',
                        'metadata': {'extracted_from': 'python'}
                    }
                    self.relationships.append(rel)
    
    def _add_nodes_to_graph(self, 
                           graph: LineageGraph, 
                           nodes: List[Dict[str, Any]], 
                           relationships: List[Dict[str, Any]]) -> None:
        """Add extracted nodes and relationships to the graph."""
        
        # Add nodes
        node_map = {}
        for node_data in nodes:
            node = LineageNode(
                id=node_data['id'],
                name=node_data['name'],
                type=node_data['type'],
                schema=node_data.get('schema'),
                database=node_data.get('database'),
                file_path=node_data.get('file_path'),
                line_number=node_data.get('line_number'),
                metadata=node_data.get('metadata', {})
            )
            graph.add_node(node)
            node_map[node_data['id']] = node
        
        # Add relationships
        for rel_data in relationships:
            relationship = LineageRelationship(
                id=rel_data['id'],
                source_id=rel_data['source_id'],
                target_id=rel_data['target_id'],
                relationship_type=rel_data['relationship_type'],
                transformation_type=rel_data.get('transformation_type'),
                column_mappings=rel_data.get('column_mappings', []),
                conditions=rel_data.get('conditions', []),
                metadata=rel_data.get('metadata', {})
            )
            graph.add_relationship(relationship)


class PythonASTExtractor(ast.NodeVisitor):
    """AST visitor for extracting data lineage from Python code."""
    
    def __init__(self, file_path: Path, data_libraries: List[str], sql_patterns: List[str]):
        self.file_path = file_path
        self.data_libraries = data_libraries
        self.sql_patterns = sql_patterns
        self.nodes = []
        self.relationships = []
        self.current_line = 0
        self.variable_assignments = {}  # Track variable assignments
        self.imports = {}  # Track imports
        self.function_definitions = {}  # Track function definitions
    
    def visit(self, node):
        """Visit a node and update current line number."""
        self.current_line = getattr(node, 'lineno', self.current_line)
        return super().visit(node)
    
    def visit_Import(self, node):
        """Visit import statements."""
        for alias in node.names:
            self.imports[alias.asname or alias.name] = alias.name
        self.generic_visit(node)
    
    def visit_ImportFrom(self, node):
        """Visit from import statements."""
        module_name = node.module or ''
        for alias in node.names:
            full_name = f"{module_name}.{alias.name}" if module_name else alias.name
            self.imports[alias.asname or alias.name] = full_name
        self.generic_visit(node)
    
    def visit_Assign(self, node):
        """Visit assignment statements."""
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
                    
                    # Create nodes and relationships based on the assignment
                    self._create_assignment_lineage(var_name, value_info)
        
        self.generic_visit(node)
    
    def visit_Call(self, node):
        """Visit function calls."""
        # Check if this is a data operation
        if self._is_data_operation(node):
            self._analyze_data_operation(node)
        
        self.generic_visit(node)
    
    def _analyze_data_operation(self, node: ast.Call) -> None:
        """Analyze data operations."""
        func_name = self._get_function_name(node.func)
        if not func_name:
            return
        
        # Create transformation node
        transform_node = {
            'id': f"transform_{func_name}_{self.current_line}",
            'name': f"{func_name} (data operation)",
            'type': 'transformation',
            'file_path': str(self.file_path),
            'line_number': self.current_line,
            'metadata': {
                'function': func_name,
                'extracted_from': 'python'
            }
        }
        self.nodes.append(transform_node)
        
        # Check if this is a SQL operation and extract tables
        if ('sql' in func_name.lower() or 'query' in func_name.lower() or 
            func_name in ['pd.read_sql', 'pandas.read_sql']):
            self._extract_sql_from_operation(node, transform_node)
    
    def _extract_sql_from_operation(self, node: ast.Call, transform_node: Dict[str, Any]) -> None:
        """Extract SQL tables from operation arguments."""
        # Get SQL query from arguments
        sql_query = None
        for arg in node.args:
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                sql_query = arg.value
                break
            elif isinstance(arg, ast.Name):
                # Check if this variable contains SQL
                var_name = arg.id
                if var_name in self.variable_assignments:
                    value_info = self.variable_assignments[var_name]['value_info']
                    if value_info and value_info.get('type') == 'sql_operation':
                        sql_query = value_info.get('sql_query')
                        break
        
        if sql_query and self._contains_sql(sql_query):
            # Extract tables from SQL
            tables = self._extract_tables_from_sql(sql_query)
            
            # Create table nodes
            for table_name in tables:
                table_node = self._create_table_node_from_reference(table_name)
                if table_node:
                    table_node['metadata']['extracted_from'] = 'python'
                    self.nodes.append(table_node)
                    
                    # Create relationship
                    rel = {
                        'id': f"rel_{table_node['id']}_{transform_node['id']}",
                        'source_id': table_node['id'],
                        'target_id': transform_node['id'],
                        'relationship_type': 'transformation',
                        'transformation_type': 'sql_query',
                        'metadata': {'extracted_from': 'python'}
                    }
                    self.relationships.append(rel)
    
    def visit_FunctionDef(self, node):
        """Visit function definitions."""
        self.function_definitions[node.name] = {
            'line': self.current_line,
            'args': [arg.arg for arg in node.args.args],
            'body': node.body
        }
        self.generic_visit(node)
    
    def _analyze_value(self, value) -> Optional[Dict[str, Any]]:
        """Analyze the value being assigned to determine its type and lineage."""
        if isinstance(value, ast.Call):
            return self._analyze_function_call(value)
        elif isinstance(value, ast.Name):
            # Variable reference
            if value.id in self.variable_assignments:
                return self.variable_assignments[value.id]['value_info']
        elif isinstance(value, ast.Attribute):
            # Attribute access
            return self._analyze_attribute_access(value)
        elif isinstance(value, ast.Subscript):
            # Indexing operation
            return self._analyze_subscript(value)
        elif isinstance(value, ast.Constant) and isinstance(value.value, str):
            # String literal - check if it contains SQL
            if self._contains_sql(value.value):
                return {
                    'type': 'sql_operation',
                    'sql_query': value.value,
                    'extracted_from': 'python'
                }
        
        return None
    
    def _analyze_function_call(self, node: ast.Call) -> Optional[Dict[str, Any]]:
        """Analyze a function call to determine if it's a data operation."""
        func_name = self._get_function_name(node.func)
        
        if not func_name:
            return None
        
        # Check if it's a data library function
        if self._is_data_library_function(func_name):
            return {
                'type': 'data_operation',
                'function': func_name,
                'args': [self._get_arg_value(arg) for arg in node.args],
                'keywords': {kw.arg: self._get_arg_value(kw.value) for kw in node.keywords if kw.arg}
            }
        
        # Check for SQL operations
        if 'sql' in func_name.lower() or 'query' in func_name.lower():
            return {
                'type': 'sql_operation',
                'function': func_name,
                'args': [self._get_arg_value(arg) for arg in node.args],
                'keywords': {kw.arg: self._get_arg_value(kw.value) for kw in node.keywords if kw.arg}
            }
        
        return None
    
    def _analyze_attribute_access(self, node: ast.Attribute) -> Optional[Dict[str, Any]]:
        """Analyze attribute access for data operations."""
        if isinstance(node.value, ast.Name):
            var_name = node.value.id
            if var_name in self.variable_assignments:
                base_info = self.variable_assignments[var_name]['value_info']
                return {
                    'type': 'attribute_access',
                    'base': base_info,
                    'attribute': node.attr
                }
        
        return None
    
    def _analyze_subscript(self, node: ast.Subscript) -> Optional[Dict[str, Any]]:
        """Analyze subscript operations (e.g., df['column'])."""
        if isinstance(node.value, ast.Name):
            var_name = node.value.id
            if var_name in self.variable_assignments:
                base_info = self.variable_assignments[var_name]['value_info']
                return {
                    'type': 'subscript',
                    'base': base_info,
                    'key': self._get_arg_value(node.slice)
                }
        
        return None
    
    def _is_data_operation(self, node: ast.Call) -> bool:
        """Check if a function call is a data operation."""
        func_name = self._get_function_name(node.func)
        if not func_name:
            return False
        
        # Check for common data operations
        data_operations = [
            'read_csv', 'read_parquet', 'read_json', 'read_sql',
            'to_csv', 'to_parquet', 'to_json', 'to_sql',
            'write_csv', 'write_parquet', 'write_json', 'write_sql',
            'select', 'filter', 'groupby', 'join', 'merge',
            'createDataFrame', 'create_table', 'insert_into',
            'sql', 'query'  # Add SQL-related operations
        ]
        
        return any(op in func_name.lower() for op in data_operations)
    
    def _is_data_library_function(self, func_name: str) -> bool:
        """Check if a function belongs to a data library."""
        for library in self.data_libraries:
            if func_name.startswith(f"{library}.") or func_name.startswith(f"{library}_"):
                return True
        return False
    
    def _get_function_name(self, func) -> Optional[str]:
        """Get the full name of a function."""
        if isinstance(func, ast.Name):
            return func.id
        elif isinstance(func, ast.Attribute):
            if isinstance(func.value, ast.Name):
                return f"{func.value.id}.{func.attr}"
            elif isinstance(func.value, ast.Attribute):
                return f"{self._get_function_name(func.value)}.{func.attr}"
        return None
    
    def _get_arg_value(self, arg) -> Any:
        """Get the value of an argument."""
        if isinstance(arg, ast.Constant):
            return arg.value
        elif isinstance(arg, ast.Name):
            return arg.id
        elif isinstance(arg, ast.List):
            return [self._get_arg_value(item) for item in arg.elts]
        elif isinstance(arg, ast.Dict):
            return {self._get_arg_value(k): self._get_arg_value(v) for k, v in zip(arg.keys, arg.values)}
        return str(arg)
    
    def _create_assignment_lineage(self, var_name: str, value_info: Dict[str, Any]) -> None:
        """Create lineage for variable assignments."""
        if value_info['type'] == 'data_operation':
            self._create_data_operation_lineage(var_name, value_info)
        elif value_info['type'] == 'sql_operation':
            self._create_sql_operation_lineage(var_name, value_info)
    
    def _create_data_operation_lineage(self, var_name: str, value_info: Dict[str, Any]) -> None:
        """Create lineage for data operations."""
        function = value_info['function']
        args = value_info['args']
        
        # Create a transformation node
        transform_node = {
            'id': f"transform_{var_name}_{self.current_line}",
            'name': f"{var_name} ({function})",
            'type': 'transformation',
            'file_path': str(self.file_path),
            'line_number': self.current_line,
            'metadata': {
                'function': function,
                'args': args,
                'extracted_from': 'python'
            }
        }
        self.nodes.append(transform_node)
        
        # Look for source tables/files in arguments
        for arg in args:
            if isinstance(arg, str):
                # Check if it looks like a table name or file path
                if self._is_table_reference(arg):
                    source_node = self._create_table_node_from_reference(arg)
                    if source_node:
                        self.nodes.append(source_node)
                        
                        # Create relationship
                        rel = {
                            'id': f"rel_{source_node['id']}_{transform_node['id']}",
                            'source_id': source_node['id'],
                            'target_id': transform_node['id'],
                            'relationship_type': 'transformation',
                            'transformation_type': function,
                            'metadata': {'extracted_from': 'python'}
                        }
                        self.relationships.append(rel)
    
    def _create_sql_operation_lineage(self, var_name: str, value_info: Dict[str, Any]) -> None:
        """Create lineage for SQL operations."""
        function = value_info.get('function', 'sql_operation')
        args = value_info.get('args', [])
        
        # Extract SQL from arguments
        sql_query = None
        for arg in args:
            if isinstance(arg, str) and self._contains_sql(arg):
                sql_query = arg
                break
        
        if sql_query:
            # Extract table names from SQL
            tables = self._extract_tables_from_sql(sql_query)
            
            # Create table nodes
            for table_name in tables:
                table_node = self._create_table_node_from_reference(table_name)
                if table_node:
                    self.nodes.append(table_node)
            
            # Create transformation node
            transform_node = {
                'id': f"sql_transform_{var_name}_{self.current_line}",
                'name': f"{var_name} (SQL)",
                'type': 'transformation',
                'file_path': str(self.file_path),
                'line_number': self.current_line,
                'metadata': {
                    'function': function,
                    'sql_query': sql_query,
                    'extracted_from': 'python'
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
                        'transformation_type': 'sql_query',
                        'metadata': {'extracted_from': 'python'}
                    }
                    self.relationships.append(rel)
    
    def _is_table_reference(self, ref: str) -> bool:
        """Check if a string looks like a table reference."""
        # Simple heuristics for table names
        if '.' in ref and not ref.startswith('/') and not ref.endswith('.csv'):
            return True
        if ref.isupper() and '_' in ref:
            return True
        return False
    
    def _contains_sql(self, text: str) -> bool:
        """Check if text contains SQL keywords."""
        sql_keywords = ['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'CREATE', 'DROP', 'ALTER']
        text_upper = text.upper()
        return any(keyword in text_upper for keyword in sql_keywords)
    
    def _extract_tables_from_sql(self, sql: str) -> List[str]:
        """Extract table names from SQL query."""
        tables = []
        for pattern in self.sql_patterns:
            matches = re.findall(pattern, sql, re.IGNORECASE)
            tables.extend(matches)
        return list(set(tables))
    
    def _create_table_node_from_reference(self, ref: str) -> Optional[Dict[str, Any]]:
        """Create a table node from a table reference."""
        table_name, schema, database = self._parse_qualified_name(ref)
        
        return {
            'id': f"table_{table_name}_{schema or 'default'}_{database or 'default'}",
            'name': table_name,
            'type': 'table',
            'schema': schema,
            'database': database,
            'file_path': str(self.file_path),
            'line_number': self.current_line,
            'metadata': {'extracted_from': 'python'}
        }
    
    def _parse_qualified_name(self, qualified_name: str) -> Tuple[str, Optional[str], Optional[str]]:
        """Parse a qualified database name into components."""
        parts = [part.strip() for part in qualified_name.split('.')]
        
        if len(parts) == 1:
            return parts[0], None, None
        elif len(parts) == 2:
            return parts[1], parts[0], None
        elif len(parts) == 3:
            return parts[2], parts[1], parts[0]
        else:
            return parts[-1], parts[-2], parts[-3]
    
    def _is_data_operation(self, node: ast.Call) -> bool:
        """Check if a function call is a data operation."""
        func_name = self._get_function_name(node.func)
        if not func_name:
            return False
        
        # Check for common data operations
        data_operations = [
            'read_csv', 'read_parquet', 'read_json', 'read_sql',
            'to_csv', 'to_parquet', 'to_json', 'to_sql',
            'write_csv', 'write_parquet', 'write_json', 'write_sql',
            'select', 'filter', 'groupby', 'join', 'merge',
            'createDataFrame', 'create_table', 'insert_into',
            'sql', 'query'  # Add SQL-related operations
        ]
        
        return any(op in func_name.lower() for op in data_operations)
    
    def _is_data_library_function(self, func_name: str) -> bool:
        """Check if a function belongs to a data library."""
        for library in self.data_libraries:
            if func_name.startswith(f"{library}.") or func_name.startswith(f"{library}_"):
                return True
        return False
    
    def _contains_sql(self, text: str) -> bool:
        """Check if text contains SQL keywords."""
        sql_keywords = ['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'CREATE', 'DROP', 'ALTER']
        text_upper = text.upper()
        return any(keyword in text_upper for keyword in sql_keywords)
    
    def _extract_tables_from_sql(self, sql: str) -> List[str]:
        """Extract table names from SQL query."""
        tables = []
        for pattern in self.sql_patterns:
            matches = re.findall(pattern, sql, re.IGNORECASE)
            tables.extend(matches)
        return list(set(tables))
