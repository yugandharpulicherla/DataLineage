"""
Delta Live Tables lineage extractor for custom Databricks ETL framework.
"""

import ast
import json
import re
from typing import List, Dict, Any, Optional, Set, Tuple
from pathlib import Path
import logging

from .base import BaseLineageExtractor
from ..core.lineage_graph import LineageGraph, LineageNode, LineageRelationship


class DeltaLiveTablesLineageExtractor(BaseLineageExtractor):
    """Extractor for Delta Live Tables custom ETL framework."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        super().__init__(config)
        self.include_metadata = self.config.get('include_metadata', True)
        self.include_quality_rules = self.config.get('include_quality_rules', True)
        self.include_optimization_rules = self.config.get('include_optimization_rules', True)
        self.target_catalog = self.config.get('target_catalog', 'main')
        self.target_schema = self.config.get('target_schema', 'default')
        
    def _get_supported_extensions(self) -> List[str]:
        """Return list of supported Delta Live Tables file extensions."""
        return ['.py', '.sql', '.json', '.yaml', '.yml']
    
    def extract_lineage(self, file_path: Path, content: str) -> LineageGraph:
        """
        Extract lineage from Delta Live Tables files.
        
        Args:
            file_path: Path to the Delta Live Tables file
            content: File content
            
        Returns:
            LineageGraph containing extracted lineage information
        """
        graph = LineageGraph()
        
        try:
            if file_path.suffix == '.py':
                self._extract_python_dlt_lineage(graph, file_path, content)
            elif file_path.suffix == '.sql':
                self._extract_sql_dlt_lineage(graph, file_path, content)
            elif file_path.suffix in ['.json', '.yaml', '.yml']:
                self._extract_config_dlt_lineage(graph, file_path, content)
                
        except Exception as e:
            self.logger.error(f"Error extracting Delta Live Tables lineage from {file_path}: {str(e)}")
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
    
    def _extract_python_dlt_lineage(self, graph: LineageGraph, file_path: Path, content: str) -> None:
        """Extract lineage from Python Delta Live Tables files."""
        try:
            tree = ast.parse(content)
            visitor = DeltaLiveTablesASTVisitor(file_path, self.config)
            visitor.visit(tree)
            
            # Add nodes and relationships to graph
            for node in visitor.nodes:
                graph.add_node(node)
            
            for rel in visitor.relationships:
                graph.add_relationship(rel)
        except SyntaxError as e:
            # Create error node for syntax errors
            error_node = LineageNode(
                id=f"error_{file_path.name}",
                name=f"Syntax Error in {file_path.name}",
                type="error",
                file_path=str(file_path),
                metadata={"error": f"Syntax error: {str(e)}"}
            )
            graph.add_node(error_node)
        except Exception as e:
            # Create error node for other errors
            error_node = LineageNode(
                id=f"error_{file_path.name}",
                name=f"Error in {file_path.name}",
                type="error",
                file_path=str(file_path),
                metadata={"error": str(e)}
            )
            graph.add_node(error_node)
    
    def _extract_sql_dlt_lineage(self, graph: LineageGraph, file_path: Path, content: str) -> None:
        """Extract lineage from SQL Delta Live Tables files."""
        # Extract table definitions and references
        tables = self._extract_sql_tables(content)
        
        for table_name, table_info in tables.items():
            # Create table node
            table_node = LineageNode(
                id=f"dlt_table_{table_name}",
                name=table_name,
                type="table",
                file_path=str(file_path),
                metadata={
                    "dlt_type": "table",
                    "table_type": table_info.get("type", "unknown"),
                    "extracted_from": "delta_live_tables"
                }
            )
            graph.add_node(table_node)
            
            # Create relationships for source tables
            for source_table in table_info.get("sources", []):
                source_node = LineageNode(
                    id=f"dlt_source_{source_table}",
                    name=source_table,
                    type="table",
                    file_path=str(file_path),
                    metadata={
                        "dlt_type": "source",
                        "extracted_from": "delta_live_tables"
                    }
                )
                graph.add_node(source_node)
                
                # Create relationship
                rel = LineageRelationship(
                    id=f"rel_{source_node.id}_{table_node.id}",
                    source_id=source_node.id,
                    target_id=table_node.id,
                    relationship_type="transformation",
                    transformation_type="dlt_sql",
                    metadata={"extracted_from": "delta_live_tables"}
                )
                graph.add_relationship(rel)
    
    def _extract_config_dlt_lineage(self, graph: LineageGraph, file_path: Path, content: str) -> None:
        """Extract lineage from Delta Live Tables configuration files."""
        try:
            if file_path.suffix == '.json':
                config_data = json.loads(content)
            else:
                import yaml
                config_data = yaml.safe_load(content)
            
            # Extract pipeline configuration
            pipeline_name = config_data.get('name', 'unnamed_pipeline')
            
            pipeline_node = LineageNode(
                id=f"dlt_pipeline_{pipeline_name}",
                name=pipeline_name,
                type="pipeline",
                file_path=str(file_path),
                metadata={
                    "dlt_type": "pipeline",
                    "extracted_from": "delta_live_tables",
                    "config": config_data
                }
            )
            graph.add_node(pipeline_node)
            
            # Extract table configurations
            tables = config_data.get('tables', [])
            for table_config in tables:
                table_name = table_config.get('name', 'unnamed_table')
                
                table_node = LineageNode(
                    id=f"dlt_table_{table_name}",
                    name=table_name,
                    type="table",
                    file_path=str(file_path),
                    metadata={
                        "dlt_type": "table",
                        "extracted_from": "delta_live_tables",
                        "config": table_config
                    }
                )
                graph.add_node(table_node)
                
                # Create pipeline-table relationship
                rel = LineageRelationship(
                    id=f"rel_{pipeline_node.id}_{table_node.id}",
                    source_id=pipeline_node.id,
                    target_id=table_node.id,
                    relationship_type="contains",
                    transformation_type="dlt_pipeline",
                    metadata={"extracted_from": "delta_live_tables"}
                )
                graph.add_relationship(rel)
                
        except (json.JSONDecodeError, yaml.YAMLError) as e:
            self.logger.warning(f"Failed to parse configuration file {file_path}: {str(e)}")
    
    def _extract_sql_tables(self, content: str) -> Dict[str, Dict[str, Any]]:
        """Extract table information from SQL content."""
        tables = {}
        
        # Patterns for different SQL operations
        patterns = {
            'create': r'CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(\w+)',
            'insert': r'INSERT\s+INTO\s+(\w+)',
            'update': r'UPDATE\s+(\w+)',
            'merge': r'MERGE\s+INTO\s+(\w+)',
            'from': r'FROM\s+(\w+)',
            'join': r'JOIN\s+(\w+)'
        }
        
        for operation, pattern in patterns.items():
            matches = re.findall(pattern, content, re.IGNORECASE)
            for table_name in matches:
                if table_name not in tables:
                    tables[table_name] = {
                        "type": operation,
                        "sources": []
                    }
                
                # Extract source tables for this operation
                if operation in ['insert', 'update', 'merge', 'create']:
                    source_tables = self._extract_source_tables(content, table_name)
                    tables[table_name]["sources"] = source_tables
        
        return tables
    
    def _extract_source_tables(self, content: str, target_table: str) -> List[str]:
        """Extract source tables for a given target table."""
        sources = set()
        
        # Look for FROM and JOIN clauses
        from_pattern = r'FROM\s+(\w+)'
        join_pattern = r'JOIN\s+(\w+)'
        
        sources.update(re.findall(from_pattern, content, re.IGNORECASE))
        sources.update(re.findall(join_pattern, content, re.IGNORECASE))
        
        return list(sources)


class DeltaLiveTablesASTVisitor(ast.NodeVisitor):
    """AST visitor for Delta Live Tables Python analysis."""
    
    def __init__(self, file_path: Path, config: Dict[str, Any]):
        self.file_path = file_path
        self.config = config
        self.nodes: List[LineageNode] = []
        self.relationships: List[LineageRelationship] = []
        self.current_line = 0
        self.pipeline_name = None
        self.tables = {}
        
    def visit_FunctionDef(self, node):
        """Visit function definitions to find DLT functions."""
        self.current_line = node.lineno
        
        # Check for DLT decorators
        if node.decorator_list:
            dlt_decorators = [d for d in node.decorator_list if self._is_dlt_decorator(d)]
            if dlt_decorators:
                # Process all DLT decorators
                for decorator in dlt_decorators:
                    self._analyze_dlt_function_with_decorator(node, decorator)
                self.generic_visit(node)
                return
        
        # Look for DLT-specific function patterns
        if any(pattern in node.name.lower() for pattern in ['pipeline', 'table', 'view', 'stream']):
            self._analyze_dlt_function(node)
        
        self.generic_visit(node)
    
    def _analyze_dlt_function_with_decorator(self, node, decorator):
        """Analyze DLT function with decorator."""
        decorator_type = decorator.func.attr if isinstance(decorator.func, ast.Attribute) else decorator.func.id
        
        # Handle quality rules differently
        if decorator_type.startswith('expect'):
            self._analyze_quality_rule(node, decorator, decorator_type)
            return
        
        # Extract table/view name from decorator arguments
        table_name = node.name
        if decorator.args and isinstance(decorator.args[0], ast.Constant):
            table_name = decorator.args[0].value
        elif decorator.keywords:
            for keyword in decorator.keywords:
                if keyword.arg == 'name' and isinstance(keyword.value, ast.Constant):
                    table_name = keyword.value.value
                    break
        
        # Create table/view node
        node_obj = LineageNode(
            id=f"dlt_{decorator_type}_{table_name}",
            name=table_name,
            type=decorator_type,
            file_path=str(self.file_path),
            line_number=node.lineno,
            metadata={
                "dlt_type": decorator_type,
                "extracted_from": "delta_live_tables"
            }
        )
        self.nodes.append(node_obj)
        
        # Extract data lineage from function body
        self._extract_function_lineage(node, node_obj)
    
    def _analyze_quality_rule(self, node, decorator, decorator_type):
        """Analyze DLT quality rule decorator."""
        # Extract rule name and condition
        rule_name = node.name
        rule_condition = None
        
        if decorator.args and len(decorator.args) >= 2:
            if isinstance(decorator.args[0], ast.Constant):
                rule_name = decorator.args[0].value
            if isinstance(decorator.args[1], ast.Constant):
                rule_condition = decorator.args[1].value
        elif decorator.keywords:
            for keyword in decorator.keywords:
                if keyword.arg == 'name' and isinstance(keyword.value, ast.Constant):
                    rule_name = keyword.value.value
                elif keyword.arg == 'condition' and isinstance(keyword.value, ast.Constant):
                    rule_condition = keyword.value.value
        
        # Create quality rule node
        quality_node = LineageNode(
            id=f"dlt_quality_rule_{rule_name}",
            name=rule_name,
            type="quality_rule",
            file_path=str(self.file_path),
            line_number=node.lineno,
            metadata={
                "dlt_type": decorator_type,
                "condition": rule_condition,
                "extracted_from": "delta_live_tables"
            }
        )
        self.nodes.append(quality_node)
    
    def visit_Assign(self, node):
        """Visit assignments to find DLT table/view assignments."""
        self.current_line = node.lineno
        
        # Look for assignments with DLT decorators
        if hasattr(node, 'decorator_list') and node.decorator_list:
            for decorator in node.decorator_list:
                if self._is_dlt_decorator(decorator):
                    self._analyze_dlt_assignment(node, decorator)
        
        self.generic_visit(node)
    
    def _is_dlt_decorator(self, decorator):
        """Check if a decorator is a DLT decorator."""
        if isinstance(decorator, ast.Call):
            if isinstance(decorator.func, ast.Attribute):
                return decorator.func.attr in ['table', 'view', 'stream', 'expect', 'expect_or_drop', 'expect_or_fail']
            elif isinstance(decorator.func, ast.Name):
                return decorator.func.id in ['table', 'view', 'stream', 'expect', 'expect_or_drop', 'expect_or_fail']
        return False
    
    def _analyze_dlt_assignment(self, node, decorator):
        """Analyze DLT assignment with decorator."""
        if not isinstance(node.value, ast.FunctionDef):
            return
        
        func_node = node.value
        decorator_type = decorator.func.attr if isinstance(decorator.func, ast.Attribute) else decorator.func.id
        
        # Extract table/view name from decorator arguments
        table_name = func_node.name
        if decorator.args and isinstance(decorator.args[0], ast.Constant):
            table_name = decorator.args[0].value
        elif decorator.keywords:
            for keyword in decorator.keywords:
                if keyword.arg == 'name' and isinstance(keyword.value, ast.Constant):
                    table_name = keyword.value.value
                    break
        
        # Create table/view node
        node_obj = LineageNode(
            id=f"dlt_{decorator_type}_{table_name}",
            name=table_name,
            type=decorator_type,
            file_path=str(self.file_path),
            line_number=node.lineno,
            metadata={
                "dlt_type": decorator_type,
                "extracted_from": "delta_live_tables"
            }
        )
        self.nodes.append(node_obj)
        
        # Extract data lineage from function body
        self._extract_function_lineage(func_node, node_obj)
    
    def visit_Assign(self, node):
        """Visit assignments to find DLT configurations."""
        self.current_line = node.lineno
        
        # Look for regular assignments
        for target in node.targets:
            if isinstance(target, ast.Name):
                if 'pipeline' in target.id.lower():
                    self._analyze_pipeline_assignment(node, target.id)
                elif any(pattern in target.id.lower() for pattern in ['table', 'view', 'stream']):
                    self._analyze_table_assignment(node, target.id)
        
        self.generic_visit(node)
    
    def visit_Call(self, node):
        """Visit function calls to find DLT operations."""
        self.current_line = node.lineno
        
        if isinstance(node.func, ast.Attribute):
            # Look for DLT-specific methods
            if node.func.attr in ['table', 'view', 'stream', 'expect', 'expect_or_drop', 'expect_or_fail']:
                self._analyze_dlt_operation(node)
        
        self.generic_visit(node)
    
    def _analyze_dlt_function(self, node):
        """Analyze DLT function definitions."""
        function_name = node.name
        
        # Determine function type
        func_type = "unknown"
        if 'pipeline' in function_name.lower():
            func_type = "pipeline"
        elif 'table' in function_name.lower():
            func_type = "table"
        elif 'view' in function_name.lower():
            func_type = "view"
        elif 'stream' in function_name.lower():
            func_type = "stream"
        
        # Create function node
        func_node = LineageNode(
            id=f"dlt_{func_type}_{function_name}",
            name=function_name,
            type=func_type,
            file_path=str(self.file_path),
            line_number=node.lineno,
            metadata={
                "dlt_type": func_type,
                "extracted_from": "delta_live_tables"
            }
        )
        self.nodes.append(func_node)
        
        # Extract data lineage from function body
        self._extract_function_lineage(node, func_node)
    
    def _analyze_pipeline_assignment(self, node, pipeline_name):
        """Analyze pipeline assignment."""
        self.pipeline_name = pipeline_name
        
        # Create pipeline node
        pipeline_node = LineageNode(
            id=f"dlt_pipeline_{pipeline_name}",
            name=pipeline_name,
            type="pipeline",
            file_path=str(self.file_path),
            line_number=node.lineno,
            metadata={
                "dlt_type": "pipeline",
                "extracted_from": "delta_live_tables"
            }
        )
        self.nodes.append(pipeline_node)
    
    def _analyze_table_assignment(self, node, table_name):
        """Analyze table assignment."""
        table_type = "table"
        if 'view' in table_name.lower():
            table_type = "view"
        elif 'stream' in table_name.lower():
            table_type = "stream"
        
        # Create table node
        table_node = LineageNode(
            id=f"dlt_{table_type}_{table_name}",
            name=table_name,
            type=table_type,
            file_path=str(self.file_path),
            line_number=node.lineno,
            metadata={
                "dlt_type": table_type,
                "extracted_from": "delta_live_tables"
            }
        )
        self.nodes.append(table_node)
        self.tables[table_name] = table_node
    
    def _analyze_dlt_operation(self, node):
        """Analyze DLT operation calls."""
        operation_type = node.func.attr
        
        # Extract table name from arguments
        table_name = None
        if node.args and isinstance(node.args[0], ast.Constant):
            table_name = node.args[0].value
        elif node.args and isinstance(node.args[0], ast.Name):
            table_name = node.args[0].id
        
        if table_name:
            # Create table node
            table_node = LineageNode(
                id=f"dlt_{operation_type}_{table_name}",
                name=table_name,
                type=operation_type,
                file_path=str(self.file_path),
                line_number=node.lineno,
                metadata={
                    "dlt_type": operation_type,
                    "extracted_from": "delta_live_tables"
                }
            )
            self.nodes.append(table_node)
            
            # Extract quality rules if present
            if operation_type in ['expect', 'expect_or_drop', 'expect_or_fail']:
                self._extract_quality_rules(node, table_node)
    
    def _extract_function_lineage(self, node, func_node):
        """Extract data lineage from function body."""
        # Check if this is a streaming operation
        if self._is_streaming_operation(node):
            # Update the node type to stream
            func_node.type = "stream"
            func_node.metadata["dlt_type"] = "stream"
        
        # Look for table references in function body
        for stmt in node.body:
            if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Call):
                self._extract_call_lineage(stmt.value, func_node)
            elif isinstance(stmt, ast.Assign):
                # Handle assignments like df = spark.table("table_name")
                for target in stmt.targets:
                    if isinstance(target, ast.Name):
                        if isinstance(stmt.value, ast.Call):
                            self._extract_call_lineage(stmt.value, func_node)
            elif isinstance(stmt, ast.Return) and isinstance(stmt.value, ast.Call):
                # Handle return statements with calls
                self._extract_call_lineage(stmt.value, func_node)
    
    def _is_streaming_operation(self, node):
        """Check if a function contains streaming operations."""
        for stmt in node.body:
            if isinstance(stmt, ast.Return) and isinstance(stmt.value, ast.Call):
                # Check for method chains like spark.readStream.format("kafka").load()
                if self._is_streaming_call_chain(stmt.value):
                    return True
        return False
    
    def _is_streaming_call_chain(self, call_node):
        """Check if a call chain contains streaming operations."""
        if isinstance(call_node, ast.Call):
            if isinstance(call_node.func, ast.Attribute):
                # Check if this is readStream
                if call_node.func.attr == 'readStream':
                    return True
                # Check if this is part of a method chain
                if isinstance(call_node.func.value, ast.Call):
                    return self._is_streaming_call_chain(call_node.func.value)
                # Check for format("kafka") pattern
                if call_node.func.attr == 'format':
                    if call_node.args and isinstance(call_node.args[0], ast.Constant):
                        if call_node.args[0].value == 'kafka':
                            return True
        return False
    
    def _extract_call_lineage(self, node, parent_node):
        """Extract lineage from function calls."""
        if isinstance(node.func, ast.Attribute):
            # Look for spark.table() calls
            if (isinstance(node.func.value, ast.Name) and 
                node.func.value.id == 'spark' and 
                node.func.attr == 'table'):
                self._extract_spark_table_call(node, parent_node)
            # Look for other data operations
            elif node.func.attr in ['read', 'write', 'load', 'save', 'createOrReplaceTempView']:
                self._extract_data_operation(node, parent_node)
    
    def _extract_spark_table_call(self, node, parent_node):
        """Extract lineage from spark.table() calls."""
        if node.args and isinstance(node.args[0], ast.Constant):
            table_name = node.args[0].value
            
            # Create source table node
            source_node = LineageNode(
                id=f"table_{table_name}",
                name=table_name,
                type="table",
                file_path=str(self.file_path),
                line_number=node.lineno,
                metadata={
                    "dlt_type": "source",
                    "extracted_from": "delta_live_tables_python"
                }
            )
            self.nodes.append(source_node)
            
            # Create relationship
            rel = LineageRelationship(
                id=f"rel_{source_node.id}_{parent_node.id}",
                source_id=source_node.id,
                target_id=parent_node.id,
                relationship_type="reads_from",
                metadata={"extracted_from": "delta_live_tables_python"}
            )
            self.relationships.append(rel)
    
    def _extract_data_operation(self, node, parent_node):
        """Extract data operation lineage."""
        # Extract table/dataset names from arguments
        for arg in node.args:
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                table_name = arg.value
                
                # Create data node
                data_node = LineageNode(
                    id=f"dlt_data_{table_name}",
                    name=table_name,
                    type="table",
                    file_path=str(self.file_path),
                    metadata={
                        "dlt_type": "data",
                        "extracted_from": "delta_live_tables"
                    }
                )
                self.nodes.append(data_node)
                
                # Create relationship
                rel = LineageRelationship(
                    id=f"rel_{data_node.id}_{parent_node.id}",
                    source_id=data_node.id,
                    target_id=parent_node.id,
                    relationship_type="transformation",
                    transformation_type="dlt_operation",
                    metadata={"extracted_from": "delta_live_tables"}
                )
                self.relationships.append(rel)
    
    def _extract_quality_rules(self, node, table_node):
        """Extract data quality rules."""
        # Extract quality rule details from arguments
        quality_rules = []
        
        for keyword in node.keywords:
            if keyword.arg and isinstance(keyword.value, ast.Constant):
                quality_rules.append({
                    "rule": keyword.arg,
                    "value": keyword.value.value
                })
        
        if quality_rules:
            # Create quality node
            quality_node = LineageNode(
                id=f"dlt_quality_{table_node.name}",
                name=f"quality_{table_node.name}",
                type="quality_rule",
                file_path=str(self.file_path),
                line_number=node.lineno,
                metadata={
                    "dlt_type": "quality_rule",
                    "rules": quality_rules,
                    "extracted_from": "delta_live_tables"
                }
            )
            self.nodes.append(quality_node)
            
            # Create relationship
            rel = LineageRelationship(
                id=f"rel_{table_node.id}_{quality_node.id}",
                source_id=table_node.id,
                target_id=quality_node.id,
                relationship_type="validation",
                transformation_type="dlt_quality",
                metadata={"extracted_from": "delta_live_tables"}
            )
            self.relationships.append(rel)
