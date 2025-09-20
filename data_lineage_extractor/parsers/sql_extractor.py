"""
SQL lineage extractor using sqlglot and sqllineage.
"""

import re
from typing import List, Dict, Any, Optional, Set, Tuple
from pathlib import Path
import logging

try:
    import sqlglot
    from sqlglot import parse_one, exp
    from sqlglot.dialects import Dialect
except ImportError:
    sqlglot = None
    exp = None

try:
    from sqllineage.runner import LineageRunner
except ImportError:
    LineageRunner = None

from .base import BaseLineageExtractor
from ..core.lineage_graph import LineageGraph, LineageNode, LineageRelationship


class SQLLineageExtractor(BaseLineageExtractor):
    """Extractor for SQL files using sqlglot and sqllineage."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        super().__init__(config)
        self.dialect = self.config.get('dialect', 'spark')
        self.include_views = self.config.get('include_views', True)
        self.include_temporary_tables = self.config.get('include_temporary_tables', True)
        
        if not sqlglot:
            raise ImportError("sqlglot is required for SQL parsing. Install with: pip install sqlglot")
        
        if not LineageRunner:
            raise ImportError("sqllineage is required for SQL lineage extraction. Install with: pip install sqllineage")
    
    def _get_supported_extensions(self) -> List[str]:
        """Return list of supported SQL file extensions."""
        return ['.sql', '.sqlx', '.hql', '.q']
    
    def extract_lineage(self, file_path: Path, content: str) -> LineageGraph:
        """
        Extract lineage from SQL file content.
        
        Args:
            file_path: Path to the SQL file
            content: SQL file content
            
        Returns:
            LineageGraph containing extracted lineage information
        """
        graph = LineageGraph()
        
        try:
            # Use sqllineage for high-level lineage extraction
            lineage_info = self._extract_with_sqllineage(content)
            
            # Use sqlglot for detailed parsing and column-level analysis
            detailed_info = self._extract_with_sqlglot(content, file_path)
            
            # Combine results
            self._merge_lineage_info(graph, lineage_info, detailed_info, file_path, content)
            
        except Exception as e:
            self.logger.error(f"Error extracting lineage from {file_path}: {str(e)}")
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
    
    def _extract_with_sqllineage(self, content: str) -> Dict[str, Any]:
        """Extract lineage using sqllineage library."""
        try:
            # Parse SQL with sqllineage
            lineage = LineageRunner(content)
            
            # Get source and target tables
            source_tables = set()
            target_tables = set()
            
            for table in lineage.source_tables:
                source_tables.add(str(table))
            
            for table in lineage.target_tables:
                target_tables.add(str(table))
            
            # Get column lineage
            column_lineage = {}
            try:
                for col_tuple in lineage.get_column_lineage():
                    if len(col_tuple) == 2:
                        source_col = str(col_tuple[0])
                        target_col = str(col_tuple[1])
                        if source_col not in column_lineage:
                            column_lineage[source_col] = []
                        column_lineage[source_col].append(target_col)
            except Exception as col_e:
                self.logger.warning(f"Column lineage extraction failed: {str(col_e)}")
            
            return {
                'source_tables': list(source_tables),
                'target_tables': list(target_tables),
                'column_lineage': column_lineage
            }
            
        except Exception as e:
            self.logger.warning(f"sqllineage extraction failed: {str(e)}")
            return {
                'source_tables': [],
                'target_tables': [],
                'column_lineage': {}
            }
    
    def _extract_with_sqlglot(self, content: str, file_path: Path) -> Dict[str, Any]:
        """Extract detailed information using sqlglot."""
        try:
            # Parse SQL with sqlglot
            parsed = parse_one(content, dialect=self.dialect)
            
            if not parsed:
                return {'statements': [], 'tables': [], 'columns': []}
            
            statements = []
            tables = set()
            columns = set()
            
            # Extract information from each statement
            for statement in parsed.find_all(exp.Expression):
                stmt_info = self._analyze_statement(statement, file_path)
                if stmt_info:
                    statements.append(stmt_info)
                    # Extract table names from table info dictionaries
                    for table_info in stmt_info.get('tables', []):
                        tables.add(table_info['name'])
                    # Extract column names from column info dictionaries
                    for column_info in stmt_info.get('columns', []):
                        columns.add(column_info['name'])
            
            return {
                'statements': statements,
                'tables': list(tables),
                'columns': list(columns)
            }
            
        except Exception as e:
            self.logger.warning(f"sqlglot extraction failed: {str(e)}")
            return {'statements': [], 'tables': [], 'columns': []}
    
    def _analyze_statement(self, statement, file_path: Path) -> Optional[Dict[str, Any]]:
        """Analyze a single SQL statement."""
        stmt_info = {
            'type': statement.__class__.__name__,
            'tables': [],
            'columns': [],
            'line_number': getattr(statement, 'line', None)
        }
        
        # Extract table references
        for table in statement.find_all(exp.Table):
            table_name = self._normalize_identifier(table.name)
            schema = self._normalize_identifier(table.db) if table.db else None
            database = self._normalize_identifier(table.catalog) if table.catalog else None
            
            stmt_info['tables'].append({
                'name': table_name,
                'schema': schema,
                'database': database,
                'alias': self._normalize_identifier(table.alias) if table.alias else None
            })
        
        # Extract column references
        for column in statement.find_all(exp.Column):
            column_name = self._normalize_identifier(column.name)
            table_name = self._normalize_identifier(column.table) if column.table else None
            
            stmt_info['columns'].append({
                'name': column_name,
                'table': table_name,
                'alias': self._normalize_identifier(column.alias) if column.alias else None
            })
        
        # Extract CTEs (Common Table Expressions)
        for cte in statement.find_all(exp.CTE):
            cte_name = self._normalize_identifier(cte.alias)
            stmt_info['ctes'] = stmt_info.get('ctes', [])
            stmt_info['ctes'].append({
                'name': cte_name,
                'query': str(cte.this)
            })
        
        return stmt_info
    
    def _merge_lineage_info(self, 
                           graph: LineageGraph, 
                           lineage_info: Dict[str, Any], 
                           detailed_info: Dict[str, Any],
                           file_path: Path,
                           content: str) -> None:
        """Merge lineage information from different sources into the graph."""
        
        # Add table nodes
        all_tables = set()
        
        # From sqllineage
        for table in lineage_info.get('source_tables', []):
            table_name = self._normalize_identifier(table)
            # Parse qualified name to extract schema and database
            database, schema, table_name = self._parse_qualified_name(table)
            all_tables.add((table_name, schema, database))
        
        for table in lineage_info.get('target_tables', []):
            table_name = self._normalize_identifier(table)
            # Parse qualified name to extract schema and database
            database, schema, table_name = self._parse_qualified_name(table)
            all_tables.add((table_name, schema, database))
        
        # From sqlglot detailed analysis - only add if not already present
        for table_name in detailed_info.get('tables', []):
            # Check if this table is already in all_tables
            table_exists = any(t[0] == table_name for t in all_tables)
            if not table_exists:
                # For sqlglot, we only have table names, not schema/database info
                all_tables.add((table_name, None, None))
        
        # Create table nodes
        table_nodes = {}
        for table_name, schema, database in all_tables:
            node = self._create_table_node(
                name=table_name,
                schema=schema,
                database=database,
                file_path=file_path,
                metadata={'extracted_from': 'sql'}
            )
            graph.add_node(node)
            table_nodes[(table_name, schema, database)] = node
        
        # Add column nodes and relationships
        column_lineage = lineage_info.get('column_lineage', {})
        for source_col, target_cols in column_lineage.items():
            # Parse source column
            source_table, source_column = self._parse_column_reference(source_col)
            if source_table and source_column:
                source_table_node = self._find_table_node(table_nodes, source_table)
                if source_table_node:
                    source_col_node = self._create_column_node(
                        name=source_column,
                        table_name=source_table,
                        schema=source_table_node.schema,
                        database=source_table_node.database,
                        file_path=file_path,
                        metadata={'extracted_from': 'sql'}
                    )
                    graph.add_node(source_col_node)
                    
                    # Create relationships to target columns
                    for target_col in target_cols:
                        target_table, target_column = self._parse_column_reference(target_col)
                        if target_table and target_column:
                            target_table_node = self._find_table_node(table_nodes, target_table)
                            if target_table_node:
                                target_col_node = self._create_column_node(
                                    name=target_column,
                                    table_name=target_table,
                                    schema=target_table_node.schema,
                                    database=target_table_node.database,
                                    file_path=file_path,
                                    metadata={'extracted_from': 'sql'}
                                )
                                graph.add_node(target_col_node)
                                
                                # Create column-level relationship
                                rel = self._create_relationship(
                                    source_id=source_col_node.id,
                                    target_id=target_col_node.id,
                                    relationship_type='derivation',
                                    transformation_type='sql_select',
                                    column_mappings=[{
                                        'source': source_col,
                                        'target': target_col
                                    }],
                                    metadata={'extracted_from': 'sql'}
                                )
                                graph.add_relationship(rel)
        
        # Create column nodes from detailed analysis
        # Process SELECT statements and CREATE TABLE statements
        main_stmt = None
        for statement in detailed_info.get('statements', []):
            if statement.get('type') in ['Select', 'Create']:
                main_stmt = statement
                break
        
        if main_stmt:
            # Get source table for column association
            source_table_node = None
            for table_node in table_nodes.values():
                if table_node.type == 'table':
                    source_table_node = table_node
                    break
            
            if source_table_node:
                # For SELECT statements, use columns from the statement
                if main_stmt.get('type') == 'Select':
                    for column_info in main_stmt.get('columns', []):
                        column_name = column_info['name']
                        table_name = column_info.get('table')
                        
                        if table_name:
                            # Find the specific table node
                            table_node = None
                            for node in table_nodes.values():
                                if node.name == table_name:
                                    table_node = node
                                    break
                        else:
                            # Use source table
                            table_node = source_table_node
                        
                        if table_node:
                            col_node = self._create_column_node(
                                name=column_name,
                                table_name=table_node.name,
                                schema=table_node.schema,
                                database=table_node.database,
                                file_path=file_path,
                                metadata={'extracted_from': 'sql'}
                            )
                            graph.add_node(col_node)
                
                # For CREATE TABLE statements, extract column names from SQL content
                elif main_stmt.get('type') == 'Create':
                    # Extract column names from the original SQL content
                    import re
                    # Look for column definitions in CREATE TABLE statements
                    column_pattern = r'(\w+)\s+(?:INTEGER|VARCHAR|CHAR|TEXT|NUMERIC|DECIMAL|FLOAT|DOUBLE|BOOLEAN|DATE|TIMESTAMP)'
                    columns = re.findall(column_pattern, content, re.IGNORECASE)
                    
                    for column_name in columns:
                        col_node = self._create_column_node(
                            name=column_name,
                            table_name=source_table_node.name,
                            schema=source_table_node.schema,
                            database=source_table_node.database,
                            file_path=file_path,
                            metadata={'extracted_from': 'sql'}
                        )
                        graph.add_node(col_node)

        # Create table-level relationships
        source_tables = lineage_info.get('source_tables', [])
        target_tables = lineage_info.get('target_tables', [])
        
        for source_table in source_tables:
            source_table_name = self._normalize_identifier(source_table)
            source_database, source_schema, source_table_name = self._parse_qualified_name(source_table)
            source_node = self._find_table_node(table_nodes, (source_table_name, source_schema, source_database))
            
            for target_table in target_tables:
                target_table_name = self._normalize_identifier(target_table)
                target_database, target_schema, target_table_name = self._parse_qualified_name(target_table)
                target_node = self._find_table_node(table_nodes, (target_table_name, target_schema, target_database))
                
                if source_node and target_node:
                    rel = self._create_relationship(
                        source_id=source_node.id,
                        target_id=target_node.id,
                        relationship_type='transformation',
                        transformation_type='sql_query',
                        metadata={'extracted_from': 'sql'}
                    )
                    graph.add_relationship(rel)
    
    def _parse_qualified_name(self, qualified_name: str) -> Tuple[Optional[str], Optional[str], Optional[str]]:
        """Parse a qualified name like 'schema.table' or 'database.schema.table'."""
        if not qualified_name:
            return None, None, None
        
        parts = qualified_name.split('.')
        if len(parts) == 1:
            return None, None, parts[0]  # Table only
        elif len(parts) == 2:
            return None, parts[0], parts[1]  # Schema.Table
        else:
            # For more than 3 parts, take the first as database and last two as schema.table
            return parts[0], parts[-2], parts[-1]  # Database.Schema.Table
    
    def _parse_column_reference(self, column_ref: str) -> Tuple[Optional[str], Optional[str]]:
        """Parse a column reference like 'table.column' or 'schema.table.column'."""
        if not column_ref:
            return None, None
        
        parts = column_ref.split('.')
        if len(parts) == 1:
            return None, parts[0]  # Column only
        elif len(parts) == 2:
            return parts[0], parts[1]  # Table.Column
        else:
            return parts[-2], parts[-1]  # Schema.Table.Column (take last two parts)
    
    def _find_table_node(self, table_nodes: Dict, table_key) -> Optional[LineageNode]:
        """Find a table node by key."""
        if isinstance(table_key, tuple):
            return table_nodes.get(table_key)
        else:
            # Search by name
            for (name, schema, database), node in table_nodes.items():
                if name == table_key:
                    return node
        return None
