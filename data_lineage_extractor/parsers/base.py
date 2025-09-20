"""
Base abstract class for all lineage extractors.
"""

from abc import ABC, abstractmethod
from typing import List, Dict, Any, Optional
from pathlib import Path
import logging

from ..core.lineage_graph import LineageGraph, LineageNode, LineageRelationship


class BaseLineageExtractor(ABC):
    """Abstract base class for all lineage extractors."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the extractor with optional configuration.
        
        Args:
            config: Configuration dictionary for the extractor
        """
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)
        self.supported_extensions = self._get_supported_extensions()
    
    @abstractmethod
    def _get_supported_extensions(self) -> List[str]:
        """Return list of supported file extensions."""
        pass
    
    @abstractmethod
    def extract_lineage(self, file_path: Path, content: str) -> LineageGraph:
        """
        Extract lineage from a single file.
        
        Args:
            file_path: Path to the file
            content: Content of the file
            
        Returns:
            LineageGraph containing extracted lineage information
        """
        pass
    
    def can_parse(self, file_path: Path) -> bool:
        """
        Check if this extractor can parse the given file.
        
        Args:
            file_path: Path to the file
            
        Returns:
            True if the file can be parsed by this extractor
        """
        return file_path.suffix.lower() in self.supported_extensions
    
    def extract_from_files(self, file_paths: List[Path]) -> LineageGraph:
        """
        Extract lineage from multiple files.
        
        Args:
            file_paths: List of file paths to process
            
        Returns:
            Combined LineageGraph from all files
        """
        combined_graph = LineageGraph()
        
        for file_path in file_paths:
            if not self.can_parse(file_path):
                self.logger.debug(f"Skipping {file_path} - not supported by {self.__class__.__name__}")
                continue
            
            try:
                # Read file content
                content = self._read_file(file_path)
                if not content:
                    self.logger.warning(f"Empty file: {file_path}")
                    continue
                
                # Extract lineage
                file_graph = self.extract_lineage(file_path, content)
                
                # Merge into combined graph
                combined_graph.merge(file_graph)
                
                self.logger.info(f"Successfully processed {file_path}")
                
            except Exception as e:
                self.logger.error(f"Error processing {file_path}: {str(e)}")
                continue
        
        return combined_graph
    
    def _read_file(self, file_path: Path) -> str:
        """
        Read file content with proper encoding handling.
        
        Args:
            file_path: Path to the file
            
        Returns:
            File content as string
        """
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                return f.read()
        except UnicodeDecodeError:
            # Try with different encodings
            for encoding in ['latin-1', 'cp1252', 'iso-8859-1']:
                try:
                    with open(file_path, 'r', encoding=encoding) as f:
                        return f.read()
                except UnicodeDecodeError:
                    continue
            
            # If all encodings fail, read as binary and decode with errors='replace'
            with open(file_path, 'rb') as f:
                return f.read().decode('utf-8', errors='replace')
    
    def _create_table_node(self, 
                          name: str, 
                          schema: Optional[str] = None,
                          database: Optional[str] = None,
                          file_path: Optional[Path] = None,
                          line_number: Optional[int] = None,
                          metadata: Optional[Dict[str, Any]] = None) -> LineageNode:
        """
        Create a table node with standardized metadata.
        
        Args:
            name: Table name
            schema: Schema name
            database: Database name
            file_path: Source file path
            line_number: Line number in source file
            metadata: Additional metadata
            
        Returns:
            LineageNode representing the table
        """
        return LineageNode(
            id=f"table_{name}_{schema or 'default'}_{database or 'default'}",
            name=name,
            type="table",
            schema=schema,
            database=database,
            file_path=str(file_path) if file_path else None,
            line_number=line_number,
            metadata=metadata or {}
        )
    
    def _create_column_node(self,
                           name: str,
                           table_name: str,
                           schema: Optional[str] = None,
                           database: Optional[str] = None,
                           column_type: Optional[str] = None,
                           file_path: Optional[Path] = None,
                           line_number: Optional[int] = None,
                           metadata: Optional[Dict[str, Any]] = None) -> LineageNode:
        """
        Create a column node with standardized metadata.
        
        Args:
            name: Column name
            table_name: Parent table name
            schema: Schema name
            database: Database name
            column_type: Column data type
            file_path: Source file path
            line_number: Line number in source file
            metadata: Additional metadata
            
        Returns:
            LineageNode representing the column
        """
        return LineageNode(
            id=f"column_{name}_{table_name}_{schema or 'default'}_{database or 'default'}",
            name=name,
            type="column",
            schema=schema,
            database=database,
            file_path=str(file_path) if file_path else None,
            line_number=line_number,
            metadata={
                **(metadata or {}),
                "table_name": table_name,
                "column_type": column_type
            }
        )
    
    def _create_transformation_node(self,
                                  name: str,
                                  transformation_type: str,
                                  file_path: Optional[Path] = None,
                                  line_number: Optional[int] = None,
                                  metadata: Optional[Dict[str, Any]] = None) -> LineageNode:
        """
        Create a transformation node.
        
        Args:
            name: Transformation name
            transformation_type: Type of transformation
            file_path: Source file path
            line_number: Line number in source file
            metadata: Additional metadata
            
        Returns:
            LineageNode representing the transformation
        """
        return LineageNode(
            id=f"transformation_{name}_{transformation_type}",
            name=name,
            type="transformation",
            file_path=str(file_path) if file_path else None,
            line_number=line_number,
            metadata={
                **(metadata or {}),
                "transformation_type": transformation_type
            }
        )
    
    def _create_relationship(self,
                           source_id: str,
                           target_id: str,
                           relationship_type: str,
                           transformation_type: Optional[str] = None,
                           column_mappings: Optional[List[Dict[str, str]]] = None,
                           conditions: Optional[List[str]] = None,
                           metadata: Optional[Dict[str, Any]] = None) -> LineageRelationship:
        """
        Create a relationship between two nodes.
        
        Args:
            source_id: Source node ID
            target_id: Target node ID
            relationship_type: Type of relationship
            transformation_type: Type of transformation
            column_mappings: Column mappings
            conditions: Conditions for the relationship
            metadata: Additional metadata
            
        Returns:
            LineageRelationship between the nodes
        """
        return LineageRelationship(
            id=f"rel_{source_id}_{target_id}_{relationship_type}",
            source_id=source_id,
            target_id=target_id,
            relationship_type=relationship_type,
            transformation_type=transformation_type,
            column_mappings=column_mappings or [],
            conditions=conditions or [],
            metadata=metadata or {}
        )
    
    def _normalize_identifier(self, identifier: str) -> str:
        """
        Normalize database identifiers (remove quotes, convert to lowercase, etc.).
        
        Args:
            identifier: Database identifier to normalize
            
        Returns:
            Normalized identifier
        """
        if not identifier:
            return identifier
        
        # Remove surrounding quotes
        identifier = identifier.strip()
        if (identifier.startswith('"') and identifier.endswith('"')) or \
           (identifier.startswith('`') and identifier.endswith('`')) or \
           (identifier.startswith("'") and identifier.endswith("'")):
            identifier = identifier[1:-1]
        
        # Convert to lowercase for consistency
        return identifier.lower()
    
    def _parse_qualified_name(self, qualified_name: str) -> tuple[str, Optional[str], Optional[str]]:
        """
        Parse a qualified database name into components.
        
        Args:
            qualified_name: Qualified name like "database.schema.table" or "schema.table"
            
        Returns:
            Tuple of (table_name, schema, database)
        """
        parts = [part.strip() for part in qualified_name.split('.')]
        
        if len(parts) == 1:
            return parts[0], None, None
        elif len(parts) == 2:
            return parts[1], parts[0], None
        elif len(parts) == 3:
            return parts[2], parts[1], parts[0]
        else:
            # More than 3 parts - take the last 3
            return parts[-1], parts[-2], parts[-3]
