"""
Main data lineage extractor that orchestrates the extraction process.
"""

import logging
from typing import List, Dict, Any, Optional, Union
from pathlib import Path

from .lineage_graph import LineageGraph
from ..parsers import (
    SQLLineageExtractor,
    PythonLineageExtractor, 
    PySparkLineageExtractor,
    SnowflakeLineageExtractor,
    DBTLineageExtractor,
    AirflowLineageExtractor,
    DeltaLiveTablesLineageExtractor
)
from ..repository import RepositoryManager


class DataLineageExtractor:
    """Main class for extracting data lineage from code repositories."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the data lineage extractor.
        
        Args:
            config: Configuration dictionary
        """
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)
        
        # Initialize repository manager
        self.repository_manager = RepositoryManager(config)
        
        # Initialize extractors
        self.extractors = {
            'sql': SQLLineageExtractor(config),
            'python': PythonLineageExtractor(config),
            'pyspark': PySparkLineageExtractor(config),
            'snowflake': SnowflakeLineageExtractor(config),
            'dbt': DBTLineageExtractor(config),
            'airflow': AirflowLineageExtractor(config),
            'delta_live_tables': DeltaLiveTablesLineageExtractor(config)
        }
        
        # File type mapping
        self.file_type_mapping = {
            '.sql': 'sql',
            '.sqlx': 'sql',
            '.hql': 'sql',
            '.q': 'sql',
            '.py': 'python',
            '.pyx': 'python',
            '.snowflake': 'snowflake',
            '.yml': 'dbt',
            '.yaml': 'dbt',
            '.json': 'delta_live_tables'
        }
        
        # Configure logging
        self._setup_logging()
    
    def _setup_logging(self) -> None:
        """Setup logging configuration."""
        log_level = self.config.get('log_level', 'INFO')
        log_format = self.config.get('log_format', 
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        
        logging.basicConfig(
            level=getattr(logging, log_level.upper()),
            format=log_format
        )
    
    def extract_from_directory(self, 
                              directory: Union[str, Path],
                              file_types: Optional[List[str]] = None,
                              recursive: bool = True) -> LineageGraph:
        """
        Extract lineage from a local directory.
        
        Args:
            directory: Path to the directory
            file_types: List of file extensions to process
            recursive: Whether to search recursively
            
        Returns:
            LineageGraph containing extracted lineage
        """
        self.logger.info(f"Extracting lineage from directory: {directory}")
        
        # Get files from directory
        files = self.repository_manager.get_files(directory, file_types, recursive)
        
        if not files:
            self.logger.warning(f"No files found in directory: {directory}")
            return LineageGraph()
        
        # Extract lineage from files
        return self._extract_from_files(files)
    
    def extract_from_repository(self, 
                               repository_url: str,
                               file_types: Optional[List[str]] = None,
                               recursive: bool = True,
                               branch: Optional[str] = None) -> LineageGraph:
        """
        Extract lineage from a remote repository.
        
        Args:
            repository_url: URL of the repository
            file_types: List of file extensions to process
            recursive: Whether to search recursively
            branch: Specific branch to clone
            
        Returns:
            LineageGraph containing extracted lineage
        """
        self.logger.info(f"Extracting lineage from repository: {repository_url}")
        
        # Get files from repository
        files = self.repository_manager.get_files(repository_url, file_types, recursive)
        
        if not files:
            self.logger.warning(f"No files found in repository: {repository_url}")
            return LineageGraph()
        
        # Extract lineage from files
        return self._extract_from_files(files)
    
    def extract_from_files(self, file_paths: List[Union[str, Path]]) -> LineageGraph:
        """
        Extract lineage from a list of files.
        
        Args:
            file_paths: List of file paths
            
        Returns:
            LineageGraph containing extracted lineage
        """
        self.logger.info(f"Extracting lineage from {len(file_paths)} files")
        
        # Convert to Path objects
        files = [Path(f) for f in file_paths]
        
        # Group files by type
        files_by_type = self._group_files_by_type(files)
        
        # Extract lineage for each file type
        combined_graph = LineageGraph()
        
        for file_type, type_files in files_by_type.items():
            if file_type in self.extractors:
                self.logger.info(f"Processing {len(type_files)} {file_type} files")
                
                try:
                    type_graph = self.extractors[file_type].extract_from_files(type_files)
                    combined_graph.merge(type_graph)
                    
                    self.logger.info(f"Successfully processed {file_type} files")
                    
                except Exception as e:
                    self.logger.error(f"Error processing {file_type} files: {str(e)}")
                    continue
            else:
                self.logger.warning(f"No extractor available for file type: {file_type}")
        
        # Add metadata
        combined_graph.metadata.update({
            'total_files_processed': len(files),
            'files_by_type': {ft: len(fl) for ft, fl in files_by_type.items()},
            'extraction_completed': True
        })
        
        return combined_graph
    
    def _group_files_by_type(self, files: List[Path]) -> Dict[str, List[Path]]:
        """
        Group files by their type based on extension.
        
        Args:
            files: List of file paths
            
        Returns:
            Dictionary mapping file types to lists of files
        """
        files_by_type = {}
        
        for file_path in files:
            file_type = self._determine_file_type(file_path)
            if file_type not in files_by_type:
                files_by_type[file_type] = []
            files_by_type[file_type].append(file_path)
        
        return files_by_type
    
    def _determine_file_type(self, file_path: Path) -> str:
        """
        Determine the file type based on extension and content.
        
        Args:
            file_path: Path to the file
            
        Returns:
            File type string
        """
        # Check by extension first
        extension = file_path.suffix.lower()
        if extension in self.file_type_mapping:
            return self.file_type_mapping[extension]
        
        # Check by content for ambiguous files
        if extension == '.py':
            # Check if it's PySpark by looking for Spark imports
            try:
                with open(file_path, 'r', encoding='utf-8') as f:
                    content = f.read(1000)  # Read first 1000 characters
                    if any(keyword in content for keyword in ['pyspark', 'SparkSession', 'spark.sql']):
                        return 'pyspark'
            except Exception:
                pass
        
        # Default to python for .py files
        if extension == '.py':
            return 'python'
        
        # Default to sql for .sql files
        if extension == '.sql':
            return 'sql'
        
        # Unknown type
        return 'unknown'
    
    def save_lineage(self, 
                    lineage_graph: LineageGraph, 
                    output_path: Union[str, Path],
                    format: str = 'json',
                    indent: int = 2) -> None:
        """
        Save lineage graph to a file.
        
        Args:
            lineage_graph: The lineage graph to save
            output_path: Path to save the file
            format: Output format ('json', 'yaml')
            indent: Indentation for JSON output
        """
        output_path = Path(output_path)
        
        try:
            if format.lower() == 'json':
                lineage_graph.save_to_file(str(output_path), indent=indent)
            elif format.lower() == 'yaml':
                import yaml
                with open(output_path, 'w', encoding='utf-8') as f:
                    yaml.dump(lineage_graph.to_dict(), f, default_flow_style=False, indent=indent)
            else:
                raise ValueError(f"Unsupported format: {format}")
            
            self.logger.info(f"Lineage saved to: {output_path}")
            
        except Exception as e:
            self.logger.error(f"Error saving lineage to {output_path}: {str(e)}")
            raise
    
    def get_extraction_summary(self, lineage_graph: LineageGraph) -> Dict[str, Any]:
        """
        Get a summary of the extraction results.
        
        Args:
            lineage_graph: The lineage graph to summarize
            
        Returns:
            Dictionary with extraction summary
        """
        summary = {
            'total_nodes': len(lineage_graph.nodes),
            'total_relationships': len(lineage_graph.relationships),
            'node_types': {},
            'relationship_types': {},
            'files_processed': 0,
            'extraction_errors': 0
        }
        
        # Count node types
        for node in lineage_graph.nodes.values():
            node_type = node.type
            summary['node_types'][node_type] = summary['node_types'].get(node_type, 0) + 1
        
        # Count relationship types
        for rel in lineage_graph.relationships.values():
            rel_type = rel.relationship_type
            summary['relationship_types'][rel_type] = summary['relationship_types'].get(rel_type, 0) + 1
        
        # Count files and errors
        for node in lineage_graph.nodes.values():
            if node.file_path:
                summary['files_processed'] += 1
            if node.type == 'error':
                summary['extraction_errors'] += 1
        
        return summary
    
    def validate_lineage(self, lineage_graph: LineageGraph) -> List[str]:
        """
        Validate the lineage graph for consistency.
        
        Args:
            lineage_graph: The lineage graph to validate
            
        Returns:
            List of validation issues
        """
        return lineage_graph.validate()
    
    def cleanup(self) -> None:
        """Clean up resources."""
        self.repository_manager.cleanup()
    
    def __enter__(self):
        """Context manager entry."""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit with cleanup."""
        self.cleanup()
    
    def __del__(self):
        """Destructor with cleanup."""
        self.cleanup()
