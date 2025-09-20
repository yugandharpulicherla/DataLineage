"""
Tests for the main data lineage extractor.
"""

import pytest
from pathlib import Path
from data_lineage_extractor.core.extractor import DataLineageExtractor


class TestDataLineageExtractor:
    """Test cases for DataLineageExtractor."""
    
    def test_init(self):
        """Test extractor initialization."""
        extractor = DataLineageExtractor()
        
        assert extractor.repository_manager is not None
        assert 'sql' in extractor.extractors
        assert 'python' in extractor.extractors
        assert 'pyspark' in extractor.extractors
        assert 'snowflake' in extractor.extractors
    
    def test_determine_file_type(self):
        """Test file type determination."""
        extractor = DataLineageExtractor()
        
        # Test by extension
        assert extractor._determine_file_type(Path("test.sql")) == "sql"
        assert extractor._determine_file_type(Path("test.py")) == "python"
        assert extractor._determine_file_type(Path("test.snowflake")) == "snowflake"
        
        # Test unknown extension
        assert extractor._determine_file_type(Path("test.txt")) == "unknown"
    
    def test_group_files_by_type(self):
        """Test grouping files by type."""
        extractor = DataLineageExtractor()
        
        files = [
            Path("test1.sql"),
            Path("test2.sql"),
            Path("test1.py"),
            Path("test2.py"),
            Path("test3.py"),
            Path("test.txt")
        ]
        
        grouped = extractor._group_files_by_type(files)
        
        assert "sql" in grouped
        assert "python" in grouped
        assert "unknown" in grouped
        
        assert len(grouped["sql"]) == 2
        assert len(grouped["python"]) == 3
        assert len(grouped["unknown"]) == 1
    
    def test_get_extraction_summary(self):
        """Test getting extraction summary."""
        from data_lineage_extractor.core.lineage_graph import LineageGraph, LineageNode, LineageRelationship
        
        extractor = DataLineageExtractor()
        
        # Create a test graph
        graph = LineageGraph()
        
        # Add nodes
        table_node = LineageNode(id="table1", name="users", type="table")
        column_node = LineageNode(id="col1", name="user_id", type="column")
        
        graph.add_node(table_node)
        graph.add_node(column_node)
        
        # Add relationship
        rel = LineageRelationship(
            id="rel1",
            source_id="table1",
            target_id="col1",
            relationship_type="contains"
        )
        graph.add_relationship(rel)
        
        # Get summary
        summary = extractor.get_extraction_summary(graph)
        
        assert summary["total_nodes"] == 2
        assert summary["total_relationships"] == 1
        assert summary["node_types"]["table"] == 1
        assert summary["node_types"]["column"] == 1
        assert summary["relationship_types"]["contains"] == 1
    
    def test_validate_lineage(self):
        """Test lineage validation."""
        from data_lineage_extractor.core.lineage_graph import LineageGraph, LineageNode, LineageRelationship
        
        extractor = DataLineageExtractor()
        
        # Create a valid graph
        graph = LineageGraph()
        
        table_node = LineageNode(id="table1", name="users", type="table")
        graph.add_node(table_node)
        
        # Should be valid
        issues = extractor.validate_lineage(graph)
        assert len(issues) == 0
        
        # Create an invalid graph with orphaned relationship
        bad_rel = LineageRelationship(
            id="bad_rel",
            source_id="missing_source",
            target_id="missing_target",
            relationship_type="transformation"
        )
        graph.relationships["bad_rel"] = bad_rel
        
        # Should have validation issues
        issues = extractor.validate_lineage(graph)
        assert len(issues) > 0
        assert any("missing_source" in issue for issue in issues)
    
    def test_context_manager(self):
        """Test context manager functionality."""
        with DataLineageExtractor() as extractor:
            assert extractor is not None
            assert extractor.repository_manager is not None
        
        # Should be cleaned up after context exit
        # (This is hard to test without mocking, but we can at least ensure no errors)
        pass
    
    def test_config_handling(self):
        """Test configuration handling."""
        config = {
            'log_level': 'DEBUG',
            'max_file_size': 1000000
        }
        
        extractor = DataLineageExtractor(config)
        
        # Check that config is passed to components
        assert extractor.config == config
        assert extractor.repository_manager.config == config
