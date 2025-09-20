#!/usr/bin/env python3
"""
Example usage of the Data Lineage Extractor.

This script demonstrates how to use the data lineage extractor
to extract lineage from various types of code repositories.
"""

import json
from pathlib import Path
from data_lineage_extractor import DataLineageExtractor


def main():
    """Main example function."""
    print("Data Lineage Extractor - Example Usage")
    print("=" * 50)
    
    # Configuration
    config = {
        'log_level': 'INFO',
        'max_file_size': 10 * 1024 * 1024,  # 10MB
        'ignored_patterns': [
            '__pycache__', '.git', '*.pyc', '*.log'
        ]
    }
    
    # Initialize extractor
    with DataLineageExtractor(config) as extractor:
        
        # Example 1: Extract from local directory
        print("\n1. Extracting lineage from local directory...")
        try:
            # Use the examples directory
            examples_dir = Path(__file__).parent / "examples"
            if examples_dir.exists():
                lineage = extractor.extract_from_directory(examples_dir)
                
                # Save results
                output_file = "examples_lineage.json"
                extractor.save_lineage(lineage, output_file)
                
                # Show summary
                summary = extractor.get_extraction_summary(lineage)
                print(f"✓ Extracted lineage from {summary['files_processed']} files")
                print(f"✓ Found {summary['total_nodes']} nodes and {summary['total_relationships']} relationships")
                print(f"✓ Results saved to: {output_file}")
            else:
                print("⚠ Examples directory not found, skipping local extraction")
        except Exception as e:
            print(f"✗ Error extracting from local directory: {e}")
        
        # Example 2: Extract from specific file types
        print("\n2. Extracting lineage from SQL files only...")
        try:
            examples_dir = Path(__file__).parent / "examples"
            if examples_dir.exists():
                lineage = extractor.extract_from_directory(
                    examples_dir, 
                    file_types=['.sql'], 
                    recursive=True
                )
                
                # Save results
                output_file = "sql_lineage.json"
                extractor.save_lineage(lineage, output_file)
                
                # Show summary
                summary = extractor.get_extraction_summary(lineage)
                print(f"✓ Extracted SQL lineage from {summary['files_processed']} files")
                print(f"✓ Found {summary['total_nodes']} nodes and {summary['total_relationships']} relationships")
                print(f"✓ Results saved to: {output_file}")
            else:
                print("⚠ Examples directory not found, skipping SQL extraction")
        except Exception as e:
            print(f"✗ Error extracting SQL lineage: {e}")
        
        # Example 3: Extract from Python files
        print("\n3. Extracting lineage from Python files...")
        try:
            examples_dir = Path(__file__).parent / "examples"
            if examples_dir.exists():
                lineage = extractor.extract_from_directory(
                    examples_dir, 
                    file_types=['.py'], 
                    recursive=True
                )
                
                # Save results
                output_file = "python_lineage.json"
                extractor.save_lineage(lineage, output_file)
                
                # Show summary
                summary = extractor.get_extraction_summary(lineage)
                print(f"✓ Extracted Python lineage from {summary['files_processed']} files")
                print(f"✓ Found {summary['total_nodes']} nodes and {summary['total_relationships']} relationships")
                print(f"✓ Results saved to: {output_file}")
            else:
                print("⚠ Examples directory not found, skipping Python extraction")
        except Exception as e:
            print(f"✗ Error extracting Python lineage: {e}")
        
        # Example 4: Validate lineage
        print("\n4. Validating lineage...")
        try:
            # Load and validate the combined lineage
            examples_dir = Path(__file__).parent / "examples"
            if examples_dir.exists():
                lineage = extractor.extract_from_directory(examples_dir)
                
                # Validate
                issues = extractor.validate_lineage(lineage)
                if not issues:
                    print("✓ Lineage is valid")
                else:
                    print(f"⚠ Found {len(issues)} validation issues:")
                    for issue in issues:
                        print(f"  • {issue}")
            else:
                print("⚠ Examples directory not found, skipping validation")
        except Exception as e:
            print(f"✗ Error validating lineage: {e}")
        
        # Example 5: Show detailed analysis
        print("\n5. Detailed lineage analysis...")
        try:
            examples_dir = Path(__file__).parent / "examples"
            if examples_dir.exists():
                lineage = extractor.extract_from_directory(examples_dir)
                
                # Show node types
                print("\nNode Types:")
                for node in lineage.nodes.values():
                    print(f"  • {node.type}: {node.name}")
                
                # Show relationships
                print("\nRelationships:")
                for rel in lineage.relationships.values():
                    source = lineage.get_node(rel.source_id)
                    target = lineage.get_node(rel.target_id)
                    if source and target:
                        print(f"  • {source.name} -> {target.name} ({rel.relationship_type})")
            else:
                print("⚠ Examples directory not found, skipping analysis")
        except Exception as e:
            print(f"✗ Error analyzing lineage: {e}")
    
    print("\n" + "=" * 50)
    print("Example completed!")


if __name__ == "__main__":
    main()
