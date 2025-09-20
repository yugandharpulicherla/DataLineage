"""
Command-line interface for the data lineage extractor.
"""

import json
import sys
from pathlib import Path
from typing import List, Optional

import click
from rich.console import Console
from rich.table import Table
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.panel import Panel
from rich.text import Text

from .core.extractor import DataLineageExtractor
from .core.lineage_graph import LineageGraph


console = Console()


@click.group()
@click.option('--verbose', '-v', is_flag=True, help='Enable verbose output')
@click.option('--config', '-c', type=click.Path(exists=True), help='Configuration file path')
@click.pass_context
def cli(ctx, verbose, config):
    """Data Lineage Extractor - Extract data lineage from code repositories."""
    ctx.ensure_object(dict)
    ctx.obj['verbose'] = verbose
    ctx.obj['config'] = config
    
    # Load configuration if provided
    if config:
        try:
            with open(config, 'r') as f:
                config_data = json.load(f)
            ctx.obj['config_data'] = config_data
        except Exception as e:
            console.print(f"[red]Error loading config file: {e}[/red]")
            sys.exit(1)
    else:
        ctx.obj['config_data'] = {}


@cli.command()
@click.argument('source', type=str)
@click.option('--output', '-o', type=click.Path(), help='Output file path')
@click.option('--types', '-t', multiple=True, help='File types to process (e.g., sql, python)')
@click.option('--recursive/--no-recursive', default=True, help='Search recursively')
@click.option('--format', 'output_format', type=click.Choice(['json', 'yaml']), default='json', help='Output format')
@click.option('--indent', type=int, default=2, help='JSON indentation')
@click.option('--branch', help='Git branch to clone (for remote repositories)')
@click.pass_context
def extract(ctx, source, output, types, recursive, output_format, indent, branch):
    """Extract data lineage from a source (directory or repository URL)."""
    
    # Determine output path
    if not output:
        if source.startswith(('http://', 'https://', 'git@')):
            # Remote repository
            repo_name = source.split('/')[-1].replace('.git', '')
            output = f"{repo_name}_lineage.{output_format}"
        else:
            # Local directory
            source_path = Path(source)
            output = f"{source_path.name}_lineage.{output_format}"
    
    # Convert types to list
    file_types = list(types) if types else None
    
    # Create extractor
    config = ctx.obj['config_data'].copy()
    if ctx.obj['verbose']:
        config['log_level'] = 'DEBUG'
    
    try:
        with DataLineageExtractor(config) as extractor:
            # Show progress
            with Progress(
                SpinnerColumn(),
                TextColumn("[progress.description]{task.description}"),
                console=console
            ) as progress:
                task = progress.add_task("Extracting lineage...", total=None)
                
                # Extract lineage
                if source.startswith(('http://', 'https://', 'git@')):
                    # Remote repository
                    lineage = extractor.extract_from_repository(
                        source, file_types, recursive, branch
                    )
                else:
                    # Local directory
                    lineage = extractor.extract_from_directory(
                        source, file_types, recursive
                    )
                
                progress.update(task, description="Saving results...")
                
                # Save lineage
                extractor.save_lineage(lineage, output, output_format, indent)
                
                progress.update(task, description="Complete!")
            
            # Show summary
            summary = extractor.get_extraction_summary(lineage)
            _show_summary(summary, output)
            
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")
        sys.exit(1)


@cli.command()
@click.argument('lineage_file', type=click.Path(exists=True))
@click.option('--format', 'input_format', type=click.Choice(['json', 'yaml']), default='json', help='Input format')
@click.pass_context
def validate(ctx, lineage_file, input_format):
    """Validate a lineage file for consistency."""
    
    try:
        # Load lineage graph
        lineage = _load_lineage_graph(lineage_file, input_format)
        
        # Validate
        issues = lineage.validate()
        
        if not issues:
            console.print("[green]✓ Lineage file is valid[/green]")
        else:
            console.print(f"[yellow]⚠ Found {len(issues)} validation issues:[/yellow]")
            for issue in issues:
                console.print(f"  • {issue}")
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")
        sys.exit(1)


@cli.command()
@click.argument('lineage_file', type=click.Path(exists=True))
@click.option('--format', 'input_format', type=click.Choice(['json', 'yaml']), default='json', help='Input format')
@click.option('--output', '-o', type=click.Path(), help='Output file path')
@click.option('--format', 'output_format', type=click.Choice(['json', 'yaml']), default='json', help='Output format')
@click.pass_context
def convert(ctx, lineage_file, input_format, output, output_format):
    """Convert lineage file between formats."""
    
    try:
        # Load lineage graph
        lineage = _load_lineage_graph(lineage_file, input_format)
        
        # Determine output path
        if not output:
            input_path = Path(lineage_file)
            output = input_path.with_suffix(f'.{output_format}')
        
        # Save in new format
        with DataLineageExtractor() as extractor:
            extractor.save_lineage(lineage, output, output_format)
        
        console.print(f"[green]Converted to: {output}[/green]")
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")
        sys.exit(1)


@cli.command()
@click.argument('lineage_file', type=click.Path(exists=True))
@click.option('--format', 'input_format', type=click.Choice(['json', 'yaml']), default='json', help='Input format')
@click.pass_context
def summary(ctx, lineage_file, input_format):
    """Show summary of a lineage file."""
    
    try:
        # Load lineage graph
        lineage = _load_lineage_graph(lineage_file, input_format)
        
        # Get summary
        with DataLineageExtractor() as extractor:
            summary = extractor.get_extraction_summary(lineage)
        
        _show_summary(summary, lineage_file)
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")
        sys.exit(1)


@cli.command()
@click.argument('lineage_file', type=click.Path(exists=True))
@click.option('--format', 'input_format', type=click.Choice(['json', 'yaml']), default='json', help='Input format')
@click.option('--node-id', help='Specific node ID to analyze')
@click.pass_context
def analyze(ctx, lineage_file, input_format, node_id):
    """Analyze lineage relationships and dependencies."""
    
    try:
        # Load lineage graph
        lineage = _load_lineage_graph(lineage_file, input_format)
        
        if node_id:
            # Analyze specific node
            _analyze_node(lineage, node_id)
        else:
            # Analyze entire graph
            _analyze_graph(lineage)
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")
        sys.exit(1)


def _load_lineage_graph(file_path: str, format: str) -> LineageGraph:
    """Load lineage graph from file."""
    with open(file_path, 'r', encoding='utf-8') as f:
        if format == 'json':
            data = json.load(f)
        elif format == 'yaml':
            import yaml
            data = yaml.safe_load(f)
        else:
            raise ValueError(f"Unsupported format: {format}")
    
    # Create lineage graph from data
    lineage = LineageGraph()
    
    # Add nodes
    for node_data in data.get('nodes', []):
        from .core.lineage_graph import LineageNode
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
        lineage.add_node(node)
    
    # Add relationships
    for rel_data in data.get('relationships', []):
        from .core.lineage_graph import LineageRelationship
        rel = LineageRelationship(
            id=rel_data['id'],
            source_id=rel_data['source_id'],
            target_id=rel_data['target_id'],
            relationship_type=rel_data['relationship_type'],
            transformation_type=rel_data.get('transformation_type'),
            column_mappings=rel_data.get('column_mappings', []),
            conditions=rel_data.get('conditions', []),
            metadata=rel_data.get('metadata', {})
        )
        lineage.add_relationship(rel)
    
    return lineage


def _show_summary(summary: dict, output_file: str) -> None:
    """Show extraction summary."""
    
    # Create summary table
    table = Table(title="Extraction Summary")
    table.add_column("Metric", style="cyan")
    table.add_column("Value", style="green")
    
    table.add_row("Output File", output_file)
    table.add_row("Total Nodes", str(summary['total_nodes']))
    table.add_row("Total Relationships", str(summary['total_relationships']))
    table.add_row("Files Processed", str(summary['files_processed']))
    table.add_row("Extraction Errors", str(summary['extraction_errors']))
    
    console.print(table)
    
    # Show node types
    if summary['node_types']:
        node_table = Table(title="Node Types")
        node_table.add_column("Type", style="cyan")
        node_table.add_column("Count", style="green")
        
        for node_type, count in summary['node_types'].items():
            node_table.add_row(node_type, str(count))
        
        console.print(node_table)
    
    # Show relationship types
    if summary['relationship_types']:
        rel_table = Table(title="Relationship Types")
        rel_table.add_column("Type", style="cyan")
        rel_table.add_column("Count", style="green")
        
        for rel_type, count in summary['relationship_types'].items():
            rel_table.add_row(rel_type, str(count))
        
        console.print(rel_table)


def _analyze_node(lineage: LineageGraph, node_id: str) -> None:
    """Analyze a specific node."""
    node = lineage.get_node(node_id)
    if not node:
        console.print(f"[red]Node not found: {node_id}[/red]")
        return
    
    # Show node information
    console.print(Panel(f"Node Analysis: {node.name}", style="bold blue"))
    
    # Show node details
    node_table = Table()
    node_table.add_column("Property", style="cyan")
    node_table.add_column("Value", style="green")
    
    node_table.add_row("ID", node.id)
    node_table.add_row("Name", node.name)
    node_table.add_row("Type", node.type)
    node_table.add_row("Schema", node.schema or "N/A")
    node_table.add_row("Database", node.database or "N/A")
    node_table.add_row("File", node.file_path or "N/A")
    node_table.add_row("Line", str(node.line_number) if node.line_number else "N/A")
    
    console.print(node_table)
    
    # Show predecessors
    predecessors = lineage.get_predecessors(node_id)
    if predecessors:
        pred_table = Table(title="Predecessors (Sources)")
        pred_table.add_column("Name", style="cyan")
        pred_table.add_column("Type", style="green")
        
        for pred in predecessors:
            pred_table.add_row(pred.name, pred.type)
        
        console.print(pred_table)
    
    # Show successors
    successors = lineage.get_successors(node_id)
    if successors:
        succ_table = Table(title="Successors (Targets)")
        succ_table.add_column("Name", style="cyan")
        succ_table.add_column("Type", style="green")
        
        for succ in successors:
            succ_table.add_row(succ.name, succ.type)
        
        console.print(succ_table)


def _analyze_graph(lineage: LineageGraph) -> None:
    """Analyze the entire lineage graph."""
    console.print(Panel("Graph Analysis", style="bold blue"))
    
    # Show basic statistics
    stats_table = Table()
    stats_table.add_column("Metric", style="cyan")
    stats_table.add_column("Value", style="green")
    
    stats_table.add_row("Total Nodes", str(len(lineage.nodes)))
    stats_table.add_row("Total Relationships", str(len(lineage.relationships)))
    
    # Count node types
    node_types = {}
    for node in lineage.nodes.values():
        node_types[node.type] = node_types.get(node.type, 0) + 1
    
    for node_type, count in node_types.items():
        stats_table.add_row(f"Nodes ({node_type})", str(count))
    
    console.print(stats_table)
    
    # Show relationship types
    rel_types = {}
    for rel in lineage.relationships.values():
        rel_types[rel.relationship_type] = rel_types.get(rel.relationship_type, 0) + 1
    
    if rel_types:
        rel_table = Table(title="Relationship Types")
        rel_table.add_column("Type", style="cyan")
        rel_table.add_column("Count", style="green")
        
        for rel_type, count in rel_types.items():
            rel_table.add_row(rel_type, str(count))
        
        console.print(rel_table)


def main():
    """Main entry point for the CLI."""
    cli()


if __name__ == '__main__':
    main()
