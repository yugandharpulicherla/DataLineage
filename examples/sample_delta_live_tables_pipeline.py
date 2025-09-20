"""
Delta Live Tables Pipeline for Custom ETL Framework
This is a comprehensive example of a metadata-driven Delta Live Tables pipeline
"""

import dlt
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import json

# Initialize Spark session
spark = SparkSession.builder \
    .appName("DeltaLiveTablesPipeline") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

# Pipeline configuration
@dlt.table(
    name="user_orders_aggregated",
    comment="Aggregated user order data with customer segmentation",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
@dlt.expect("valid_user_id", "user_id IS NOT NULL")
@dlt.expect("valid_email", "email IS NOT NULL AND email LIKE '%@%'")
@dlt.expect("positive_order_amount", "total_amount >= 0")
@dlt.expect_or_drop("valid_order_count", "total_orders > 0")
def user_orders_aggregated():
    """Create aggregated user order data with quality rules"""
    
    # Read from source tables
    users_df = spark.table("raw.users")
    orders_df = spark.table("raw.orders")
    
    # Data transformations
    user_orders = orders_df \
        .filter(col("order_status") == "completed") \
        .groupBy("user_id") \
        .agg(
            count("*").alias("total_orders"),
            sum("order_amount").alias("total_amount"),
            avg("order_amount").alias("avg_order_amount"),
            max("order_date").alias("last_order_date")
        )
    
    # Join with user details
    result = user_orders \
        .join(users_df, "user_id", "left") \
        .withColumn("customer_segment", 
            when(col("total_orders") >= 10, "high_value")
            .when(col("total_orders") >= 5, "medium_value")
            .otherwise("low_value")
        ) \
        .withColumn("processing_date", current_timestamp())
    
    return result

@dlt.table(
    name="product_analytics",
    comment="Product analytics and performance metrics"
)
@dlt.expect("valid_product_id", "product_id IS NOT NULL")
@dlt.expect("positive_revenue", "revenue > 0")
def product_analytics():
    """Create product analytics table"""
    
    # Read product and order data
    products_df = spark.table("raw.products")
    order_items_df = spark.table("raw.order_items")
    
    # Calculate product metrics
    product_metrics = order_items_df \
        .groupBy("product_id") \
        .agg(
            count("*").alias("total_orders"),
            sum("quantity").alias("total_quantity_sold"),
            sum(col("quantity") * col("unit_price")).alias("revenue"),
            avg("unit_price").alias("avg_unit_price")
        )
    
    # Join with product details
    result = product_metrics \
        .join(products_df, "product_id", "left") \
        .withColumn("processing_date", current_timestamp())
    
    return result

@dlt.view(
    name="customer_360",
    comment="360-degree customer view with all relevant data"
)
def customer_360():
    """Create customer 360 view"""
    
    # Get aggregated user data
    user_orders = dlt.read("user_orders_aggregated")
    
    # Get additional customer data
    customer_preferences = spark.table("raw.customer_preferences")
    customer_support = spark.table("raw.customer_support_tickets")
    
    # Create comprehensive customer view
    result = user_orders \
        .join(customer_preferences, "user_id", "left") \
        .join(customer_support, "user_id", "left") \
        .withColumn("view_created_at", current_timestamp())
    
    return result

@dlt.table(
    name="data_quality_metrics",
    comment="Data quality metrics and monitoring"
)
def data_quality_metrics():
    """Create data quality monitoring table"""
    
    # Get all tables in the pipeline
    tables = ["user_orders_aggregated", "product_analytics"]
    
    quality_metrics = []
    
    for table_name in tables:
        df = spark.table(f"main.{table_name}")
        
        # Calculate quality metrics
        total_records = df.count()
        null_records = df.filter(col("user_id").isNull()).count() if "user_id" in df.columns else 0
        duplicate_records = total_records - df.dropDuplicates().count()
        
        quality_metrics.append({
            "table_name": table_name,
            "total_records": total_records,
            "null_records": null_records,
            "duplicate_records": duplicate_records,
            "quality_score": (total_records - null_records - duplicate_records) / total_records if total_records > 0 else 0,
            "check_date": current_timestamp()
        })
    
    # Create DataFrame from metrics
    metrics_df = spark.createDataFrame(quality_metrics)
    
    return metrics_df

# Streaming table for real-time data
@dlt.table(
    name="real_time_events",
    comment="Real-time event streaming table"
)
@dlt.expect("valid_event_id", "event_id IS NOT NULL")
@dlt.expect("valid_timestamp", "event_timestamp IS NOT NULL")
def real_time_events():
    """Process real-time events"""
    
    # Read from streaming source
    events_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "user_events") \
        .load()
    
    # Parse JSON events
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("properties", MapType(StringType(), StringType()), True)
    ])
    
    parsed_events = events_df \
        .select(from_json(col("value").cast("string"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("processing_timestamp", current_timestamp())
    
    return parsed_events

# Custom function for data validation
def validate_data_quality(df, table_name):
    """Custom data quality validation function"""
    
    # Check for required columns
    required_columns = ["user_id", "email"]
    missing_columns = [col for col in required_columns if col not in df.columns]
    
    if missing_columns:
        raise ValueError(f"Missing required columns in {table_name}: {missing_columns}")
    
    # Check for data quality issues
    null_counts = df.select([count(when(col(c).isNull(), c)).alias(c) for c in df.columns]).collect()[0]
    
    quality_issues = []
    for i, col_name in enumerate(df.columns):
        if null_counts[i] > 0:
            quality_issues.append(f"{col_name}: {null_counts[i]} null values")
    
    if quality_issues:
        print(f"Data quality issues in {table_name}: {quality_issues}")
    
    return df

# Apply custom validation to tables
@dlt.table(
    name="validated_user_data",
    comment="User data with custom validation applied"
)
def validated_user_data():
    """Apply custom validation to user data"""
    
    # Read source data
    df = spark.table("raw.users")
    
    # Apply custom validation
    validated_df = validate_data_quality(df, "validated_user_data")
    
    return validated_df

# Pipeline metadata and configuration
pipeline_config = {
    "name": "customer_analytics_pipeline",
    "description": "Comprehensive customer analytics pipeline using Delta Live Tables",
    "version": "1.0.0",
    "tables": [
        {
            "name": "user_orders_aggregated",
            "type": "table",
            "description": "Aggregated user order data",
            "quality_rules": [
                "valid_user_id",
                "valid_email", 
                "positive_order_amount",
                "valid_order_count"
            ]
        },
        {
            "name": "product_analytics",
            "type": "table",
            "description": "Product performance metrics",
            "quality_rules": [
                "valid_product_id",
                "positive_revenue"
            ]
        },
        {
            "name": "customer_360",
            "type": "view",
            "description": "360-degree customer view"
        },
        {
            "name": "data_quality_metrics",
            "type": "table",
            "description": "Data quality monitoring"
        },
        {
            "name": "real_time_events",
            "type": "streaming_table",
            "description": "Real-time event processing"
        }
    ],
    "dependencies": [
        "raw.users",
        "raw.orders", 
        "raw.products",
        "raw.order_items",
        "raw.customer_preferences",
        "raw.customer_support_tickets"
    ],
    "quality_expectations": {
        "user_orders_aggregated": [
            "user_id IS NOT NULL",
            "email IS NOT NULL AND email LIKE '%@%'",
            "total_amount >= 0",
            "total_orders > 0"
        ],
        "product_analytics": [
            "product_id IS NOT NULL",
            "revenue > 0"
        ]
    }
}

# Save pipeline configuration
with open("/tmp/pipeline_config.json", "w") as f:
    json.dump(pipeline_config, f, indent=2)
