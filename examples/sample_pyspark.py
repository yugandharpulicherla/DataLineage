"""
Sample PySpark file for testing data lineage extraction.
This file demonstrates various Spark operations that should be detected.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Initialize Spark session
spark = SparkSession.builder \
    .appName("DataLineageExample") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

# Read data from various sources
def load_raw_data():
    """Load raw data from various sources."""
    
    # Read from CSV
    users_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv("s3://data-lake/raw/users/")
    
    # Read from Parquet
    orders_df = spark.read \
        .parquet("s3://data-lake/raw/orders/")
    
    # Read from JSON
    products_df = spark.read \
        .option("multiline", "true") \
        .json("s3://data-lake/raw/products/")
    
    return users_df, orders_df, products_df

# Data transformation functions
def transform_users(users_df):
    """Transform user data."""
    
    # Clean and standardize
    users_clean = users_df \
        .filter(col("email").isNotNull()) \
        .withColumn("full_name", concat(col("first_name"), lit(" "), col("last_name"))) \
        .withColumn("email", lower(col("email"))) \
        .withColumn("is_active", lit(True)) \
        .withColumn("created_date", to_date(col("created_at"))) \
        .withColumn("updated_date", to_date(col("updated_at")))
    
    return users_clean

def transform_orders(orders_df, products_df):
    """Transform orders data."""
    
    # Join with products to get pricing
    orders_with_prices = orders_df \
        .join(products_df, orders_df.product_id == products_df.id, "left") \
        .withColumn("total_amount", col("quantity") * col("price")) \
        .withColumn("order_year", year(col("order_date"))) \
        .withColumn("order_month", month(col("order_date")))
    
    return orders_with_prices

def create_user_summary(users_df, orders_df):
    """Create user summary statistics."""
    
    # Join user and order data
    user_orders = users_df \
        .join(orders_df, "user_id", "left") \
        .groupBy("user_id") \
        .agg(
            count("order_id").alias("total_orders"),
            sum("total_amount").alias("total_spent"),
            max("order_date").alias("last_order_date")
        )
    
    return user_orders

# Data quality checks
def validate_data(df, table_name):
    """Validate data quality."""
    
    # Check for nulls in key columns
    null_counts = df.select([count(when(col(c).isNull(), c)).alias(c) for c in df.columns])
    null_counts.show()
    
    # Check for duplicates
    duplicate_count = df.count() - df.dropDuplicates().count()
    print(f"Duplicate records in {table_name}: {duplicate_count}")
    
    return df

# Save data to various destinations
def save_processed_data(users_df, orders_df, user_summary):
    """Save processed data to various destinations."""
    
    # Save to Parquet (partitioned)
    users_df.write \
        .mode("overwrite") \
        .partitionBy("created_date") \
        .parquet("s3://data-lake/processed/dim_users/")
    
    orders_df.write \
        .mode("overwrite") \
        .partitionBy("order_year", "order_month") \
        .parquet("s3://data-lake/processed/fact_orders/")
    
    # Save to Delta Lake
    user_summary.write \
        .format("delta") \
        .mode("overwrite") \
        .save("s3://data-lake/processed/user_summary/")
    
    # Save to Hive table
    users_df.write \
        .mode("overwrite") \
        .saveAsTable("warehouse.dim_users")
    
    orders_df.write \
        .mode("overwrite") \
        .saveAsTable("warehouse.fact_orders")
    
    # Save to CSV for reporting
    user_summary.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv("s3://data-lake/reports/user_summary/")

# SQL operations
def run_sql_queries():
    """Run SQL queries for analysis."""
    
    # Create temporary views
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW user_orders AS
        SELECT 
            u.user_id,
            u.full_name,
            u.email,
            COUNT(o.order_id) as total_orders,
            SUM(o.total_amount) as total_spent,
            MAX(o.order_date) as last_order_date
        FROM warehouse.dim_users u
        LEFT JOIN warehouse.fact_orders o ON u.user_id = o.user_id
        GROUP BY u.user_id, u.full_name, u.email
    """)
    
    # Run analysis query
    analysis_result = spark.sql("""
        SELECT 
            order_year,
            COUNT(*) as order_count,
            SUM(total_amount) as total_revenue,
            AVG(total_amount) as avg_order_value
        FROM warehouse.fact_orders
        WHERE order_date >= '2023-01-01'
        GROUP BY order_year
        ORDER BY order_year
    """)
    
    return analysis_result

# Main processing pipeline
def main():
    """Main data processing pipeline."""
    
    print("Starting Spark data processing pipeline...")
    
    try:
        # Load raw data
        users_df, orders_df, products_df = load_raw_data()
        
        # Validate raw data
        users_df = validate_data(users_df, "users")
        orders_df = validate_data(orders_df, "orders")
        products_df = validate_data(products_df, "products")
        
        # Transform data
        users_processed = transform_users(users_df)
        orders_processed = transform_orders(orders_df, products_df)
        
        # Create summary
        user_summary = create_user_summary(users_processed, orders_processed)
        
        # Save processed data
        save_processed_data(users_processed, orders_processed, user_summary)
        
        # Run SQL analysis
        analysis_result = run_sql_queries()
        analysis_result.show()
        
        print("Spark data processing pipeline completed!")
        
    except Exception as e:
        print(f"Error in processing pipeline: {str(e)}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
