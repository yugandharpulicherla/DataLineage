"""
Sample Python file for testing data lineage extraction.
This file demonstrates various data operations that should be detected.
"""

import pandas as pd
import numpy as np
from sqlalchemy import create_engine
import json

# Database connection
engine = create_engine('postgresql://user:pass@localhost/db')

# Read data from CSV
def load_user_data():
    """Load user data from CSV file."""
    users_df = pd.read_csv('data/raw/users.csv')
    return users_df

# Read data from database
def load_orders_data():
    """Load orders data from database."""
    query = """
    SELECT 
        order_id,
        user_id,
        product_id,
        quantity,
        unit_price,
        order_date
    FROM raw.orders
    WHERE status = 'completed'
    """
    orders_df = pd.read_sql(query, engine)
    return orders_df

# Data transformation
def transform_user_data(users_df):
    """Transform user data."""
    # Clean and standardize data
    users_df['full_name'] = users_df['first_name'] + ' ' + users_df['last_name']
    users_df['email'] = users_df['email'].str.lower()
    users_df['is_active'] = True
    
    # Filter out invalid records
    users_df = users_df.dropna(subset=['email'])
    
    return users_df

def transform_orders_data(orders_df):
    """Transform orders data."""
    # Calculate total amount
    orders_df['total_amount'] = orders_df['quantity'] * orders_df['unit_price']
    
    # Add derived columns
    orders_df['order_year'] = pd.to_datetime(orders_df['order_date']).dt.year
    orders_df['order_month'] = pd.to_datetime(orders_df['order_date']).dt.month
    
    return orders_df

# Data aggregation
def create_user_summary(users_df, orders_df):
    """Create user summary statistics."""
    # Join user and order data
    user_orders = pd.merge(users_df, orders_df, on='user_id', how='left')
    
    # Aggregate by user
    user_summary = user_orders.groupby('user_id').agg({
        'order_id': 'count',
        'total_amount': 'sum',
        'order_date': 'max'
    }).reset_index()
    
    user_summary.columns = ['user_id', 'total_orders', 'total_spent', 'last_order_date']
    
    return user_summary

# Save data to different formats
def save_processed_data(users_df, orders_df, user_summary):
    """Save processed data to various formats."""
    # Save to CSV
    users_df.to_csv('data/processed/users_processed.csv', index=False)
    orders_df.to_csv('data/processed/orders_processed.csv', index=False)
    user_summary.to_csv('data/processed/user_summary.csv', index=False)
    
    # Save to database
    users_df.to_sql('dim_users', engine, if_exists='replace', index=False)
    orders_df.to_sql('fact_orders', engine, if_exists='replace', index=False)
    user_summary.to_sql('user_summary', engine, if_exists='replace', index=False)
    
    # Save to JSON
    user_summary.to_json('data/processed/user_summary.json', orient='records', indent=2)

# Main processing pipeline
def main():
    """Main data processing pipeline."""
    print("Starting data processing pipeline...")
    
    # Load data
    users_df = load_user_data()
    orders_df = load_orders_data()
    
    # Transform data
    users_df = transform_user_data(users_df)
    orders_df = transform_orders_data(orders_df)
    
    # Create summary
    user_summary = create_user_summary(users_df, orders_df)
    
    # Save data
    save_processed_data(users_df, orders_df, user_summary)
    
    print("Data processing pipeline completed!")

if __name__ == "__main__":
    main()
