#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""
Apache Hudi Schema Evolution Example

This script demonstrates how Apache Hudi handles schema evolution (schema-on-write)
for Copy-On-Write (COW) tables using PySpark.

Scenarios covered:
1. Adding a new nullable column (email_address).
2. Promoting a field datatype (Integer -> Long).

The example shows how Hudi automatically handles backward compatibility:
- Old records are read with null values for new columns
- Type promotions are handled seamlessly
"""

from pyspark.sql import SparkSession, Row
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType
from pyspark.sql.functions import col
import shutil
import os

# Constants
TABLE_NAME = "hudi_trips_cow"
# Write to /app/hudi_data which is mounted from host, so files persist locally
BASE_PATH = "file:///app/hudi_data/hudi_trips_cow"

def clean_up(path):
    """
    Remove existing Hudi table directory if it exists.
    
    This ensures each run starts fresh with a clean state, making the
    schema evolution demonstration reproducible and easy to understand.
    
    Args:
        path: File URI path to the Hudi table (e.g., 'file:///app/hudi_data/hudi_trips_cow')
    
    Note:
        This function is called at the start of main() to delete all previous
        data. Comment out the call in main() if you want to preserve data
        between runs.
    """
    local_path = path.replace("file://", "")
    if os.path.exists(local_path):
        shutil.rmtree(local_path)
        print(f"✓ Cleaned up previous data at {local_path}")

def write_to_hudi(spark, df, mode):
    """
    Write DataFrame to Hudi table with specified mode.
    
    Args:
        spark: SparkSession instance
        df: DataFrame to write
        mode: Write mode ('overwrite' or 'append')
    """
    hudi_options = {
        # Table name in the Hudi metastore
        'hoodie.table.name': TABLE_NAME,
        
        # Record key field - uniquely identifies each record
        'hoodie.datasource.write.recordkey.field': 'rowId',
        
        # Partition path field - used for organizing data
        'hoodie.datasource.write.partitionpath.field': 'partitionId',
        
        # Precombine field - used to determine which record to keep during deduplication
        # When multiple records have the same key, the one with the highest precombine value is kept
        'hoodie.datasource.write.precombine.field': 'orderingField',
        
        # Index type - SIMPLE index loads all record keys into memory for fast lookups
        'hoodie.index.type': 'SIMPLE'
    }
    
    df.write.format("hudi").options(**hudi_options).mode(mode).save(BASE_PATH)

def read_and_show(spark, view_name):
    """
    Read Hudi table and display schema and data.
    
    Args:
        spark: SparkSession instance
        view_name: Name for the temporary view
    """
    df = spark.read.format("hudi").load(BASE_PATH + "/*/*")
    df.createOrReplaceTempView(view_name)
    
    print(f"\nSchema for {view_name}:")
    df.printSchema()
    
    print(f"\nData for {view_name}:")
    # Select specific columns for clarity (excluding Hudi metadata columns)
    cols = ["rowId", "partitionId", "orderingField", "name", "versionId", "intToLong"]
    if "email_address" in df.columns:
        cols.append("email_address")
        
    spark.sql(f"select {', '.join(cols)} from {view_name}").show(truncate=False)

def main():
    """Main execution function demonstrating Hudi schema evolution."""
    spark = SparkSession.builder \
        .appName("HudiSchemaEvolution") \
        .getOrCreate()
        
    try:
        # Clean up previous run - ensures fresh, reproducible results
        # Comment out the line below to preserve data between runs
        clean_up(BASE_PATH)

        # ========================================================================
        # Step 1: Initial Schema & Write
        # ========================================================================
        print("\n" + "="*80)
        print("Step 1: Initial Schema & Write")
        print("="*80)
        
        initial_schema = StructType([
            StructField("rowId", StringType(), True),
            StructField("partitionId", StringType(), True),
            StructField("orderingField", LongType(), True),
            StructField("name", StringType(), True),
            StructField("versionId", StringType(), True),
            StructField("intToLong", IntegerType(), True)  # Note: Integer type
        ])

        initial_data = [
            Row("row_1", "part_0", 0, "bob", "v_0", 0),
            Row("row_2", "part_0", 0, "john", "v_0", 0),
            Row("row_3", "part_0", 0, "tom", "v_0", 0)
        ]

        df1 = spark.createDataFrame(initial_data, initial_schema)
        write_to_hudi(spark, df1, "overwrite")
        
        print("\n--- Initial Data Verification ---")
        read_and_show(spark, "hudi_trips_snapshot_v1")

        # ========================================================================
        # Step 2: Evolved Schema (Add Column + Type Promotion)
        # ========================================================================
        print("\n" + "="*80)
        print("Step 2: Evolved Schema (Add Column + Promote int -> long)")
        print("="*80)
        print("\nChanges:")
        print("1. Added 'email_address' field (StringType)")
        print("2. Promoted 'intToLong' from IntegerType to LongType")
        
        evolved_schema = StructType([
            StructField("rowId", StringType(), True),
            StructField("partitionId", StringType(), True),
            StructField("orderingField", LongType(), True),
            StructField("name", StringType(), True),
            StructField("versionId", StringType(), True),
            StructField("intToLong", LongType(), True),      # Promoted to Long
            StructField("email_address", StringType(), True)  # New field
        ])

        evolved_data = [
            Row("row_2", "part_0", 5, "john", "v_3", 3, "john@example.com"),
            Row("row_5", "part_0", 5, "maroon", "v_2", 2, "maroon@example.com"),
            Row("row_9", "part_0", 5, "michael", "v_2", 2, "michael@example.com")
        ]

        df2 = spark.createDataFrame(evolved_data, evolved_schema)
        write_to_hudi(spark, df2, "append")

        print("\n--- Evolved Data Verification ---")
        read_and_show(spark, "hudi_trips_snapshot_v2")
        
        print("\n" + "="*80)
        print("Schema Evolution Complete!")
        print("="*80)
        print("\nKey Observations:")
        print("1. Old records (row_1, row_3) have NULL for 'email_address'")
        print("2. Updated record (row_2) has new email_address value")
        print("3. All 'intToLong' values are now read as Long type")
        print("4. No data loss or corruption during schema evolution")

    finally:
        spark.stop()

if __name__ == "__main__":
    main()
