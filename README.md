# Apache Hudi Schema Evolution Example

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

This project demonstrates **Schema Evolution** capabilities in Apache Hudi using PySpark. It provides a self-contained, Dockerized environment to run an end-to-end test of evolving a Hudi table schema.

## Table of Contents
- [Overview](#overview)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [What This Example Demonstrates](#what-this-example-demonstrates)
- [Expected Output](#expected-output)
- [Project Structure](#project-structure)
- [Understanding Schema Evolution](#understanding-schema-evolution)
- [Troubleshooting](#troubleshooting)
- [References](#references)

## Overview

Schema evolution is a critical feature for data lakes, allowing tables to adapt as data structures change over time. Apache Hudi supports **backward-compatible schema evolution** out-of-the-box, making it ideal for production data pipelines where schema changes are inevitable.

This example demonstrates:
1.  **Schema-on-Write**: Evolving the schema during write operations
2.  **Adding Columns**: Adding a new nullable column (`email_address`) to an existing table
3.  **Type Promotion**: Promoting a field from `Integer` to `Long` (`intToLong`)


## Prerequisites

- **Docker** (version 20.10+)
- **Docker Compose** (version 2.0+)

No local Spark or Java installation required!

## Quick Start

Run the entire test with a single command:

```bash
docker-compose up --build
```

The test will:
1. Build a Docker image with Spark 3.4 and Hudi 0.14.0
2. **Clean up previous run** (deletes `hudi_data/` directory if it exists)
3. Execute the schema evolution demonstration
4. Display results showing successful schema evolution
5. Persist Hudi files to `./hudi_data/` for inspection

### Running Multiple Times

Each run **completely overwrites** the previous data:
- The script automatically deletes the `hudi_data/` directory before starting
- This ensures clean, reproducible results every time
- Perfect for demos and testing

```bash
# First run
docker-compose up --build

# Second run - will delete previous data and start fresh
docker-compose up

# Third run - same behavior
docker-compose up
```

> [!TIP]
> To preserve data between runs, comment out the `clean_up(BASE_PATH)` call on line 110 in `schema_evolution_test.py`. Note that this will cause the script to append to existing data rather than demonstrating a clean schema evolution.

## What This Example Demonstrates

### Initial State
The example starts by creating a Hudi Copy-On-Write (COW) table with the following schema:

| Field | Type | Description |
|-------|------|-------------|
| `rowId` | String | Unique record identifier |
| `partitionId` | String | Partition key |
| `orderingField` | Long | Used for record deduplication |
| `name` | String | User name |
| `versionId` | String | Record version |
| `intToLong` | **Integer** | Field that will be promoted |

**Initial Data**: 3 records (row_1, row_2, row_3)

### Schema Evolution
The schema is then evolved with two changes:

1. **New Column**: `email_address` (String) - demonstrates adding nullable fields
2. **Type Promotion**: `intToLong` changes from Integer → Long - demonstrates safe type promotion

**New Data**: Updates row_2 and adds row_5, row_9 with the evolved schema

### Result
Hudi automatically handles the schema merge:
- ✅ Old records (row_1, row_3) show `null` for `email_address`
- ✅ Updated record (row_2) has the new email value
- ✅ All `intToLong` values are correctly read as Long type
- ✅ No data loss or corruption

## Expected Output

You will see Spark console output demonstrating the successful evolution:

```text
================================================================================
Step 2: Evolved Schema (Add Column + Promote int -> long)
================================================================================

Changes:
1. Added 'email_address' field (StringType)
2. Promoted 'intToLong' from IntegerType to LongType

--- Evolved Data Verification ---

Schema for hudi_trips_snapshot_v2:
root
 |-- intToLong: long (nullable = true)      <-- Promoted type
 |-- email_address: string (nullable = true) <-- New field

Data for hudi_trips_snapshot_v2:
+-----+-----------+-------------+-------+---------+---------+-------------------+
|rowId|partitionId|orderingField|name   |versionId|intToLong|email_address      |
+-----+-----------+-------------+-------+---------+---------+-------------------+
|row_2|part_0     |5            |john   |v_3      |3        |john@example.com   |
|row_5|part_0     |5            |maroon |v_2      |2        |maroon@example.com |
|row_9|part_0     |5            |michael|v_2      |2        |michael@example.com|
|row_1|part_0     |0            |bob    |v_0      |0        |null               |
|row_3|part_0     |0            |tom    |v_0      |0        |null               |
+-----+-----------+-------------+-------+---------+---------+-------------------+
```

## Project Structure

```
hudi_schema_evolution/
├── Dockerfile                    # Spark + Hudi environment definition
├── docker-compose.yml            # Container orchestration
├── schema_evolution_test.py      # Main PySpark application
├── hudi_data/                    # Generated Hudi table files (created after running)
│   └── hudi_trips_cow/           # Hudi table directory
│       ├── .hoodie/              # Hudi metadata (timeline, commits, etc.)
│       └── part_0/               # Partition directory with Parquet files
└── README.md                     # This file
```

## Inspecting Hudi Files

After running `docker-compose up --build`, you can inspect the generated Hudi files locally:

```bash
# View the Hudi table structure
ls -la hudi_data/hudi_trips_cow/

# View Hudi metadata (commits, timeline)
ls -la hudi_data/hudi_trips_cow/.hoodie/

# View partition data
ls -la hudi_data/hudi_trips_cow/part_0/
```

The `hudi_data/` directory contains:
- **Parquet files**: Actual data files with your records
- **.hoodie/ directory**: Hudi metadata including:
  - Commit timeline
  - Schema evolution history
  - Table properties
  - Archival logs

> [!IMPORTANT]
> **Clean-up Behavior**: The `hudi_data/` directory is automatically deleted at the start of each run. If you want to examine the files, do so **before** running the script again. The commit timestamps in the `.hoodie/` directory will change with each run.

### Example: Viewing Commit History

```bash
# View commit files (timestamps will be unique to your run)
ls -lh hudi_data/hudi_trips_cow/.hoodie/*.commit

# Example output:
# 20251201064816414.commit  <- First commit (initial write)
# 20251201064821226.commit  <- Second commit (schema evolution)

# View commit details
cat hudi_data/hudi_trips_cow/.hoodie/*.commit | head -20
```

## Understanding Schema Evolution

### When to Use Schema Evolution

Schema evolution is essential when:
- Adding new fields to capture additional information
- Changing field types to accommodate larger values
- Adapting to changing business requirements
- Migrating from legacy systems

### Supported Schema Changes (COW Tables)

| Change Type | Supported | Notes |
|-------------|-----------|-------|
| Add nullable column | ✅ Yes | Old records get null values |
| Promote type (int→long, float→double) | ✅ Yes | Automatic conversion |
| Add non-nullable column | ❌ No | Use nullable + application logic |
| Rename column | ⚠️ Experimental | Requires schema-on-read feature |
| Delete column | ⚠️ Experimental | Requires schema-on-read feature |

### Key Hudi Configurations

```python
hudi_options = {
    # Unique identifier for each record
    'hoodie.datasource.write.recordkey.field': 'rowId',
    
    # Field used for partitioning data
    'hoodie.datasource.write.partitionpath.field': 'partitionId',
    
    # Field used to determine which record to keep during deduplication
    'hoodie.datasource.write.precombine.field': 'orderingField',
    
    # Index type for record lookup
    'hoodie.index.type': 'SIMPLE'
}
```

## Troubleshooting

### Issue: Docker build fails
**Solution**: Ensure you have sufficient disk space and Docker is running properly.

### Issue: Port 4040 already in use
**Solution**: Stop any existing Spark applications or change the port in `docker-compose.yml`.

### Issue: Schema evolution fails
**Solution**: Ensure you're only making backward-compatible changes (adding nullable fields, promoting types).

## References

- [Apache Hudi Documentation](https://hudi.apache.org/)
- [Schema Evolution Guide](https://hudi.apache.org/docs/schema_evolution)
- [Hudi Configuration Reference](https://hudi.apache.org/docs/configurations)
- [PySpark API Documentation](https://spark.apache.org/docs/latest/api/python/)

## Contributing

This is a reference implementation for Apache Hudi documentation. To extend this example:

1. Fork the repository
2. Add your changes
3. Test thoroughly with `docker-compose up --build`
4. Submit a pull request

## License

This project is licensed under the Apache License 2.0 - see the [Apache License](https://www.apache.org/licenses/LICENSE-2.0) for details.
