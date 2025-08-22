# Delta Lake Python API Reference Card

## Overview

Delta Lake is an open-source storage framework that brings ACID transactions, scalable metadata handling, and data versioning to Apache Spark and big data workloads.

## Installation

```bash
pip install delta-spark pyspark
```

## Basic Setup

```python
from pyspark.sql import SparkSession
from delta import *

# Configure Spark for Delta Lake
builder = SparkSession.builder.appName("DeltaApp") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()
```

## Core Classes and Functions

### DeltaTable Class

Primary class for Delta table operations.

```python
from delta.tables import DeltaTable

# Create DeltaTable instance
dt = DeltaTable.forPath(spark, "/path/to/delta/table")
dt = DeltaTable.forName(spark, "table_name")
```

### Writing Data

#### Basic Write Operations

```python
# Write DataFrame to Delta table
df.write.format("delta").save("/path/to/delta/table")
df.write.format("delta").saveAsTable("table_name")

# Write modes
df.write.format("delta").mode("overwrite").save("/path/to/delta/table")
df.write.format("delta").mode("append").save("/path/to/delta/table")
```

#### Advanced Write Options

```python
# Partition by columns
df.write.format("delta").partitionBy("year", "month").save("/path/to/delta/table")

# Write with options
df.write.format("delta") \
  .option("mergeSchema", "true") \
  .option("overwriteSchema", "true") \
  .save("/path/to/delta/table")
```

### Reading Data

```python
# Read Delta table
df = spark.read.format("delta").load("/path/to/delta/table")
df = spark.table("table_name")

# Time travel queries
df = spark.read.format("delta").option("timestampAsOf", "2023-01-01").load("/path/to/delta/table")
df = spark.read.format("delta").option("versionAsOf", 0).load("/path/to/delta/table")
```

## DeltaTable Methods Reference

|Method                         |Description                     |Example                                                     |
|-------------------------------|--------------------------------|------------------------------------------------------------|
|`alias(alias)`                 |Create an alias for the table   |`dt.alias("source")`                                        |
|`delete(condition)`            |Delete rows matching condition  |`dt.delete("age < 18")`                                     |
|`detail()`                     |Get table details and statistics|`dt.detail().show()`                                        |
|`generate(mode)`               |Generate manifest files         |`dt.generate("symlink_format_manifest")`                    |
|`history(limit)`               |Get table history               |`dt.history().show()`                                       |
|`merge(source, condition)`     |Merge data from source          |See merge examples below                                    |
|`optimize()`                   |Optimize table layout           |`dt.optimize().executeCompaction()`                         |
|`restoreToTimestamp(timestamp)`|Restore to timestamp            |`dt.restoreToTimestamp("2023-01-01")`                       |
|`restoreToVersion(version)`    |Restore to version              |`dt.restoreToVersion(0)`                                    |
|`toDF()`                       |Convert to DataFrame            |`df = dt.toDF()`                                            |
|`update(condition, set)`       |Update rows                     |`dt.update(condition="age < 18", set={"status": "'minor'"})`|
|`updateExpr(condition, set)`   |Update with expressions         |`dt.updateExpr(set={"age": "age + 1"})`                     |
|`vacuum(retentionHours)`       |Remove old files                |`dt.vacuum()`                                               |

## MERGE Operations

### Basic Merge

```python
deltaTable = DeltaTable.forPath(spark, "/path/to/delta/table")

deltaTable.alias("target").merge(
    source_df.alias("source"),
    "target.id = source.id"
).whenMatchedUpdate(set={
    "name": "source.name",
    "age": "source.age"
}).whenNotMatchedInsert(values={
    "id": "source.id",
    "name": "source.name",
    "age": "source.age"
}).execute()
```

### Advanced Merge with Conditions

```python
deltaTable.alias("target").merge(
    source_df.alias("source"),
    "target.id = source.id"
).whenMatchedUpdate(
    condition="target.age != source.age",
    set={"age": "source.age", "updated_at": "current_timestamp()"}
).whenMatchedDelete(
    condition="source.is_deleted = true"
).whenNotMatchedInsert(
    condition="source.age >= 18",
    values={
        "id": "source.id",
        "name": "source.name",
        "age": "source.age",
        "created_at": "current_timestamp()"
    }
).execute()
```

## Schema Evolution

### Enable Schema Evolution

```python
# Automatic schema merging
df.write.format("delta") \
  .option("mergeSchema", "true") \
  .mode("append") \
  .save("/path/to/delta/table")

# Overwrite schema
df.write.format("delta") \
  .option("overwriteSchema", "true") \
  .mode("overwrite") \
  .save("/path/to/delta/table")
```

### Manual Schema Operations

```python
# Add columns
spark.sql("ALTER TABLE table_name ADD COLUMNS (new_col STRING)")

# Drop columns  
spark.sql("ALTER TABLE table_name DROP COLUMN old_col")

# Change column type
spark.sql("ALTER TABLE table_name ALTER COLUMN col_name TYPE BIGINT")
```

## Time Travel

### Version-based Time Travel

```python
# Read specific version
df = spark.read.format("delta").option("versionAsOf", 0).load("/path/to/delta/table")

# SQL syntax
spark.sql("SELECT * FROM table_name VERSION AS OF 0")
```

### Timestamp-based Time Travel

```python
# Read at specific timestamp
df = spark.read.format("delta") \
  .option("timestampAsOf", "2023-01-01 00:00:00") \
  .load("/path/to/delta/table")

# SQL syntax
spark.sql("SELECT * FROM table_name TIMESTAMP AS OF '2023-01-01 00:00:00'")
```

## Table Utilities

### Optimize and Z-Order

```python
# Basic optimization
deltaTable.optimize().executeCompaction()

# Z-order optimization
deltaTable.optimize().executeZOrderBy("col1", "col2")

# SQL syntax
spark.sql("OPTIMIZE table_name")
spark.sql("OPTIMIZE table_name ZORDER BY (col1, col2)")
```

### Vacuum

```python
# Remove files older than 7 days (default)
deltaTable.vacuum()

# Custom retention period
deltaTable.vacuum(168)  # 168 hours = 7 days

# SQL syntax
spark.sql("VACUUM table_name")
spark.sql("VACUUM table_name RETAIN 168 HOURS")
```

### Generate Manifest

```python
# Generate manifest for external tools
deltaTable.generate("symlink_format_manifest")

# SQL syntax
spark.sql("GENERATE symlink_format_manifest FOR TABLE table_name")
```

## Data Quality and Constraints

### Table Constraints

```python
# Add check constraint
spark.sql("ALTER TABLE table_name ADD CONSTRAINT check_age CHECK (age >= 0)")

# Drop constraint
spark.sql("ALTER TABLE table_name DROP CONSTRAINT check_age")
```

### Data Validation

```python
from pyspark.sql.functions import col

# Validate before writing
validated_df = df.filter(col("age") >= 0)
validated_df.write.format("delta").mode("append").save("/path/to/delta/table")
```

## Configuration Options

### Table Properties

```python
# Set table properties during creation
spark.sql("""
CREATE TABLE table_name (id INT, name STRING)
USING DELTA
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true',
  'delta.logRetentionDuration' = '7 days',
  'delta.deletedFileRetentionDuration' = '7 days'
)
""")
```

### Spark Configuration

```python
# Key Delta Lake configurations
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
```

## Common Patterns and Best Practices

### Incremental Data Loading

```python
def upsert_data(source_df, target_path, key_columns):
    deltaTable = DeltaTable.forPath(spark, target_path)
    
    merge_condition = " AND ".join([f"target.{col} = source.{col}" for col in key_columns])
    
    deltaTable.alias("target").merge(
        source_df.alias("source"),
        merge_condition
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()
```

### Streaming with Delta Lake

```python
# Streaming write
streaming_df.writeStream \
  .format("delta") \
  .outputMode("append") \
  .option("checkpointLocation", "/path/to/checkpoint") \
  .start("/path/to/delta/table")

# Streaming read
streaming_df = spark.readStream \
  .format("delta") \
  .load("/path/to/delta/table")
```

### Error Handling

```python
from delta.exceptions import ConcurrentAppendException, ProtocolChangedException

try:
    df.write.format("delta").mode("append").save("/path/to/delta/table")
except ConcurrentAppendException:
    # Retry logic for concurrent writes
    print("Concurrent write detected, retrying...")
except ProtocolChangedException:
    # Handle protocol version changes
    print("Protocol version changed, updating...")
```

## Monitoring and Debugging

### Table Information

```python
# Get table details
deltaTable.detail().show()

# Get table history
deltaTable.history().show()

# Get table schema
deltaTable.toDF().schema
```

### Performance Monitoring

```python
# Check file statistics
spark.sql("DESCRIBE DETAIL table_name").show()

# Analyze table statistics
spark.sql("ANALYZE TABLE table_name COMPUTE STATISTICS")
```

## Common SQL Commands

```sql
-- Create Delta table
CREATE TABLE table_name (id INT, name STRING) USING DELTA;

-- Convert Parquet to Delta
CONVERT TO DELTA table_name;

-- Show table history
DESCRIBE HISTORY table_name;

-- Show table detail
DESCRIBE DETAIL table_name;

-- Optimize table
OPTIMIZE table_name ZORDER BY (col1, col2);

-- Vacuum old files
VACUUM table_name RETAIN 168 HOURS;

-- Time travel
SELECT * FROM table_name VERSION AS OF 0;
SELECT * FROM table_name TIMESTAMP AS OF '2023-01-01';
```

## Quick Reference Checklist

✅ **Setup**: Configure Spark with Delta extensions  
✅ **Write**: Use `.format("delta")` for all write operations  
✅ **Read**: Use time travel for historical data  
✅ **Merge**: Use `DeltaTable.merge()` for upserts  
✅ **Optimize**: Run `OPTIMIZE` and `VACUUM` regularly  
✅ **Schema**: Enable `mergeSchema` for schema evolution  
✅ **Monitor**: Check table history and details  
✅ **Stream**: Delta Lake supports streaming reads/writes  
✅ **Constraints**: Add data quality constraints  
✅ **Partition**: Use partitioning for large tables