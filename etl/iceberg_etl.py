import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import boto3
import logging
from datetime import datetime

# Initialize contexts
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
job = Job(glueContext)
logger = glueContext.get_logger()
logger.info("Starting Aurora MySQL to Iceberg ETL")

args = getResolvedOptions(sys.argv, [])
job.init(args['JOB_NAME'] if 'JOB_NAME' in args else 'aurora-iceberg-etl', args)

# Configuration
sts = boto3.client("sts")
account_id = sts.get_caller_identity()["Account"]
region = boto3.Session().region_name
workshop_bucket = f"workshop-data-{account_id}-{region}"

CONNECTION_NAME = 'aurora-mysql-connection'
DATABASE_NAME = 'iceberg_db'
S3_OUTPUT_PATH = f's3://{workshop_bucket}/output/iceberg_lake/'
ICEBERG_CATALOG = 'glue_catalog'

print(f"Connection: {CONNECTION_NAME}")
print(f"Database: {DATABASE_NAME}")
print(f"S3 Output: {S3_OUTPUT_PATH}")

spark = SparkSession.builder \
    .config(f"spark.sql.catalog.{ICEBERG_CATALOG}", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.defaultCatalog", ICEBERG_CATALOG) \
    .config("spark.sql.catalog.glue_catalog.default-namespace", "ice") \
    .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.warehouse", S3_OUTPUT_PATH) \
    .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog") \
    .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .getOrCreate()

# ── EXTRACT helpers ──────────────────────────────────────────────────────────

def get_mysql_tables(connection_name):
    mysql_df = glueContext.create_dynamic_frame.from_options(
        connection_type="mysql",
        connection_options={
            "useConnectionProperties": "true",
            "dbtable": "information_schema.tables",
            "connectionName": connection_name,
            "sampleQuery": "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'"
        }
    )
    return [row[0] for row in mysql_df.toDF().collect()]

def read_mysql_table(connection_name, table_name):
    dynamic_frame = glueContext.create_dynamic_frame.from_options(
        connection_type="mysql",
        connection_options={
            "useConnectionProperties": "true",
            "connectionName": connection_name,
            "dbtable": table_name
        },
        transformation_ctx=f"read_{table_name}"
    )
    df = dynamic_frame.toDF()
    return dynamic_frame, df

def get_primary_key(connection_name, table_name, df):
    try:
        pk_query = f"""
        SELECT k.column_name
        FROM information_schema.table_constraints t
        JOIN information_schema.key_column_usage k
        USING(constraint_name,table_schema,table_name)
        WHERE t.constraint_type='PRIMARY KEY'
        AND t.table_schema=DATABASE()
        AND t.table_name='{table_name}'
        ORDER BY k.ordinal_position
        """
        pk_df = glueContext.create_dynamic_frame.from_options(
            connection_type="mysql",
            connection_options={
                "useConnectionProperties": "true",
                "connectionName": connection_name,
                "query": pk_query
            }
        )
        pk_columns = [row[0] for row in pk_df.toDF().collect()]
        if pk_columns:
            return pk_columns[0]
    except Exception as e:
        logger.error(f"Error getting primary key: {str(e)}")

    for candidate in [f"{table_name}_id", "id", "pk", f"{table_name.rstrip('s')}_id"]:
        if candidate in df.columns:
            return candidate
    return df.columns[0]

def table_exists_in_glue(database_name, table_name):
    try:
        boto3.client('glue').get_table(DatabaseName=database_name, Name=table_name)
        return True
    except boto3.client('glue').exceptions.EntityNotFoundException:
        return False
    except Exception:
        try:
            return spark.catalog.tableExists(f"glue_catalog.{database_name}.{table_name}")
        except:
            return False

# ── TRANSFORM helpers ────────────────────────────────────────────────────────

def create_iceberg_table(database_name, table_name, df, s3_path):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database_name}")
    if table_exists_in_glue(database_name, table_name):
        print(f"Table {database_name}.{table_name} already exists")
        return False
    if "last_updated" not in df.columns:
        df = df.withColumn("last_updated", current_timestamp())
    df.writeTo(f"{ICEBERG_CATALOG}.{database_name}.{table_name}").create()
    print(f"Created Iceberg table: {database_name}.{table_name}")
    return True

def detect_schema_changes(database_name, table_name, source_df):
    try:
        response = boto3.client('glue').get_table(DatabaseName=database_name, Name=table_name)
        target_columns = {c['Name'] for c in response['Table']['StorageDescriptor']['Columns']}
        source_columns = set(source_df.columns)
        return len(source_columns - target_columns) > 0 or len(target_columns - source_columns) > 0, \
               list(source_columns - target_columns), list(target_columns - source_columns)
    except Exception:
        return False, [], []

def auto_alter_table(database_name, table_name, new_columns, source_df):
    if not new_columns:
        return
    col_defs = [f"{c} {source_df.schema[c].dataType.simpleString()}" for c in new_columns]
    spark.sql(f"ALTER TABLE {database_name}.{table_name} ADD COLUMNS ({', '.join(col_defs)})")
    print(f"Added columns: {new_columns}")

# ── LOAD helpers ─────────────────────────────────────────────────────────────

def detect_deletes(database_name, table_name, source_df, primary_key):
    try:
        target_keys = {row[0] for row in spark.sql(f"SELECT {primary_key} FROM {database_name}.{table_name}").collect()}
        source_keys = {row[primary_key] for row in source_df.select(primary_key).collect()}
        deleted = list(target_keys - source_keys)
        return len(deleted) > 0, len(deleted), deleted
    except Exception:
        return False, 0, []

def delete_missing_rows(database_name, table_name, primary_key, deleted_keys):
    if not deleted_keys:
        return 0
    if isinstance(deleted_keys[0], str):
        keys_str = ", ".join([f"'{k}'" for k in deleted_keys])
    else:
        keys_str = ", ".join([str(k) for k in deleted_keys])
    spark.sql(f"DELETE FROM {database_name}.{table_name} WHERE {primary_key} IN ({keys_str})")
    return len(deleted_keys)

def merge_into_iceberg(database_name, table_name, source_df, primary_key, handle_deletes=True):
    if "last_updated" not in source_df.columns:
        source_df = source_df.withColumn("last_updated", current_timestamp())
    temp_view = f"temp_{table_name}_source"
    source_df.createOrReplaceTempView(temp_view)
    columns = source_df.columns
    update_set = ", ".join([f"target.{c} = source.{c}" for c in columns if c != primary_key])
    insert_cols = ", ".join(columns)
    insert_vals = ", ".join([f"source.{c}" for c in columns])
    spark.sql(f"""
        MERGE INTO {database_name}.{table_name} AS target
        USING {temp_view} AS source
        ON target.{primary_key} = source.{primary_key}
        WHEN MATCHED THEN UPDATE SET {update_set}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
    """)
    deleted_count = 0
    if handle_deletes:
        has_deletes, _, deleted_keys = detect_deletes(database_name, table_name, source_df, primary_key)
        if has_deletes:
            deleted_count = delete_missing_rows(database_name, table_name, primary_key, deleted_keys)
    return True, deleted_count

# ── ORCHESTRATION ─────────────────────────────────────────────────────────────

def determine_operation(database_name, table_name, source_df):
    if not table_exists_in_glue(database_name, table_name):
        return "create"
    has_changes, new_columns, _ = detect_schema_changes(database_name, table_name, source_df)
    if has_changes and new_columns:
        return "alter_and_merge"
    return "merge"

def process_table(connection_name, database_name, table_name, s3_path):
    print(f"\n{'='*50}\nProcessing: {table_name}\n{'='*50}")
    try:
        _, source_df = read_mysql_table(connection_name, table_name)
        if source_df.count() == 0:
            print(f"Table {table_name} is empty, skipping")
            return True, "skip", 0
        primary_key = get_primary_key(connection_name, table_name, source_df)
        print(f"Primary key: {primary_key}")
        operation = determine_operation(database_name, table_name, source_df)
        print(f"Operation: {operation}")
        deleted_count = 0
        if operation == "create":
            create_iceberg_table(database_name, table_name, source_df, s3_path)
        elif operation == "alter_and_merge":
            _, new_columns, _ = detect_schema_changes(database_name, table_name, source_df)
            auto_alter_table(database_name, table_name, new_columns, source_df)
            _, deleted_count = merge_into_iceberg(database_name, table_name, source_df, primary_key)
        elif operation == "merge":
            _, deleted_count = merge_into_iceberg(database_name, table_name, source_df, primary_key)
        print(f"✅ {table_name} done - op={operation}, deletes={deleted_count}")
        return True, operation, deleted_count
    except Exception as e:
        print(f"❌ Error processing {table_name}: {str(e)}")
        return False, "error", 0

# ── MAIN ──────────────────────────────────────────────────────────────────────

print(f"\n🚀 Starting ETL Pipeline at {datetime.now()}")

tables = get_mysql_tables(CONNECTION_NAME)
print(f"Found {len(tables)} tables: {tables}")

success_count = failure_count = total_deletes = 0
ops = {'create': 0, 'merge': 0, 'alter_and_merge': 0, 'skip': 0, 'error': 0}

for i, table_name in enumerate(tables, 1):
    print(f"\n[{i}/{len(tables)}] {table_name}")
    success, operation, deleted_count = process_table(CONNECTION_NAME, DATABASE_NAME, table_name, S3_OUTPUT_PATH)
    if success:
        success_count += 1
        ops[operation] = ops.get(operation, 0) + 1
        total_deletes += deleted_count
    else:
        failure_count += 1

print(f"\n{'='*50}")
print(f"✅ Success: {success_count} | ❌ Failed: {failure_count} | 🗑️ Deletes: {total_deletes}")
for op, count in ops.items():
    if count > 0:
        print(f"   {op.upper()}: {count}")

# Validate
print("\n🔍 Verifying row counts...")
total_rows = 0
for table_name in tables:
    full_name = f"{ICEBERG_CATALOG}.{DATABASE_NAME}.{table_name}"
    try:
        count = spark.sql(f"SELECT COUNT(*) as cnt FROM {full_name}").collect()[0]['cnt']
        total_rows += count
        print(f"  {table_name}: {count:,} rows ✅")
    except Exception as e:
        print(f"  {table_name}: ERROR - {e}")

print(f"\nTotal rows in Iceberg: {total_rows:,}")
print(f"Data location: {S3_OUTPUT_PATH}")

job.commit()
print("\n✅ ETL complete")
