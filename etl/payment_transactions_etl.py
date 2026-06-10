import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql import functions as F
from datetime import datetime, timedelta
import boto3

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
logger = glueContext.get_logger()

if "--JOB_NAME" not in sys.argv:
    sys.argv += ["--JOB_NAME", "Payment-Transactions-ETL"]

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Configuration
sts = boto3.client("sts")
account_id = sts.get_caller_identity()["Account"]
region = boto3.Session().region_name

S3_INPUT_PATH = f"s3://workshop-data-{account_id}-{region}/raw/payment_transactions/"
S3_OUTPUT_PATH = f"s3://workshop-data-{account_id}-{region}/output/payment_transactions_lake/"
LOOKBACK_PERIOD_DAYS = 5

print(f"Input: {S3_INPUT_PATH}")
print(f"Output: {S3_OUTPUT_PATH}")

# Build S3 paths for lookback period
now = datetime.utcnow()
current_date = now.date() + timedelta(days=1)
from_date = current_date - timedelta(days=LOOKBACK_PERIOD_DAYS)
bucket_paths = []

while from_date <= current_date:
    path = f"{S3_INPUT_PATH}year={from_date.year}/month={str(from_date.month).zfill(2)}/day={str(from_date.day).zfill(2)}/"
    bucket_paths.append(path)
    from_date += timedelta(days=1)

print(f"Scanning {len(bucket_paths)} date partitions")

# EXTRACT
datasource = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": bucket_paths, "recurse": True, "groupFiles": "inPartition"},
    format="json",
    transformation_ctx="datasource0"
)

if datasource.count() == 0:
    print("No new data to process")
    job.commit()
    sys.exit(0)

print(f"Read {datasource.count()} records")
df = datasource.toDF()

# TRANSFORM
enriched_df = df \
    .withColumn("transaction_ts", F.to_timestamp("transaction_timestamp", "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("transaction_date", F.to_date(F.col("transaction_ts"))) \
    .withColumn("processing_time", F.current_timestamp()) \
    .withColumn("year", F.year(F.col("transaction_ts"))) \
    .withColumn("month", F.month(F.col("transaction_ts"))) \
    .withColumn("day", F.dayofmonth(F.col("transaction_ts"))) \
    .withColumn("hour", F.hour(F.col("transaction_ts"))) \
    .drop("transaction_timestamp") \
    .withColumnRenamed("transaction_ts", "transaction_timestamp")

# LOAD
final_dyf = DynamicFrame.fromDF(enriched_df, glueContext, "final_data")
final_dyf = DropNullFields.apply(frame=final_dyf, transformation_ctx="dropnullfields")

print(f"Writing {final_dyf.count()} records to Parquet...")

glueContext.write_dynamic_frame.from_options(
    frame=final_dyf,
    connection_type="s3",
    connection_options={"path": S3_OUTPUT_PATH, "partitionKeys": ["year", "month"]},
    format="parquet",
    transformation_ctx="s3sink"
)

print("Data written to S3")

# Trigger crawler
glue_client = boto3.client('glue')
try:
    glue_client.start_crawler(Name='parquet_lake_crawler')
    print("Started parquet_lake_crawler")
except glue_client.exceptions.CrawlerRunningException:
    print("Crawler already running")

job.commit()
print("ETL complete")
