from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_date, from_unixtime
from pyspark.sql.types import StructType, StructField, StringType, LongType

spark = SparkSession.builder.appName("kafka-to-parquet").getOrCreate()

schema = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("ts", LongType(), True),
        StructField("payload", StringType(), True),
    ]
)

kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "events")
    .option("startingOffsets", "latest")
    .load()
)

parsed = (
    kafka_df.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), schema).alias("e"))
    .select("e.*")
)

# Partition dt à partir du timestamp UNIX (ts)
with_dt = parsed.withColumn("dt", to_date(from_unixtime(col("ts"))))

query = (
    with_dt.writeStream.format("parquet")
    .option("path", "/data/lake/events")
    .option("checkpointLocation", "/data/lake/_checkpoints/events")
    .partitionBy("dt")
    .outputMode("append")
    .start()
)

query.awaitTermination()
