from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json,when,col
from pyspark.sql.types import StructType,StructField,StringType,DoubleType
from dotenv import load_dotenv
import os
load_dotenv(override=True)

schema=StructType([
    StructField("machine_id",StringType(),True),
    StructField("timestamp",StringType(),True),
    StructField("vibration",DoubleType(),True),
    StructField("temperature",DoubleType(),True),
    StructField("strain",DoubleType(),True),
])

spark=SparkSession.builder \
    .appName("JCBDamageMonitor") \
        .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
      
connection= os.getenv("backend_endpoint")
ehConf = {
    "eventhubs.connectionString": spark.sparkContext._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(connection)
} 

raw_df=spark.readStream \
    .format("eventhubs") \
        .options(**ehConf) \
            .load()

string_df=raw_df.selectExpr("CAST(body AS STRING) as value")
parsed_df=string_df.select(from_json(col("value"),schema).alias("data")).select("data.*")

processed_df=parsed_df.withColumn("damage_flag",
    when(
        (col("vibration")>7.5) |
        (col("temperature")>100.0) |
        (col("strain")>300.0),
        1
    ).otherwise(0)
)

def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://172.19.32.1:5432/jcbdb") \
        .option("dbtable", "sensor_readings") \
        .option("user", "postgres") \
        .option("password", "postgres") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

query = processed_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .start()

query.awaitTermination()