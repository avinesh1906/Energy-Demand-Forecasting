import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_json, struct
from pyspark.sql.types import StructType, StructField, DoubleType, StringType, IntegerType
import tensorflow as tf
from hdfs import InsecureClient
import os

# Local path
local_model_path = r"C:\Users\Administrator\Documents\MSc Aritificial Intelligence\Semester 2\Big Data Analytics\Coursework\local_models\energy_lstm_leakfree_v1.keras"
local_dir = os.path.dirname(local_model_path)
os.makedirs(local_dir, exist_ok=True)

client = InsecureClient('http://code-lyoko:9870', user='avinesh')
client.download('/coursework/energy_prediction/models/energy_lstm_leakfree_v1.keras', local_model_path, overwrite=True)

lstm_model = tf.keras.models.load_model(local_model_path)
print("LSTM model loaded successfully!")

os.environ['SPARK_LOCAL_DIRS'] = r"C:\spark_tmp"

spark = SparkSession.builder.appName("EnergyLSTMStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Schema for incoming Kafka data
schema = StructType([
    StructField("ts", StringType()),
    StructField("lag_1", DoubleType()),
    StructField("lag_60", DoubleType()),
    StructField("roll_mean_60m", DoubleType()),
    StructField("roll_std_60m", DoubleType()),
    StructField("hour_sin", DoubleType()),
    StructField("hour_cos", DoubleType()),
    StructField("dow", IntegerType())
])

# Read Kafka stream
raw_stream = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "energy_raw") \
    .option("startingOffsets", "latest") \
    .load()

parsed_stream = raw_stream.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

def predict_lstm(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    pdf = batch_df.toPandas()
    X = pdf[['lag_1','lag_60','roll_mean_60m','roll_std_60m','hour_sin','hour_cos','dow']].values
    y_pred = lstm_model.predict(X)
    pdf['predicted_active_power'] = y_pred.flatten()

    out_schema = StructType([
        StructField("ts", StringType()),
        StructField("lag_1", DoubleType()),
        StructField("lag_60", DoubleType()),
        StructField("roll_mean_60m", DoubleType()),
        StructField("roll_std_60m", DoubleType()),
        StructField("hour_sin", DoubleType()),
        StructField("hour_cos", DoubleType()),
        StructField("dow", IntegerType()),
        StructField("predicted_active_power", DoubleType())
    ])

    sdf = spark.createDataFrame(pdf, schema=out_schema)

    sdf.select(to_json(struct(
        col("ts"),
        col("lag_1"),
        col("lag_60"),
        col("predicted_active_power")
    )).alias("value")).write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("topic", "energy_predictions") \
        .save()

query = parsed_stream.writeStream.foreachBatch(predict_lstm).start()
query.awaitTermination()
