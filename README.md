# Real-Time Energy Consumption Forecasting Start up
## Start Services
### Start Zookeeper
```pgsql
cd C:\kafka\kafka_2.13-3.7.0
bin\windows\zookeeper-server-start.bat config\zookeeper.properties
```
### Start Kafka Broker
```pgsql
cd C:\kafka\kafka_2.13-3.7.0
.\bin\windows\kafka-server-start.bat .\config\server.properties
```
### Create Kafka Topics (if not yet created)
```pgsql
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic energy_raw
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic energy_predictions
```

### Start HDFS 
```pgsql
start-dfs.cmd
start-yarn.cmd
```


### disbale safe mode if activate
```pgsql
    hdfs dfsadmin -safemode leave
```

### Run Spark Streaming Prediction Service
```pgsql
cd C:\spark\spark-3.2.4-bin-hadoop3.2

bin\spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 --conf spark.pyspark.python="python" "C:\Users\Administrator\Documents\MSc Aritificial Intelligence\Semester 2\Big Data Analytics\Coursework\code\energy_forecast_stream.py"
```


### Sending Test Messages to Kafka (producer)
```pgsql
cd C:\kafka\kafka_2.13-3.7.0

bin\windows\kafka-console-producer.bat --broker-list localhost:9092 --topic energy_raw
```
```json
{"ts":"2027-01-26 12:00:00","lag_1":1.25,"lag_60":1.12, "roll_mean_60m":1.21,"roll_std_60m":0.10, "hour_sin":0.5,"hour_cos":-0.87,"dow":3}
```

### Viewing Predictions (Consumer)
```pgsql
cd C:\kafka\kafka_2.13-3.7.0

bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic energy_predictions --from-beginning

```