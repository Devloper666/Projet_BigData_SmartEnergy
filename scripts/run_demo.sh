#!/bin/bash

./start-hadoop.sh
./start-kafka-zookeeper.sh
start-hbase.sh
jps

hdfs dfs -mkdir -p /user/root/smartenergy/input
hdfs dfs -put -f /root/smartenergy/data/eco2mix_reel.txt /user/root/smartenergy/input/
hdfs dfs -ls /user/root/smartenergy/input

kafka-topics.sh --create --if-not-exists --topic energie-topic \
  --replication-factor 1 --partitions 3 --bootstrap-server localhost:9092
kafka-topics.sh --list --bootstrap-server localhost:9092

hdfs dfs -rm -r -f /user/root/smartenergy/output-batch
spark-submit --class smartenergy.batch.EnergyBatchApp \
  --master yarn --deploy-mode client \
  /root/smartenergy/2-spark-batch/target/energy-batch-1.0.jar \
  /user/root/smartenergy/input/eco2mix_reel.txt \
  /user/root/smartenergy/output-batch

cd /root/smartenergy/4-hbase-storage
java -cp "target/energy-hbase-1.0.jar:lib/*" smartenergy.hbase.HBaseEnergyLoader
