package smartenergy.streaming;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;

public class EnergyStreamingApp {

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage : EnergyStreamingApp <brokers> <topic>");
            System.exit(1);
        }

        String brokers = args[0];
        String topic = args[1];

        SparkSession spark = SparkSession.builder()
                .appName("SmartEnergy-Streaming")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        Dataset<Row> kafkaDF = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", brokers)
                .option("subscribe", topic)
                .option("startingOffsets", "latest")
                .load();

        Dataset<Row> readingsDF = kafkaDF
                .selectExpr("CAST(value AS STRING) AS line")
                .withColumn("cols", functions.split(functions.col("line"), "\t"))
                .filter(functions.size(functions.col("cols")).equalTo(6))
                .select(
                        functions.col("cols").getItem(2).alias("region"),
                        functions.col("cols").getItem(3).cast("double").alias("conso_mw"),
                        functions.col("cols").getItem(4).cast("double").alias("ren_mw"),
                        functions.col("cols").getItem(5).alias("statut")
                );

        Dataset<Row> liveMonitor = readingsDF
                .groupBy("region")
                .agg(
                        functions.round(functions.avg("conso_mw"), 1).alias("moy_mw"),
                        functions.round(functions.max("conso_mw"), 1).alias("max_mw"),
                        functions.round(functions.avg("ren_mw"), 1).alias("ren_mw"),
                        functions.sum(
                                functions.when(functions.col("statut").equalTo("PIC"), 1).otherwise(0)
                        ).alias("nb_pics")
                )
                .orderBy(functions.desc("moy_mw"));

        StreamingQuery query = liveMonitor.writeStream()
                .outputMode("complete")
                .format("console")
                .trigger(Trigger.ProcessingTime("5 seconds"))
                .start();

        query.awaitTermination();
    }
}
