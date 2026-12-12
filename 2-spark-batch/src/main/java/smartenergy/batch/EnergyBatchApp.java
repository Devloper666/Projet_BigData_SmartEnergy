package smartenergy.batch;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

public class EnergyBatchApp {

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage : EnergyBatchApp <chemin_entree_HDFS> <dossier_sortie_HDFS>");
            System.exit(1);
        }

        String inputPath = args[0];
        String outputDir = args[1];

        SparkConf conf = new SparkConf().setAppName("SmartEnergy-Batch");
        JavaSparkContext sc = new JavaSparkContext(conf);

        JavaRDD<String[]> rows = sc.textFile(inputPath)
                .map(line -> line.split("\t"))
                .filter(cols -> cols.length == 6)
                .cache();

        JavaPairRDD<String, Double> moyConsoParRegion = rows
                .mapToPair(c -> new Tuple2<>(c[2], new Tuple2<>(Double.parseDouble(c[3]), 1)))
                .reduceByKey((a, b) -> new Tuple2<>(a._1() + b._1(), a._2() + b._2()))
                .mapValues(v -> Math.round((v._1() / v._2()) * 10.0) / 10.0);

        JavaPairRDD<String, Double> moyRenParRegion = rows
                .mapToPair(c -> new Tuple2<>(c[2], new Tuple2<>(Double.parseDouble(c[4]), 1)))
                .reduceByKey((a, b) -> new Tuple2<>(a._1() + b._1(), a._2() + b._2()))
                .mapValues(v -> Math.round((v._1() / v._2()) * 10.0) / 10.0);

        JavaPairRDD<String, Integer> picsParRegion = rows
                .filter(c -> "PIC".equals(c[5]))
                .mapToPair(c -> new Tuple2<>(c[2], 1))
                .reduceByKey(Integer::sum);

        moyConsoParRegion.saveAsTextFile(outputDir + "/conso_moyenne");
        moyRenParRegion.saveAsTextFile(outputDir + "/renouvelable");
        picsParRegion.saveAsTextFile(outputDir + "/pics");

        System.out.println("=== CONSOMMATION MOYENNE PAR REGION (MW) ===");
        moyConsoParRegion.collect().forEach(t ->
                System.out.printf("  %-28s : %.1f MW%n", t._1(), t._2()));

        System.out.println("=== RENOUVELABLE MOYEN PAR REGION (MW) ===");
        moyRenParRegion.collect().forEach(t ->
                System.out.printf("  %-28s : %.1f MW%n", t._1(), t._2()));

        System.out.println("=== PICS DE CHARGE (>= 5500 MW) ===");
        picsParRegion.collect().forEach(t ->
                System.out.printf("  %-28s : %d pics%n", t._1(), t._2()));

        sc.close();
    }
}
