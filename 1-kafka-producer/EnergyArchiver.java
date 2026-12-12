import java.io.FileWriter;
import java.io.PrintWriter;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

public class EnergyArchiver {

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Usage : EnergyArchiver <topic> <fichier_sortie>");
            return;
        }

        String topicName = args[0];
        String outputFile = args[1];

        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "energy-archiver-group");
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "true");
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topicName));

        System.out.println("Archivage actif sur " + topicName + " -> " + outputFile);
        int count = 0;

        try (PrintWriter out = new PrintWriter(new FileWriter(outputFile, true))) {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> record : records) {
                    out.println(record.value());
                    count++;
                }
                if (!records.isEmpty()) {
                    out.flush();
                    System.out.println("Mesures archivees : " + count);
                }
            }
        } finally {
            consumer.close();
        }
    }
}
