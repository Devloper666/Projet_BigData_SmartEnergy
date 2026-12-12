import java.io.BufferedReader;
import java.io.FileReader;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

public class MeterProducer {

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Usage : MeterProducer <topic> <fichier_eco2mix>");
            return;
        }

        String topicName = args[0];
        String filePath = args[1];

        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("acks", "all");
        props.put("retries", 0);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        Producer<String, String> producer = new KafkaProducer<>(props);
        int count = 0;

        try (BufferedReader br = new BufferedReader(new FileReader(filePath))) {
            String line;
            while ((line = br.readLine()) != null) {
                String[] parts = line.split("\t");
                if (parts.length == 6) {
                    String region = parts[2];
                    producer.send(new ProducerRecord<>(topicName, region, line));
                    count++;

                    Thread.sleep(30);
                    if (count % 100 == 0) {
                        System.out.println(count + " relevés envoyés vers " + topicName + "...");
                    }
                }
            }
        } finally {
            producer.close();
        }

        System.out.println("Terminé : " + count + " relevés publiés.");
    }
}
