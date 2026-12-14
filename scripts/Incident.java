// Test fixture only. The harness supplies the port of its own loopback broker.
import java.io.*;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

public class Incident {
    static void checkpoint(String name) throws IOException {
        System.out.println(name);
        if (System.in.read() != '\n') throw new EOFException();
    }

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", "127.0.0.1:" + Integer.parseInt(args[0]));
        try (Admin admin = Admin.create(props)) {
            admin.createTopics(List.of(new NewTopic("orders", 8, (short)1))).all().get();
            try (var producer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {
                props.put("group.id", "order-worker");
                props.put("enable.auto.commit", "false");
                try (var consumer = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer())) {
                    Map<TopicPartition, OffsetAndMetadata> positions = new HashMap<>();
                    for (int i = 0; i < 8; i++)
                        positions.put(new TopicPartition("orders", i), new OffsetAndMetadata(0));
                    consumer.assign(positions.keySet());
                    positions.keySet().forEach(p -> consumer.seek(p, 0));
                    consumer.commitSync(positions);
                    checkpoint("baseline");
                    for (int i = 0; i < 8; i++)
                        for (int j = 0; j < (i == 7 ? 100 : 10); j++)
                            producer.send(new ProducerRecord<>("orders", i, "sample", "synthetic"));
                    producer.flush();
                    var slow = new TopicPartition("orders", 7);
                    consumer.pause(Set.of(slow));
                    int read = 0;
                    while (read < 70) read += consumer.poll(Duration.ofMillis(500)).count();
                    consumer.commitSync();
                    checkpoint("stalled");
                    consumer.resume(Set.of(slow));
                    while (read < 170) read += consumer.poll(Duration.ofMillis(500)).count();
                    consumer.commitSync();
                    checkpoint("drained");
                }
            }
            admin.createPartitions(Map.of("orders", NewPartitions.increaseTo(9))).all().get();
            checkpoint("uncommitted");
        }
    }
}
