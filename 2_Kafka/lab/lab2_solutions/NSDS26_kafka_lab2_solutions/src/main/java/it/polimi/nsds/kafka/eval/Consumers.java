package it.polimi.nsds.kafka.eval;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;

// Group number:
// Group members:

// Is it possible to have more than one partition for topics "sensors1" and "sensors2"?

// Is there any relation between the number of partitions in "sensors1" and "sensors2"?

// Is it possible to have more than one instance of Merger?
// If so, what is the relation between their group id?

// Is it possible to have more than one partition for topic "merged"?

// Is it possible to have more than one instance of Validator?
// If so, what is the relation between their group id?

public class Consumers {
    public static void main(String[] args) {
        String serverAddr = "localhost:9092";
        int stage = Integer.parseInt(args[0]);
        String groupId = args[1];
        int trasactionalId = 0;
        if (args.length > 2) {
            trasactionalId = Integer.parseInt(args[2]);
        }
        switch (stage) {
            case 1:
                new Merger(serverAddr, groupId).execute();
                break;
            case 2:
                new Validator(serverAddr, groupId, trasactionalId).execute();
                break;
            default:
                System.err.println("Wrong stage");
        }
    }

    private static class Merger {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String inTopic1 = "sensors1";
        private static final String inTopic2 = "sensors2";
        private static final List<String> inputTopics = List.of(inTopic1, inTopic2);
        private static final String outputTopic = "merged";

        public Merger(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);

            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());
            // The consumer does not commit automatically, but manually after publishing
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(false));

            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(inputTopics);

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());

            final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);

            final Map<String, Integer> lastValueByKey1 = new HashMap<>();
            final Map<String, Integer> lastValueByKey2 = new HashMap<>();
            while (true) {
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                for (final ConsumerRecord<String, Integer> record : records) {
                    String topic = record.topic();
                    String key = record.key();
                    int value = record.value();
                    System.out.println("Received: <" + topic + ", " + key + ", " + value + ">");
                    if (topic.equals(inTopic1)) {
                        lastValueByKey1.put(key, value);
                        int sum = value + lastValueByKey2.getOrDefault(key, 0);
                        producer.send(new ProducerRecord<>(outputTopic, key, sum));
                    } else if (record.topic().equals(inTopic2)) {
                        lastValueByKey2.put(key, value);
                        int sum = value + lastValueByKey1.getOrDefault(key, 0);
                        producer.send(new ProducerRecord<>(outputTopic, key, sum));
                    }
                }

                // We wait for an acknowledgement for the sent records and only then we commit the offsets
                // This guarantees that messages are sent before the offsets (at least once semantics)
                producer.flush();
                consumer.commitSync();
            }
        }
    }

    private static class Validator {
        private final String serverAddr;
        private final String consumerGroupId;
        private final String transactionalId;

        private static final String inputTopic = "merged";
        private static final String outputTopic1 = "output1";
        private static final String outputTopic2 = "output2";

        public Validator(String serverAddr, String consumerGroupId, int tId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
            this.transactionalId = "transactional" + tId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);

            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());
            // The consumer does not commit automatically, but within the producer transaction
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(false));

            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Collections.singletonList(inputTopic));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());
            producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
            producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, String.valueOf(true));

            final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);
            producer.initTransactions();

            while (true) {
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                producer.beginTransaction();
                for (final ConsumerRecord<String, Integer> record : records) {
                    System.out.println("Received record: <" + record.key() + " - " + record.value() + ">");
                    producer.send(new ProducerRecord<>(outputTopic1, record.key(), record.value()));
                    producer.send(new ProducerRecord<>(outputTopic2, record.key(), record.value()));
                }

                // The producer manually commits the offsets for the consumer within the transaction
                final Map<TopicPartition, OffsetAndMetadata> map = new HashMap<>();
                for (final TopicPartition partition : records.partitions()) {
                    final List<ConsumerRecord<String, Integer>> partitionRecords = records.records(partition);
                    final long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
                    map.put(partition, new OffsetAndMetadata(lastOffset + 1));
                }

                producer.sendOffsetsToTransaction(map, consumer.groupMetadata());
                producer.commitTransaction();
            }
        }
    }
}