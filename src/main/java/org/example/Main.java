package org.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class Main {
    public static void main(String[] args) {
        //Consider kafka broker on localhost:9092
        String bootStrapServers = "localhost:9092";
        String topic = "test-topic";

        //Producer Config
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootStrapServers);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        //Producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        //Create Producer Record
        ProducerRecord<String, String> record = new ProducerRecord<>(topic,"Hello Kafka!");

        //Sending message with a fallback asynchronously
        producer.send(record,(metadata, exception) ->{
            if (exception == null) {
                System.out.printf("Records sent successfully: Topic name -> %s, partition -> %d, offset=%d%n",
                        metadata.topic(), metadata.partition(), metadata.offset());
            } else {
                System.err.println("Exception while sending message: " + exception.getMessage());
                //Reties
                //Alerts
                //fallbacks
            }
        });

        //blocks main till all callbacks received
        producer.flush();

        //closes the connection to Kafka Broker
        producer.close();
    }
}