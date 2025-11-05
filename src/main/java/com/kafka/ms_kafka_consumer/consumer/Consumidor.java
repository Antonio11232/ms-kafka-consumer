package com.kafka.ms_kafka_consumer.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileReader;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class Consumidor {

    private KafkaConsumer<String, String> kafkaConsumer;

    private Consumidor() {
        try {
            var conf = new Properties();
            conf.load(new FileReader("src/main/resources/consumer.properties"));
            this.kafkaConsumer = new KafkaConsumer<>(conf);

        } catch (IOException ioe) {
            LOG.error(ioe.getMessage());
        }
    }

    public void getMessages() {
        try {
            kafkaConsumer.subscribe(List.of(TOPICO));
            ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofSeconds(20));
            records.forEach(r -> LOG.info("offset: {}, partition: {}, key: {}, value: {}", r.offset(), r.partition(), r.key(), r.value()));
        } catch (KafkaException ke) {
            LOG.error(ke.getMessage());
        }
    }

    public void close() {
        this.kafkaConsumer.close();
    }

    public static Consumidor getInstance() {
        if (consumidor == null) {
            consumidor = new Consumidor();
        }
        return consumidor;
    }

    private static Consumidor consumidor;
    public static final String TOPICO = "ideas";
    public static final Logger LOG = LoggerFactory.getLogger(Consumidor.class);

}
