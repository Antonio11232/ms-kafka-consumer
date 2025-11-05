package com.kafka.ms_kafka_consumer;

import com.kafka.ms_kafka_consumer.consumer.Consumidor;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class MsKafkaConsumerApplication implements CommandLineRunner {

	public static void main(String[] args) {
		SpringApplication.run(MsKafkaConsumerApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		var consumidor = Consumidor.getInstance();
		consumidor.getMessages();
	}
}
