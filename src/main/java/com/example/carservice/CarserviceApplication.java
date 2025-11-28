package com.example.carservice;

import org.apache.kafka.clients.admin.NewTopic; // Импорт 1
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean; // Импорт 2
import org.springframework.kafka.config.TopicBuilder; // Импорт 3

@SpringBootApplication
public class CarserviceApplication {

	public static void main(String[] args) {
		SpringApplication.run(CarserviceApplication.class, args);
	}

	@Bean
	public NewTopic topic() {
		return TopicBuilder.name("car_created")
				.partitions(1)
				.replicas(1)
				.build();
	}
}
