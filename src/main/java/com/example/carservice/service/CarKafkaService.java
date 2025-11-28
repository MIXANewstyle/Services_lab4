package com.example.carservice.service;

import com.example.carservice.model.Car;
import com.example.carservice.repository.CarRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class CarKafkaService {

    private final CarRepository carRepository;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public CarKafkaService(CarRepository carRepository) {
        this.carRepository = carRepository;
        System.out.println(">>> CarKafkaService: Я РОДИЛСЯ! Готов слушать Kafka.");
    }


    @KafkaListener(topics = "car_confirmed")
    public void listenConfirmation(String message) {
        try {
            System.out.println(">>> CAR SERVICE получил подтверждение: " + message);

            CarConfirmedEvent event = objectMapper.readValue(message, CarConfirmedEvent.class);

            // Находим машину и обновляем статус
            Optional<Car> carOpt = carRepository.findById(event.getCarId());
            if (carOpt.isPresent()) {
                Car car = carOpt.get();
                car.setConfirmationStatus("Confirmed at " + event.getConfirmationTime());
                carRepository.save(car);
                System.out.println(">>> Машина " + car.getId() + " подтверждена!");
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public static class CarConfirmedEvent {
        private String carId;
        private String confirmationTime;

        // Пустой конструктор (обязателен для JSON)
        public CarConfirmedEvent() {}

        // Геттеры и сеттеры
        public String getCarId() { return carId; }
        public void setCarId(String carId) { this.carId = carId; }

        public String getConfirmationTime() { return confirmationTime; }
        public void setConfirmationTime(String confirmationTime) { this.confirmationTime = confirmationTime; }
    }
}
