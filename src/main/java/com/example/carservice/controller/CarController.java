package com.example.carservice.controller;

import com.example.carservice.model.Car;
import com.example.carservice.repository.CarRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;


@RestController
@RequestMapping("/api/cars")
public class CarController {

    private final CarRepository carRepository;

    // Инструмент для работы с Redis (пишет и читает строки)
    private final StringRedisTemplate redisTemplate;

    // Инструмент для превращения Java-объектов в JSON и обратно
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final KafkaTemplate<String, String> kafkaTemplate;

    // Внедряем зависимости через конструктор
    public CarController(CarRepository carRepository,
                         StringRedisTemplate redisTemplate,
                         KafkaTemplate<String, String> kafkaTemplate) {
        this.carRepository = carRepository;
        this.redisTemplate = redisTemplate;
        this.kafkaTemplate = kafkaTemplate;
    }

    @GetMapping
    public List<Car> getAllCars() {
        return carRepository.findAll();
    }

    // Get by id кэширование
    @GetMapping("/{id}")
    public Car getCarById(@PathVariable String id) throws JsonProcessingException {
        // 1. Засекаем время начала
        long startTime = System.currentTimeMillis();

        String key = "car:" + id;
        String cachedCarJson = redisTemplate.opsForValue().get(key);

        if (cachedCarJson != null) {
            //1. найдено в кеше
            Car car = objectMapper.readValue(cachedCarJson, Car.class);

            long endTime = System.currentTimeMillis();
            System.out.println(">> FROM REDIS: " + (endTime - startTime) + " ms");

            return car;
        }

        // 2. База данных

        Car car = carRepository.findById(id).orElse(null);

        if (car != null) {
            String carJson = objectMapper.writeValueAsString(car);
            redisTemplate.opsForValue().set(key, carJson, 5, TimeUnit.MINUTES);
        }

        long endTime = System.currentTimeMillis();
        System.out.println(">> FROM MONGODB: " + (endTime - startTime) + " ms");

        return car;
    }

    // добавлние
    @PostMapping
    public Car addCar(@RequestBody Car car) throws JsonProcessingException {
        // 1. Ставим статус "Ожидание"
        car.setConfirmationStatus("Waiting for confirmation...");
        Car savedCar = carRepository.save(car);

        // 2. Готовим сообщение для Kafka
        // Создаем маленький объект-сообщение (можно использовать Map или класс)
        CarCreatedEvent event = new CarCreatedEvent();
        event.setCarId(savedCar.getId());
        event.setUserId(savedCar.getOwnerId()); // Этот ID должен прийти в JSON от клиента

        String message = objectMapper.writeValueAsString(event);

        // 3. Отправляем в тему "car_created"
        kafkaTemplate.send("car_created", message);
        System.out.println(">>> CAR SERVICE отправил: " + message);

        return savedCar;
    }



    // обновление
    @PutMapping("/{id}")
    public Car updateCar(@PathVariable String id, @RequestBody Car carDetails) {
        Optional<Car> carOptional = carRepository.findById(id);

        if (carOptional.isPresent()) {
            Car existingCar = carOptional.get();
            existingCar.setBrand(carDetails.getBrand());
            existingCar.setModel(carDetails.getModel());
            existingCar.setYear(carDetails.getYear());
            existingCar.setPrice(carDetails.getPrice());

            Car savedCar = carRepository.save(existingCar);

            // Очищаем кэш для этого ID (Invalidation)
            String key = "car:" + id;
            redisTemplate.delete(key);

            return savedCar;
        }
        return null;
    }

    // удаление
    // Тоже нужно чистить кэш
    @DeleteMapping("/{id}")
    public void deleteCar(@PathVariable String id) {
        carRepository.deleteById(id);

        // Удаляем из кэша
        String key = "car:" + id;
        redisTemplate.delete(key);
    }

    // Вспомогательный класс (добавь его внутрь контроллера или отдельно)
// Важно: поля должны совпадать с тем классом, что мы создали в UserService
    public static class CarCreatedEvent {
        public String carId;
        public String userId;
        // геттеры/сеттеры или public поля
        public void setCarId(String carId) { this.carId = carId; }
        public void setUserId(String userId) { this.userId = userId; }
        public String getCarId() { return carId; }
        public String getUserId() { return userId; }
    }

}

