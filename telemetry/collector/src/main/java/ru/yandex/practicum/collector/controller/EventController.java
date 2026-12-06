package ru.yandex.practicum.collector.controller;

import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.yandex.practicum.collector.model.HubEvent;
import ru.yandex.practicum.collector.model.SensorEvent;

@Slf4j
@RestController
@RequestMapping("/events")
public class EventController {

	@PostMapping("/sensors")
	public void collectSensorEvent(@Valid @RequestBody SensorEvent event) {
		log.info("Получено событие датчика: {}", event);
	}

	@PostMapping("/hubs")
	public void collectHubEvent(@Valid @RequestBody HubEvent event) {
		log.info("Получено событие хаба: {}", event);
	}
}
