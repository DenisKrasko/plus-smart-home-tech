package ru.yandex.practicum.collector.controller;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.yandex.practicum.collector.model.HubEvent;
import ru.yandex.practicum.collector.model.SensorEvent;
import ru.yandex.practicum.collector.service.EventService;

@Slf4j
@RestController
@RequestMapping("/events")
@RequiredArgsConstructor
public class EventController {

	private final EventService eventService;

	@PostMapping("/sensors")
	public void collectSensorEvent(@Valid @RequestBody SensorEvent event) {
		eventService.sendSensorEvent(event);
	}

	@PostMapping("/hubs")
	public void collectHubEvent(@Valid @RequestBody HubEvent event) {
		eventService.sendHubEvent(event);
	}
}
