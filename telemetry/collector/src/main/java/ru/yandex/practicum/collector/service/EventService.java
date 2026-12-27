package ru.yandex.practicum.collector.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.config.KafkaTopics;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.model.HubEvent;
import ru.yandex.practicum.collector.model.SensorEvent;

@Slf4j
@Service
@RequiredArgsConstructor
public class EventService {

	private final KafkaEventProducer kafkaEventProducer;

	public void sendSensorEvent(SensorEvent event) {
		kafkaEventProducer.send(
				KafkaTopics.SENSORS,
				event.getHubId(),
				event.getTimestamp(),
				SensorEventMapper.toAvro(event));
	}

	public void sendHubEvent(HubEvent event) {
		kafkaEventProducer.send(
				KafkaTopics.HUBS,
				event.getHubId(),
				event.getTimestamp(),
				HubEventMapper.toAvro(event));
	}
}
