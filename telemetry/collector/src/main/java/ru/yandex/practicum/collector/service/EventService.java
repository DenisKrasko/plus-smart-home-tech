package ru.yandex.practicum.collector.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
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

	private final Producer<String, SpecificRecord> kafkaProducer;

	public void sendSensorEvent(SensorEvent event) {
		send(KafkaTopics.SENSORS, event.getHubId(), SensorEventMapper.toAvro(event));
	}

	public void sendHubEvent(HubEvent event) {
		send(KafkaTopics.HUBS, event.getHubId(), HubEventMapper.toAvro(event));
	}

	private void send(String topic, String key, SpecificRecord value) {
		ProducerRecord<String, SpecificRecord> record = new ProducerRecord<>(topic, key, value);

		kafkaProducer.send(record, (metadata, exception) -> {
			if (exception != null) {
				log.error("не удалось отправить событие в топик {}", topic, exception);
			} else {
				log.info("событие отправлено в {} partition={} offset={}",
						topic, metadata.partition(), metadata.offset());
			}
		});
	}
}
