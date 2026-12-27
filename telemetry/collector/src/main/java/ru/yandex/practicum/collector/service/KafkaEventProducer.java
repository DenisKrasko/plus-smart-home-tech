package ru.yandex.practicum.collector.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.serializer.AvroSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;

@Slf4j
@Component
public class KafkaEventProducer implements AutoCloseable {

	private final Producer<String, SpecificRecord> producer;

	public KafkaEventProducer(
			@Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {

		Properties properties = new Properties();
		properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
		properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, AvroSerializer.class.getName());
		properties.put(ProducerConfig.ACKS_CONFIG, "all");

		this.producer = new KafkaProducer<>(properties);
	}

	public void send(String topic, String key, Instant timestamp, SpecificRecord value) {
		long recordTimestamp = (timestamp != null ? timestamp : Instant.now()).toEpochMilli();

		ProducerRecord<String, SpecificRecord> record = new ProducerRecord<>(
				topic, null, recordTimestamp, key, value);

		producer.send(record, (metadata, exception) -> {
			if (exception != null) {
				log.error("Не удалось отправить событие в топик {}", topic, exception);
			} else {
				log.info("Событие отправлено в {} partition={} offset={}",
						topic, metadata.partition(), metadata.offset());
			}
		});
	}

	@Override
	public void close() {
		try {
			producer.flush();
		} finally {
			producer.close(Duration.ofSeconds(10));
		}
	}
}
