package ru.yandex.practicum.collector.mapper;

import ru.yandex.practicum.collector.model.ClimateSensorEvent;
import ru.yandex.practicum.collector.model.LightSensorEvent;
import ru.yandex.practicum.collector.model.MotionSensorEvent;
import ru.yandex.practicum.collector.model.SensorEvent;
import ru.yandex.practicum.collector.model.SwitchSensorEvent;
import ru.yandex.practicum.collector.model.TemperatureSensorEvent;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

public final class SensorEventMapper {

	private SensorEventMapper() {
	}

	public static SensorEventAvro toAvro(SensorEvent event) {
		Object payload = switch (event.getType()) {
			case CLIMATE_SENSOR_EVENT -> {
				ClimateSensorEvent climate = (ClimateSensorEvent) event;
				yield ClimateSensorAvro.newBuilder()
						.setTemperatureC(climate.getTemperatureC())
						.setHumidity(climate.getHumidity())
						.setCo2Level(climate.getCo2Level())
						.build();
			}
			case LIGHT_SENSOR_EVENT -> {
				LightSensorEvent light = (LightSensorEvent) event;
				yield LightSensorAvro.newBuilder()
						.setLinkQuality(light.getLinkQuality())
						.setLuminosity(light.getLuminosity())
						.build();
			}
			case MOTION_SENSOR_EVENT -> {
				MotionSensorEvent motion = (MotionSensorEvent) event;
				yield MotionSensorAvro.newBuilder()
						.setLinkQuality(motion.getLinkQuality())
						.setMotion(motion.isMotion())
						.setVoltage(motion.getVoltage())
						.build();
			}
			case SWITCH_SENSOR_EVENT -> {
				SwitchSensorEvent switchEvent = (SwitchSensorEvent) event;
				yield SwitchSensorAvro.newBuilder()
						.setState(switchEvent.isState())
						.build();
			}
			case TEMPERATURE_SENSOR_EVENT -> {
				TemperatureSensorEvent temperature = (TemperatureSensorEvent) event;
				yield TemperatureSensorAvro.newBuilder()
						.setId(temperature.getId())
						.setHubId(temperature.getHubId())
						.setTimestamp(temperature.getTimestamp())
						.setTemperatureC(temperature.getTemperatureC())
						.setTemperatureF(temperature.getTemperatureF())
						.build();
			}
		};

		return SensorEventAvro.newBuilder()
				.setId(event.getId())
				.setHubId(event.getHubId())
				.setTimestamp(event.getTimestamp())
				.setPayload(payload)
				.build();
	}
}
