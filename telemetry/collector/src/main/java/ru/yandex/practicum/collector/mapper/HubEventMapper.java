package ru.yandex.practicum.collector.mapper;

import ru.yandex.practicum.collector.model.DeviceAddedEvent;
import ru.yandex.practicum.collector.model.DeviceRemovedEvent;
import ru.yandex.practicum.collector.model.HubEvent;
import ru.yandex.practicum.collector.model.ScenarioAddedEvent;
import ru.yandex.practicum.collector.model.ScenarioRemovedEvent;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.util.List;

public final class HubEventMapper {

	private HubEventMapper() {
	}

	public static HubEventAvro toAvro(HubEvent event) {
		Object payload = switch (event.getType()) {
			case DEVICE_ADDED -> {
				DeviceAddedEvent added = (DeviceAddedEvent) event;
				yield DeviceAddedEventAvro.newBuilder()
						.setId(added.getId())
						.setType(DeviceTypeAvro.valueOf(added.getDeviceType().name()))
						.build();
			}
			case DEVICE_REMOVED -> {
				DeviceRemovedEvent removed = (DeviceRemovedEvent) event;
				yield DeviceRemovedEventAvro.newBuilder()
						.setId(removed.getId())
						.build();
			}
			case SCENARIO_ADDED -> {
				ScenarioAddedEvent added = (ScenarioAddedEvent) event;

				List<ScenarioConditionAvro> conditions = added.getConditions().stream()
						.map(condition -> ScenarioConditionAvro.newBuilder()
								.setSensorId(condition.getSensorId())
								.setType(ConditionTypeAvro.valueOf(condition.getType().name()))
								.setOperation(ConditionOperationAvro.valueOf(condition.getOperation().name()))
								.setValue(condition.getValue())
								.build())
						.toList();

				List<DeviceActionAvro> actions = added.getActions().stream()
						.map(action -> DeviceActionAvro.newBuilder()
								.setSensorId(action.getSensorId())
								.setType(ActionTypeAvro.valueOf(action.getType().name()))
								.setValue(action.getValue())
								.build())
						.toList();

				yield ScenarioAddedEventAvro.newBuilder()
						.setName(added.getName())
						.setConditions(conditions)
						.setActions(actions)
						.build();
			}
			case SCENARIO_REMOVED -> {
				ScenarioRemovedEvent removed = (ScenarioRemovedEvent) event;
				yield ScenarioRemovedEventAvro.newBuilder()
						.setName(removed.getName())
						.build();
			}
		};

		return HubEventAvro.newBuilder()
				.setHubId(event.getHubId())
				.setTimestamp(event.getTimestamp())
				.setPayload(payload)
				.build();
	}
}
