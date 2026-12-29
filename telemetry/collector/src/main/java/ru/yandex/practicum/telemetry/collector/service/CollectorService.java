package ru.yandex.practicum.telemetry.collector.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.telemetry.collector.mapper.EventMapper;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;

@Slf4j
@Service
public class CollectorService {

    private final KafkaTemplate<String, SpecificRecord> kafkaTemplate;
    private final EventMapper eventMapper;
    private final String sensorsTopic;
    private final String hubsTopic;

    public CollectorService(
            KafkaTemplate<String, SpecificRecord> kafkaTemplate,
            EventMapper eventMapper,
            @Value("${telemetry.topics.sensors:telemetry.sensors.v1}") String sensorsTopic,
            @Value("${telemetry.topics.hubs:telemetry.hubs.v1}") String hubsTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.eventMapper = eventMapper;
        this.sensorsTopic = sensorsTopic;
        this.hubsTopic = hubsTopic;
    }

    public void collectSensorEvent(SensorEvent event) {
        SensorEventAvro avroEvent = eventMapper.toSensorEventAvro(event);
        send(sensorsTopic, avroEvent.getHubId(), avroEvent);
    }

    public void collectHubEvent(HubEvent event) {
        HubEventAvro avroEvent = eventMapper.toHubEventAvro(event);
        send(hubsTopic, avroEvent.getHubId(), avroEvent);
    }

    private void send(String topic, String key, SpecificRecord value) {
        kafkaTemplate.send(topic, key, value).whenComplete((result, error) -> {
            if (error != null) {
                log.error("Failed to send event to topic {} with key {}", topic, key, error);
            } else {
                log.debug("Event sent to topic {} with key {}, offset {}",
                        topic, key, result.getRecordMetadata().offset());
            }
        });
    }
}
