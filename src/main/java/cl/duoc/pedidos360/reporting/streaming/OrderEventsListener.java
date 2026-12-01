package cl.duoc.pedidos360.reporting.streaming;

import cl.duoc.pedidos360.reporting.service.ProjectionService;
import cl.duoc.pedidos360.reporting.streaming.contract.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Consumidor del tópico de pedidos (grupo pedidos360-reporteria, 3 hilos = 1 por partición).
 * <p>
 * Solo hace de adaptador: toma el registro de Kafka, valida el DTO y delega en {@link ProjectionService}, que no
 * conoce Kafka. Si algo falla, lanza la excepción y el manejador de errores decide (reintentar o DLT).
 * El tipo del JSON se fija aquí ({@code spring.json.value.default.type}): el contrato es el JSON, no la clase
 * del productor.
 */
@Component
public class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final ProjectionService projections;
    private final EventValidator validator;

    public OrderEventsListener(ProjectionService projections, EventValidator validator) {
        this.projections = projections;
        this.validator = validator;
    }

    @KafkaListener(id = "reporteria-pedidos", idIsGroup = false, topics = "${pedidos360.kafka.orders-topic}",
            properties = "spring.json.value.default.type=cl.duoc.pedidos360.reporting.streaming.contract.OrderEvent")
    public void onOrderEvent(ConsumerRecord<String, OrderEvent> record) {
        EventMetadata meta = EventMetadata.of(record);
        OrderEvent event = validator.validate(record.value(), meta);
        if (projections.applyOrderEvent(event, meta)) {
            log.info("[REPORTERIA] {} pedido #{} -> {} ({}, latencia {} ms)", event.eventType(), event.orderId(),
                    event.status(), meta, Duration.between(event.occurredAt(), meta.receivedAt()).toMillis());
        }
    }
}
