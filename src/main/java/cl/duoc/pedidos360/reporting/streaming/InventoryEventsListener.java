package cl.duoc.pedidos360.reporting.streaming;

import cl.duoc.pedidos360.reporting.service.ProjectionService;
import cl.duoc.pedidos360.reporting.streaming.contract.StockEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumidor del tópico compactado de inventario (grupo pedidos360-reporteria). Un valor null es un
 * <i>tombstone</i>: el producto se eliminó y sus datos (tipo de evento, eventId) vienen en los headers.
 */
@Component
public class InventoryEventsListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventsListener.class);

    private final ProjectionService projections;
    private final EventValidator validator;

    public InventoryEventsListener(ProjectionService projections, EventValidator validator) {
        this.projections = projections;
        this.validator = validator;
    }

    @KafkaListener(id = "reporteria-inventario", idIsGroup = false, topics = "${pedidos360.kafka.inventory-topic}",
            properties = "spring.json.value.default.type=cl.duoc.pedidos360.reporting.streaming.contract.StockEvent")
    public void onStockEvent(ConsumerRecord<String, StockEvent> record) {
        EventMetadata meta = EventMetadata.of(record);
        if (record.value() == null) {
            Long productId = parseKey(meta);
            String eventId = headerOr(record, EventMetadata.EVENT_ID_HEADER, meta.position());
            String type = headerOr(record, EventMetadata.EVENT_TYPE_HEADER, StockEvent.DELETED);
            if (projections.applyStockEvent(null, productId, eventId, type, meta)) {
                log.info("[REPORTERIA] {} producto #{} (tombstone) ({})", type, productId, meta);
            }
            return;
        }
        StockEvent event = validator.validate(record.value(), meta);
        if (projections.applyStockEvent(event, event.productId(), event.eventId(), event.eventType(), meta)) {
            log.info("[REPORTERIA] {} producto #{} {} stock={}{} ({})", event.eventType(), event.productId(),
                    event.sku(), event.stock(), Boolean.TRUE.equals(event.lowStock()) ? " STOCK BAJO" : "", meta);
        }
    }

    private static Long parseKey(EventMetadata meta) {
        try {
            return Long.valueOf(meta.key());
        } catch (NumberFormatException | NullPointerException ex) {
            throw new InvalidEventException("Tombstone sin key de producto válida en " + meta);
        }
    }

    private static String headerOr(ConsumerRecord<?, ?> record, String name, String fallback) {
        String value = EventMetadata.header(record, name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
