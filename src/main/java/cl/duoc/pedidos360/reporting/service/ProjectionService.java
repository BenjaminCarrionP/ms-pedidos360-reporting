package cl.duoc.pedidos360.reporting.service;

import cl.duoc.pedidos360.reporting.model.OrderLineView;
import cl.duoc.pedidos360.reporting.model.OrderView;
import cl.duoc.pedidos360.reporting.model.ProcessedEvent;
import cl.duoc.pedidos360.reporting.model.ProductStockView;
import cl.duoc.pedidos360.reporting.repository.OrderLineViewRepository;
import cl.duoc.pedidos360.reporting.repository.OrderViewRepository;
import cl.duoc.pedidos360.reporting.repository.ProcessedEventRepository;
import cl.duoc.pedidos360.reporting.repository.ProductStockViewRepository;
import cl.duoc.pedidos360.reporting.streaming.EventMetadata;
import cl.duoc.pedidos360.reporting.streaming.contract.OrderEvent;
import cl.duoc.pedidos360.reporting.streaming.contract.StockEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * Lógica de reportería: aplica cada evento a las proyecciones (pedidos, líneas, inventario). No sabe nada de
 * Kafka: recibe el DTO ya validado y los metadatos de dónde vino.
 * <p>
 * Cada evento se aplica en <b>una transacción</b> junto con su registro en {@link ProcessedEvent}: o queda todo
 * aplicado o nada. Si el mismo evento llega de nuevo (entrega "al menos una vez"), se detecta por su eventId y se
 * ignora. Los eventos más antiguos que el último aplicado a un pedido o producto tampoco cambian el estado.
 */
@Service
public class ProjectionService {

    private static final Logger log = LoggerFactory.getLogger(ProjectionService.class);

    private final OrderViewRepository orders;
    private final OrderLineViewRepository lines;
    private final ProductStockViewRepository stock;
    private final ProcessedEventRepository processed;

    public ProjectionService(OrderViewRepository orders, OrderLineViewRepository lines,
                             ProductStockViewRepository stock, ProcessedEventRepository processed) {
        this.orders = orders;
        this.lines = lines;
        this.stock = stock;
        this.processed = processed;
    }

    /** @return false si el evento ya se había procesado (duplicado) */
    @Transactional
    public boolean applyOrderEvent(OrderEvent event, EventMetadata meta) {
        if (processed.existsById(event.eventId())) {
            log.info("[DUPLICADO] {} pedido #{} eventId={} ({}): ya procesado, se ignora", event.eventType(),
                    event.orderId(), event.eventId(), meta);
            return false;
        }
        switch (event.eventType()) {
            case OrderEvent.DELETED -> {
                lines.deleteByOrderId(event.orderId());
                orders.deleteById(event.orderId());
            }
            case OrderEvent.CREATED, OrderEvent.STATUS_CHANGED -> upsertOrder(event);
            default -> log.warn("[IGNORADO] Tipo de evento desconocido {} en {} (¿productor más nuevo?)",
                    event.eventType(), meta);
        }
        markProcessed(event.eventId(), meta, event.eventType(), event.occurredAt());
        return true;
    }

    /**
     * @param event null si es un tombstone (producto eliminado)
     * @return false si el evento ya se había procesado (duplicado)
     */
    @Transactional
    public boolean applyStockEvent(StockEvent event, Long productId, String eventId, String eventType,
                                   EventMetadata meta) {
        if (processed.existsById(eventId)) {
            log.info("[DUPLICADO] {} producto #{} eventId={} ({}): ya procesado, se ignora", eventType, productId,
                    eventId, meta);
            return false;
        }
        if (event == null) {
            stock.deleteById(productId);
        } else {
            ProductStockView view = stock.findById(productId).orElseGet(() -> new ProductStockView(productId));
            if (view.getLastEventAt() != null && event.occurredAt().isBefore(view.getLastEventAt())) {
                log.info("[FUERA DE ORDEN] producto #{} evento de {} anterior al último aplicado ({}): se ignora",
                        productId, event.occurredAt(), view.getLastEventAt());
            } else {
                view.setSku(event.sku());
                view.setName(event.productName());
                view.setPrice(event.price());
                view.setStock(event.stock());
                view.setLowStock(Boolean.TRUE.equals(event.lowStock()));
                view.setThreshold(event.lowStockThreshold() == null ? 0 : event.lowStockThreshold());
                view.setActive(!Boolean.FALSE.equals(event.active()));
                view.setLastEventType(event.eventType());
                view.setLastEventAt(event.occurredAt());
                stock.save(view);
            }
        }
        markProcessed(eventId, meta, eventType, event == null ? meta.receivedAt() : event.occurredAt());
        return true;
    }

    private void upsertOrder(OrderEvent event) {
        OrderView view = orders.findById(event.orderId()).orElse(null);
        if (view != null && event.occurredAt().isBefore(view.getLastEventAt())) {
            log.info("[FUERA DE ORDEN] pedido #{} evento {} de {} anterior al último aplicado ({}): se ignora",
                    event.orderId(), event.status(), event.occurredAt(), view.getLastEventAt());
            return;
        }
        if (view == null) {
            // Normalmente es PEDIDO_CREADO; si reportería se perdió la creación (p. ej. se purgó por retención),
            // el primer cambio de estado también trae el pedido completo y lo crea.
            view = new OrderView(event.orderId());
            view.setCreatedAt(event.occurredAt());
        }
        view.setCustomerId(event.customerId());
        view.setCustomerName(event.customerName());
        view.setStatus(event.status());
        view.setTotal(event.total());
        view.setUnits(event.units() == null ? 0 : event.units());
        view.setLastEventAt(event.occurredAt());
        orders.save(view);

        if (!event.items().isEmpty() && !lines.existsByOrderId(event.orderId())) {
            event.items().forEach(l -> lines.save(new OrderLineView(event.orderId(), l.productId(), l.productName(),
                    l.quantity(), l.subtotal())));
        }
    }

    private void markProcessed(String eventId, EventMetadata meta, String eventType, Instant occurredAt) {
        processed.save(new ProcessedEvent(eventId, meta.topic(), meta.partition(), meta.offset(), meta.key(),
                eventType, occurredAt, meta.receivedAt()));
    }
}
