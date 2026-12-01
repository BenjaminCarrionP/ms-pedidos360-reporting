package cl.duoc.pedidos360.reporting.dto;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Métricas en tiempo real que entrega {@code GET /api/reports/metrics}. Se calculan sobre las proyecciones que
 * reportería mantiene a partir de los eventos de Kafka.
 */
public record Metrics(Instant generatedAt, OrderMetrics orders, List<ProductRanking> topProducts,
                      InventoryMetrics inventory, StreamMetrics stream) {

    /**
     * @param revenue          suma de pedidos confirmados (ACEPTADO, EN_PREPARACION, DESPACHADO, ENTREGADO)
     * @param pendingAmount    suma de pedidos CREADO (aún no aceptados)
     * @param averageTicket    revenue / pedidos confirmados
     * @param cancellationRate % de pedidos cancelados sobre el total
     * @param createdLastHour  pedidos creados en la última hora
     */
    public record OrderMetrics(long total, Map<String, Long> byStatus, BigDecimal revenue, BigDecimal pendingAmount,
                               BigDecimal averageTicket, double cancellationRate, long createdLastHour) {
    }

    public record ProductRanking(Long productId, String productName, long units, BigDecimal revenue) {
    }

    public record LowStockProduct(Long productId, String sku, String name, int stock, int threshold) {
    }

    public record InventoryMetrics(long products, long activeProducts, long totalUnits,
                                   List<LowStockProduct> lowStock) {
    }

    /** Eventos procesados en un minuto, separados por tópico. */
    public record MinuteBucket(Instant minute, long orders, long inventory) {
    }

    /**
     * Salud del flujo de eventos.
     *
     * @param avgLatencyMs promedio (últimos 5 min) entre que ocurrió el evento y que reportería lo procesó
     */
    public record StreamMetrics(long eventsLastMinute, long eventsLast5Minutes, Long avgLatencyMs,
                                Instant lastEventAt, List<MinuteBucket> perMinute, List<RecentEvent> recent) {
    }

    public record RecentEvent(String topic, int partition, long offset, String key, String eventType,
                              Instant occurredAt, Long latencyMs) {
    }
}
