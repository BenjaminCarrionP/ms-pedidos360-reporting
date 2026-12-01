package cl.duoc.pedidos360.reporting.service;

import cl.duoc.pedidos360.reporting.dto.Metrics;
import cl.duoc.pedidos360.reporting.dto.Metrics.*;
import cl.duoc.pedidos360.reporting.model.ProcessedEvent;
import cl.duoc.pedidos360.reporting.model.ProductStockView;
import cl.duoc.pedidos360.reporting.repository.OrderLineViewRepository;
import cl.duoc.pedidos360.reporting.repository.OrderViewRepository;
import cl.duoc.pedidos360.reporting.repository.ProcessedEventRepository;
import cl.duoc.pedidos360.reporting.repository.ProductStockViewRepository;
import cl.duoc.pedidos360.reporting.streaming.config.StreamingProperties;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;

/** Calcula las métricas de negocio y del flujo de eventos a partir de las proyecciones. */
@Service
public class MetricsService {

    /** Estados en los que la venta está confirmada (el stock ya se descontó). */
    public static final List<String> CONFIRMED = List.of("ACEPTADO", "EN_PREPARACION", "DESPACHADO", "ENTREGADO");
    public static final List<String> STATUSES =
            List.of("CREADO", "ACEPTADO", "EN_PREPARACION", "DESPACHADO", "ENTREGADO", "CANCELADO");
    private static final int MINUTES = 15;

    private final OrderViewRepository orders;
    private final OrderLineViewRepository lines;
    private final ProductStockViewRepository stock;
    private final ProcessedEventRepository processed;
    private final StreamingProperties props;
    private final Clock clock;

    public MetricsService(OrderViewRepository orders, OrderLineViewRepository lines, ProductStockViewRepository stock,
                          ProcessedEventRepository processed, StreamingProperties props) {
        this.orders = orders;
        this.lines = lines;
        this.stock = stock;
        this.processed = processed;
        this.props = props;
        this.clock = Clock.systemUTC();
    }

    @Transactional(readOnly = true)
    public Metrics metrics() {
        Instant now = clock.instant();
        return new Metrics(now, orderMetrics(now), topProducts(), inventory(), stream(now));
    }

    private OrderMetrics orderMetrics(Instant now) {
        Map<String, Long> byStatus = new LinkedHashMap<>();
        STATUSES.forEach(s -> byStatus.put(s, 0L));
        BigDecimal revenue = BigDecimal.ZERO;
        BigDecimal pending = BigDecimal.ZERO;
        long confirmed = 0;
        long total = 0;
        for (OrderViewRepository.StatusCount c : orders.countByStatus()) {
            byStatus.put(c.getStatus(), c.getOrders());
            total += c.getOrders();
            if (CONFIRMED.contains(c.getStatus())) {
                revenue = revenue.add(c.getAmount());
                confirmed += c.getOrders();
            } else if ("CREADO".equals(c.getStatus())) {
                pending = pending.add(c.getAmount());
            }
        }
        BigDecimal ticket = confirmed == 0 ? BigDecimal.ZERO
                : revenue.divide(BigDecimal.valueOf(confirmed), 0, RoundingMode.HALF_UP);
        double cancellation = total == 0 ? 0
                : Math.round(byStatus.getOrDefault("CANCELADO", 0L) * 1000.0 / total) / 10.0;
        return new OrderMetrics(total, byStatus, revenue, pending, ticket, cancellation,
                orders.countByCreatedAtAfter(now.minus(Duration.ofHours(1))));
    }

    private List<ProductRanking> topProducts() {
        return lines.topProducts(CONFIRMED, PageRequest.of(0, 5)).stream()
                .map(p -> new ProductRanking(p.getProductId(), p.getProductName(), p.getUnits(), p.getRevenue()))
                .toList();
    }

    private InventoryMetrics inventory() {
        List<ProductStockView> all = stock.findAll();
        List<LowStockProduct> low = stock.findByLowStockTrueAndActiveTrueOrderByStockAscSkuAsc().stream()
                .map(p -> new LowStockProduct(p.getProductId(), p.getSku(), p.getName(), p.getStock(), p.getThreshold()))
                .toList();
        long units = all.stream().filter(ProductStockView::isActive).mapToLong(ProductStockView::getStock).sum();
        return new InventoryMetrics(all.size(), stock.countByActiveTrue(), units, low);
    }

    private StreamMetrics stream(Instant now) {
        Instant from = now.truncatedTo(ChronoUnit.MINUTES).minus(Duration.ofMinutes(MINUTES - 1));
        List<ProcessedEvent> window = processed.findByProcessedAtAfterOrderByProcessedAtAsc(from);

        Map<Instant, long[]> buckets = new TreeMap<>();
        for (int i = 0; i < MINUTES; i++) {
            buckets.put(from.plus(Duration.ofMinutes(i)), new long[2]);
        }
        long lastMinute = 0;
        long last5 = 0;
        long latencySum = 0;
        long latencyCount = 0;
        for (ProcessedEvent e : window) {
            long[] bucket = buckets.get(e.getProcessedAt().truncatedTo(ChronoUnit.MINUTES));
            if (bucket != null) {
                bucket[props.ordersTopic().equals(e.getTopic()) ? 0 : 1]++;
            }
            if (e.getProcessedAt().isAfter(now.minus(Duration.ofMinutes(1)))) {
                lastMinute++;
            }
            if (e.getProcessedAt().isAfter(now.minus(Duration.ofMinutes(5)))) {
                last5++;
                Long latency = latency(e);
                // La foto inicial de inventario (SINCRONIZACION) no es tráfico en vivo: no entra en la latencia.
                if (latency != null && !"SINCRONIZACION".equals(e.getEventType())) {
                    latencySum += latency;
                    latencyCount++;
                }
            }
        }
        List<MinuteBucket> perMinute = buckets.entrySet().stream()
                .map(b -> new MinuteBucket(b.getKey(), b.getValue()[0], b.getValue()[1])).toList();
        List<ProcessedEvent> latest = processed.findTop10ByOrderByProcessedAtDesc();
        List<RecentEvent> recent = latest.stream()
                .map(e -> new RecentEvent(e.getTopic(), e.getPartition(), e.getOffset(), e.getRecordKey(),
                        e.getEventType(), e.getOccurredAt(), latency(e)))
                .toList();
        Instant lastEventAt = latest.isEmpty() ? null : latest.getFirst().getProcessedAt();
        return new StreamMetrics(lastMinute, last5, latencyCount == 0 ? null : latencySum / latencyCount,
                lastEventAt, perMinute, recent);
    }

    private static Long latency(ProcessedEvent e) {
        return e.getOccurredAt() == null ? null
                : Math.max(0, Duration.between(e.getOccurredAt(), e.getProcessedAt()).toMillis());
    }
}
