package cl.duoc.pedidos360.reporting.web;

import cl.duoc.pedidos360.reporting.dto.Metrics;
import cl.duoc.pedidos360.reporting.service.MetricsService;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Reportería en tiempo real. El frontend consulta cada pocos segundos (a través del BFF y el API Gateway) y ve
 * cómo cambian las métricas apenas los eventos llegan a Kafka.
 * <pre>
 * GET /api/reports/metrics   pedidos por estado, ventas, ticket promedio, top productos, stock bajo y
 *                            salud del stream (eventos por minuto, latencia, últimos eventos con partición y offset)
 * </pre>
 */
@RestController
@RequestMapping("/api/reports")
public class ReportController {

    private final MetricsService metrics;

    public ReportController(MetricsService metrics) {
        this.metrics = metrics;
    }

    @GetMapping("/metrics")
    public ResponseEntity<Metrics> metrics() {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(metrics.metrics());
    }
}
