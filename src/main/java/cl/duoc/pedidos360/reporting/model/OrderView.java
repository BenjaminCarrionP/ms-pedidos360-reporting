package cl.duoc.pedidos360.reporting.model;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Proyección de un pedido para reportería, construida solo a partir de los eventos de Kafka (reportería no
 * consulta la base de orders). {@code lastEventAt} protege contra eventos fuera de orden: un evento más antiguo
 * que el último aplicado no sobrescribe el estado.
 */
@Entity
@Table(name = "ORDER_VIEW")
public class OrderView {

    @Id
    @Column(name = "ORDER_ID")
    private Long orderId;

    @Column(name = "CUSTOMER_ID", length = 64)
    private String customerId;

    @Column(name = "CUSTOMER_NAME", length = 150)
    private String customerName;

    @Column(name = "STATUS", nullable = false, length = 20)
    private String status;

    @Column(name = "TOTAL", nullable = false, precision = 14, scale = 2)
    private BigDecimal total;

    @Column(name = "UNITS", nullable = false)
    private int units;

    @Column(name = "CREATED_AT", nullable = false)
    private Instant createdAt;

    @Column(name = "LAST_EVENT_AT", nullable = false)
    private Instant lastEventAt;

    protected OrderView() {
    }

    public OrderView(Long orderId) {
        this.orderId = orderId;
    }

    public Long getOrderId() { return orderId; }
    public String getCustomerId() { return customerId; }
    public void setCustomerId(String customerId) { this.customerId = customerId; }
    public String getCustomerName() { return customerName; }
    public void setCustomerName(String customerName) { this.customerName = customerName; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public BigDecimal getTotal() { return total; }
    public void setTotal(BigDecimal total) { this.total = total; }
    public int getUnits() { return units; }
    public void setUnits(int units) { this.units = units; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
    public Instant getLastEventAt() { return lastEventAt; }
    public void setLastEventAt(Instant lastEventAt) { this.lastEventAt = lastEventAt; }
}
