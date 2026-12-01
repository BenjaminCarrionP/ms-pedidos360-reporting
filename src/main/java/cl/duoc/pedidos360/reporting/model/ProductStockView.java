package cl.duoc.pedidos360.reporting.model;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;

/** Estado actual del inventario de un producto, según el último evento del tópico compactado. */
@Entity
@Table(name = "PRODUCT_STOCK_VIEW")
public class ProductStockView {

    @Id
    @Column(name = "PRODUCT_ID")
    private Long productId;

    @Column(name = "SKU", nullable = false, length = 40)
    private String sku;

    @Column(name = "NAME", length = 120)
    private String name;

    @Column(name = "PRICE", precision = 12, scale = 2)
    private BigDecimal price;

    @Column(name = "STOCK", nullable = false)
    private int stock;

    @Column(name = "LOW_STOCK", nullable = false)
    private boolean lowStock;

    @Column(name = "THRESHOLD", nullable = false)
    private int threshold;

    @Column(name = "ACTIVE", nullable = false)
    private boolean active;

    @Column(name = "LAST_EVENT_TYPE", length = 40)
    private String lastEventType;

    @Column(name = "LAST_EVENT_AT", nullable = false)
    private Instant lastEventAt;

    protected ProductStockView() {
    }

    public ProductStockView(Long productId) {
        this.productId = productId;
    }

    public Long getProductId() { return productId; }
    public String getSku() { return sku; }
    public void setSku(String sku) { this.sku = sku; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public BigDecimal getPrice() { return price; }
    public void setPrice(BigDecimal price) { this.price = price; }
    public int getStock() { return stock; }
    public void setStock(int stock) { this.stock = stock; }
    public boolean isLowStock() { return lowStock; }
    public void setLowStock(boolean lowStock) { this.lowStock = lowStock; }
    public int getThreshold() { return threshold; }
    public void setThreshold(int threshold) { this.threshold = threshold; }
    public boolean isActive() { return active; }
    public void setActive(boolean active) { this.active = active; }
    public String getLastEventType() { return lastEventType; }
    public void setLastEventType(String lastEventType) { this.lastEventType = lastEventType; }
    public Instant getLastEventAt() { return lastEventAt; }
    public void setLastEventAt(Instant lastEventAt) { this.lastEventAt = lastEventAt; }
}
