package cl.duoc.pedidos360.reporting.model;

import jakarta.persistence.*;

import java.math.BigDecimal;

/** Línea de un pedido (producto y cantidad), para el ranking de productos más vendidos. */
@Entity
@Table(name = "ORDER_LINE_VIEW", indexes = @Index(name = "IX_LINE_ORDER", columnList = "ORDER_ID"))
public class OrderLineView {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "ID")
    private Long id;

    @Column(name = "ORDER_ID", nullable = false)
    private Long orderId;

    @Column(name = "PRODUCT_ID", nullable = false)
    private Long productId;

    @Column(name = "PRODUCT_NAME", length = 120)
    private String productName;

    @Column(name = "QUANTITY", nullable = false)
    private int quantity;

    @Column(name = "SUBTOTAL", nullable = false, precision = 14, scale = 2)
    private BigDecimal subtotal;

    protected OrderLineView() {
    }

    public OrderLineView(Long orderId, Long productId, String productName, int quantity, BigDecimal subtotal) {
        this.orderId = orderId;
        this.productId = productId;
        this.productName = productName;
        this.quantity = quantity;
        this.subtotal = subtotal;
    }

    public Long getId() { return id; }
    public Long getOrderId() { return orderId; }
    public Long getProductId() { return productId; }
    public String getProductName() { return productName; }
    public int getQuantity() { return quantity; }
    public BigDecimal getSubtotal() { return subtotal; }
}
