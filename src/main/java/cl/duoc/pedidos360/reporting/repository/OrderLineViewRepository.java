package cl.duoc.pedidos360.reporting.repository;

import cl.duoc.pedidos360.reporting.model.OrderLineView;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.math.BigDecimal;
import java.util.Collection;
import java.util.List;

public interface OrderLineViewRepository extends JpaRepository<OrderLineView, Long> {

    interface ProductSales {
        Long getProductId();
        String getProductName();
        long getUnits();
        BigDecimal getRevenue();
    }

    boolean existsByOrderId(Long orderId);

    @Modifying
    @Query("delete from OrderLineView l where l.orderId = :orderId")
    void deleteByOrderId(Long orderId);

    /** Productos más vendidos entre los pedidos en los estados indicados (ventas confirmadas). */
    @Query("select l.productId as productId, max(l.productName) as productName, sum(l.quantity) as units, "
            + "sum(l.subtotal) as revenue from OrderLineView l, OrderView o "
            + "where o.orderId = l.orderId and o.status in :statuses "
            + "group by l.productId order by sum(l.quantity) desc, l.productId asc")
    List<ProductSales> topProducts(Collection<String> statuses, Pageable page);
}
