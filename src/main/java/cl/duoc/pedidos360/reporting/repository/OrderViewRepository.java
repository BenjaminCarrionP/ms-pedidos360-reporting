package cl.duoc.pedidos360.reporting.repository;

import cl.duoc.pedidos360.reporting.model.OrderView;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Collection;
import java.util.List;

public interface OrderViewRepository extends JpaRepository<OrderView, Long> {

    interface StatusCount {
        String getStatus();
        long getOrders();
        BigDecimal getAmount();
    }

    @Query("select o.status as status, count(o) as orders, coalesce(sum(o.total), 0) as amount "
            + "from OrderView o group by o.status")
    List<StatusCount> countByStatus();

    long countByCreatedAtAfter(Instant since);

    long countByStatusIn(Collection<String> statuses);
}
