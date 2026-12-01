package cl.duoc.pedidos360.reporting.repository;

import cl.duoc.pedidos360.reporting.model.ProductStockView;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface ProductStockViewRepository extends JpaRepository<ProductStockView, Long> {

    List<ProductStockView> findByLowStockTrueAndActiveTrueOrderByStockAscSkuAsc();

    long countByActiveTrue();
}
