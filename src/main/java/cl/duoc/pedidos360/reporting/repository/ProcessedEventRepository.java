package cl.duoc.pedidos360.reporting.repository;

import cl.duoc.pedidos360.reporting.model.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;
import java.util.List;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {

    List<ProcessedEvent> findByProcessedAtAfterOrderByProcessedAtAsc(Instant since);

    List<ProcessedEvent> findTop10ByOrderByProcessedAtDesc();
}
