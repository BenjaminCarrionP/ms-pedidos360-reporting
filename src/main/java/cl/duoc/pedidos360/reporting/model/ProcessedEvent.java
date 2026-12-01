package cl.duoc.pedidos360.reporting.model;

import jakarta.persistence.*;

import java.time.Instant;

/**
 * Evento ya procesado. Cumple dos funciones:
 * <ul>
 *   <li><b>idempotencia</b>: Kafka entrega "al menos una vez" (tras un rebalanceo o un reintento, un evento
 *   puede llegar de nuevo); si su eventId ya está aquí, se ignora y las métricas no se duplican;</li>
 *   <li><b>métricas del stream</b>: eventos por minuto y latencia (de {@code occurredAt} a {@code processedAt}).</li>
 * </ul>
 */
@Entity
@Table(name = "PROCESSED_EVENT", indexes = @Index(name = "IX_PROCESSED_AT", columnList = "PROCESSED_AT"))
public class ProcessedEvent {

    @Id
    @Column(name = "EVENT_ID", length = 80)
    private String eventId;

    @Column(name = "TOPIC", nullable = false, length = 120)
    private String topic;

    @Column(name = "PARTITION_NO", nullable = false)
    private int partition;

    @Column(name = "OFFSET_NO", nullable = false)
    private long offset;

    @Column(name = "RECORD_KEY", length = 80)
    private String recordKey;

    @Column(name = "EVENT_TYPE", length = 40)
    private String eventType;

    @Column(name = "OCCURRED_AT")
    private Instant occurredAt;

    @Column(name = "PROCESSED_AT", nullable = false)
    private Instant processedAt;

    protected ProcessedEvent() {
    }

    public ProcessedEvent(String eventId, String topic, int partition, long offset, String recordKey, String eventType,
                          Instant occurredAt, Instant processedAt) {
        this.eventId = eventId;
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.recordKey = recordKey;
        this.eventType = eventType;
        this.occurredAt = occurredAt;
        this.processedAt = processedAt;
    }

    public String getEventId() { return eventId; }
    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public long getOffset() { return offset; }
    public String getRecordKey() { return recordKey; }
    public String getEventType() { return eventType; }
    public Instant getOccurredAt() { return occurredAt; }
    public Instant getProcessedAt() { return processedAt; }
}
