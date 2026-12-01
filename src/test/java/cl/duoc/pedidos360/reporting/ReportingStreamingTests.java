package cl.duoc.pedidos360.reporting;

import cl.duoc.pedidos360.reporting.model.OrderView;
import cl.duoc.pedidos360.reporting.repository.OrderLineViewRepository;
import cl.duoc.pedidos360.reporting.repository.OrderViewRepository;
import cl.duoc.pedidos360.reporting.repository.ProcessedEventRepository;
import cl.duoc.pedidos360.reporting.repository.ProductStockViewRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Consumidores de reportería contra un Kafka embebido. Todas las pruebas comparten el contexto (y el grupo de
 * consumidores), así que cada una usa sus propios ids de pedido y producto.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "pedidos360.kafka.retry.attempts=2",
        "pedidos360.kafka.retry.initial-interval=100ms"})
@EmbeddedKafka(partitions = 3, topics = {ReportingStreamingTests.ORDERS, ReportingStreamingTests.INVENTORY,
        ReportingStreamingTests.ORDERS + ".DLT", ReportingStreamingTests.INVENTORY + ".DLT"})
@AutoConfigureMockMvc
class ReportingStreamingTests {

    static final String ORDERS = "pedidos360.pedidos.eventos";
    static final String INVENTORY = "pedidos360.inventario.stock";

    @Autowired
    MockMvc mvc;

    @Autowired
    EmbeddedKafkaBroker broker;

    @Autowired
    OrderViewRepository orders;

    @Autowired
    OrderLineViewRepository lines;

    @Autowired
    ProductStockViewRepository stock;

    @Autowired
    ProcessedEventRepository processed;

    @Autowired
    KafkaListenerEndpointRegistry registry;

    private KafkaTemplate<String, String> sender() {
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker),
                new StringSerializer(), new StringSerializer()));
    }

    private void send(String topic, String key, String json) {
        try (var template = new KafkaTemplateHolder(sender())) {
            template.value().send(new ProducerRecord<>(topic, key, json)).join();
        }
    }

    private record KafkaTemplateHolder(KafkaTemplate<String, String> value) implements AutoCloseable {
        @Override
        public void close() {
            value.destroy();
        }
    }

    static String orderEvent(String eventId, String type, long orderId, String previous, String status,
                             Instant occurredAt) {
        return """
                {"schemaVersion":1,"eventId":"%s","eventType":"%s","orderId":%d,"customerId":"user-1",
                 "customerName":"Ana","previousStatus":%s,"status":"%s","total":3500,"units":5,
                 "items":[{"productId":%d,"productName":"Café","quantity":2,"unitPrice":1000,"subtotal":2000},
                          {"productId":%d,"productName":"Té","quantity":3,"unitPrice":500,"subtotal":1500}],
                 "actor":"operador1","source":"ms-pedidos360-orders","occurredAt":"%s","campoNuevo":"se ignora"}
                """.formatted(eventId, type, orderId, previous == null ? "null" : "\"" + previous + "\"", status,
                orderId * 10 + 1, orderId * 10 + 2, occurredAt);
    }

    static String stockEvent(long productId, String sku, int stock, boolean low, Instant occurredAt) {
        return """
                {"schemaVersion":1,"eventId":"%s","eventType":"AJUSTE_MANUAL","productId":%d,"sku":"%s",
                 "productName":"Producto %s","price":1000,"active":true,"previousStock":10,"stock":%d,"delta":-1,
                 "lowStock":%s,"lowStockThreshold":5,"actor":"operador1","source":"ms-pedidos360-catalog",
                 "occurredAt":"%s"}
                """.formatted(UUID.randomUUID(), productId, sku, sku, stock, low, occurredAt);
    }

    /** Reintenta la verificación hasta que pase o se agote el plazo (los consumidores son asíncronos). */
    static void eventually(ThrowingRunnable check) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            try {
                check.run();
                return;
            } catch (AssertionError | Exception ex) {
                if (System.currentTimeMillis() > deadline) {
                    throw ex;
                }
                Thread.sleep(200);
            }
        }
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    private List<ConsumerRecord<String, String>> deadLetters(String topic, String key) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "dlt-" + UUID.randomUUID(), false);
        props.put("auto.offset.reset", "earliest");
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(),
                new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of(topic + ".DLT"));
            long deadline = System.currentTimeMillis() + 15_000;
            while (found.isEmpty() && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(300)).forEach(r -> {
                    if (key.equals(r.key())) {
                        found.add(r);
                    }
                });
            }
        }
        return found;
    }

    private static String header(ConsumerRecord<?, ?> r, String name) {
        var h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    // ------------------------------------------------------------------ Pedidos

    @Test
    void unPedidoCreadoYAceptadoSeReflejaEnLasMetricas() throws Exception {
        Instant t = Instant.now();
        send(ORDERS, "101", orderEvent(UUID.randomUUID().toString(), "PEDIDO_CREADO", 101, null, "CREADO", t));
        send(ORDERS, "101", orderEvent(UUID.randomUUID().toString(), "PEDIDO_ESTADO_CAMBIADO", 101, "CREADO",
                "ACEPTADO", t.plusMillis(500)));

        eventually(() -> assertThat(orders.findById(101L)).get().extracting(OrderView::getStatus).isEqualTo("ACEPTADO"));
        assertThat(lines.findAll()).filteredOn(l -> l.getOrderId() == 101L).hasSize(2);
        mvc.perform(get("/api/reports/metrics")).andExpect(status().isOk())
                .andExpect(jsonPath("$.orders.byStatus.ACEPTADO", greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.orders.revenue", greaterThanOrEqualTo(3500.0)))
                .andExpect(jsonPath("$.topProducts[*].productId", hasItem(1012)))
                .andExpect(jsonPath("$.stream.recent[0].topic", notNullValue()))
                .andExpect(jsonPath("$.stream.perMinute", hasSize(15)));
    }

    @Test
    void unEventoDuplicadoSeProcesaUnaSolaVez() throws Exception {
        String eventId = UUID.randomUUID().toString();
        String json = orderEvent(eventId, "PEDIDO_CREADO", 202, null, "CREADO", Instant.now());
        send(ORDERS, "202", json);
        send(ORDERS, "202", json);
        send(ORDERS, "202", orderEvent(UUID.randomUUID().toString(), "PEDIDO_ESTADO_CAMBIADO", 202, "CREADO",
                "CANCELADO", Instant.now().plusSeconds(1)));

        eventually(() -> assertThat(orders.findById(202L)).get().extracting(OrderView::getStatus).isEqualTo("CANCELADO"));
        assertThat(processed.findAll()).filteredOn(e -> "202".equals(e.getRecordKey())).hasSize(2);
        assertThat(lines.findAll()).filteredOn(l -> l.getOrderId() == 202L).hasSize(2);
    }

    @Test
    void unEventoAtrasadoNoRetrocedeElEstado() throws Exception {
        Instant t = Instant.now();
        send(ORDERS, "303", orderEvent(UUID.randomUUID().toString(), "PEDIDO_ESTADO_CAMBIADO", 303, "ACEPTADO",
                "EN_PREPARACION", t.plusSeconds(5)));
        send(ORDERS, "303", orderEvent(UUID.randomUUID().toString(), "PEDIDO_CREADO", 303, null, "CREADO", t));

        eventually(() -> assertThat(processed.findAll()).filteredOn(e -> "303".equals(e.getRecordKey())).hasSize(2));
        assertThat(orders.findById(303L)).get().extracting(OrderView::getStatus).isEqualTo("EN_PREPARACION");
    }

    @Test
    void unPedidoEliminadoSaleDeLasMetricas() throws Exception {
        Instant t = Instant.now();
        send(ORDERS, "404", orderEvent(UUID.randomUUID().toString(), "PEDIDO_CREADO", 404, null, "CREADO", t));
        eventually(() -> assertThat(orders.findById(404L)).isPresent());
        send(ORDERS, "404", orderEvent(UUID.randomUUID().toString(), "PEDIDO_ELIMINADO", 404, "CREADO", "CREADO",
                t.plusSeconds(1)));

        eventually(() -> assertThat(orders.findById(404L)).isEmpty());
        assertThat(lines.findAll()).noneMatch(l -> l.getOrderId() == 404L);
    }

    // ------------------------------------------------------------------ Manejo de errores

    @Test
    void unJsonInvalidoVaAlDltSinDetenerElConsumo() throws Exception {
        send(ORDERS, "505", "{esto no es json");
        send(ORDERS, "506", orderEvent(UUID.randomUUID().toString(), "PEDIDO_CREADO", 506, null, "CREADO",
                Instant.now()));

        // El consumo sigue: el evento válido que venía después se procesa.
        eventually(() -> assertThat(orders.findById(506L)).isPresent());
        List<ConsumerRecord<String, String>> dlt = deadLetters(ORDERS, "505");
        assertThat(dlt).hasSize(1);
        assertThat(dlt.getFirst().value()).isEqualTo("{esto no es json");
        assertThat(header(dlt.getFirst(), "kafka_dlt-exception-fqcn")).contains("DeserializationException");
        assertThat(header(dlt.getFirst(), "kafka_dlt-original-topic")).isEqualTo(ORDERS);
    }

    @Test
    void unEventoQueNoCumpleElContratoVaAlDlt() throws Exception {
        // Sin orderId ni status: el DTO no pasa la validación.
        send(ORDERS, "606", """
                {"schemaVersion":1,"eventId":"%s","eventType":"PEDIDO_CREADO","total":100,
                 "occurredAt":"%s"}""".formatted(UUID.randomUUID(), Instant.now()));

        List<ConsumerRecord<String, String>> dlt = deadLetters(ORDERS, "606");
        assertThat(dlt).hasSize(1);
        assertThat(header(dlt.getFirst(), "kafka_dlt-exception-message")).contains("orderId").contains("status");
        assertThat(header(dlt.getFirst(), "kafka_dlt-exception-cause-fqcn")).contains("InvalidEventException");
    }

    // ------------------------------------------------------------------ Inventario (tópico compactado)

    @Test
    void elInventarioMuestraElUltimoEstadoYElStockBajo() throws Exception {
        Instant t = Instant.now();
        send(INVENTORY, "77", stockEvent(77, "INV-077", 9, false, t));
        send(INVENTORY, "77", stockEvent(77, "INV-077", 3, true, t.plusSeconds(1)));

        eventually(() -> assertThat(stock.findById(77L)).get().satisfies(p -> {
            assertThat(p.getStock()).isEqualTo(3);
            assertThat(p.isLowStock()).isTrue();
        }));
        mvc.perform(get("/api/reports/metrics")).andExpect(status().isOk())
                .andExpect(jsonPath("$.inventory.lowStock[*].sku", hasItem("INV-077")));
    }

    @Test
    void unTombstoneEliminaElProducto() throws Exception {
        send(INVENTORY, "88", stockEvent(88, "INV-088", 20, false, Instant.now()));
        eventually(() -> assertThat(stock.findById(88L)).isPresent());

        try (var template = new KafkaTemplateHolder(sender())) {
            ProducerRecord<String, String> tombstone = new ProducerRecord<>(INVENTORY, "88", null);
            tombstone.headers().add("pedidos360-event-type", "PRODUCTO_ELIMINADO".getBytes(StandardCharsets.UTF_8));
            template.value().send(tombstone).join();
        }

        eventually(() -> assertThat(stock.findById(88L)).isEmpty());
    }

    // ------------------------------------------------------------------ Consumer group

    @Test
    void ambosListenersSonDelGrupoDeReporteriaConUnConsumidorPorParticion() {
        for (String id : List.of("reporteria-pedidos", "reporteria-inventario")) {
            var container = (ConcurrentMessageListenerContainer<?, ?>) registry.getListenerContainer(id);
            assertThat(container).isNotNull();
            assertThat(container.getGroupId()).isEqualTo("pedidos360-reporteria");
            assertThat(container.getConcurrency()).isEqualTo(3);
        }
    }
}
