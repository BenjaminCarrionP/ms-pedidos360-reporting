# ms-pedidos360-reporting

**Reportería en tiempo real** de Pedidos360 (DSY1107 · Desarrollo Cloud Native I). Consume los eventos de Kafka y
mantiene proyecciones (pedidos, líneas, inventario) a partir de las cuales calcula métricas de negocio y del flujo
de eventos. No consulta las bases de orders ni de catalog: todo lo que sabe llegó por Kafka.

```
orders  ──PEDIDO_CREADO / PEDIDO_ESTADO_CAMBIADO / PEDIDO_ELIMINADO──▶ pedidos360.pedidos.eventos (3 particiones)
catalog ──VENTA / REPOSICION / AJUSTE_MANUAL / ... / tombstone──────▶ pedidos360.inventario.stock (compactado)
                                     │
                consumer group pedidos360-reporteria (3 hilos por tópico = 1 por partición)
                                     ▼
              ProjectionService → ORDER_VIEW, ORDER_LINE_VIEW, PRODUCT_STOCK_VIEW, PROCESSED_EVENT (RDS, esquema reporting)
                                     ▼
              GET /api/reports/metrics  ←  BFF  ←  API Gateway  ←  frontend "Tiempo real" (cada 3 s)
```

## Métricas (`GET /api/reports/metrics`)

- **Pedidos**: total y por estado, ventas confirmadas, monto por aceptar, ticket promedio, % de cancelación,
  pedidos de la última hora.
- **Más vendidos**: top 5 por unidades entre pedidos confirmados.
- **Inventario**: productos, unidades y productos con stock bajo.
- **Flujo de eventos**: eventos por minuto (15 min, por tópico), eventos del último minuto y de los últimos 5,
  latencia promedio (de que ocurre a que se procesa) y los últimos 10 eventos con tópico, partición y offset.

## Consumidor Kafka

| Aspecto | Cómo |
|---|---|
| Deserialización | `ErrorHandlingDeserializer` → `JacksonJsonDeserializer`, con el tipo fijado por listener (DTO `OrderEvent` / `StockEvent`). El contrato es el JSON: se ignoran los campos desconocidos. |
| Consumer group | `pedidos360-reporteria`, `concurrency: 3`, asignación `CooperativeStickyAssignor`, `auto-offset-reset: earliest`, commit por registro después de procesar. |
| Validación | Bean Validation sobre el DTO (`EventValidator`). Un evento que no cumple → `InvalidEventException`. |
| Errores permanentes | JSON inválido o contrato incumplido: directo al DLT `<tópico>.DLT`, sin reintentos. |
| Errores transitorios | Reintentos con espera exponencial (1 s, 2 s, 4 s) y luego DLT. El consumo nunca se detiene. |
| Idempotencia | `PROCESSED_EVENT` guarda cada `eventId`: un evento entregado dos veces se aplica una sola vez. |
| Orden | Los eventos de un pedido/producto llegan en orden (misma key = misma partición). Además, un evento más antiguo que el último aplicado no cambia el estado. |
| Separación | Los `@KafkaListener` son adaptadores; la lógica está en `ProjectionService` y `MetricsService`, que no conocen Kafka. |

## Ejecutar en local

```bash
./mvnw spring-boot:run     # puerto 8086, H2 en memoria, Kafka en localhost:9092-9094
```

## Pruebas

`./mvnw test`: 9 pruebas contra Kafka embebido. Cubren un pedido creado y aceptado que se refleja en las
métricas; un duplicado que se procesa una vez; un evento atrasado que no retrocede el estado; un pedido eliminado
que sale de las métricas; un JSON inválido que va al DLT sin detener el consumo; un evento que no cumple el
contrato y va al DLT; el último estado de inventario con stock bajo; un tombstone; y los listeners del grupo de
reportería con 3 consumidores.
