package cl.duoc.vidasalud.kafka.streaming.events;

import java.time.Instant;

/**
 * Evento publicado en appointments.events: lo que le ocurrio a una atencion.
 *
 * Es un hecho consumado, no una orden. La reporteria y la auditoria lo leen por
 * su cuenta y deciden que hacer con el.
 *
 * El envelope comun que pide el caso (type, eventId, timestamp, traceId,
 * correlationId) viaja en los primeros campos. Sirve para tres cosas
 * concretas:
 *
 *   eventId        permite que un consumidor descarte duplicados, porque Kafka
 *                  garantiza "al menos una entrega", no "exactamente una".
 *   correlationId  agrupa todos los eventos de una misma atencion.
 *   traceId        permite seguir una operacion a traves de varios servicios
 *                  cuando hay que diagnosticar algo en los logs.
 */
public record AtencionEventDto(
        String type,
        String eventId,
        Instant timestamp,
        String traceId,
        String correlationId,

        Long atencionId,
        String patientName,
        String patientEmail,
        Long serviceId,
        Instant scheduledAt,
        String status,
        String boxCode,
        String actor) {
}
