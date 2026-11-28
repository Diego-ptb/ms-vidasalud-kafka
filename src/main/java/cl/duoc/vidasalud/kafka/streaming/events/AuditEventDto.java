package cl.duoc.vidasalud.kafka.streaming.events;

import java.time.Instant;

/**
 * Evento publicado en audit.timeline: quien hizo que, cuando y sobre que.
 *
 * Va en un topico aparte y no mezclado con appointments.events porque sus
 * necesidades son distintas: la auditoria se conserva mucho mas tiempo y usa
 * cleanup.policy=compact para mantener siempre el ultimo estado de cada clave.
 *
 * La clave de particion es el id de la atencion, de modo que todos los eventos
 * de una misma atencion caen en la misma particion y conservan su orden.
 */
public record AuditEventDto(
        String type,
        String eventId,
        Instant timestamp,
        String traceId,
        String correlationId,

        Long atencionId,
        String eventType,
        String actor,
        String detalle) {
}
