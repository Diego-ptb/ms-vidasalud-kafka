package cl.duoc.vidasalud.kafka.streaming.producer;

import java.time.Instant;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import cl.duoc.vidasalud.kafka.config.StreamingProperties;
import cl.duoc.vidasalud.kafka.streaming.events.AtencionEventDto;
import cl.duoc.vidasalud.kafka.streaming.events.AuditEventDto;

/**
 * Productor de los dos topicos del sistema.
 *
 * Un mismo hecho de negocio genera dos eventos distintos, y no es duplicacion:
 *
 *   appointments.events  dice QUE paso con la atencion. Lo consume la
 *                        reporteria para calcular KPIs.
 *   audit.timeline       dice QUIEN lo hizo. Lo consume la auditoria.
 *
 * Separarlos permite que cada flujo tenga su propia retencion y su propia
 * politica de limpieza, que es justamente lo que pide el caso.
 *
 * La clave de ambos registros es el id de la atencion. Kafka garantiza el
 * orden dentro de una particion, y la particion se elige por la clave: asi
 * todos los eventos de una misma atencion llegan en el orden en que
 * ocurrieron, aunque haya tres particiones trabajando en paralelo.
 */
@Component
public class EventoProducer {

    private static final Logger log = LoggerFactory.getLogger(EventoProducer.class);

    private final KafkaTemplate<String, Object> kafka;
    private final StreamingProperties topologia;

    public EventoProducer(KafkaTemplate<String, Object> kafka, StreamingProperties topologia) {
        this.kafka = kafka;
        this.topologia = topologia;
    }

    /**
     * Publica el hecho en los dos topicos.
     *
     * @param correlationId agrupa los eventos de una misma atencion; si viene
     *                      vacio se usa el id de la atencion.
     */
    public void publicar(Long atencionId, String patientName, String patientEmail,
                         Long serviceId, Instant scheduledAt, String status,
                         String boxCode, String actor, String correlationId) {

        String clave = String.valueOf(atencionId);
        String correlacion = (correlationId == null || correlationId.isBlank())
                ? clave
                : correlationId;
        String traceId = UUID.randomUUID().toString();

        AtencionEventDto evento = new AtencionEventDto(
                "atencion." + (status == null ? "desconocido" : status.toLowerCase()),
                UUID.randomUUID().toString(),
                Instant.now(),
                traceId,
                correlacion,
                atencionId, patientName, patientEmail, serviceId,
                scheduledAt, status, boxCode, actor);

        publicarEn(topologia.getAppointmentsEvents().getNombre(), clave, evento);

        AuditEventDto auditoria = new AuditEventDto(
                "audit.atencion",
                UUID.randomUUID().toString(),
                Instant.now(),
                traceId,
                correlacion,
                atencionId,
                "APPOINTMENT_" + (status == null ? "DESCONOCIDO" : status),
                actor == null || actor.isBlank() ? "sistema" : actor,
                "La atencion " + atencionId + " paso a estado " + status);

        publicarEn(topologia.getAuditTimeline().getNombre(), clave, auditoria);
    }

    /**
     * Envio asincrono con callback.
     *
     * No se bloquea esperando el acuse del broker: quien llama ya ejecuto su
     * operacion de negocio y no debe quedarse esperando a Kafka. Pero el fallo
     * tampoco se pierde en silencio, porque el callback lo registra.
     */
    private void publicarEn(String topico, String clave, Object evento) {
        kafka.send(topico, clave, evento).whenComplete((resultado, error) -> {
            if (error != null) {
                log.error("No se pudo publicar en {} la clave {}: {}",
                        topico, clave, error.getMessage(), error);
                return;
            }

            var metadata = resultado.getRecordMetadata();
            log.info("Evento publicado en {} particion {} offset {} clave {}",
                    metadata.topic(), metadata.partition(), metadata.offset(), clave);
        });
    }
}
