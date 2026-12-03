package cl.duoc.vidasalud.kafka.streaming.consumer.auditoria;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import cl.duoc.vidasalud.kafka.streaming.client.DominioClient;
import cl.duoc.vidasalud.kafka.streaming.events.AuditEventDto;

/**
 * Consumidor del flujo de auditoria.
 *
 * Lee audit.timeline con el grupo vidasalud-auditoria y pide que el evento se
 * persista en el timeline.
 *
 * Al ser un grupo distinto del de reporteria, lleva sus propios offsets: si la
 * auditoria se cae un rato, al volver retoma donde quedo sin afectar a la
 * reporteria, que siguio avanzando por su cuenta. Esa independencia es la
 * razon de usar dos grupos y no uno.
 */
@Component
public class AuditTimelineListener {

    private static final Logger log = LoggerFactory.getLogger(AuditTimelineListener.class);

    private final DominioClient dominio;

    public AuditTimelineListener(DominioClient dominio) {
        this.dominio = dominio;
    }

    @KafkaListener(
            topics = "${vidasalud.streaming.audit-timeline.nombre}",
            groupId = "${vidasalud.streaming.grupos.auditoria}")
    public void recibir(@Payload AuditEventDto evento,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int particion,
                        @Header(KafkaHeaders.OFFSET) long offset) {

        validar(evento);

        log.info("Auditoria: {} sobre la atencion {} por {} (particion {}, offset {})",
                evento.eventType(), evento.atencionId(), evento.actor(), particion, offset);

        dominio.registrarEnAuditoria(evento);
    }

    private void validar(AuditEventDto evento) {
        if (evento == null || evento.atencionId() == null) {
            throw new IllegalArgumentException("Evento de auditoria sin id de atencion.");
        }
        if (evento.eventType() == null || evento.eventType().isBlank()) {
            throw new IllegalArgumentException(
                    "Evento de auditoria de la atencion " + evento.atencionId() + " sin tipo.");
        }
    }

    /**
     * Consumidor del topico DLT de auditoria.
     *
     * Que un evento de auditoria se pierda es peor que perder un KPI: deja un
     * hueco en la trazabilidad. Por eso queda registrado con nivel error.
     */
    @KafkaListener(
            topics = "${vidasalud.streaming.audit-timeline.nombre}${vidasalud.streaming.dlt-suffix}",
            groupId = "${vidasalud.streaming.grupos.auditoria}-dlt",
            containerFactory = "dltListenerContainerFactory")
    public void recibirDelDlt(@Payload(required = false) AuditEventDto evento,
                              @Header(name = KafkaHeaders.OFFSET, required = false) Long offset) {

        log.error("DLT auditoria: evento descartado en offset {}. atencionId={} tipo={}",
                offset,
                evento == null ? "desconocido" : evento.atencionId(),
                evento == null ? "desconocido" : evento.eventType());
    }
}
