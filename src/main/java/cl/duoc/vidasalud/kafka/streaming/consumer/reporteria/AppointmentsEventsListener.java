package cl.duoc.vidasalud.kafka.streaming.consumer.reporteria;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import cl.duoc.vidasalud.kafka.streaming.client.DominioClient;
import cl.duoc.vidasalud.kafka.streaming.events.AtencionEventDto;

/**
 * Consumidor del flujo de reporteria.
 *
 * Lee appointments.events con el grupo vidasalud-reporteria y alimenta los KPIs
 * del panel de operaciones.
 *
 * Es un grupo distinto al de auditoria a proposito: en Kafka cada grupo recibe
 * TODOS los eventos del topico de forma independiente. Asi la reporteria y la
 * auditoria procesan el mismo flujo sin quitarse mensajes. Si compartieran
 * grupo, cada evento llegaria a uno solo de los dos.
 *
 * Dentro del grupo, las tres particiones se reparten entre las instancias que
 * haya levantadas: una sola las atiende todas, tres se llevan una cada una.
 * Eso es lo que permite escalar sin duplicar trabajo.
 *
 * Aqui no hay logica de negocio ni de infraestructura: el calculo de los KPIs
 * vive en ms-vidasalud-appointments, y los reintentos y el envio al topico DLT
 * los resuelve el error handler de KafkaClientConfig.
 */
@Component
public class AppointmentsEventsListener {

    private static final Logger log = LoggerFactory.getLogger(AppointmentsEventsListener.class);

    private final DominioClient dominio;

    public AppointmentsEventsListener(DominioClient dominio) {
        this.dominio = dominio;
    }

    @KafkaListener(
            topics = "${vidasalud.streaming.appointments-events.nombre}",
            groupId = "${vidasalud.streaming.grupos.reporteria}")
    public void recibir(@Payload AtencionEventDto evento,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int particion,
                        @Header(KafkaHeaders.OFFSET) long offset) {

        validar(evento);

        log.info("Reporteria: atencion {} en estado {} (particion {}, offset {})",
                evento.atencionId(), evento.status(), particion, offset);

        dominio.alimentarReporteria(evento);
    }

    /**
     * Un evento sin id o sin estado no sirve para calcular nada.
     *
     * Se lanza IllegalArgumentException y no otra excepcion porque el error
     * handler la tiene marcada como no reintentable: va directo al topico DLT
     * en vez de gastar tres intentos en algo que no va a cambiar.
     */
    private void validar(AtencionEventDto evento) {
        if (evento == null || evento.atencionId() == null) {
            throw new IllegalArgumentException("Evento sin id de atencion.");
        }
        if (evento.status() == null || evento.status().isBlank()) {
            throw new IllegalArgumentException(
                    "Evento de la atencion " + evento.atencionId() + " sin estado.");
        }
    }

    /**
     * Consumidor del topico DLT.
     *
     * No reprocesa: deja constancia de lo que no se pudo procesar. Un KPI
     * calculado sobre eventos perdidos es un KPI equivocado, asi que conviene
     * que la perdida sea visible.
     */
    @KafkaListener(
            topics = "${vidasalud.streaming.appointments-events.nombre}${vidasalud.streaming.dlt-suffix}",
            groupId = "${vidasalud.streaming.grupos.reporteria}-dlt",
            containerFactory = "dltListenerContainerFactory")
    public void recibirDelDlt(@Payload(required = false) AtencionEventDto evento,
                              @Header(name = KafkaHeaders.OFFSET, required = false) Long offset) {

        log.error("DLT reporteria: evento descartado en offset {}. atencionId={}",
                offset, evento == null ? "desconocido" : evento.atencionId());
    }
}
