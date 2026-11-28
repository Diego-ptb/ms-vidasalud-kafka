package cl.duoc.vidasalud.kafka.streaming.client;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import cl.duoc.vidasalud.kafka.config.DownstreamProperties;

/**
 * Entrega al microservicio de dominio el trabajo que llega por los topicos.
 *
 * Mismo criterio que en el microservicio de mensajeria: este servicio consume
 * el evento, pero no escribe en bases que no le pertenecen. La reporteria y la
 * auditoria son datos de ms-vidasalud-appointments, asi que se le piden por
 * HTTP con la clave interna compartida.
 *
 * La traduccion del resultado es lo que permite al consumidor decidir:
 *
 *   2xx                  -> procesado
 *   4xx                  -> evento invalido: lanza IllegalArgumentException,
 *                           que el error handler marca como no reintentable y
 *                           manda directo al topico DLT
 *   5xx o sin respuesta  -> error transitorio: se propaga para que el error
 *                           handler reintente
 */
@Component
public class DominioClient {

    private static final Logger log = LoggerFactory.getLogger(DominioClient.class);

    private final RestClient restClient;
    private final DownstreamProperties destinos;
    private final String internalKey;

    public DominioClient(RestClient.Builder builder,
                         DownstreamProperties destinos,
                         @Value("${vidasalud.internal-key}") String internalKey) {
        this.restClient = builder.build();
        this.destinos = destinos;
        this.internalKey = internalKey;
    }

    /** Entrega un evento de atencion a la reporteria. */
    public void alimentarReporteria(Object evento) {
        enviar(destinos.getAppointments() + "/api/report/events", evento, "reporteria");
    }

    /** Entrega un evento de auditoria al timeline. */
    public void registrarEnAuditoria(Object evento) {
        enviar(destinos.getAppointments() + "/api/audit/events", evento, "auditoria");
    }

    private void enviar(String url, Object cuerpo, String flujo) {
        try {
            restClient.post()
                    .uri(url)
                    .header("X-Internal-Key", internalKey)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(cuerpo)
                    .retrieve()
                    .toBodilessEntity();

        } catch (HttpClientErrorException e) {
            // El servicio entendio y dijo que no: el evento esta mal de origen.
            log.error("Evento de {} rechazado con {}: {}",
                    flujo, e.getStatusCode().value(), e.getResponseBodyAsString());

            throw new IllegalArgumentException(
                    "El dominio rechazo el evento de " + flujo + ": " + e.getStatusCode().value(), e);

        } catch (HttpServerErrorException | ResourceAccessException e) {
            // Puede resolverse solo: que el error handler reintente.
            throw new IllegalStateException(
                    "No se pudo entregar el evento de " + flujo + " en " + url, e);
        }
    }
}
