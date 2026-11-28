package cl.duoc.vidasalud.kafka.web;

import java.time.Instant;
import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import cl.duoc.vidasalud.kafka.streaming.producer.EventoProducer;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * Puerta de entrada de los hechos del dominio al stream.
 *
 *   POST /api/kafka/events/atencion
 *
 * ms-vidasalud-appointments llama aqui cuando una atencion cambia de estado.
 * De este modo el servicio de atenciones no necesita el cliente de Kafka, ni
 * conoce topicos, particiones ni serializers: solo sabe que ocurrio un hecho.
 *
 * Es el mismo patron que con RabbitMQ, y por la misma razon: la mensajeria y
 * el streaming son responsabilidades propias, no un detalle que cada servicio
 * de dominio reimplemente.
 */
@RestController
@RequestMapping("/api/kafka/events")
public class EventoController {

    private final EventoProducer producer;

    public EventoController(EventoProducer producer) {
        this.producer = producer;
    }

    /**
     * Hecho de dominio que entra al stream.
     *
     * Se validan los dos campos sin los cuales el evento es inutil: sin id no
     * se puede correlacionar y sin estado no se puede calcular nada. Publicar
     * basura solo la moveria al topico DLT despues de dar vueltas.
     */
    public record EventoRequest(
            @NotNull(message = "El id de la atencion es obligatorio.")
            Long atencionId,

            @NotBlank(message = "El estado de la atencion es obligatorio.")
            String status,

            String patientName,
            String patientEmail,
            Long serviceId,
            Instant scheduledAt,
            String boxCode,
            String actor,
            String correlationId) {
    }

    @PostMapping("/atencion")
    public ResponseEntity<Map<String, Object>> publicar(@Valid @RequestBody EventoRequest request) {
        producer.publicar(
                request.atencionId(),
                request.patientName(),
                request.patientEmail(),
                request.serviceId(),
                request.scheduledAt(),
                request.status(),
                request.boxCode(),
                request.actor(),
                request.correlationId());

        // 202: el evento se acepto y se publicara. No se espera el acuse de
        // los brokers, porque quien llama ya hizo su trabajo de negocio.
        return ResponseEntity.accepted().body(Map.of(
                "atencionId", request.atencionId(),
                "status", request.status(),
                "mensaje", "Evento publicado en appointments.events y audit.timeline."));
    }
}
