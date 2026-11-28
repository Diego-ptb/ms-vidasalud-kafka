package cl.duoc.vidasalud.kafka.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Comportamiento del cliente Kafka ante errores.
 *
 * La conexion, los serializers y los grupos se configuran en application.yml;
 * lo que se arma aqui es la politica de reintentos y el destino de lo que
 * falla, porque eso es una decision de diseno y no un parametro.
 *
 * La separacion importa: los consumidores solo contienen la logica del flujo
 * de negocio. No saben que existe un topico DLT ni cuantos reintentos hay.
 */
@Configuration
public class KafkaClientConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaClientConfig.class);

    private final StreamingProperties topologia;

    public KafkaClientConfig(StreamingProperties topologia) {
        this.topologia = topologia;
    }

    /**
     * Manejo de errores de los @KafkaListener.
     *
     * Reintenta un numero acotado de veces con espera fija y, si el evento
     * sigue fallando, lo publica en el topico DLT del mismo flujo.
     *
     * El limite es deliberado. A diferencia de una cola, en Kafka un consumidor
     * que falla sin parar no "devuelve" el mensaje: se queda atascado en el
     * mismo offset y deja de avanzar, bloqueando toda la particion. Mandarlo al
     * DLT y seguir es lo que mantiene vivo el flujo.
     *
     * El evento conserva su clave al pasar al DLT, asi que se puede rastrear a
     * que atencion pertenecia.
     */
    @Bean
    DefaultErrorHandler errorHandler(KafkaOperations<String, Object> template) {
        DeadLetterPublishingRecoverer alDlt = new DeadLetterPublishingRecoverer(template,
                (registro, excepcion) -> {
                    String destino = topologia.dltDe(registro.topic());

                    log.error("Evento enviado al topico {} tras agotar los reintentos. "
                            + "particion={} offset={} clave={} motivo={}",
                            destino, registro.partition(), registro.offset(),
                            registro.key(), excepcion.getMessage());

                    // Misma particion que el original: conserva el orden
                    // relativo de los eventos de una misma atencion.
                    return new org.apache.kafka.common.TopicPartition(destino, registro.partition());
                });

        FixedBackOff espera = new FixedBackOff(
                topologia.getEsperaReintentoMs(), topologia.getMaxReintentos());

        DefaultErrorHandler manejador = new DefaultErrorHandler(alDlt, espera);

        // Un evento mal formado no se arregla reintentando: va directo al DLT.
        manejador.addNotRetryableExceptions(
                IllegalArgumentException.class,
                org.springframework.kafka.support.serializer.DeserializationException.class);

        manejador.setRetryListeners((registro, excepcion, intento) ->
                log.warn("Reintento {} del evento en {} particion {} offset {}: {}",
                        intento, registro.topic(), registro.partition(),
                        registro.offset(), excepcion.getMessage()));

        return manejador;
    }
}
