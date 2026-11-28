package cl.duoc.vidasalud.kafka.config;

import java.util.Map;

import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.apache.kafka.clients.admin.NewTopic;

/**
 * Topicos del sistema, declarados como beans.
 *
 * Spring los crea en el cluster al arrancar a traves del AdminClient. La
 * operacion es idempotente: si el topico ya existe no se toca, de modo que
 * arrancar el servicio dos veces no rompe nada.
 *
 * Declararlos aqui, y no solo con un script, hace que los parametros de cada
 * flujo vivan junto al codigo que los usa y se desplieguen con el.
 *
 * Los dos topicos de trabajo usan 3 particiones y 3 replicas:
 *
 *   - 3 particiones permiten que hasta 3 instancias de un mismo grupo procesen
 *     en paralelo. Con una sola particion, el consumo es secuencial por mucho
 *     que se escale el servicio.
 *
 *   - 3 replicas significan que el cluster tolera la caida de un broker sin
 *     perder datos. Es lo que justifica tener tres brokers y no uno.
 */
@Configuration
public class KafkaTopicsConfig {

    private final StreamingProperties topologia;

    public KafkaTopicsConfig(StreamingProperties topologia) {
        this.topologia = topologia;
    }

    /**
     * Fuente de verdad de los eventos de la atencion. Alimenta reporteria y
     * auditoria.
     */
    @Bean
    NewTopic topicoAppointmentsEvents() {
        return construir(topologia.getAppointmentsEvents());
    }

    /** Historial de quien hizo que, cuando y desde donde. */
    @Bean
    NewTopic topicoAuditTimeline() {
        return construir(topologia.getAuditTimeline());
    }

    /**
     * Topico de mensajes fallidos de appointments.events.
     *
     * Es el equivalente de una DLQ en RabbitMQ: aqui llega lo que el consumidor
     * no pudo procesar despues de agotar los reintentos. Retencion mas corta,
     * porque es material de diagnostico y no historia del negocio.
     */
    @Bean
    NewTopic topicoAppointmentsEventsDlt() {
        StreamingProperties.Topico base = topologia.getAppointmentsEvents();

        return TopicBuilder.name(topologia.dltDe(base.getNombre()))
                .partitions(base.getParticiones())
                .replicas(base.getReplicas())
                .configs(Map.of(
                        TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE,
                        TopicConfig.RETENTION_MS_CONFIG, String.valueOf(1209600000L)))
                .build();
    }

    /** Topico de mensajes fallidos de audit.timeline. */
    @Bean
    NewTopic topicoAuditTimelineDlt() {
        StreamingProperties.Topico base = topologia.getAuditTimeline();

        return TopicBuilder.name(topologia.dltDe(base.getNombre()))
                .partitions(base.getParticiones())
                .replicas(base.getReplicas())
                .configs(Map.of(
                        TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE,
                        TopicConfig.RETENTION_MS_CONFIG, String.valueOf(1209600000L)))
                .build();
    }

    private NewTopic construir(StreamingProperties.Topico topico) {
        return TopicBuilder.name(topico.getNombre())
                .partitions(topico.getParticiones())
                .replicas(topico.getReplicas())
                .configs(Map.of(
                        TopicConfig.CLEANUP_POLICY_CONFIG, topico.getCleanupPolicy(),
                        TopicConfig.RETENTION_MS_CONFIG, String.valueOf(topico.getRetentionMs())))
                .build();
    }
}
