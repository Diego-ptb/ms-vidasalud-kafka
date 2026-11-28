package cl.duoc.vidasalud.kafka.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;

/**
 * Clientes de Kafka, construidos a partir de lo definido en application.yml.
 *
 * Se declaran de forma explicita y no se deja todo a la autoconfiguracion por
 * dos razones: el tipo queda fijado en {@code <String, Object>}, que es el que
 * usan el productor y los consumidores, y el conjunto de piezas del cliente
 * queda visible en un solo archivo.
 *
 * Los valores siguen viniendo del yml: aqui solo se arman los objetos.
 */
@Configuration
public class KafkaInfraConfig {

    // ------------------------------------------------------------- productor

    @Bean
    ProducerFactory<String, Object> producerFactory(KafkaProperties propiedades) {
        return new DefaultKafkaProducerFactory<>(propiedades.buildProducerProperties(null));
    }

    @Bean
    KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> factory) {
        return new KafkaTemplate<>(factory);
    }

    // ----------------------------------------------------------- consumidores

    @Bean
    ConsumerFactory<String, Object> consumerFactory(KafkaProperties propiedades) {
        return new DefaultKafkaConsumerFactory<>(propiedades.buildConsumerProperties(null));
    }

    /**
     * Fabrica de contenedores de los @KafkaListener.
     *
     * Aqui se enchufa el manejo de errores: los consumidores no saben que
     * existen reintentos ni topicos DLT, y asi su codigo solo contiene la
     * logica del flujo.
     *
     * La concurrencia es cuantas hebras consumen en esta instancia. Con 3
     * particiones por topico, subirla a 3 haria que una sola instancia las
     * atendiera en paralelo; con 1, las atiende de a una.
     */
    @Bean
    ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            DefaultErrorHandler errorHandler,
            KafkaProperties propiedades) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);

        Integer concurrencia = propiedades.getListener().getConcurrency();
        factory.setConcurrency(concurrencia == null ? 1 : concurrencia);

        return factory;
    }

    // ---------------------------------------------------------------- admin

    /**
     * Cliente de administracion del cluster.
     *
     * Es lo que permite crear, describir y borrar topicos y consultar los
     * grupos de consumidores desde la API REST, sin depender de los scripts de
     * linea de comandos de Kafka.
     *
     * Spring lo cierra al apagar el contexto, porque AdminClient implementa
     * AutoCloseable y el metodo close() se infiere.
     */
    @Bean
    AdminClient adminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}
