package cl.duoc.vidasalud.kafka.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
import org.springframework.kafka.support.converter.ByteArrayJsonMessageConverter;
import org.springframework.kafka.support.converter.RecordMessageConverter;
import org.springframework.util.backoff.FixedBackOff;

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

    private static final Logger log = LoggerFactory.getLogger(KafkaInfraConfig.class);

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
     * Conversion de los bytes recibidos al DTO de cada flujo.
     *
     * Es la pieza que permite que cada topico lleve un tipo distinto. Un
     * JsonDeserializer tendria que saber de antemano a que clase convertir y
     * solo admite un tipo por defecto; este converter deduce el tipo de la
     * firma del metodo anotado con @KafkaListener.
     *
     * Por eso el consumidor de appointments.events recibe AtencionEventDto y
     * el de audit.timeline recibe AuditEventDto, sin configurar nada mas.
     */
    @Bean
    RecordMessageConverter jsonRecordConverter() {
        return new ByteArrayJsonMessageConverter();
    }

    /**
     * Fabrica de contenedores de los @KafkaListener de los topicos de trabajo.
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
            RecordMessageConverter converter,
            KafkaProperties propiedades) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory);
        factory.setRecordMessageConverter(converter);
        factory.setCommonErrorHandler(errorHandler);

        Integer concurrencia = propiedades.getListener().getConcurrency();
        factory.setConcurrency(concurrencia == null ? 1 : concurrencia);

        return factory;
    }

    /**
     * Fabrica aparte para los consumidores de los topicos DLT.
     *
     * Usa un manejador que registra el fallo y sigue, SIN reenviar a otro DLT.
     * Con la fabrica normal, un evento que falla en la DLT se reenviaria a una
     * DLT de la DLT, y de ahi a otra: una cascada de topicos basura que ademas
     * oculta el problema original.
     *
     * Un evento que ya esta en la DLT llego al final de su camino. Lo unico
     * que corresponde es dejar constancia.
     */
    @Bean
    ConcurrentKafkaListenerContainerFactory<String, Object> dltListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            RecordMessageConverter converter) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory);
        factory.setRecordMessageConverter(converter);

        // Sin reintentos y sin reenvio: se registra y se avanza el offset.
        DefaultErrorHandler soloRegistrar = new DefaultErrorHandler(
                (registro, excepcion) -> log.error(
                        "No se pudo procesar un evento ya descartado. topico={} particion={} "
                        + "offset={} clave={} motivo={}",
                        registro.topic(), registro.partition(), registro.offset(),
                        registro.key(), excepcion.getMessage()),
                new FixedBackOff(0L, 0L));

        factory.setCommonErrorHandler(soloRegistrar);
        factory.setConcurrency(1);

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
