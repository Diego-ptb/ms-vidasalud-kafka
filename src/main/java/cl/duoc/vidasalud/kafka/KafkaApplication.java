package cl.duoc.vidasalud.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

import cl.duoc.vidasalud.kafka.config.DownstreamProperties;
import cl.duoc.vidasalud.kafka.config.StreamingProperties;

/**
 * Microservicio de streaming de VidaSalud.
 *
 * Es el unico del sistema que habla Kafka. Se hace cargo de:
 *
 *   - la topologia: dos topicos con sus particiones, replicas y politicas,
 *     mas sus topicos DLT
 *   - el productor: convierte los hechos de dominio en eventos
 *   - los consumidores: dos grupos independientes, reporteria y auditoria
 *   - la API REST de administracion de topicos y consumer groups
 *
 * Los microservicios de dominio no contienen ni una clase de Kafka, igual que
 * no contienen ninguna de RabbitMQ. Cuando este servicio consume un evento no
 * ejecuta logica de negocio: llama por HTTP al duenio de esos datos.
 */
@SpringBootApplication
@EnableConfigurationProperties({ StreamingProperties.class, DownstreamProperties.class })
public class KafkaApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaApplication.class, args);
    }
}
