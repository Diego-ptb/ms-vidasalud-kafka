package cl.duoc.vidasalud.kafka.web.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * Peticion de creacion de un topico.
 *
 * La validacion es declarativa y Spring la aplica antes de que el metodo se
 * ejecute. Sin ella se podrian crear topicos con nombre vacio, con caracteres
 * que Kafka rechaza, o con cero particiones, que es un topico inservible.
 */
public record TopicRequest(

        @NotBlank(message = "El nombre del topico es obligatorio.")
        @Size(max = 249, message = "El nombre del topico no puede superar 249 caracteres.")
        @Pattern(
                regexp = "^[a-zA-Z0-9._-]+$",
                message = "El nombre del topico solo admite letras, numeros, punto, guion y guion bajo.")
        String nombre,

        /**
         * Particiones. Definen cuanto paralelismo admite el topico: dentro de
         * un grupo, cada particion la atiende un solo consumidor.
         */
        @Min(value = 1, message = "El topico necesita al menos 1 particion.")
        @Max(value = 50, message = "Mas de 50 particiones es excesivo para este sistema.")
        Integer particiones,

        /**
         * Factor de replicacion. No puede superar el numero de brokers; eso se
         * comprueba contra el cluster, porque aqui no se sabe cuantos hay.
         */
        @Min(value = 1, message = "El factor de replicacion debe ser al menos 1.")
        @Max(value = 10, message = "El factor de replicacion no puede superar 10.")
        Short replicas,

        @Pattern(
                regexp = "^(delete|compact|compact,delete|delete,compact)$",
                message = "cleanupPolicy debe ser delete, compact o compact,delete.")
        String cleanupPolicy,

        @Min(value = 60000, message = "La retencion minima es de 60000 ms (1 minuto).")
        Long retentionMs) {

    /** Tres particiones es el valor del caso. */
    public int particionesOPorDefecto() {
        return particiones == null ? 3 : particiones;
    }

    /** Tres replicas: el cluster tolera la caida de un broker. */
    public short replicasOPorDefecto() {
        return replicas == null ? (short) 3 : replicas;
    }
}
