package cl.duoc.vidasalud.kafka.admin;

import java.util.Map;

/**
 * Topico tal como lo reporta el cluster.
 *
 * {@code protegido} indica que forma parte de la topologia de VidaSalud: la
 * API lo muestra pero no lo deja borrar.
 */
public record TopicoMq(
        String nombre,
        int particiones,
        int replicas,
        Map<String, String> configuracion,
        boolean protegido) {
}
