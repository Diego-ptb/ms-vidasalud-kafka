package cl.duoc.vidasalud.kafka.admin;

/** Grupo de consumidores, con su estado y cuantos miembros tiene. */
public record GrupoMq(
        String grupo,
        String estado,
        int miembros) {
}
