package cl.duoc.vidasalud.kafka.admin;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import cl.duoc.vidasalud.kafka.config.StreamingProperties;

/**
 * Toda la administracion de la plataforma de streaming pasa por aqui.
 *
 * Los controladores llaman a metodos con nombre de intencion (crearTopico,
 * cambiarConfiguracion) y no conocen el AdminClient ni sus futuros. Si manana
 * se cambia de plataforma, se reescribe esta clase y los controladores quedan
 * igual.
 *
 * Todas las operaciones usan timeout: el AdminClient devuelve futuros que
 * pueden quedarse esperando indefinidamente si el cluster no responde, y una
 * API que se cuelga es peor que una que falla rapido.
 */
@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    /** Mas que esto, se asume que el cluster no esta respondiendo. */
    private static final int TIMEOUT_SEGUNDOS = 15;

    private final AdminClient admin;
    private final StreamingProperties topologia;

    public KafkaAdminService(AdminClient admin, StreamingProperties topologia) {
        this.admin = admin;
        this.topologia = topologia;
    }

    // ------------------------------------------------------------ excepciones

    /** El topico o grupo pedido no existe. */
    public static class NoEncontrado extends RuntimeException {
        public NoEncontrado(String mensaje) {
            super(mensaje);
        }
    }

    /** La operacion es valida pero no se permite en este sistema. */
    public static class OperacionNoPermitida extends RuntimeException {
        public OperacionNoPermitida(String mensaje) {
            super(mensaje);
        }
    }

    /** Lo pedido no tiene sentido para el cluster. */
    public static class SolicitudInvalida extends RuntimeException {
        public SolicitudInvalida(String mensaje) {
            super(mensaje);
        }
    }

    /** El cluster no responde o rechazo la operacion. */
    public static class ClusterNoDisponible extends RuntimeException {
        public ClusterNoDisponible(String mensaje, Throwable causa) {
            super(mensaje, causa);
        }
    }

    // ---------------------------------------------------------------- topicos

    /**
     * Crea un topico con sus parametros de administracion.
     *
     * El factor de replicacion no puede superar el numero de brokers: pedir 3
     * replicas en un cluster de 1 broker falla, y conviene decirlo claro en vez
     * de devolver el error crudo de Kafka.
     */
    public String crearTopico(String nombre, int particiones, short replicas,
                              String cleanupPolicy, Long retentionMs) {

        if (particiones < 1) {
            throw new SolicitudInvalida("El numero de particiones debe ser al menos 1.");
        }
        if (replicas < 1) {
            throw new SolicitudInvalida("El factor de replicacion debe ser al menos 1.");
        }

        int brokers = cantidadDeBrokers();
        if (replicas > brokers) {
            throw new SolicitudInvalida("El factor de replicacion (" + replicas
                    + ") no puede superar el numero de brokers del cluster (" + brokers + ").");
        }

        Map<String, String> configuracion = new java.util.HashMap<>();
        if (cleanupPolicy != null && !cleanupPolicy.isBlank()) {
            configuracion.put("cleanup.policy", cleanupPolicy);
        }
        if (retentionMs != null) {
            configuracion.put("retention.ms", String.valueOf(retentionMs));
        }

        NewTopic topico = new NewTopic(nombre, particiones, replicas).configs(configuracion);

        try {
            esperar(admin.createTopics(List.of(topico)).all());
            log.info("Topico creado: {} (particiones={}, replicas={}, config={})",
                    nombre, particiones, replicas, configuracion);
            return nombre;

        } catch (RuntimeException e) {
            if (causaEs(e, TopicExistsException.class)) {
                throw new OperacionNoPermitida("El topico " + nombre + " ya existe.");
            }
            throw e;
        }
    }

    /**
     * Agrega particiones a un topico.
     *
     * Kafka solo permite aumentar, nunca reducir: quitar particiones obligaria
     * a decidir que hacer con los mensajes que viven en ellas.
     */
    public void ampliarParticiones(String nombre, int particiones) {
        TopicoMq actual = describirTopico(nombre);

        if (particiones <= actual.particiones()) {
            throw new SolicitudInvalida("El topico " + nombre + " ya tiene "
                    + actual.particiones() + " particiones. Kafka solo permite aumentarlas.");
        }

        esperar(admin.createPartitions(
                Map.of(nombre, NewPartitions.increaseTo(particiones))).all());

        log.info("Topico {} ampliado a {} particiones", nombre, particiones);
    }

    /** Cambia parametros de un topico ya existente, como retencion o limpieza. */
    public void cambiarConfiguracion(String nombre, Map<String, String> cambios) {
        if (cambios == null || cambios.isEmpty()) {
            throw new SolicitudInvalida("No se indico ninguna configuracion que cambiar.");
        }
        describirTopico(nombre);

        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);

        List<AlterConfigOp> operaciones = cambios.entrySet().stream()
                .map(e -> new AlterConfigOp(
                        new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
                .toList();

        esperar(admin.incrementalAlterConfigs(Map.of(recurso, operaciones)).all());

        log.info("Configuracion del topico {} actualizada: {}", nombre, cambios);
    }

    /**
     * Borra un topico.
     *
     * @throws OperacionNoPermitida si es uno de los topicos del sistema;
     *         borrarlo dejaria a VidaSalud sin reporteria ni auditoria.
     */
    public void borrarTopico(String nombre) {
        if (esProtegido(nombre)) {
            throw new OperacionNoPermitida("El topico " + nombre
                    + " forma parte de la topologia de VidaSalud y no se puede borrar.");
        }
        describirTopico(nombre);

        esperar(admin.deleteTopics(List.of(nombre)).all());
        log.info("Topico borrado: {}", nombre);
    }

    /** Topicos del cluster, sin los internos de Kafka. */
    public List<TopicoMq> listarTopicos() {
        Set<String> nombres = esperar(admin.listTopics().names());

        List<String> visibles = nombres.stream()
                .filter(n -> !n.startsWith("__"))
                .sorted()
                .toList();

        if (visibles.isEmpty()) {
            return List.of();
        }

        Map<String, TopicDescription> descripciones =
                esperar(admin.describeTopics(visibles).allTopicNames());

        List<TopicoMq> resultado = new ArrayList<>();
        for (String nombre : visibles) {
            TopicDescription d = descripciones.get(nombre);
            if (d == null) {
                continue;
            }
            int replicas = d.partitions().isEmpty() ? 0 : d.partitions().get(0).replicas().size();
            resultado.add(new TopicoMq(nombre, d.partitions().size(), replicas,
                    configuracionDe(nombre), esProtegido(nombre)));
        }
        return resultado;
    }

    /** Detalle de un topico: particiones, replicas y su configuracion. */
    public TopicoMq describirTopico(String nombre) {
        try {
            TopicDescription d = esperar(
                    admin.describeTopics(List.of(nombre)).allTopicNames()).get(nombre);

            if (d == null) {
                throw new NoEncontrado("No existe el topico " + nombre);
            }

            int replicas = d.partitions().isEmpty() ? 0 : d.partitions().get(0).replicas().size();
            return new TopicoMq(nombre, d.partitions().size(), replicas,
                    configuracionDe(nombre), esProtegido(nombre));

        } catch (RuntimeException e) {
            if (causaEs(e, UnknownTopicOrPartitionException.class)) {
                throw new NoEncontrado("No existe el topico " + nombre);
            }
            throw e;
        }
    }

    // -------------------------------------------------------- consumer groups

    /**
     * Grupos de consumidores y su estado.
     *
     * Sirve para comprobar en vivo que la reporteria y la auditoria son dos
     * grupos distintos, cada uno con sus propios offsets.
     */
    public List<GrupoMq> listarGrupos() {
        java.util.Collection<ConsumerGroupListing> grupos = esperar(admin.listConsumerGroups().all());

        List<GrupoMq> resultado = new ArrayList<>();
        for (ConsumerGroupListing g : grupos) {
            resultado.add(new GrupoMq(
                    g.groupId(),
                    g.state().map(Enum::toString).orElse("DESCONOCIDO"),
                    0));
        }

        if (resultado.isEmpty()) {
            return resultado;
        }

        // Una segunda llamada da el numero real de miembros de cada grupo.
        var descripciones = esperar(admin.describeConsumerGroups(
                resultado.stream().map(GrupoMq::grupo).toList()).all());

        return resultado.stream()
                .map(g -> {
                    var d = descripciones.get(g.grupo());
                    return d == null ? g : new GrupoMq(g.grupo(), g.estado(), d.members().size());
                })
                .sorted((a, b) -> a.grupo().compareTo(b.grupo()))
                .toList();
    }

    // ------------------------------------------------------------- auxiliares

    private int cantidadDeBrokers() {
        return esperar(admin.describeCluster().nodes()).size();
    }

    private boolean esProtegido(String nombre) {
        return nombre.equals(topologia.getAppointmentsEvents().getNombre())
                || nombre.equals(topologia.getAuditTimeline().getNombre());
    }

    private Map<String, String> configuracionDe(String nombre) {
        try {
            ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
            Config config = esperar(admin.describeConfigs(List.of(recurso)).all()).get(recurso);

            if (config == null) {
                return Map.of();
            }

            Map<String, String> interesantes = new java.util.LinkedHashMap<>();
            for (String clave : List.of("cleanup.policy", "retention.ms", "min.insync.replicas")) {
                ConfigEntry entrada = config.get(clave);
                if (entrada != null && entrada.value() != null) {
                    interesantes.put(clave, entrada.value());
                }
            }
            return interesantes;

        } catch (RuntimeException e) {
            log.warn("No se pudo leer la configuracion del topico {}: {}", nombre, e.getMessage());
            return Map.of();
        }
    }

    /** Resuelve un futuro del AdminClient traduciendo sus fallos. */
    private <T> T esperar(org.apache.kafka.common.KafkaFuture<T> futuro) {
        try {
            return futuro.get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ClusterNoDisponible("Operacion interrumpida.", e);

        } catch (TimeoutException e) {
            throw new ClusterNoDisponible(
                    "El cluster de Kafka no respondio en " + TIMEOUT_SEGUNDOS + " segundos.", e);

        } catch (ExecutionException e) {
            Throwable causa = e.getCause() == null ? e : e.getCause();

            if (causa instanceof TopicExistsException
                    || causa instanceof UnknownTopicOrPartitionException) {
                throw new ClusterNoDisponible(causa.getMessage(), causa);
            }
            throw new ClusterNoDisponible(
                    "Kafka rechazo la operacion: " + causa.getMessage(), causa);
        }
    }

    private boolean causaEs(Throwable e, Class<? extends Throwable> tipo) {
        Throwable actual = e;
        while (actual != null) {
            if (tipo.isInstance(actual)) {
                return true;
            }
            actual = actual.getCause();
        }
        return false;
    }
}
