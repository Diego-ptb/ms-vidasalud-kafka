package cl.duoc.vidasalud.kafka.web;

import java.net.URI;
import java.util.List;
import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import cl.duoc.vidasalud.kafka.admin.GrupoMq;
import cl.duoc.vidasalud.kafka.admin.KafkaAdminService;
import cl.duoc.vidasalud.kafka.admin.TopicoMq;
import cl.duoc.vidasalud.kafka.web.dto.TopicRequest;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/**
 * Administracion de la plataforma de streaming.
 *
 *   GET    /api/kafka/topics              -> listado con particiones y replicas
 *   POST   /api/kafka/topics              -> crea un topico
 *   GET    /api/kafka/topics/{nombre}     -> detalle y configuracion
 *   PATCH  /api/kafka/topics/{nombre}     -> cambia retencion, limpieza, etc.
 *   POST   /api/kafka/topics/{nombre}/partitions -> amplia particiones
 *   DELETE /api/kafka/topics/{nombre}     -> lo borra
 *   GET    /api/kafka/consumer-groups     -> grupos y su estado
 *
 * El controlador no conoce el AdminClient: valida la entrada, llama a
 * {@link KafkaAdminService} y traduce el resultado a HTTP. Los errores los
 * convierte {@link ApiExceptionHandler}.
 */
@RestController
@RequestMapping("/api/kafka")
public class TopicAdminController {

    private final KafkaAdminService kafka;

    public TopicAdminController(KafkaAdminService kafka) {
        this.kafka = kafka;
    }

    // ---------------------------------------------------------------- topicos

    @GetMapping("/topics")
    public List<TopicoMq> listar() {
        return kafka.listarTopicos();
    }

    @GetMapping("/topics/{nombre}")
    public TopicoMq detalle(@PathVariable String nombre) {
        return kafka.describirTopico(nombre);
    }

    @PostMapping("/topics")
    public ResponseEntity<Map<String, Object>> crear(@Valid @RequestBody TopicRequest request) {
        String nombre = kafka.crearTopico(
                request.nombre(),
                request.particionesOPorDefecto(),
                request.replicasOPorDefecto(),
                request.cleanupPolicy(),
                request.retentionMs());

        return ResponseEntity
                .created(URI.create("/api/kafka/topics/" + nombre))
                .body(Map.of(
                        "nombre", nombre,
                        "particiones", request.particionesOPorDefecto(),
                        "replicas", request.replicasOPorDefecto(),
                        "mensaje", "Topico creado."));
    }

    /**
     * Cambia parametros de administracion de un topico ya creado.
     *
     * Util para ajustar la retencion sin recrear el topico, que obligaria a
     * perder los mensajes que ya tiene.
     */
    public record ConfigRequest(
            @NotNull(message = "Indica al menos una configuracion que cambiar.")
            Map<String, String> configuracion) {
    }

    @PatchMapping("/topics/{nombre}")
    public ResponseEntity<Map<String, Object>> configurar(
            @PathVariable String nombre,
            @Valid @RequestBody ConfigRequest request) {

        kafka.cambiarConfiguracion(nombre, request.configuracion());

        return ResponseEntity.ok(Map.of(
                "nombre", nombre,
                "configuracion", request.configuracion(),
                "mensaje", "Configuracion actualizada."));
    }

    /** Kafka solo permite aumentar particiones, nunca reducirlas. */
    public record ParticionesRequest(
            @NotNull(message = "Indica el numero de particiones.")
            @Min(value = 1, message = "El topico necesita al menos 1 particion.")
            Integer particiones) {
    }

    @PostMapping("/topics/{nombre}/partitions")
    public ResponseEntity<Map<String, Object>> ampliar(
            @PathVariable String nombre,
            @Valid @RequestBody ParticionesRequest request) {

        kafka.ampliarParticiones(nombre, request.particiones());

        return ResponseEntity.ok(Map.of(
                "nombre", nombre,
                "particiones", request.particiones(),
                "mensaje", "Particiones ampliadas."));
    }

    @DeleteMapping("/topics/{nombre}")
    public ResponseEntity<Void> borrar(@PathVariable String nombre) {
        kafka.borrarTopico(nombre);
        return ResponseEntity.noContent().build();
    }

    // -------------------------------------------------------- consumer groups

    @GetMapping("/consumer-groups")
    public List<GrupoMq> grupos() {
        return kafka.listarGrupos();
    }
}
