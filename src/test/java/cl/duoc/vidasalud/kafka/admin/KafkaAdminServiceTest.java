package cl.duoc.vidasalud.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import cl.duoc.vidasalud.kafka.config.StreamingProperties;

/**
 * Administracion de topicos con el AdminClient simulado: las pruebas no
 * necesitan un cluster levantado.
 *
 * Lo que vale la pena cubrir es que la API no se pueda usar para destruir la
 * topologia del sistema y que rechace configuraciones imposibles antes de
 * molestar al cluster.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class KafkaAdminServiceTest {

    @Mock
    private AdminClient admin;

    private StreamingProperties topologia;
    private KafkaAdminService service;

    @BeforeEach
    void setUp() {
        topologia = new StreamingProperties();
        topologia.getAppointmentsEvents().setNombre("appointments.events");
        topologia.getAuditTimeline().setNombre("audit.timeline");

        service = new KafkaAdminService(admin, topologia);

        // Cluster de 3 brokers, como el del caso.
        DescribeClusterResult cluster = org.mockito.Mockito.mock(DescribeClusterResult.class);
        lenient().when(cluster.nodes()).thenReturn(KafkaFuture.completedFuture(
                List.of(new Node(1, "kafka1", 9092),
                        new Node(2, "kafka2", 9093),
                        new Node(3, "kafka3", 9094))));
        lenient().when(admin.describeCluster()).thenReturn(cluster);
    }

    private void simularCreacionExitosa() {
        CreateTopicsResult resultado = org.mockito.Mockito.mock(CreateTopicsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.createTopics(anyCollection())).thenReturn(resultado);
    }

    @Test
    @DisplayName("Crear un topico lo declara con sus particiones, replicas y configuracion")
    void creaTopicoConSusParametros() {
        simularCreacionExitosa();

        service.crearTopico("demo.eventos", 3, (short) 3, "delete", 604800000L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<NewTopic>> captor = ArgumentCaptor.forClass(List.class);
        verify(admin).createTopics(captor.capture());

        NewTopic topico = captor.getValue().get(0);
        assertThat(topico.name()).isEqualTo("demo.eventos");
        assertThat(topico.numPartitions()).isEqualTo(3);
        assertThat(topico.replicationFactor()).isEqualTo((short) 3);
        assertThat(topico.configs())
                .containsEntry("cleanup.policy", "delete")
                .containsEntry("retention.ms", "604800000");
    }

    @Test
    @DisplayName("Mas replicas que brokers se rechaza antes de llamar al cluster")
    void rechazaReplicasImposibles() {
        // El cluster tiene 3 brokers: pedir 5 replicas no puede funcionar, y
        // es mejor decirlo claro que devolver el error crudo de Kafka.
        assertThatThrownBy(() -> service.crearTopico("demo.eventos", 3, (short) 5, "delete", null))
                .isInstanceOf(KafkaAdminService.SolicitudInvalida.class)
                .hasMessageContaining("no puede superar el numero de brokers");

        verify(admin, never()).createTopics(anyCollection());
    }

    @Test
    @DisplayName("Cero particiones se rechaza: seria un topico inservible")
    void rechazaCeroParticiones() {
        assertThatThrownBy(() -> service.crearTopico("demo.eventos", 0, (short) 3, "delete", null))
                .isInstanceOf(KafkaAdminService.SolicitudInvalida.class)
                .hasMessageContaining("al menos 1");

        verify(admin, never()).createTopics(anyCollection());
    }

    @Test
    @DisplayName("Borrar appointments.events se rechaza con 409")
    void protegeElTopicoDeEventos() {
        assertThatThrownBy(() -> service.borrarTopico("appointments.events"))
                .isInstanceOf(KafkaAdminService.OperacionNoPermitida.class)
                .hasMessageContaining("no se puede borrar");

        verify(admin, never()).deleteTopics(anyCollection());
    }

    @Test
    @DisplayName("Borrar audit.timeline tambien se rechaza")
    void protegeElTopicoDeAuditoria() {
        assertThatThrownBy(() -> service.borrarTopico("audit.timeline"))
                .isInstanceOf(KafkaAdminService.OperacionNoPermitida.class);

        verify(admin, never()).deleteTopics(anyCollection());
    }

    @Test
    @DisplayName("Cambiar la configuracion sin indicar nada se rechaza")
    void rechazaConfiguracionVacia() {
        assertThatThrownBy(() -> service.cambiarConfiguracion("demo.eventos", Map.of()))
                .isInstanceOf(KafkaAdminService.SolicitudInvalida.class)
                .hasMessageContaining("ninguna configuracion");
    }

    @Test
    @DisplayName("Un topico sin configuracion extra se crea igual")
    void creaTopicoSinConfiguracionOpcional() {
        simularCreacionExitosa();

        service.crearTopico("demo.simple", 1, (short) 1, null, null);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<NewTopic>> captor = ArgumentCaptor.forClass(List.class);
        verify(admin).createTopics(captor.capture());

        assertThat(captor.getValue().get(0).configs()).isEmpty();
    }

    @Test
    @DisplayName("Si el cluster no responde, el fallo se traduce a ClusterNoDisponible")
    void traduceElFalloDelCluster() {
        CreateTopicsResult resultado = org.mockito.Mockito.mock(CreateTopicsResult.class);
        KafkaFuture<Void> fallido = KafkaFuture.completedFuture(null)
                .thenApply(v -> {
                    throw new org.apache.kafka.common.errors.TimeoutException("sin respuesta");
                });
        when(resultado.all()).thenReturn(fallido);
        when(admin.createTopics(anyCollection())).thenReturn(resultado);

        assertThatThrownBy(() -> service.crearTopico("demo.eventos", 3, (short) 3, "delete", null))
                .isInstanceOf(KafkaAdminService.ClusterNoDisponible.class);
    }

    @Test
    @DisplayName("Un topico ajeno si se puede borrar")
    void borraTopicoNoProtegido() {
        DeleteTopicsResult resultado = org.mockito.Mockito.mock(DeleteTopicsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.deleteTopics(anyCollection())).thenReturn(resultado);

        var describe = org.mockito.Mockito.mock(org.apache.kafka.clients.admin.DescribeTopicsResult.class);
        when(describe.allTopicNames()).thenReturn(KafkaFuture.completedFuture(
                Map.of("demo.eventos", new org.apache.kafka.clients.admin.TopicDescription(
                        "demo.eventos", false, List.of()))));
        when(admin.describeTopics(anyCollection())).thenReturn(describe);
        when(admin.describeConfigs(any())).thenThrow(new RuntimeException("sin configs"));

        service.borrarTopico("demo.eventos");

        verify(admin).deleteTopics(anyCollection());
    }
}
