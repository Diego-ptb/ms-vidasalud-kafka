package cl.duoc.vidasalud.kafka.streaming.consumer.reporteria;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.time.Instant;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import cl.duoc.vidasalud.kafka.streaming.client.DominioClient;
import cl.duoc.vidasalud.kafka.streaming.events.AtencionEventDto;

/**
 * Lo que importa probar del consumidor no es Kafka, es su decision ante un
 * evento: cual procesa, cual rechaza de inmediato y cual deja que se reintente.
 *
 * Esa distincion es la que determina si un evento acaba en el topico DLT o
 * bloquea la particion, asi que va cubierta.
 */
@ExtendWith(MockitoExtension.class)
class AppointmentsEventsListenerTest {

    @Mock
    private DominioClient dominio;

    private AppointmentsEventsListener listener;

    @BeforeEach
    void setUp() {
        listener = new AppointmentsEventsListener(dominio);
    }

    private AtencionEventDto evento(Long id, String status) {
        return new AtencionEventDto(
                "atencion.confirmada", "evt-1", Instant.now(), "trace-1", "7",
                id, "Ana Perez", "ana@example.cl", 1L,
                Instant.now(), status, "BOX-01", "recepcion@vidasalud.cl");
    }

    @Test
    @DisplayName("Un evento valido se entrega a la reporteria")
    void entregaElEventoAlDominio() {
        listener.recibir(evento(7L, "CONFIRMADA"), 0, 15L);

        verify(dominio).alimentarReporteria(any());
    }

    @Test
    @DisplayName("Un evento sin id de atencion se rechaza sin llamar al dominio")
    void rechazaEventoSinId() {
        // IllegalArgumentException esta marcada como no reintentable: el error
        // handler la manda directo al topico DLT.
        assertThatThrownBy(() -> listener.recibir(evento(null, "CONFIRMADA"), 0, 15L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sin id de atencion");

        verify(dominio, never()).alimentarReporteria(any());
    }

    @Test
    @DisplayName("Un evento sin estado se rechaza: no sirve para calcular nada")
    void rechazaEventoSinEstado() {
        assertThatThrownBy(() -> listener.recibir(evento(7L, "  "), 0, 15L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sin estado");

        verify(dominio, never()).alimentarReporteria(any());
    }

    @Test
    @DisplayName("Un fallo transitorio del dominio se propaga para que se reintente")
    void propagaElFalloTransitorio() {
        // IllegalStateException no esta en la lista de no reintentables, asi
        // que el error handler la reintenta antes de rendirse.
        doThrow(new IllegalStateException("appointments caido"))
                .when(dominio).alimentarReporteria(any());

        assertThatThrownBy(() -> listener.recibir(evento(7L, "CONFIRMADA"), 0, 15L))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("Un rechazo definitivo del dominio no se reintenta")
    void noReintentaElRechazoDefinitivo() {
        doThrow(new IllegalArgumentException("el dominio rechazo el evento"))
                .when(dominio).alimentarReporteria(any());

        assertThatThrownBy(() -> listener.recibir(evento(7L, "CONFIRMADA"), 0, 15L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("El consumidor del DLT registra lo perdido sin reprocesar")
    void consumeElDlt() {
        assertThatCode(() -> listener.recibirDelDlt(evento(7L, "CONFIRMADA"), 3L))
                .doesNotThrowAnyException();

        verify(dominio, never()).alimentarReporteria(any());
    }

    @Test
    @DisplayName("El consumidor del DLT tolera un evento que ni siquiera se pudo deserializar")
    void elDltToleraEventoNulo() {
        assertThatCode(() -> listener.recibirDelDlt(null, 3L))
                .doesNotThrowAnyException();
    }
}
