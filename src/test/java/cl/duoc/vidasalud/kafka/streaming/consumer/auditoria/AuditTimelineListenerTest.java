package cl.duoc.vidasalud.kafka.streaming.consumer.auditoria;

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
import cl.duoc.vidasalud.kafka.streaming.events.AuditEventDto;

@ExtendWith(MockitoExtension.class)
class AuditTimelineListenerTest {

    @Mock
    private DominioClient dominio;

    private AuditTimelineListener listener;

    @BeforeEach
    void setUp() {
        listener = new AuditTimelineListener(dominio);
    }

    private AuditEventDto evento(Long id, String tipo) {
        return new AuditEventDto(
                "audit.atencion", "evt-9", Instant.now(), "trace-9", "7",
                id, tipo, "recepcion@vidasalud.cl", "detalle");
    }

    @Test
    @DisplayName("Un evento valido se entrega al timeline")
    void entregaElEventoAlDominio() {
        listener.recibir(evento(7L, "APPOINTMENT_CONFIRMADA"), 1, 42L);

        verify(dominio).registrarEnAuditoria(any());
    }

    @Test
    @DisplayName("Un evento sin id de atencion se rechaza sin llamar al dominio")
    void rechazaEventoSinId() {
        assertThatThrownBy(() -> listener.recibir(evento(null, "APPOINTMENT_CONFIRMADA"), 1, 42L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sin id de atencion");

        verify(dominio, never()).registrarEnAuditoria(any());
    }

    @Test
    @DisplayName("Un evento sin tipo se rechaza: un timeline sin accion no sirve")
    void rechazaEventoSinTipo() {
        assertThatThrownBy(() -> listener.recibir(evento(7L, ""), 1, 42L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sin tipo");

        verify(dominio, never()).registrarEnAuditoria(any());
    }

    @Test
    @DisplayName("Un fallo transitorio se propaga para que se reintente")
    void propagaElFalloTransitorio() {
        doThrow(new IllegalStateException("appointments caido"))
                .when(dominio).registrarEnAuditoria(any());

        assertThatThrownBy(() -> listener.recibir(evento(7L, "APPOINTMENT_CERRADA"), 1, 42L))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("El consumidor del DLT registra el hueco sin reprocesar")
    void consumeElDlt() {
        assertThatCode(() -> listener.recibirDelDlt(evento(7L, "APPOINTMENT_CERRADA"), 5L))
                .doesNotThrowAnyException();

        verify(dominio, never()).registrarEnAuditoria(any());
    }
}
