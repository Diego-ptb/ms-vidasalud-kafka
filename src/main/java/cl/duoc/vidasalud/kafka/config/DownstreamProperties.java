package cl.duoc.vidasalud.kafka.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Microservicios de dominio a los que este servicio entrega el trabajo que
 * llega por los topicos.
 */
@ConfigurationProperties(prefix = "vidasalud.downstream")
public class DownstreamProperties {

    private String appointments = "http://localhost:8081";

    public String getAppointments() {
        return appointments;
    }

    public void setAppointments(String appointments) {
        this.appointments = appointments;
    }
}
