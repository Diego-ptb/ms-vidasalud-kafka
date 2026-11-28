package cl.duoc.vidasalud.kafka.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Topologia de streaming: nombres de topicos, grupos de consumidores y los
 * parametros de administracion de cada flujo.
 *
 * Es la unica fuente de estos valores. Ni los productores ni los consumidores
 * escriben un nombre de topico: los leen de aqui, igual que ocurre con las
 * colas en el microservicio de mensajeria.
 *
 * Los parametros de cada topico no son iguales a proposito, porque los dos
 * flujos no sirven para lo mismo:
 *
 *   appointments.events  es la fuente de verdad de lo que paso. Se puede
 *                        borrar por antiguedad (cleanup.policy=delete), porque
 *                        lo que importa es la secuencia reciente.
 *
 *   audit.timeline       es el historial de quien hizo que. Usa compact para
 *                        conservar siempre el ultimo estado de cada clave, y
 *                        delete para que no crezca sin limite. Retencion mas
 *                        larga, porque una auditoria se consulta meses despues.
 */
@ConfigurationProperties(prefix = "vidasalud.streaming")
public class StreamingProperties {

    private Topico appointmentsEvents = new Topico();
    private Topico auditTimeline = new Topico();
    private Grupos grupos = new Grupos();

    /** Sufijo de los topicos de mensajes fallidos. */
    private String dltSuffix = ".DLT";

    /** Entregas fallidas toleradas antes de mandar el evento al topico DLT. */
    private int maxReintentos = 3;

    /** Espera entre reintentos, en milisegundos. */
    private long esperaReintentoMs = 1000;

    /** Definicion de un topico con sus parametros de administracion. */
    public static class Topico {
        private String nombre;
        private int particiones = 3;
        private short replicas = 3;

        /** delete, compact, o "compact,delete". */
        private String cleanupPolicy = "delete";

        /** Retencion en milisegundos. */
        private long retentionMs = 604800000L;

        public String getNombre() {
            return nombre;
        }

        public void setNombre(String nombre) {
            this.nombre = nombre;
        }

        public int getParticiones() {
            return particiones;
        }

        public void setParticiones(int particiones) {
            this.particiones = particiones;
        }

        public short getReplicas() {
            return replicas;
        }

        public void setReplicas(short replicas) {
            this.replicas = replicas;
        }

        public String getCleanupPolicy() {
            return cleanupPolicy;
        }

        public void setCleanupPolicy(String cleanupPolicy) {
            this.cleanupPolicy = cleanupPolicy;
        }

        public long getRetentionMs() {
            return retentionMs;
        }

        public void setRetentionMs(long retentionMs) {
            this.retentionMs = retentionMs;
        }
    }

    /**
     * Grupos de consumidores.
     *
     * Son dos y distintos a proposito. Cada grupo recibe TODOS los eventos del
     * topico al que se suscribe, de forma independiente del otro: asi la
     * reporteria y la auditoria procesan el mismo flujo sin quitarse mensajes.
     *
     * Dentro de un mismo grupo, en cambio, las particiones se reparten entre
     * las instancias. Por eso levantar una segunda replica del servicio dobla
     * la capacidad de proceso sin duplicar el trabajo.
     */
    public static class Grupos {
        private String reporteria = "vidasalud-reporteria";
        private String auditoria = "vidasalud-auditoria";

        public String getReporteria() {
            return reporteria;
        }

        public void setReporteria(String reporteria) {
            this.reporteria = reporteria;
        }

        public String getAuditoria() {
            return auditoria;
        }

        public void setAuditoria(String auditoria) {
            this.auditoria = auditoria;
        }
    }

    /** Nombre del topico DLT asociado a un topico de trabajo. */
    public String dltDe(String topico) {
        return topico + dltSuffix;
    }

    public Topico getAppointmentsEvents() {
        return appointmentsEvents;
    }

    public void setAppointmentsEvents(Topico appointmentsEvents) {
        this.appointmentsEvents = appointmentsEvents;
    }

    public Topico getAuditTimeline() {
        return auditTimeline;
    }

    public void setAuditTimeline(Topico auditTimeline) {
        this.auditTimeline = auditTimeline;
    }

    public Grupos getGrupos() {
        return grupos;
    }

    public void setGrupos(Grupos grupos) {
        this.grupos = grupos;
    }

    public String getDltSuffix() {
        return dltSuffix;
    }

    public void setDltSuffix(String dltSuffix) {
        this.dltSuffix = dltSuffix;
    }

    public int getMaxReintentos() {
        return maxReintentos;
    }

    public void setMaxReintentos(int maxReintentos) {
        this.maxReintentos = maxReintentos;
    }

    public long getEsperaReintentoMs() {
        return esperaReintentoMs;
    }

    public void setEsperaReintentoMs(long esperaReintentoMs) {
        this.esperaReintentoMs = esperaReintentoMs;
    }
}
