# ms-vidasalud-kafka

Microservicio de **streaming** del caso VidaSalud · DSY1107 Desarrollo Cloud Native I.

Es el **único servicio del sistema que habla Kafka**. Ningún otro microservicio incluye
el cliente ni contiene una sola clase de streaming, igual que ocurre con RabbitMQ en
`ms-vidasalud-rabbit-admin`.

| Responsabilidad | Dónde |
|---|---|
| **Topología**: 2 tópicos con sus particiones, réplicas y políticas, más sus DLT | `config/KafkaTopicsConfig` |
| **Cliente**: productor, consumidores y manejo de errores | `config/KafkaInfraConfig`, `config/KafkaClientConfig` |
| **Productor**: convierte hechos de dominio en eventos | `streaming/producer/EventoProducer` |
| **Consumidores**: dos grupos independientes | `streaming/consumer/**` |
| **Administración**: API REST de tópicos y consumer groups | `admin/KafkaAdminService` |

## RabbitMQ y Kafka no transportan lo mismo

Es la pregunta más probable de la defensa, y la respuesta no es "uno es cola y otro es
log":

| | RabbitMQ | Kafka |
|---|---|---|
| Transporta | **Trabajo** | **Hechos** |
| Ejemplo | "emite el ticket de la atención 7" | "la atención 7 pasó a CONFIRMADA" |
| Al consumirlo | desaparece de la cola | sigue ahí, cada grupo lleva su posición |
| Si hay dos interesados | compiten por el mensaje | cada uno lo recibe entero |
| Releer lo pasado | no se puede | sí, moviendo el offset |

Por eso la reportería y la auditoría van en Kafka: son dos lectores del mismo flujo que
no deben quitarse eventos. Y el ticket va en RabbitMQ: es una tarea con un responsable.

## Los dos tópicos

| Tópico | Particiones | Réplicas | cleanup.policy | Retención | Para qué |
|---|---|---|---|---|---|
| `appointments.events` | 3 | 3 | `delete` | 7 días | Fuente de verdad de lo que pasó |
| `audit.timeline` | 3 | 3 | `compact,delete` | 30 días | Quién hizo qué y cuándo |
| `*.DLT` | 3 | 3 | `delete` | 14 días | Eventos que fallaron |

**Las políticas no son iguales a propósito.** La auditoría usa `compact` para conservar
siempre el último evento de cada clave y se guarda mucho más tiempo, porque se consulta
meses después. Los eventos de atención se borran por antigüedad: lo que importa es la
secuencia reciente.

**3 particiones** permiten que hasta 3 instancias de un grupo procesen en paralelo.
**3 réplicas** hacen que el clúster tolere la caída de un broker sin perder datos — es
lo que justifica tener tres brokers y no uno.

## Los dos consumer groups

```
appointments.events ──→ grupo vidasalud-reporteria ──→ POST {appointments}/api/report/events
audit.timeline      ──→ grupo vidasalud-auditoria  ──→ POST {appointments}/api/audit/events
```

Son grupos **distintos**, y eso cambia el comportamiento:

- Cada grupo recibe **todos** los eventos de su tópico, de forma independiente del otro.
  Si compartieran grupo, cada evento llegaría a uno solo de los dos.
- Cada grupo lleva **sus propios offsets**. Si la auditoría se cae un rato, al volver
  retoma donde quedó sin afectar a la reportería, que siguió avanzando.
- **Dentro** de un grupo, las 3 particiones se reparten entre las instancias: una sola
  las atiende todas, tres se llevan una cada una. Eso es escalar sin duplicar trabajo.

Compruébalo en vivo:

```bash
curl http://localhost:8092/api/kafka/consumer-groups -H "X-Internal-Key: vidasalud-internal"
```

## El negocio no vive aquí

Al consumir un evento, este servicio **no** ejecuta lógica de negocio: llama por HTTP al
microservicio dueño de esos datos, con la clave interna compartida.

La razón es la misma que en el servicio de mensajería: la auditoría y la reportería son
datos de `ms-vidasalud-appointments`. Si este servicio escribiera en su base, tendría
credenciales que no le corresponden y se perdería el aislamiento de datos.

`DominioClient` traduce la respuesta para que el consumidor pueda decidir:

| Respuesta del dominio | Qué significa | Qué pasa |
|---|---|---|
| `2xx` | Procesado | El offset avanza |
| `4xx` | Evento inválido | `IllegalArgumentException` → **directo al DLT**, sin reintentos |
| `5xx` o sin respuesta | Fallo transitorio | Se reintenta 3 veces, luego al DLT |

## Manejo de errores

El `DefaultErrorHandler` de `KafkaClientConfig` reintenta 3 veces con 1 segundo de
espera y, si el evento sigue fallando, lo publica en el tópico DLT **conservando su
partición original**, para no romper el orden relativo de los eventos de una atención.

El límite importa más que en RabbitMQ. Allí un mensaje rechazado sale de la cola; aquí
un consumidor que falla sin parar se queda atascado en el mismo offset y **bloquea toda
la partición**. Mandarlo al DLT y seguir es lo que mantiene vivo el flujo.

Tres piezas más que evitan que un evento defectuoso tumbe el sistema:

- **`ErrorHandlingDeserializer`** envuelve al de JSON: un mensaje corrupto llega al error
  handler como un evento más, en vez de matar al consumidor.
- **Validación de payload** en cada listener: sin `atencionId` o sin estado, el evento se
  rechaza como definitivo.
- **`max.poll.records: 50`**: un lote pequeño evita que el consumidor tarde más que
  `max.poll.interval.ms` y el clúster lo expulse del grupo creyéndolo caído.

## Endpoints

### Publicación

| Método | Ruta | Quién llama |
|---|---|---|
| `POST` | `/api/kafka/events/atencion` | ms-vidasalud-appointments |

Un solo hecho produce **dos** eventos: uno en `appointments.events` y otro en
`audit.timeline`. La clave de partición es el id de la atención, así que todos sus
eventos caen en la misma partición y conservan el orden.

### Administración

| Método | Ruta | Descripción |
|---|---|---|
| `GET` | `/api/kafka/topics` | Listar con particiones, réplicas y configuración |
| `POST` | `/api/kafka/topics` | Crear un tópico |
| `GET` | `/api/kafka/topics/{nombre}` | Detalle |
| `PATCH` | `/api/kafka/topics/{nombre}` | Cambiar retención, limpieza, etc. |
| `POST` | `/api/kafka/topics/{nombre}/partitions` | Ampliar particiones |
| `DELETE` | `/api/kafka/topics/{nombre}` | Borrarlo |
| `GET` | `/api/kafka/consumer-groups` | Grupos, estado y miembros |

```bash
curl -X POST http://localhost:8092/api/kafka/topics \
  -H "X-Internal-Key: vidasalud-internal" \
  -H "Content-Type: application/json" \
  -d '{"nombre":"demo.eventos","particiones":3,"replicas":3,
       "cleanupPolicy":"delete","retentionMs":604800000}'
```

Cambiar la retención sin recrear el tópico, que obligaría a perder sus mensajes:

```bash
curl -X PATCH http://localhost:8092/api/kafka/topics/demo.eventos \
  -H "X-Internal-Key: vidasalud-internal" \
  -H "Content-Type: application/json" \
  -d '{"configuracion":{"retention.ms":"86400000"}}'
```

## Validación y protección

| Regla | Respuesta |
|---|---|
| Nombre obligatorio, solo `a-z A-Z 0-9 . - _`, máx. 249 | `400` |
| Particiones entre 1 y 50 | `400` |
| Réplicas entre 1 y 10, y **nunca más que brokers** | `400` |
| `cleanupPolicy` en `delete`, `compact` o `compact,delete` | `400` |
| Borrar `appointments.events` o `audit.timeline` | `409` |
| Clúster sin responder | `503` |

La comprobación de réplicas contra el número real de brokers se hace aquí y no se delega
a Kafka: pedir 3 réplicas en un clúster de 1 broker falla con un error críptico, y
conviene decirlo claro.

## Configuración del cliente

Lo que no es obvio, en `application.yml`:

| Propiedad | Valor | Por qué |
|---|---|---|
| `acks` | `all` | El líder espera a todas las réplicas sincronizadas. Un evento confirmado no se pierde aunque el líder caiga |
| `enable.idempotence` | `true` | Evita duplicados si un reintento llega dos veces al broker |
| `auto-offset-reset` | `earliest` | Un consumidor nuevo lee desde el principio: para auditoría no queremos huecos |
| `enable-auto-commit` | `false` | El offset se confirma tras procesar, no por temporizador |
| `max.in.flight...` | `5` | Más rompería el orden dentro de la partición con idempotencia activa |

| Variable | Por defecto |
|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092,localhost:9093,localhost:9094` |
| `MS_APPOINTMENTS_URL` | `http://localhost:8081` |
| `INTERNAL_KEY` | `vidasalud-internal` |

## Ejecutar

```bash
mvn spring-boot:run        # http://localhost:8092
mvn test                   # 21 pruebas, sin clúster ni red
```
