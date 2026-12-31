# 2. Arquitectura sin Ray

El curso pide que esta sección *diagrame los nodos, los procesos en cada nodo y sus vías de comunicación* y, *para cada responsabilidad
que manejaba Ray, explique qué componente la asume y cómo*. Todo lo que aparece aquí es el servicio en Go de `native/`, tal como corre en Docker.


> **Cómo llegamos aquí.** Cada reemplazo de Ray en 2.4 tiene un fallo detrás. Nuestros propios frames sobre TCP mostraron un error que Ray había ocultado, el
> primer frame perdido después de que un par se reinicia, que llevó el p99 de la conmutación por fallo a 3.8 s hasta que se corrigió (episodio [14](0-story.md#14-nuestras-propias-tramas-sobre-tcp-y-el-bug-que-ray-había-ocultado) de la [sección 0](0-story.md)).
> Nuestro propio servidor HTTP surgió de uno estándar que dejaba sin turno al bucle del nodo con un hilo por solicitud ([15](0-story.md#15-nuestro-propio-servidor-http)). Docker perdió su política
> de reinicio, su chequeo de salud y su servicio de nombres después de una auditoría de lo que decidía por nosotros ([16](0-story.md#16-docker-puede-ejecutar-los-procesos-y-no-decidir-nada)). Y el nodo en Go es una traducción del
> nodo en Python, verificada contra su comportamiento registrado, no un diseño nuevo ([18](0-story.md#18-go-como-traducción-comprobada-contra-python)).

## 2.1 El sistema desplegado

Un grupo son cinco contenedores por defecto (3, 7 o 9 a pedido), cada uno con un proceso: el nodo. Los inicia
`python -m p18.adapters.deploy up` con un `docker run` simple para cada uno, en una red propia, sin archivo de Compose, sin orquestador,
sin política de reinicio y sin chequeo de salud ([operación](../operations.md)). Docker corre los procesos y les da una red, y no decide nada
más: quién es miembro, quién lidera, cuándo se sospecha de un nodo y qué pasa entonces lo decide nuestro código.

```mermaid
flowchart LR
  subgraph host["máquina anfitriona"]
    dig["dig / resolver"]
    admin["administrador<br/>(cliente admin)"]
    subgraph net["red Docker p18-net, una /24 propia, direcciones fijas"]
      n1["contenedor p18-n1<br/>proceso p18-node<br/>172.x.y.10"]
      n2["contenedor p18-n2<br/>172.x.y.11"]
      n3["contenedor p18-n3<br/>172.x.y.12"]
      n4["contenedor p18-n4<br/>172.x.y.13"]
      n5["contenedor p18-n5<br/>172.x.y.14"]
    end
    disk1[("data/n1<br/>store + events")]
    keys[("keys/<br/>cluster.key, admin-keys.json")]
  end
  dig -- "DNS UDP/TCP, puerto del anfitrión 5301..5305 → 5353" --> n1 & n2 & n3 & n4 & n5
  admin -- "HTTP firmado, puerto del anfitrión 8801..8805 → 8800" --> n1
  n1 <-- "frames sobre TCP 7000, MAC con la clave del clúster<br/>(igual entre cada par de nodos)" --> n2 & n3 & n4 & n5
  n1 --- disk1
  keys -. "montaje de solo lectura /keys" .- n1
```

| Qué | Dónde | Quién llega a ello |
|------|-------|----------------|
| DNS, UDP y TCP | puerto 5353 en el contenedor, publicado en 127.0.0.1:5301 a 5305 | cualquier cliente DNS |
| Administración, HTTP/1.0 | puerto 8800, publicado en 127.0.0.1:8801 a 8805 | el administrador, con una solicitud firmada |
| Pares, TCP | puerto 7000, **no publicado**: solo los demás contenedores de la red | los demás nodos, cada frame con una MAC |
| Archivos | `/data` en el contenedor, un directorio del anfitrión por nodo: `store/` (registro (log), estado duro, instantáneas (snapshots), hint, meta) y `events.jsonl` | solo el nodo |
| Claves | `/keys`, de solo lectura: la clave del clúster y las claves de los administradores, cada archivo en modo 0600 | solo el nodo |

Un nodo encuentra a sus pares por la dirección que recibe en su línea de comandos (`--peer n2=172.x.y.11:7000`). No se resuelve ningún nombre a través de Docker, y
nada le dice a un nodo quién está vivo: lo descubre por los frames que recibe.

## 2.2 Dentro de un nodo

Un nodo es un proceso de Go, `p18-node`, compilado solo con la biblioteca estándar en un binario estático; la imagen contiene ese binario y nada más
(unos 6 MB). Dentro, una goroutine es dueña de la lógica y todas las demás goroutines llegan a ella a través de colas acotadas.

```
                     ┌─────────────────────────────── p18-node (un proceso) ────────────────────────────────┐
 pares ──TCP 7000──► │ servidor de pares: 1 aceptador + 1 goroutine por conexión (≤ 64)                      │
                     │      │ Deliver(frame): marcado con su hora de llegada, nunca bloquea                 │
                     │      ▼                                                                                │
                     │  inbox (1024 frames; lleno → se descarta el más nuevo y se cuenta)                    │
 administrador ────► │  endpoint HTTP ──► cola admin (256; llena → 429 enseguida)┐                           │
 (puerto 8800)       │                                                            ▼                          │
                     │                     ┌──────────── EL BUCLE (1 goroutine) ──────────────┐             │
                     │   reloj: Tick ────► │ posee el núcleo: Raft, máquina de estados, store, │             │
                     │   cada 10 ms        │ frames; todos los que esperan, ≤ 32 solicitudes   │             │
                     │                     └──┬───────────┬──────────────┬─────────────┬──────┘             │
                     │       Send(peer,frame) │   Publish(view)    AdminReply       PrepareSnapshot           │
                     │                        ▼           ▼              ▼             ▼                     │
                     │  1 cola (64) + 1 goroutine    puntero atómico  handler HTTP  1 goroutine codifica,     │
                     │  por par → emisor TCP          a la vista      en espera     resultado al bucle        │
                     │                                    │                                                  │
 clientes DNS ─────► │  servidor DNS: lector UDP + 1 worker por CPU + aceptador TCP (≤150 conexiones) ─ lee ┘  │
 (puerto 5353)       │                                                                                       │
                     │  disco: store → fsstore (fsync por el descriptor que escribió) en /data/store         │
                     │  eventos: líneas JSON a /data/events.jsonl y a la salida estándar (docker logs)       │
                     └───────────────────────────────────────────────────────────────────────────────────────┘
```

| Goroutines | Paquete | Qué hacen |
|------------|---------|--------------|
| 1, el bucle | `internal/runtime` | La única que llama al núcleo del nodo. En cada vuelta toma todos los frames que llegaron antes de la vuelta (normalmente 64 como máximo; más solo después de una pausa, para que ninguno se procese después del tick), hasta 32 solicitudes (las escrituras tomadas juntas forman un lote: una escritura del registro, un frame a cada par) y un tick cada 10 ms; ejecuta las acciones que devuelve el núcleo |
| 1 por par | `internal/runtime` | Envía los frames de ese par desde una cola de 64; un AppendEntries más nuevo reemplaza a uno que todavía espera. Un par caído o lento retrasa solo su propia cola |
| 1 + 1 por conexión | `internal/transport` | Acepta las conexiones de los pares y lee frames con prefijo de longitud hacia el inbox |
| 1 lector UDP + 1 worker por CPU + 1 aceptador TCP + 1 por conexión (≤ 150, 16 por dirección) | `internal/dnsserver` (carril A) | Lee las consultas DNS y las responde desde la vista publicada, sin tocar nunca el bucle; cuando la cola de datagramas está llena, el lector responde REFUSED de inmediato |
| 1 aceptador + 1 por conexión hasta que llega su cabecera (≤ 256) + 8 workers | `internal/adminhttp` (carril A) | Una conexión recibe un worker solo cuando ha llegado su cabecera. El worker verifica la firma y el permiso, espera la respuesta del bucle a una escritura o una lectura (5 s como máximo para una lectura, después 503) y escribe el registro de auditoría antes de responder |
| 1 a la vez | `internal/runtime` | Codifica una instantánea fuera del bucle, para que un estado grande nunca detenga los latidos (heartbeats) |

**La lógica es una función pura.** El núcleo del nodo (`internal/node`) no tiene reloj, ni sockets, ni goroutines, ni disco propios: recibe un
evento (un tick, un frame, un lote de solicitudes, una lectura, una instantánea preparada) y devuelve acciones (enviar un frame, responder, publicar una vista, preparar una
instantánea, detenerse). Todo lo que toca el mundo está en el runtime y los adaptadores. Una prueba (`native/boundary_test.go`) falla si un paquete
del núcleo importa `net`, `os`, `time`, `sync` o un adaptador, o si inicia una goroutine. Esto es lo que nos permitió comparar el nodo en Go con el nodo en Python
evento por evento (sección 3).

**La vista es la forma en que DNS no estorba.** Después de cada evento, el bucle publica una vista inmutable: las zonas, el momento hasta el cual el nodo
puede probar que está al día, y las zonas que se encontraron divergentes. Los workers de DNS la leen a través de un puntero atómico sin cerrojo, y responden según el régimen que
indica en el momento de la consulta.

## 2.3 Las vías de comunicación

| De → a | Protocolo | Autenticación | Acotado por |
|-----------|----------|----------------|------------|
| Cliente DNS → cualquier nodo | DNS sobre UDP y TCP (RFC 1035, EDNS mínimo) | ninguna (datos públicos) | una cola de 1 024 datagramas, que se responde REFUSED de inmediato cuando está llena; 150 conexiones TCP, 16 por dirección (por /64 en IPv6), 2 s para el primer byte, 10 s de inactividad o para un mensaje |
| Administrador → líder (cualquier nodo para lecturas) | HTTP/1.0 y JSON | HMAC-SHA256 sobre método, ruta, hora, ID de clave y hash del cuerpo, dentro de ±300 s; permisos por zona; la respuesta también va firmada | 8 workers y 32 conexiones en cola, 256 conexiones esperando su cabecera, 32 por dirección (por encima de cualquiera de ellos, 429 de inmediato); 5 s para la cabecera; una cabecera de 16 KiB, un cuerpo de 256 KiB; 256 solicitudes en cola para el bucle, 100 escrituras por segundo; un bloqueo de un minuto después de 20 fallos en un minuto desde una dirección |
| Nodo → nodo | Nuestros frames (cabecera `P18N`, cuerpo en JSON canónico, MAC HMAC-SHA256) sobre TCP, cada uno precedido por su longitud | la clave del clúster: un frame con una MAC incorrecta se descarta antes de llegar al núcleo | 1 MiB por frame; 64 conexiones; 64 frames en cola por par; 1024 frames en el inbox |
| Nodo → su disco | archivos a través del puerto `FileStore` | los archivos son del nodo; sus registros llevan un CRC-32 y las instantáneas un SHA-256 | segmentos de 8 MiB, las dos instantáneas más nuevas |
| Arnés de pruebas → nodo | el canal de control: una línea JSON por solicitud sobre TCP | un token de un archivo privado, comparado en tiempo constante | solo con `--faults --control`; nunca en un despliegue |

## 2.4 Qué hacía Ray, y qué lo hace ahora

En la Fase 1 cada nodo era un actor de Ray. El [mapa de dependencias de Ray](../architecture/ray-dependency-map.md) enumera, con evidencia, cada
responsabilidad que Ray manejaba para el servicio. Esto es quién maneja cada una ahora.

| Responsabilidad que manejaba Ray | Fase 1 (Ray) | Ahora | Cómo |
|----------------------------|---------------|-----|-----|
| **Iniciar un proceso de nodo** | `.options(name).remote(spec)` iniciaba un proceso worker con sus argumentos | `p18-node` (A7), iniciado por `deploy.py` con `docker run`, o por el arnés de pruebas como un proceso | El nodo lee su configuración de su línea de comandos, se recupera desde su directorio y abre sus puertos; escribe una línea `ready` cuando escucha y termina con 0 ante SIGTERM, con 1 ante archivos en los que no puede confiar, con 2 ante un argumento incorrecto |
| **Reiniciar un nodo muerto** | `max_restarts=-1`: Ray volvía a iniciar el actor, con los mismos argumentos | Nadie, a propósito: no hay política de reinicio. Lo inicia el operador o la prueba (`deploy start`) | Un nodo muerto sigue muerto hasta que alguien decide; entonces se recupera desde sus archivos. Un bucle de reinicios ocultaría un error |
| **Distinguir un reinicio de un primer inicio** | `was_current_actor_reconstructed` | Los propios archivos del nodo: `meta` dice si se creó como fundador o si se unió; `--bootstrap` se da solo en el primer `up` de un grupo | Un nodo que vuelve sin archivos se está uniendo: no vota hasta que un líder lo haya puesto al día (DS-03 6.5) |
| **Encontrar un par** | El nombre del actor en un namespace de Ray, `ray.get_actor` | La configuración (A10): `--peer ID=HOST:PORT` con direcciones fijas | El grupo es la configuración; sin registro de servicios, sin gossip. La pertenencia estática basta para un grupo fijo de 3 a 9, y no deja nada que se pueda descubrir mal |
| **Transportar los frames** | `peer.deliver.remote(frame)`: nuestros bytes dentro del propio protocolo de Ray (gRPC) | Nuestro transporte TCP (A9) | Una conexión por par; una longitud de 4 bytes antes de cada frame; una conexión que el par cerró se detecta antes de la escritura y se reemplaza de inmediato; una escritura fallida se envía una vez más por una conexión nueva; 0.5 s para conectar y un intento cada 0.25 s hacia un par que está caído |
| **Confiar en el canal** | Un token de Ray para todo el runtime; frames sin firmar | La clave del clúster | Cada frame lleva un HMAC-SHA256 con la clave del grupo, que se verifica antes de que el frame entre al núcleo; el archivo de la clave debe ser privado |
| **Hilos dentro de un nodo** | El pool de 32 hilos del actor | El runtime (A8) | Una goroutine del bucle es dueña del núcleo; DNS, HTTP y los pares tienen sus propias goroutines y hablan con el bucle a través de colas acotadas |
| **Las llamadas del driver** (`ray.get` sobre status, admin, fault, stats) | Llamadas de Ray, sin firmar | El endpoint HTTP firmado (A4) para la administración; el canal de control (A12) solo para el arnés de pruebas | Lo que significa un timeout lo define el contrato: resultado Unknown, que se resuelve por el ID de operación |
| **Serializar lo que cruza una llamada** | Ray serializaba la llamada con pickle | Nuestros formatos (C8, JSON canónico) | Los frames y las operaciones están especificados byte a byte; el nodo en Go escribe los mismos bytes que el nodo en Python (sección 3) |
| **Reintentar una llamada** | Desactivado (`max_task_retries=0`): con `-1` Ray ejecutaba una escritura dos veces | Nuestro: el ID de operación y la tabla de deduplicación en el estado replicado | Un reintento con el mismo ID tiene un solo efecto, después de cualquier cambio de líder (C4) |
| **Inyección de fallos** | Un `SIGKILL` del worker; nada más fino, ya que los frames viajaban dentro de Ray | Los envoltorios de fallos (T4) y `docker kill` | Particiones, pérdida, duplicación, retardo, deriva del reloj, pausas, puntos de caída del disco, un disco que falla o es lento: comandos en el canal de control de un nodo de prueba |

**Lo que Ray nunca hizo por nosotros, y sigue siendo nuestro:** la detección de fallos (latidos, timeouts de elección, Pre-Vote, leases (arrendamientos) y regímenes), la replicación
y la consistencia (el registro de Raft, la confirmación por mayoría, la máquina de estados), la durabilidad y la recuperación (el store: registros con CRC-32, instantáneas, una recuperación
que lo verifica todo antes de reparar nada), DNS, la administración y su seguridad, la observabilidad. El mapa de dependencias muestra que el
prototipo ya hacía todo esto en su propio código; el servicio en Go lo conserva tal como estaba.

**Lo que Ray ofrecía y el servicio nunca necesitó:** planificación de tareas, el almacén de objetos, la ubicación y el autoescalado. Un servicio autoritativo
replicado es un grupo fijo de réplicas de larga vida sin nada que mover, así que la ubicación se reduce a dominios de fallo (aquí, un contenedor por nodo).

## 2.5 Las partes, y quién las construyó

| Capa | Componentes | Paquete de Go | Carril |
|-------|------------|------------|------|
| Núcleo (puro, sin E/S) | C1 nombres, códec, formas canónicas | `internal/dns` | B |
| | C2 modelo de zona y hash; archivos maestros y estados de zona | `internal/zone` | B; archivos maestros A |
| | C3 resolver | `internal/resolver` | A |
| | C4 nodo | `internal/node` | B |
| | C5 Raft; estado replicado y deduplicación | `internal/raft`, `internal/state` | B |
| | C6 formatos del store y recuperación | `internal/store` | B |
| | C7 operaciones; núcleo de administración, firmas, auditoría, formato HTTP | `internal/ops`; `internal/admin` | B; A |
| | C8 frames entre nodos; JSON canónico | `internal/msg`, `internal/canonical` | B |
| Adaptadores | A1 servidor DNS | `internal/dnsserver` | A |
| | A4 endpoint administrativo | `internal/adminhttp` | A |
| | A5 disco; A6 eventos; A8 runtime; A9 transporte | `internal/fsstore`, `internal/obs`, `internal/runtime`, `internal/transport` | B |
| | A7 proceso del nodo; A10 configuración | `cmd/p18-node`, `internal/config` | B |
| Solo pruebas | A12 canal de control; T4 envoltorios de fallos | `internal/control`, `internal/faults` | B |
| Se mantienen en Python | A11 lanzador (`deploy.py`, `livecluster.py`), A13 cliente admin, el arnés de escenarios | `src/p18/adapters` | A13: A |

## 2.6 Cómo sabemos que Ray no volvió

- El módulo de Go no tiene ninguna dependencia fuera de la biblioteca estándar: `go.mod` no tiene `require`, y `TestOnlyTheStandardLibrary` falla en caso contrario.
- La imagen del nodo es `FROM scratch` con un binario estático: no hay nada más en ella en quien delegar.
- El núcleo no llega a nada fuera de sí mismo (`TestTheCoreReachesNothingOutside`, `TestTheCoreStartsNoGoroutine`).
- El mismo arnés que juzgó al nodo en Python maneja al nodo en Go solo a través de su línea de comandos, su línea ready y sus puertos
  (`tests/test_go_live.py`, ejecutado por CI): si el nodo en Go dependiera de algo que el arnés no le da, no arrancaría.
