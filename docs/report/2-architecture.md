# 2. Arquitectura sin Ray

Esta sección parte de la arquitectura de la Fase 1, construida sobre Ray, y explica qué hacía Ray por nosotros. Después muestra cómo quedó el
servicio en Go de `native/` al quitarlo: los nodos, sus procesos, sus vías de comunicación y quién asume cada responsabilidad de Ray.

## 2.1 Punto de partida: la arquitectura con Ray

En la Fase 1 el curso pedía construir el prototipo sobre Ray, un marco de Python para programas distribuidos. Ray ejecuta **actores**:
objetos que viven en su propio proceso y cuyos métodos se llaman desde otros procesos como si fueran locales (`actor.metodo.remote(...)`). Ray
se encarga de arrancar esos procesos, darles nombre, llevar las llamadas de uno a otro y reiniciarlos si mueren.

En nuestro prototipo, Ray era un comodín que resolvía todo lo que ocurre entre procesos. Cada nodo DNS era un actor de Ray. Un programa
controlador (`RayCluster`) iniciaba el entorno de Ray en una máquina y creaba cinco actores por nombre, de `p18-n0` a `p18-n4`. El diagrama
muestra esa arquitectura: los clientes llegaban a los nodos por sockets propios, pero los nodos se hablaban entre sí, y el controlador con
ellos, a través de Ray.

```mermaid
flowchart TB
  driver["controlador RayCluster (pruebas y experimentos)"]
  clients["clientes DNS y administrador"]
  subgraph ray["entorno de ejecución de Ray, en una sola máquina"]
    direction LR
    a0["actor p18-n0<br/>núcleo: Raft, zonas, almacén"] <-- "tramas como llamadas de Ray<br/>(gRPC interno, pickle)" --> a1["actores p18-n1 a p18-n4<br/>(iguales)"]
  end
  driver -- "crea, reinicia y mata actores;<br/>estado, escrituras y fallos sin firmar" --> ray
  clients -- "DNS y HTTP firmado,<br/>por sockets propios" --> ray
```

Ray hacía por nosotros seis cosas:

- **Iniciar y reiniciar los procesos.** El controlador creaba cada actor con `.options(name).remote(spec)`, y Ray lo volvía a arrancar si
  moría (`max_restarts=-1`). Como al reiniciarlo le pasaba los mismos argumentos, el nodo preguntaba a Ray si era un reinicio
  (`was_current_actor_reconstructed`) para no creerse fundador del grupo otra vez.
- **Encontrar a los pares.** Un nodo buscaba a otro por su nombre con `ray.get_actor`.
- **Transportar los mensajes.** Una trama de Raft viajaba como una llamada a un método del par (`peer.deliver.remote(trama)`), por el gRPC
  interno de Ray y serializada con pickle.
- **Dar concurrencia dentro del nodo.** Ray atendía hasta 32 llamadas a la vez en hilos del actor.
- **Ofrecer un canal de control.** El controlador leía el estado, enviaba escrituras e inyectaba fallos con `ray.get`, sin firma.
- **Proteger el canal entre nodos.** Solo lo protegía el token del entorno de Ray; las tramas iban sin firmar.

Todo lo demás ya era nuestro: el núcleo (Raft, zonas, operaciones), el almacenamiento en disco y los servidores DNS y HTTP, que abrían sus
propios sockets. Una prueba de la Fase 1 (`tests/test_boundaries.py`) impedía que el núcleo importara Ray, así que Ray quedaba en tres lugares, todos
adaptadores: el actor del nodo, el controlador y los programas de pruebas.

El comodín también ocultaba problemas. Si se activaban los reintentos automáticos de Ray (`max_task_retries=-1`), una escritura podía
aplicarse dos veces, y por eso estaban desactivados. Su transporte escondía
que la primera trama enviada tras reiniciarse un par se perdía en una conexión muerta
([sección 6.2](6-evolution.md#62-de-ray-a-go)). Y todo el grupo corría dentro del entorno de Ray de una sola máquina.

**Qué cambia en la Fase 2.** Quitar Ray obliga a hacer explícito cada uno de esos servicios. Cada nodo pasa a ser un binario de Go en su propio
contenedor Docker. Lo arranca un lanzador propio, encuentra a sus pares por direcciones fijas en la configuración y se comunica con ellos por un
transporte TCP propio con tramas autenticadas; nadie lo reinicia de forma automática. Las secciones 2.2 a 2.4 describen esa arquitectura, y la
sección 2.5 indica, responsabilidad por responsabilidad, quién asume lo que hacía Ray.


## 2.2 Despliegue

Por defecto hay cinco contenedores (3, 7 o 9 si se pide), con un proceso nodo en cada uno. `python -m p18.adapters.deploy up` los inicia con `docker run` en una red propia,
sin Compose, orquestador, reinicio ni comprobación de salud ([operación](../operations.md)). Docker solo ejecuta procesos y proporciona la red; el resto lo decide nuestro código.

El diagrama muestra los cinco contenedores dentro de su red Docker, los clientes y los archivos en la máquina anfitriona, y los puertos por los
que cada cliente llega a los nodos.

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

La tabla resume qué expone cada nodo. Cada fila es un punto de acceso o un recurso, con el puerto o directorio donde se encuentra y quién puede
llegar a él. Solo DNS y administración se publican en el anfitrión; el puerto entre pares queda dentro de la red.

| Qué | Dónde | Quién llega a ello |
|------|-------|----------------|
| DNS, UDP y TCP | 5353, publicado en 127.0.0.1:5301–5305 | cualquier cliente DNS |
| Administración, HTTP/1.0 | 8800, publicado en 127.0.0.1:8801–8805 | el administrador, firmando |
| Pares, TCP | 7000, **no publicado** | los demás nodos, con MAC |
| Archivos | `/data`: `store/` (registro, estado duro, instantáneas, `hint`, `meta`) y `events.jsonl` | solo el nodo |
| Claves | `/keys`, solo lectura, modo 0600 | solo el nodo |

Los nodos no comparten memoria ni disco: cada uno es un proceso en su contenedor, con su propio directorio, y solo se comunican por la red. En
ese directorio, el **estado duro** es el término y el voto, que Raft guarda en disco antes de responder; `meta` indica que el nodo ya se inicializó y `hint` guarda el último índice confirmado que conoció. Los pares se indican por línea
de comandos (`--peer n2=172.x.y.11:7000`), sin nombres de Docker. Entre ellos viajan **tramas**: los mensajes de Raft, cada uno autenticado con un
MAC (código de autenticación de mensajes HMAC-SHA256) calculado con la clave del clúster. Un nodo sabe qué pares están vivos por las tramas que
recibe de ellos.

## 2.3 Estructura interna de un nodo

`p18-node` es un binario estático de Go que solo usa la biblioteca estándar; la imagen consiste en ese binario (unos 6 MB). El código se
organiza en paquetes (los módulos de Go) y se ejecuta en goroutines, los hilos ligeros de Go. El **núcleo** es la lógica del servicio (Raft,
zonas, operaciones) y no hace entrada ni salida. El **bucle** es la única goroutine que lo ejecuta; las demás se comunican con ella por colas
acotadas. Tras cada evento, el bucle publica una **vista**: una copia inmutable de las zonas y del régimen, de la que el servidor DNS responde
sin esperar al bucle.

El diagrama muestra un nodo por dentro: por dónde entran las tramas de los pares, las solicitudes administrativas y las consultas DNS, las colas
que las separan del bucle y lo que el bucle produce.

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

La tabla enumera las goroutines de un nodo. Cada fila indica cuántas hay, en qué paquete están y qué hacen. Solo el bucle llama al núcleo, y
el servidor DNS responde sin pasar por él.

| Goroutines | Paquete | Qué hacen |
|------------|---------|--------------|
| 1, el bucle | `internal/runtime` | Es la única que llama al núcleo. Procesa tramas, lotes de hasta 32 solicitudes y un tic cada 10 ms |
| 1 por par | `internal/runtime` | Envía desde una cola de 64. Un par lento solo retrasa su propia cola |
| 1 + 1 por conexión | `internal/transport` | Lee las tramas de los pares y las deja en el inbox |
| 1 lector UDP + 1 trabajador por CPU + 1 aceptador TCP + 1 por conexión (≤ 150, 16 por dirección) | `internal/dnsserver` | Responde desde la vista, sin pasar por el bucle. Con la cola llena, responde REFUSED |
| 1 aceptador + 1 por conexión hasta que llega su cabecera (≤ 256) + 8 trabajadores | `internal/adminhttp` | Verifica la firma y el permiso, espera al bucle (en lecturas, 5 s; luego 503) y registra la auditoría |
| 1 a la vez | `internal/runtime` | Codifica instantáneas fuera del bucle |

**La lógica es una función pura.** El núcleo (`internal/node`) recibe un evento y devuelve acciones; no tiene reloj, sockets, goroutines ni disco. `native/boundary_test.go`
falla si el núcleo importa `net`, `os`, `time`, `sync` o un adaptador. Por eso pudimos comparar Go y Python evento por evento (sección 3).

**La vista aísla al DNS.** La vista lleva las zonas, hasta cuándo está al día el nodo y las zonas divergentes. DNS la lee por un puntero atómico, sin cerrojo.

## 2.4 Canales de comunicación

Un nodo se comunica por cinco canales. Cada fila de la tabla es un canal, con su origen y destino, el protocolo, la forma de autenticación y
los límites que lo acotan. Todos los canales tienen límites explícitos; el último solo existe en las pruebas. El **JSON canónico** es una
codificación única de cada valor (claves ordenadas, sin espacios), de modo que un mismo mensaje da siempre los mismos bytes y su firma no depende
de quién lo escribió. `FileStore` es la interfaz que el núcleo define para el disco y que un adaptador implementa. El **arnés** es el programa
de pruebas en Python que arranca los nodos, inyecta fallos y comprueba las metas de cada escenario.

| Origen y destino | Protocolo | Autenticación | Acotado por |
|-----------|----------|----------------|------------|
| Cliente DNS a cualquier nodo | DNS UDP/TCP (RFC 1035, EDNS mínimo) | ninguna (datos públicos) | 1 024 datagramas en cola; 150 conexiones TCP, 16 por dirección; plazo de 2 s hasta el primer byte y 10 s de inactividad |
| Administrador al líder (a cualquier nodo para lecturas) | HTTP/1.0 y JSON | HMAC-SHA256 (±300 s), permisos por zona, respuesta firmada | 8 trabajadores, 32 por dirección (el exceso recibe 429); cuerpo 256 KiB; 100 escrituras/s; bloqueo tras 20 fallos |
| Nodo a nodo | Tramas `P18N` (JSON canónico) sobre TCP | MAC con la clave del clúster, verificada antes del núcleo | 1 MiB por trama; 64 por par; 1024 en el inbox |
| Nodo a su disco | interfaz `FileStore` | CRC-32 en registros, SHA-256 en instantáneas | segmentos de 8 MiB, dos instantáneas |
| Arnés de pruebas al nodo | canal de control, JSON por línea | token privado, tiempo constante | solo con `--faults --control` |

El modelo de confianza se deduce de la tabla. Los clientes DNS son anónimos: leen datos públicos y no pueden cambiar nada. Un administrador
solo puede escribir en las zonas que le permite su clave. Un nodo que tiene la clave del clúster es de plena confianza para los demás. El
operador de la máquina anfitriona y el disco también son de confianza: el servicio no se defiende de un nodo que miente ni de un disco que
confirma sin escribir (sección 1.6). Así, el plano de consultas (puerto 5353) queda separado del plano administrativo (puerto 8800), y solo este
último puede modificar el estado.

## 2.5 Sustitución de las responsabilidades de Ray

En la Fase 1 cada nodo era un actor de Ray. El [mapa de dependencias de Ray](../architecture/ray-dependency-map.md) enumera con evidencia lo que Ray hacía; la tabla indica quién lo hace ahora. Cada fila es una responsabilidad, con la forma en que la resolvía Ray en
la Fase 1, el elemento que la asume ahora y cómo lo hace. Los códigos entre paréntesis (A7, C8, T4…) remiten a los componentes de la sección 2.6.

| Responsabilidad que manejaba Ray | Fase 1 (Ray) | Ahora | Cómo |
|----------------------------|---------------|-----|-----|
| **Iniciar un proceso de nodo** | `.options(name).remote(spec)` | `p18-node` (A7), vía `deploy.py` o el arnés | Se recupera de su directorio y anuncia en su salida que arrancó; sale con 0, 1 o 2 |
| **Reiniciar un nodo muerto** | `max_restarts=-1` | Nadie, a propósito (`deploy start`) | Un bucle de reinicios ocultaría errores |
| **Distinguir un reinicio de un primer inicio** | `was_current_actor_reconstructed` | `meta` del nodo; `--bootstrap` (marca a los nodos fundadores, que forman el grupo desde cero) solo en el primer `up` | Un nodo sin archivos no vota hasta ponerse al día (DS-03 6.5) |
| **Encontrar un par** | `ray.get_actor` | `--peer ID=HOST:PORT` (A10) | Pertenencia estática: basta para 3 a 9 nodos |
| **Transportar las tramas** | gRPC de Ray | Nuestro TCP (A9) | Una conexión por par, un reenvío por cada conexión nueva y un reintento cada 0.25 s |
| **Confiar en el canal** | Token de Ray, tramas sin firmar | La clave del clúster | HMAC-SHA256 por trama |
| **Hilos dentro de un nodo** | Conjunto de 32 hilos | El entorno de ejecución (A8) | Un bucle y colas acotadas |
| **Las llamadas del controlador** (`ray.get` sobre status, admin, fault, stats) | Sin firmar | HTTP firmado (A4); control (A12) en pruebas | Un plazo agotado da Unknown, que se resuelve con el ID de operación |
| **Serializar lo que cruza una llamada** | pickle | JSON canónico (C8) | Go y Python escriben los mismos bytes (sección 3) |
| **Reintentar una llamada** | `max_task_retries=0` (con `-1`, escrituras dobles) | ID de operación y deduplicación replicada | Un solo efecto, aun tras cambiar de líder (C4) |
| **Inyección de fallos** | Solo `SIGKILL` | Envoltorios (T4) y `docker kill` | Particiones, pérdida, retardo, reloj, disco |

**No hizo falta:** planificación de tareas, almacén de objetos, ubicación ni autoescalado. Un grupo fijo de réplicas no mueve nada; la ubicación se reduce a un contenedor por nodo.

## 2.6 Componentes y responsables

La tabla asigna cada componente a una capa, a su paquete de Go y al carril de trabajo que lo construyó (A o B; cada carril es la parte del trabajo que llevó un integrante del equipo). El núcleo (C1 a
C8) es puro y no hace E/S; los adaptadores (A) lo conectan con la red, el disco y el proceso. Una celda vacía en la columna Capa indica que la
fila pertenece a la misma capa que la anterior.

| Capa | Componentes | Paquete de Go | Carril |
|-------|------------|------------|------|
| Núcleo (puro, sin E/S) | C1 nombres, códec, formas canónicas | `internal/dns` | B |
| | C2 modelo de zona y hash; archivos maestros (el formato de texto estándar de una zona) y estados de zona | `internal/zone` | B; archivos maestros A |
| | C3 resolvedor | `internal/resolver` | A |
| | C4 nodo | `internal/node` | B |
| | C5 Raft; estado replicado y deduplicación | `internal/raft`, `internal/state` | B |
| | C6 formatos del almacén y recuperación | `internal/store` | B |
| | C7 operaciones; núcleo de administración, firmas, auditoría, formato HTTP | `internal/ops`; `internal/admin` | B; A |
| | C8 tramas entre nodos; JSON canónico | `internal/msg`, `internal/canonical` | B |
| Adaptadores | A1 servidor DNS | `internal/dnsserver` | A |
| | A4 punto de acceso administrativo | `internal/adminhttp` | A |
| | A5 disco; A6 eventos; A8 entorno de ejecución; A9 transporte | `internal/fsstore`, `internal/obs`, `internal/runtime`, `internal/transport` | B |
| | A7 proceso del nodo; A10 configuración | `cmd/p18-node`, `internal/config` | B |
| Solo pruebas | A12 canal de control; T4 envoltorios de fallos | `internal/control`, `internal/faults` | B |
| Se mantienen en Python | A11 lanzador (`deploy.py`, `livecluster.py`), A13 cliente admin, el arnés de escenarios | `src/p18/adapters` | A13: A |

## 2.7 Verificación de la ausencia de Ray

- `go.mod` no tiene `require` (`TestOnlyTheStandardLibrary`).
- La imagen parte de `FROM scratch`: contiene un binario estático y nada en lo que delegar.
- El núcleo no accede a nada externo (`TestTheCoreReachesNothingOutside`, `TestTheCoreStartsNoGoroutine`).
- El arnés de Python maneja al nodo en Go solo mediante la línea de comandos, la línea de arranque y los puertos (`tests/test_go_live.py`, en CI).
