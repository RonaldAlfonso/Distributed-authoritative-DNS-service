# 2. Arquitectura sin Ray

Esta sección muestra los nodos, sus procesos y sus vías de comunicación, y quién asume cada responsabilidad de Ray. Describe el servicio en Go de `native/` en Docker.


> **Cómo llegamos aquí.** Cada reemplazo de Ray responde a un fallo: nuestros frames TCP destaparon un error que Ray ocultaba (p99 de conmutación de 3.8 s, [14](0-story.md#14-nuestras-propias-tramas-sobre-tcp-y-el-bug-que-ray-había-ocultado), [sección 0](0-story.md)) y el HTTP estándar dejaba sin turno al bucle ([15](0-story.md#15-nuestro-propio-servidor-http)).
> Docker perdió reinicio, chequeo de salud y nombres tras una auditoría ([16](0-story.md#16-docker-puede-ejecutar-los-procesos-y-no-decidir-nada)), y el nodo en Go traduce el de Python, verificado contra él ([18](0-story.md#18-go-como-traducción-comprobada-contra-python)).

## 2.1 El sistema desplegado

Cinco contenedores por defecto (3, 7 o 9 a pedido), un proceso nodo en cada uno. `python -m p18.adapters.deploy up` los inicia con `docker run` en una red propia,
sin Compose, orquestador, reinicio ni chequeo de salud ([operación](../operations.md)). Docker solo corre procesos y da red; el resto lo decide nuestro código.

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
| DNS, UDP y TCP | 5353, publicado en 127.0.0.1:5301–5305 | cualquier cliente DNS |
| Administración, HTTP/1.0 | 8800, publicado en 127.0.0.1:8801–8805 | el administrador, firmando |
| Pares, TCP | 7000, **no publicado** | los demás nodos, con MAC |
| Archivos | `/data`: `store/` (registro, estado duro, instantáneas, hint, meta) y `events.jsonl` | solo el nodo |
| Claves | `/keys`, solo lectura, modo 0600 | solo el nodo |

Los pares se dan por línea de comandos (`--peer n2=172.x.y.11:7000`), sin nombres de Docker; quién está vivo se sabe por los frames.

## 2.2 Dentro de un nodo

`p18-node` es un binario estático de Go, solo biblioteca estándar; la imagen es ese binario (unos 6 MB). Una goroutine posee la lógica; las demás le llegan por colas acotadas.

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
| 1, el bucle | `internal/runtime` | Única que llama al núcleo: frames, hasta 32 solicitudes en lote y un tick cada 10 ms |
| 1 por par | `internal/runtime` | Envía desde una cola de 64; un par lento retrasa solo la suya |
| 1 + 1 por conexión | `internal/transport` | Lee frames de los pares hacia el inbox |
| 1 lector UDP + 1 worker por CPU + 1 aceptador TCP + 1 por conexión (≤ 150, 16 por dirección) | `internal/dnsserver` (carril A) | Responde desde la vista, sin tocar el bucle; cola llena → REFUSED |
| 1 aceptador + 1 por conexión hasta que llega su cabecera (≤ 256) + 8 workers | `internal/adminhttp` (carril A) | Verifica firma y permiso, espera al bucle (lectura: 5 s, luego 503), audita |
| 1 a la vez | `internal/runtime` | Codifica instantáneas fuera del bucle |

**La lógica es una función pura.** El núcleo (`internal/node`) recibe un evento y devuelve acciones; no tiene reloj, sockets, goroutines ni disco. `native/boundary_test.go`
falla si importa `net`, `os`, `time`, `sync` o un adaptador. Por eso pudimos comparar Go y Python evento por evento (sección 3).

**La vista aísla a DNS.** Tras cada evento el bucle publica una vista inmutable (zonas, hasta cuándo está al día, zonas divergentes). DNS la lee por un puntero atómico, sin cerrojo.

## 2.3 Las vías de comunicación

| De → a | Protocolo | Autenticación | Acotado por |
|-----------|----------|----------------|------------|
| Cliente DNS → cualquier nodo | DNS UDP/TCP (RFC 1035, EDNS mínimo) | ninguna (datos públicos) | 1 024 datagramas en cola; 150 conexiones TCP, 16 por dirección; 2 s al primer byte, 10 s inactivo |
| Administrador → líder (cualquier nodo para lecturas) | HTTP/1.0 y JSON | HMAC-SHA256 (±300 s), permisos por zona, respuesta firmada | 8 workers, 32 por dirección (exceso → 429); cuerpo 256 KiB; 100 escrituras/s; bloqueo tras 20 fallos |
| Nodo → nodo | Frames `P18N` (JSON canónico) sobre TCP | MAC con la clave del clúster, verificada antes del núcleo | 1 MiB por frame; 64 por par; 1024 en el inbox |
| Nodo → su disco | puerto `FileStore` | CRC-32 en registros, SHA-256 en instantáneas | segmentos de 8 MiB, dos instantáneas |
| Arnés de pruebas → nodo | canal de control, JSON por línea | token privado, tiempo constante | solo con `--faults --control` |

## 2.4 Qué hacía Ray, y qué lo hace ahora

En la Fase 1 cada nodo era un actor de Ray. El [mapa de dependencias de Ray](../architecture/ray-dependency-map.md) enumera con evidencia lo que Ray hacía; la tabla dice quién lo hace ahora.

| Responsabilidad que manejaba Ray | Fase 1 (Ray) | Ahora | Cómo |
|----------------------------|---------------|-----|-----|
| **Iniciar un proceso de nodo** | `.options(name).remote(spec)` | `p18-node` (A7), vía `deploy.py` o el arnés | Se recupera de su directorio y escribe `ready`; sale con 0, 1 o 2 |
| **Reiniciar un nodo muerto** | `max_restarts=-1` | Nadie, a propósito (`deploy start`) | Un bucle de reinicios ocultaría errores |
| **Distinguir un reinicio de un primer inicio** | `was_current_actor_reconstructed` | `meta` del nodo; `--bootstrap` solo en el primer `up` | Sin archivos, no vota hasta ponerse al día (DS-03 6.5) |
| **Encontrar un par** | `ray.get_actor` | `--peer ID=HOST:PORT` (A10) | Pertenencia estática: basta para 3 a 9 nodos |
| **Transportar los frames** | gRPC de Ray | Nuestro TCP (A9) | Una conexión por par; un reenvío por conexión nueva; reintento cada 0.25 s |
| **Confiar en el canal** | Token de Ray, frames sin firmar | La clave del clúster | HMAC-SHA256 por frame |
| **Hilos dentro de un nodo** | Pool de 32 hilos | El runtime (A8) | Un bucle y colas acotadas |
| **Las llamadas del driver** (`ray.get` sobre status, admin, fault, stats) | Sin firmar | HTTP firmado (A4); control (A12) en pruebas | Timeout → Unknown, resuelto por ID de operación |
| **Serializar lo que cruza una llamada** | pickle | JSON canónico (C8) | Go y Python escriben los mismos bytes (sección 3) |
| **Reintentar una llamada** | `max_task_retries=0` (con `-1`, escrituras dobles) | ID de operación y deduplicación replicada | Un solo efecto, aun tras cambiar de líder (C4) |
| **Inyección de fallos** | Solo `SIGKILL` | Envoltorios (T4) y `docker kill` | Particiones, pérdida, retardo, reloj, disco |

**Siempre fue nuestro:** detección de fallos, replicación con Raft, durabilidad y recuperación, DNS, administración y observabilidad. El prototipo ya lo hacía y Go lo conserva.

**No hizo falta:** planificación de tareas, almacén de objetos, ubicación ni autoescalado. Un grupo fijo de réplicas no mueve nada; la ubicación se reduce a un contenedor por nodo.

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

- `go.mod` no tiene `require` (`TestOnlyTheStandardLibrary`).
- La imagen es `FROM scratch`: un binario estático, nada en quien delegar.
- El núcleo no sale de sí mismo (`TestTheCoreReachesNothingOutside`, `TestTheCoreStartsNoGoroutine`).
- El arnés de Python maneja al nodo en Go solo por línea de comandos, línea ready y puertos (`tests/test_go_live.py`, en CI).
