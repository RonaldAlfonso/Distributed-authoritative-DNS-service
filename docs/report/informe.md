# Servicio DNS autoritativo distribuido: la arquitectura sin Ray

**Camilo Humberto Pérez Fleita y Ronald Alfonso Pérez**  
Facultad de Matemática y Computación, Universidad de La Habana  
Sistemas Distribuidos 2026, proyecto P18

> Este archivo reúne las secciones de [secciones/](secciones/) en un solo documento y lo genera `python3 docs/report/lncs/build.py`: no se edita a mano. La edición LNCS es [informe.pdf](informe.pdf).

**Resumen.** Este informe describe un servicio DNS autoritativo [2, 3] replicado en un grupo fijo de cinco nodos, escrito en Go con solo la biblioteca estándar, que reemplaza al prototipo de la primera entrega construido sobre Ray. Cada cambio de zona pasa por un registro replicado con confirmación por mayoría (Raft con Pre-Vote [1]): un cambio aceptado sobrevive al fallo de cualesquiera dos nodos, y cada escritura termina como aceptada, rechazada, denegada o desconocida, con un ID de operación que la aplica como máximo una vez. Cada nodo responde consultas DNS desde su propia copia en uno de tres regímenes (Fresh, Stale durante una ventana W, y luego SERVFAIL con el error extendido 24 [4]), de modo que un cambio de líder no silencia el DNS y un nodo aislado no responde con datos viejos sin límite. Las secciones 1 a 5 siguen la plantilla del curso [5]: servicio y garantías, arquitectura sin Ray, perfil de cada componente, una operación de extremo a extremo, y dos fallos con su recuperación. La sección 6 explica cómo evolucionó el diseño: los errores que aparecieron y las decisiones que tomamos a partir de ellos. Cada afirmación cita evidencia ejecutable del repositorio: 37 escenarios de fallos juzgados por invariantes, una campaña de fallos, la comparación con Ray y un QA con 80 semillas de fallos aleatorios.

**Palabras clave:** DNS autoritativo, replicación, Raft, tolerancia a fallos, Go.

## 1. Servicio y garantías

El DNS (*Domain Name System*) traduce nombres como `www.example.test` en datos que una máquina puede usar: direcciones IP (registros A y
AAAA), alias (CNAME), servidores de correo (MX), servidores de nombres (NS) o texto (TXT). Los nombres se agrupan en **zonas**, cada una con
los nombres que cuelgan de un dominio. Un servidor **autoritativo** es la fuente oficial de una zona: no pregunta a otros servidores, sino que
responde con los datos que guarda y lo indica con la bandera AA. Cuando un cliente necesita un nombre de la zona, su **resolvedor** (el
programa que busca el nombre preguntando a los servidores) termina preguntándole a él. Los registros de un mismo nombre y tipo forman un
**conjunto de registros**, que se consulta y se cambia como una unidad. Cada zona tiene un registro **SOA** (*Start of Authority*) que la identifica y lleva su número de **serie**, que aumenta con
cada versión de la zona; el SOA dice también cuánto tiempo puede un resolvedor recordar que un nombre no existe. Toda respuesta DNS lleva un
código: NOERROR (hay respuesta, aunque puede venir vacía), NXDOMAIN (el nombre no existe en la zona), SERVFAIL (el servidor no puede responder
en este momento) o REFUSED (el servidor se niega a responder). La extensión EDNS permite respuestas UDP de más de 512 octetos y **errores
extendidos** (RFC 8914): un número que explica la causa, como 14 (*aún no listo*), 20 (*no autoritativo*) o 24 (*datos no válidos*).

Si ese servidor es una sola máquina, su caída deja sin respuesta todos los nombres de la zona, y la pérdida de su disco borra la zona. El
objetivo del proyecto es un servicio autoritativo repartido en varios nodos que siga respondiendo consultas aunque fallen dos nodos
cualesquiera, que no pierda ningún cambio aceptado, que dé a todos los nodos los mismos datos en el mismo orden, y que diga con claridad cuándo
un nodo no puede asegurar que sus datos están al día, en lugar de responder con datos viejos sin avisar.

Para lograrlo, los nodos mantienen un registro replicado de cambios mediante el algoritmo de consenso Raft. La sección 1.1 resume cómo funciona
y la [sección 3](#c5-raft-internalraft) explica por qué lo elegimos frente a otras opciones.

El proyecto tuvo dos fases. En la Fase 1 construimos un prototipo en Python sobre Ray, un marco para ejecutar actores distribuidos que el
curso pedía usar; en la Fase 2, la de este informe, el servicio se reescribió en Go sin Ray.

El resto de esta sección resume el [contrato de comportamiento](../architecture/behavioral-contract.md): clientes, operaciones y resultados
prometidos. El contrato se congeló al cerrar la Fase 1 y se actualizó el 31 de diciembre de 2026, por su propio control de cambios (sección 9), para el
servicio en Go: admite grupos de hasta 9 nodos, conexiones TCP de DNS más amplias y un archivo de auditoría acotado, y su sección 7.1 describe
ya el transporte de Go en lugar del de Ray. Ninguna de las garantías C1 a C13 cambió, y el servicio en Go las cumple igual que el prototipo con Ray.

A lo largo del informe, los códigos remiten a documentos del repositorio público: DS-02 a la
[semántica](../design/semantics.md) y DS-03 a los [datos, persistencia y seguridad](../design/data-persistence-security.md); INV-x a los
[invariantes](../testing/test-plan.md#6-invariants) que comprueba el simulador; Fx al
[catálogo de fallos](../adr/0001-replication-and-failure-model.md#51-assumed-failures); SC-xx a los
[escenarios de prueba](../testing/scenarios/README.md); Rx a los [requisitos](../requirements/requirements-and-scope.md); DNS-xx y SEC-xx a
casos del [plan de pruebas](../testing/test-plan.md) y EXP-x a sus experimentos de medición; y #n a un pull request.
El **simulador** es un
programa en Python que ejecuta el núcleo de varios nodos con red, reloj y fallos simulados a partir de una semilla, de modo que cada corrida se
repite igual (nivel 2); el nivel 3 ejecuta los mismos escenarios con procesos reales. CI es la integración continua de GitHub, que ejecuta las
pruebas en cada cambio.

### 1.1 Descripción general

El servicio es un DNS autoritativo sobre un grupo fijo de 3, 5, 7 o 9 nodos (5 por defecto, para tolerar dos fallos). El estado autoritativo
de una zona es el resultado de aplicar, en orden, los cambios confirmados de un registro replicado; cada nodo guarda una copia completa y responde
cada zona desde ella. Un administrador escribe por una interfaz firmada. Un cambio se **acepta** cuando una mayoría lo tiene en disco y es
**visible** en cada nodo al aplicarlo. Cada nodo indica si sus datos están al día.

Raft (Ongaro y Ousterhout, 2014) funciona así. El tiempo se divide en **términos** numerados, y en cada término hay a lo sumo un
**líder**, elegido por **mayoría** (3 de 5). El líder recibe las escrituras, las añade al registro y las envía a los seguidores; una entrada
queda **confirmada** cuando una mayoría la guardó en disco. Cada H = 100 ms el líder envía un **latido** con el índice confirmado. Un líder nuevo
confirma primero una entrada vacía (no-op) de su término; desde ese momento está **listo** y sus latidos lo indican con la marca `ready`. Cada
latido de un líder listo concede al seguidor un **lease** (arrendamiento) de L = 300 ms: mientras dura, no puede haber otro líder, y el seguidor
puede considerarse al día. Las secciones 2 y 3 describen cómo se implementa cada pieza.

### 1.2 Clientes y operaciones

El servicio tiene tres tipos de cliente. Un resolvedor (p. ej. `dig`) consulta registros A, AAAA, CNAME, MX, NS, TXT, SOA o ANY por DNS sobre
UDP o TCP, en cualquier nodo (puerto 5353). Un administrador crea o borra zonas y conjuntos de registros, o envía un lote atómico de hasta 100
cambios, por HTTP/1.0 con JSON firmado con HMAC-SHA256 (un código calculado con una clave secreta que comparten el administrador y el servicio), dirigido al líder (puerto 8800); por la misma interfaz, en cualquier nodo, lee una
operación por ID y lista o lee zonas y versiones. Un operador usa también esa interfaz, en cualquier nodo y en cualquier estado, para leer el rol, el
régimen, los índices, las zonas y las métricas.

Cada escritura lleva un **ID de operación** (1 a 64 caracteres, p. ej. un UUID) y opcionalmente `if_version`: si se indica, el cambio solo se aplica si la zona sigue en esa versión, y si
no, se rechaza. La versión de una zona es el índice
en el registro de su último cambio; de ella sale el serial del SOA, igual en todos los nodos. Cada nodo recuerda el resultado de los últimos
100 000 IDs, de modo que un reintento con el mismo ID devuelve el primer resultado en lugar de repetir el cambio (deduplicación).

### 1.3 Resultados observables

Cada escritura termina en uno de cuatro resultados, y cada uno indica al cliente qué ocurrió con su cambio; por eso es seguro reintentar. En la
tabla, cada fila es un resultado, con su significado, los códigos HTTP con que se devuelve y lo que el cliente puede concluir. Unknown es el
único caso en que el cliente no sabe si el cambio se aplicó, y la última columna indica cómo averiguarlo.

| Resultado | Significado | HTTP | Lo que el cliente puede concluir |
|-----------|-------------|------|----------------------------------|
| **Accepted** | Confirmada en mayoría y aplicada (`applied` o `no_change`) | 200 | Sobrevive a cualquier minoría caída |
| **Rejected** | Confirmada, pero inválida igual en todos (CNAME con otros datos, `if_version` distinto…) | 409 | Nada cambió |
| **Refused** | Nunca entró al registro (malformada, sin firma, no es el líder, sin líder, saturado…) | 400, 401, 403, 409, 413, 421, 429, 503 | No se aplicó; puede reintentar |
| **Unknown** | Sin respuesta a tiempo | 504 o ninguna | Leer `GET /v1/ops/{id}` o reenviar **con el mismo ID** (el efecto ocurre a lo sumo una vez) |

La respuesta a una consulta DNS depende del régimen del nodo, es decir, de si puede asegurar que sus datos están al día. Cada fila de la tabla
es un régimen, con la condición que lo define y la respuesta que recibe una consulta sobre una zona alojada. Solo Fresh y Stale responden con
datos; Starting y Expired devuelven SERVFAIL.

| Régimen del nodo | Condición | Respuesta para una zona alojada |
|------------------|-----------|---------------------------------|
| Starting | No tiene datos aplicados (nodo nuevo o disco perdido) y aún no ha sido fresco | SERVFAIL (error extendido 14) |
| Fresh | Tiene el lease de un líder listo y aplicó todo lo anunciado | Sus datos, con AA |
| Stale | Fue fresco por última vez hace menos de W (30 s) | Última versión aplicada, con AA |
| Expired | Lleva más de W sin ser fresco | SERVFAIL (error extendido 24) |

Cada nodo calcula además un resumen (hash SHA-256) de cada zona y lo compara con el que anuncia el líder en sus latidos; si no coinciden, la
zona es **divergente** y el nodo responde SERVFAIL (error extendido 24) para ella, en cualquier régimen. Cada nodo calcula su régimen con lo que oye. Un seguidor es Fresh mientras su lease está vigente y ha aplicado todo lo que anunció el líder; el
líder lo es mientras una mayoría le respondió en los últimos S = 300 ms. En otro caso el nodo está Stale, hasta que pasa W desde la última vez que
fue fresco; entonces pasa a Expired. Ese instante se guarda en disco, de modo que reiniciar no alarga W. Un nodo que vuelve tras un fallo comprueba
sus archivos antes de abrir sus puertos, recupera término, voto, registro e instantánea (una copia del estado aplicado que permite descartar la
parte antigua del registro), y arranca directamente en Stale o Expired según ese instante. Solo un nodo sin datos, nuevo o que perdió su disco,
empieza en Starting, y responde SERVFAIL hasta ser fresco por primera vez. El líder le
envía las entradas que le faltan (o una instantánea, si ya las descartó) y, cuando las aplica y recibe un lease, el nodo pasa a Fresh.

Una consulta está **fuera de zona** cuando el nombre no pertenece a ninguna de las zonas que aloja el servicio, por ejemplo `www.google.com`: el
servicio no es autoritativo para ese nombre y, como no busca respuestas en otros servidores, responde REFUSED. Un nombre que sí cae dentro de una
zona pero no existe recibe NXDOMAIN junto con el SOA de la zona, para que el resolvedor sepa cuánto tiempo puede recordar esa respuesta negativa.
Un nodo saturado responde REFUSED de inmediato en lugar de poner la consulta en cola.

### 1.4 Garantías

El servicio ofrece trece garantías, identificadas de C1 a C13 como en el contrato; no deben confundirse con los componentes C1 a C8 de la
sección 3. Cada una puede refutarse con una prueba, que el contrato indica en su sección 6. Son de dos clases. Las de **corrección** (C1 a C5,
C7, C9 a C11 y C13) se cumplen con cualquier retraso de la red y cualquier combinación de fallos del modelo de la sección 5.1. Las de
**disponibilidad y rendimiento** (C6, C8 y C12) dan tiempos y límites que se cumplen mientras la red entregue los latidos con un retraso acotado.

1. C1: **Durabilidad** de lo aceptado ante el fallo de cualquier minoría.
2. C2: **Un solo orden** en todos los nodos. Tras una partición, los hashes coinciden.
3. C3: **Versiones atómicas:** un lote se ve entero o no se ve.
4. C4: **Un efecto por ID,** con reintentos y cambios de líder.
5. C5: **Concurrencia definida:** el segundo administrador puede ser Rechazado con motivo.
6. C6: **Visibilidad** en cada nodo fresco en unos dos latidos más un viaje (uno replica el cambio, el siguiente anuncia su confirmación), si no hay fallos.
7. C7: **Respuestas honestas** según la tabla de regímenes.
8. C8: **Desactualización acotada:** hasta 500 ms en Fresh y W + 500 ms en Stale; pasado W, el nodo no responde.
9. C9: **Un líder por término,** con todo lo confirmado.
10. C10: **Recuperación antes que autoridad:** un nodo no es fresco hasta tener lease y ponerse al día.
11. C11: **Daño detectado al arrancar:** se repara una cola rota; cualquier otro daño detiene el nodo.
12. C12: **Sobrecarga explícita:** REFUSED o 429 inmediato; nada crece sin límite.
13. C13: **Escribir exige mayoría;** las consultas siguen según C7 y C8.

Los temporizadores usan el reloj monotónico de cada nodo: latido H = 100 ms; plazo de elección aleatorio entre E_min = 1 s y 2 s; lease
L = 300 ms; el líder deja de dar leases tras S = 300 ms sin respuesta de una mayoría y renuncia tras Q = 800 ms; W = 30 s. Todos se configuran en
la línea de comandos del nodo. El nodo no arranca con valores inseguros (S + L ≥ E_min, Q < S o Q ≥ E_min): con S + L < E_min, el lease de un
seguidor vence antes de que pueda elegirse otro líder. La cota de 500 ms de C8 es el lease más el margen de seguridad del diseño, y se cumple
mientras un latido tarde menos de unos 480 ms en llegar.

**Compromiso entre consistencia y disponibilidad.** Ante una partición, las escrituras eligen consistencia: solo el lado con mayoría escribe, y la
minoría responde Refused o Unknown. Las consultas eligen disponibilidad con desactualización acotada: cada nodo sigue respondiendo con datos de
hasta W de antigüedad (Stale) y después deja de responder (Expired), en lugar de servir datos de antigüedad desconocida. Las lecturas
administrativas (operaciones, zonas y estado) responden en cualquier nodo desde su copia local e indican su régimen.

### 1.5 Tolerancia a dos fallos simultáneos

El curso exige que el servicio siga funcionando para sus clientes, y se recupere, cuando fallan a la vez dos componentes cualesquiera. En
nuestro diseño cada nodo es un proceso en su propio contenedor, con su propio disco, así que un fallo individual (una caída, un disco dañado,
un enlace cortado) deja fuera como mucho a un nodo, y dos fallos dejan fuera como mucho a dos. Con cinco nodos quedan tres, que siguen siendo
mayoría: eligen un líder nuevo si hacía falta, siguen aceptando escrituras (C13) y responden las consultas en régimen Fresh. Cuando los nodos
caídos vuelven, se recuperan desde sus archivos y se ponen al día antes de responder como Fresh (C10).

La [sección 5](#5-dos-fallos-y-recuperación) lo desarrolla. La [sección 5.2](#52-cobertura-de-cada-par-de-componentes) agrupa todos los pares
posibles de fallos en siete casos y explica, para cada uno, por qué el servicio continúa y qué observa el cliente; la
[sección 5.5](#55-caso-de-estudio-caída-simultánea-del-líder-y-un-seguidor) sigue paso a paso el caso más difícil, la caída
simultánea del líder y un seguidor. Además, una prueba automática que se ejecuta en CI (`GoDockerDeploymentTest`, en `tests/test_deploy.py`)
arranca cinco contenedores, mata a la vez al líder y a otro nodo, y comprueba que los tres restantes eligen líder y aceptan una escritura, y
que los dos caídos vuelven con ella.

### 1.6 Fuera del alcance

No prometemos lecturas linealizables (C8 da la cota), escrituras sin mayoría ni cambios del grupo en ejecución. Tampoco recursión (buscar la respuesta en
otros servidores), DNSSEC (firmas criptográficas de los registros), delegación de subzonas a otros servidores, comodines (`*.zona`),
transferencias de zona entre servidores o DNS UPDATE (cambios por el propio protocolo DNS), ni defensa ante un nodo que miente o un disco que confirma sin escribir. Los límites conocidos
están en la sección 7.1 del contrato.

## 2. Arquitectura sin Ray

Esta sección parte de la arquitectura de la Fase 1, construida sobre Ray, y explica qué hacía Ray por nosotros. Después muestra cómo quedó el
servicio en Go de `native/` al quitarlo: los nodos, sus procesos, sus vías de comunicación y quién asume cada responsabilidad de Ray.

### 2.1 Punto de partida: la arquitectura con Ray

En la Fase 1 el curso pedía construir el prototipo sobre Ray, un marco de Python para programas distribuidos. Ray ejecuta **actores**:
objetos que viven en su propio proceso y cuyos métodos se llaman desde otros procesos como si fueran locales (`actor.metodo.remote(...)`). Ray
se encarga de arrancar esos procesos, darles nombre, llevar las llamadas de uno a otro y reiniciarlos si mueren.

En nuestro prototipo, Ray era un comodín que resolvía todo lo que ocurre entre procesos. Cada nodo DNS era un actor de Ray. Un programa
controlador (`RayCluster`) iniciaba el entorno de Ray en una máquina y creaba un actor por nodo, cada uno con su nombre (`p18-n0`, `p18-n1`, …). El diagrama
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
  moría (`max_restarts=-1`; las corridas con inyección de fallos lo desactivaban, para que una caída se viera). Como al reiniciarlo le pasaba los mismos argumentos, el nodo preguntaba a Ray si era un reinicio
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
([sección 6.2](#62-de-ray-a-go)). Y todo el grupo corría dentro del entorno de Ray de una sola máquina.

**Qué cambia en la Fase 2.** Quitar Ray obliga a hacer explícito cada uno de esos servicios. Cada nodo pasa a ser un binario de Go en su propio
contenedor Docker. Lo arranca un lanzador propio, encuentra a sus pares por direcciones fijas en la configuración y se comunica con ellos por un
transporte TCP propio con tramas autenticadas; nadie lo reinicia de forma automática. Las secciones 2.2 a 2.4 describen esa arquitectura, y la
sección 2.5 indica, responsabilidad por responsabilidad, quién asume lo que hacía Ray.


### 2.2 Despliegue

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
ese directorio, el **estado duro** es el término y el voto, que Raft guarda en disco antes de responder; `meta` indica que el nodo ya se inicializó y `hint` guarda el último índice confirmado que conoció y el último instante en que estuvo al día. Los pares se indican por línea
de comandos (`--peer n2=172.x.y.11:7000`), sin nombres de Docker. Entre ellos viajan **tramas**: los mensajes de Raft, cada uno autenticado con un
MAC (código de autenticación de mensajes HMAC-SHA256) calculado con la clave del clúster. Un nodo sabe qué pares están vivos por las tramas que
recibe de ellos.

### 2.3 Estructura interna de un nodo

`p18-node` es un binario estático de Go que solo usa la biblioteca estándar; la imagen consiste en ese binario (unos 6 MB). El código se
organiza en paquetes (los módulos de Go) y se ejecuta en goroutines, los hilos ligeros de Go. El **núcleo** es la lógica del servicio (Raft,
zonas, operaciones) y no hace entrada ni salida. El **bucle** es la única goroutine que toca el estado del nodo (`node.Core`); las demás solo llaman a
funciones puras del núcleo, como el resolvedor o la verificación de firmas, y se comunican con el bucle por colas acotadas. Tras cada evento, el
bucle publica una **vista**: una copia inmutable de las zonas y de hasta cuándo está al día el nodo, de la que el servidor DNS responde sin
esperar al bucle; el régimen se calcula con ella en cada consulta.

El diagrama muestra un nodo por dentro: por dónde entran las tramas de los pares, las solicitudes administrativas y las consultas DNS, las colas
que las separan del bucle y lo que el bucle produce.

```mermaid
flowchart TB
  subgraph E["Entradas"]
    direction LR
    peers(["pares<br/>TCP 7000"])
    admin(["administrador<br/>HTTP 8800"])
    tick(["reloj<br/>tic cada 10 ms"])
    dnsc(["clientes DNS<br/>UDP/TCP 5353"])
  end
  subgraph R["Recepción: goroutines de red"]
    direction LR
    ps["servidor de pares<br/>→ inbox, 1024 tramas"]
    hs["servidor HTTP: firma y permisos<br/>→ cola admin, 256 (llena: 429)"]
    dnss["servidor DNS<br/>UDP + 1 trabajador por CPU<br/>TCP ≤ 150 conexiones"]
  end
  loop{{"EL BUCLE · una sola goroutine<br/>ejecuta el núcleo: Raft, máquina de estados, almacén"}}
  subgraph O["Salidas del bucle"]
    direction LR
    out["tramas a los pares<br/>1 cola y 1 emisor por par"]
    view[("vista inmutable")]
    snap["instantáneas<br/>codificadas aparte"]
    disk[("disco<br/>fsync")]
    ev["eventos JSON"]
  end
  peers --> ps
  admin --> hs
  dnsc --> dnss
  ps --> loop
  hs --> loop
  tick --> loop
  loop --> out
  loop --> view
  loop --> snap
  loop --> disk
  loop --> ev
  dnss -. "lee sin pasar por el bucle" .-> view
```

La tabla enumera las goroutines de un nodo. Cada fila indica cuántas hay, en qué paquete están y qué hacen. Solo el bucle toca el estado del nodo, y
el servidor DNS responde sin pasar por él.

| Goroutines | Paquete | Qué hacen |
|------------|---------|--------------|
| 1, el bucle | `internal/runtime` | Es la única que toca el estado del nodo. Procesa tramas, lotes de hasta 32 solicitudes y un tic cada 10 ms |
| 1 por par | `internal/runtime` | Envía desde una cola de 64. Un par lento solo retrasa su propia cola |
| 1 + 1 por conexión | `internal/transport` | Lee las tramas de los pares y las deja en el inbox |
| 1 lector UDP + 1 trabajador por CPU + 1 aceptador TCP + 1 por conexión (≤ 150, 16 por dirección) | `internal/dnsserver` | Responde desde la vista, sin pasar por el bucle. Con la cola llena, responde REFUSED |
| 1 aceptador + 1 por conexión hasta que llega su cabecera (≤ 256) + 8 trabajadores | `internal/adminhttp` | Verifica la firma y el permiso, espera al bucle (en lecturas, 5 s; luego 503) y registra la auditoría |
| 1 a la vez | `internal/runtime` | Codifica instantáneas fuera del bucle |

**La lógica es una función pura.** El núcleo (`internal/node`) recibe un evento y devuelve acciones; no tiene reloj, sockets, goroutines ni disco. `native/boundary_test.go`
falla si el núcleo importa `net`, `os`, `time`, `sync` o un adaptador. Por eso pudimos comparar Go y Python evento por evento (sección 3).

**La vista aísla al DNS.** La vista lleva las zonas, hasta cuándo está al día el nodo y las zonas divergentes. DNS la lee por un puntero atómico, sin cerrojo.

### 2.4 Canales de comunicación

Un nodo se comunica por cinco canales. Cada fila de la tabla es un canal, con su origen y destino, el protocolo, la forma de autenticación y
los límites que lo acotan. Todos los canales tienen límites explícitos; el último solo existe en las pruebas. El **JSON canónico** es una
codificación única de cada valor (claves ordenadas, sin espacios), de modo que un mismo mensaje da siempre los mismos bytes y su firma no depende
de quién lo escribió. `FileStore` es la interfaz que el núcleo define para el disco y que un adaptador implementa. El **arnés** es el programa
de pruebas en Python que arranca los nodos, inyecta fallos y comprueba las metas de cada escenario.

| Origen y destino | Protocolo | Autenticación | Acotado por |
|-----------|----------|----------------|------------|
| Cliente DNS a cualquier nodo | DNS UDP/TCP (RFC 1035, EDNS mínimo) | ninguna (datos públicos) | 1 024 datagramas en cola; 150 conexiones TCP, 16 por dirección; plazo de 2 s hasta el primer byte y 10 s de inactividad |
| Administrador al líder (a cualquier nodo para lecturas) | HTTP/1.0 y JSON | HMAC-SHA256 (±300 s), permisos por zona, respuesta firmada | 8 trabajadores, 32 por dirección (el exceso recibe 429); cuerpo 256 KiB; 100 escrituras/s; bloqueo tras 20 fallos |
| Nodo a nodo | Tramas `P18N` (JSON canónico) sobre TCP | MAC con la clave del clúster, verificada antes del núcleo | 1 MiB + 64 KiB de cuerpo por trama; 64 por par; 1024 en el inbox |
| Nodo a su disco | interfaz `FileStore` | CRC-32 en registros, SHA-256 en instantáneas | segmentos de 8 MiB, dos instantáneas |
| Arnés de pruebas al nodo | canal de control, JSON por línea | token privado, tiempo constante | solo con `--faults --control` |

El modelo de confianza se deduce de la tabla. Los clientes DNS son anónimos: leen datos públicos y no pueden cambiar nada. Un administrador
solo puede escribir en las zonas que le permite su clave. Un nodo que tiene la clave del clúster es de plena confianza para los demás. El
operador de la máquina anfitriona y el disco también son de confianza: el servicio no se defiende de un nodo que miente ni de un disco que
confirma sin escribir (sección 1.6). Así, el plano de consultas (puerto 5353) queda separado del plano administrativo (puerto 8800), y solo este
último puede modificar el estado.

### 2.5 Sustitución de las responsabilidades de Ray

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

### 2.6 Componentes y responsables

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

### 2.7 Verificación de la ausencia de Ray

- `go.mod` no tiene `require` (`TestOnlyTheStandardLibrary`).
- La imagen parte de `FROM scratch`: contiene un binario estático y nada en lo que delegar.
- El núcleo no accede a nada externo (`TestTheCoreReachesNothingOutside`, `TestTheCoreStartsNoGoroutine`).
- El arnés de Python maneja al nodo en Go solo mediante la línea de comandos, la línea de arranque, los puertos y el canal de control de pruebas (`--faults --control`) (`tests/test_go_live.py`, en CI).

## 3. Perfiles de los componentes

Esta sección describe los componentes del servicio en tres partes. Primero, dos figuras dan la visión de conjunto: cómo se conectan
los componentes dentro de un nodo y qué camino sigue una escritura. Después, cada componente tiene un perfil que responde, en el orden
que pide el curso, qué hace, dónde corre, qué recibe y produce, qué estado y dependencias tiene, cómo decide y por qué, y cómo maneja los
fallos. Al final, una tabla reúne la evidencia de que cada componente cumple su perfil. A13, A12 y T4, que no forman parte del servicio
desplegado, se describen en un párrafo cada uno. A11, el lanzador (`deploy.py`), no tiene perfil: crea la red y los contenedores, y no
interviene en ninguna solicitud.

Los componentes se agrupan en cuatro capas. **El núcleo**, que contiene lo que el servicio decide, reúne
[C1 datos DNS](#c1-datos-dns-internaldns), [C2 zonas](#c2-zonas-internalzone), [C3 resolvedor](#c3-resolvedor-internalresolver),
[C4 nodo](#c4-nodo-internalnode), [C5 Raft](#c5-raft-internalraft), [C5 estado replicado](#c5-estado-replicado-internalstate),
[C6 almacén](#c6-almacén-internalstore), [C7 operaciones](#c7-operaciones-internalops),
[C7 núcleo de administración](#c7-núcleo-de-administración-internaladmin) y
[C8 tramas](#c8-tramas-entre-nodos-internalmsg-internalcanonical). **Los adaptadores**, que conectan el núcleo con el exterior, son
[A1 servidor DNS](#a1-servidor-dns-internaldnsserver),
[A4 punto de acceso administrativo](#a4-punto-de-acceso-administrativo-internaladminhttp), [A5 disco](#a5-disco-internalfsstore),
[A6 eventos](#a6-eventos-y-errores-internalobs),
[A7 proceso del nodo](#a7-proceso-del-nodo-cmdp18-node-y-a10-configuración-internalconfig),
[A8 entorno de ejecución](#a8-entorno-de-ejecución-internalruntime) y [A9 transporte](#a9-transporte-entre-nodos-internaltransport).
**Fuera de los nodos**, y mantenido en Python, está [A13 cliente de administración](#a13-cliente-de-administración-p18adaptersadmin_client).
**Solo para pruebas** existen [A12 canal de control](#a12-canal-de-control-internalcontrol) y
[T4 envoltorios de fallos](#t4-envoltorios-de-fallos-internalfaults).

El núcleo (C1 a C8) corre en la goroutine del bucle (el códec DNS, el resolvedor y la vista, en las goroutines DNS, y la verificación de
firmas de C7, en las de A4, siempre sobre valores inmutables) y no hace entrada ni salida (`native/boundary_test.go`). Por eso **no falla como un proceso o un disco**: devuelve una
entrada inválida como un valor de error, y si se rompe una invariante detiene el nodo con el motivo (acción `Stop`).

C5 y C7 son un componente del [mapa](../architecture/component-map.md) cada uno, con el código Go en dos paquetes. Las pruebas de Python
citadas (`tests/test_zonestate.py`, `tests/test_resolver.py`, …) tienen sus versiones portadas en `native/internal/<package>/*_test.go`
(por ejemplo `internal/zone/zonestate_test.go`, `internal/resolver/resolver_test.go`, `internal/dnsserver/server_test.go`), y ambas
reproducen `tests/golden/`: casos grabados del nodo Python, con la entrada y la salida esperada byte a byte.

**Cómo encajan.** La figura muestra un nodo por dentro. Una consulta DNS nunca entra al bucle: A1 y C3 leen la vista que el bucle
publica. Una escritura sí entra: A4 comprueba firma y permiso, y en el bucle Raft la replica y la guarda en disco.

```mermaid
flowchart TB
  dnsc(["cliente DNS"])
  adm(["administrador: A13"])
  peers(["los otros nodos"])
  subgraph nodo["un proceso p18-node (A7, A10)"]
    A1["A1 servidor DNS"]
    C3["C3 resolvedor<br/>con C2 zonas y C1 datos DNS"]
    vista[/"vista publicada, inmutable"/]
    A4["A4 punto de acceso administrativo<br/>C7: firma, permiso, auditoría"]
    A9["A9 transporte<br/>tramas C8 con MAC"]
    subgraph bucle["A8: el bucle, una sola goroutine"]
      C4["C4 nodo"]
      C5r["C5 Raft"]
      C5s["C5 estado replicado<br/>aplica operaciones C7"]
      C6["C6 almacén"]
    end
    A5[("A5 disco")]
  end
  dnsc -- "consulta UDP/TCP" --> A1
  A1 --> C3
  C3 -- "lee" --> vista
  adm -- "HTTP firmado" --> A4
  A4 -- "Admin, Read" --> C4
  peers <-- "TCP 7000" --> A9
  A9 <--> C4
  C4 --> C5r
  C5r -- "entradas confirmadas" --> C5s
  C5r -- "término, voto, registro" --> C6
  C6 --> A5
  C5s -- "publica" --> vista
```

**Una escritura, de principio a fin.** El 200 sale solo cuando una mayoría tiene la entrada en disco; los seguidores la aplican con el
latido siguiente. La [sección 4](#4-una-operación-de-extremo-a-extremo) mide este camino.

```mermaid
sequenceDiagram
  participant Cl as A13 cliente
  participant A4 as A4 del líder
  participant L as bucle del líder
  participant F as cada seguidor
  participant Q as cliente DNS
  Cl->>A4: POST /v1/ops firmado, con su ID de operación
  A4->>A4: firma, hora y permiso
  A4->>L: Admin(op)
  L->>L: ID repetido y límite de tasa, luego añade al registro, en disco
  L->>F: AppendEntries
  F->>F: añade al registro, en disco
  F-->>L: lo tengo hasta el índice i
  Note over L: una mayoría la tiene: confirmada
  L->>L: C5 estado la aplica y publica la vista
  L-->>A4: applied
  A4-->>Cl: 200 aceptada, y una línea de auditoría
  L->>F: latido con el nuevo índice confirmado
  F->>F: aplica y publica su vista
  Q->>F: consulta
  F-->>Q: el dato nuevo, con AA
```

---

### C1 datos DNS (`internal/dns`)

C1 traduce entre los bytes que viajan por la red y los mensajes DNS que usa el resto del servicio, y calcula las formas canónicas
de los hashes y las comparaciones. Corre en cada nodo, y lo usan tanto el resolvedor como la máquina de estados. Como lee bytes de
cualquier origen, nunca entra en pánico (el error fatal de Go, que detendría el proceso): acota sus bucles y devuelve los errores como valores.
Un nombre DNS se compone de **etiquetas** (`www`, `example`, `test`), y la **compresión de nombres** sustituye un sufijo repetido por un puntero
a su primera aparición en el mensaje.

| Campo | |
|-------|-|
| **Responsabilidad** | Maneja los nombres de dominio, el códec DNS y las formas canónicas (RFC 4034 §6) que se usan en hashes y comparaciones. |
| **Ubicación** | Corre en cada nodo. Lo usan el resolvedor, en las goroutines DNS, y la máquina de estados, en el bucle. |
| **Entradas → salidas** | Bytes ↔ mensaje tipado (o error), con compresión de nombres. Valor → bytes canónicos y resumen de 256 bits. |
| **Estado propio** | Ninguno, porque todo valor es inmutable. |
| **Dependencias** | Solo la biblioteca estándar. |
| **Protocolo** | Sigue RFC 1035 §4.1–4.2 y RFC 2181. Los nombres se comparan sin distinguir mayúsculas, pero conservan su grafía. |
| **Cómo decide** | Nunca entra en pánico. Los punteros solo apuntan hacia atrás, y el mensaje entero admite como máximo 8 por registro más 64. Las etiquetas miden de 1 a 63 octetos y los nombres, hasta 255. |
| **Por qué** | Lee bytes de cualquier origen. Los bucles acotados impiden una denegación de servicio, y devolver los errores como valores aísla cada paquete. |
| **Fallo propio / de una dependencia** | Solo puede recibir una entrada inválida. Devuelve un error, que C3 convierte en FORMERR o en silencio. |

### C2 zonas (`internal/zone`)

C2 representa cada zona como un valor inmutable, con sus reglas de validez y su hash. Corre en cada nodo: el bucle construye las
zonas y el resolvedor las lee. Al ser inmutable, se lee sin cerrojo, y su hash aditivo es tan barato de recalcular que viaja en cada
latido. El **ápice** es el nombre raíz de la zona (`example.test.`); el **propietario** de un registro es el nombre al que pertenece; y los
**rdata** son sus datos (una dirección, un nombre de destino, un texto).

| Campo | |
|-------|-|
| **Responsabilidad** | Representa la zona como valor inmutable, con sus reglas de validez y su hash (carril B). También lee los archivos maestros (carril A). |
| **Ubicación** | Corre en cada nodo. El bucle construye las zonas y el resolvedor las lee. |
| **Entradas → salidas** | Conjuntos de registros → zona o regla violada (`cname_conflict`, `soa_invalid`, ...). Cambio → zona nueva que comparte lo no modificado. Zona → hash. |
| **Estado propio** | Ninguno. Cada zona guarda la suma acumulada de los resúmenes de sus conjuntos. |
| **Dependencias** | C1. |
| **Protocolo** | El hash es SHA-256 sobre `P18-ZH2`, el ápice, el número de conjuntos y la suma módulo 2^256 de sus resúmenes, así que no depende del orden. |
| **Cómo decide** | Un cambio comprueba solo lo que puede romper: el conjunto nuevo, el máximo de 10 000 registros y el propietario. Al deduplicar conserva la primera grafía. |
| **Por qué** | Al ser inmutable, se lee sin cerrojo. El hash aditivo recalcula dos resúmenes por cambio, y es tan barato que viaja en cada latido. |
| **Fallo propio / de una dependencia** | Una regla violada es un valor con código, que produce el mismo Rejected en todos los nodos. |

### C3 resolvedor (`internal/resolver`)

C3 es nuestro módulo que calcula la respuesta a una consulta; no es un resolvedor recursivo como el de la sección 1. Además de los códigos
de la sección 1, usa FORMERR (consulta mal formada), NOTIMP (operación no implementada) y BADVERS (versión de EDNS no soportada). Una
respuesta NOERROR sin datos, porque el nombre existe pero no tiene ese tipo, se llama NODATA; la bandera TC indica que la respuesta no cabía en
UDP y el cliente debe repetirla por TCP.

**Qué responde un nodo según su régimen.** Un nodo pasa a Stale si deja de oír a un líder listo, y a Expired si eso dura más de W.
Vuelve a Fresh al recibir un lease y aplicar lo anunciado.

```mermaid
stateDiagram-v2
  direction TB
  state "Starting: SERVFAIL, error 14" as Starting
  state "Fresh: responde, con AA" as Fresh
  state "Stale: última versión aplicada, con AA" as Stale
  state "Expired: SERVFAIL, error 24" as Expired
  [*] --> Starting: sin datos
  [*] --> Stale: con datos, fresco hace menos de W
  [*] --> Expired: con datos, fresco hace más de W
  Starting --> Fresh: lease, y aplicado lo anunciado
  Fresh --> Stale: sin latido de un líder listo durante L
  Stale --> Expired: pasa W sin volver a Fresh
  Stale --> Fresh: lease, y aplicado lo anunciado
  Expired --> Fresh: lease, y aplicado lo anunciado
```

C3 decide qué respuesta recibe cada consulta DNS a partir de la vista del nodo y de la hora. Corre en cada nodo, en las goroutines
de A1, y lee la vista publicada sin pasar nunca por el bucle. Primero mira el régimen de la figura anterior y luego la zona; al ser una
función pura sobre una vista inmutable, responde en paralelo sin cerrojos.

| Campo | |
|-------|-|
| **Responsabilidad** | Convierte una consulta y la hora en una respuesta, o en ninguna, a partir de la vista del nodo. |
| **Ubicación** | Corre en cada nodo, en las goroutines de A1. Lee la vista publicada y nunca el bucle. |
| **Entradas → salidas** | Vista, hora, consulta y si llegó por UDP → respuesta. No responde a un datagrama demasiado corto para una cabecera ni a una respuesta. `Refused` construye el REFUSED que A1 envía con la cola llena. |
| **Estado propio** | Ninguno, porque la vista es inmutable. |
| **Dependencias** | C1, C2 y la vista de C4. |
| **Protocolo** | Sigue RFC 1035, 2181, 2308, 8020, 6891 (EDNS(0), anuncia 1 232 octetos) y 8914. Responde hasta 512 octetos por UDP (o lo anunciado, máximo 1 232) y 65 535 por TCP. |
| **Cómo decide** | **Primero mira el régimen.** En Starting responde SERVFAIL; fuera de zona, REFUSED; en Expired o con la zona divergente, SERVFAIL. Fresh y Stale responden. **Luego mira la zona:** devuelve datos, NODATA o NXDOMAIN, y sigue un CNAME hasta 16 eslabones. Si la respuesta no cabe, recorta los adicionales y conjuntos enteros, y marca TC. |
| **Por qué** | El régimen hace visible el contrato (C7, C8). Una función pura de una vista inmutable responde en paralelo sin cerrojos ni cambios a medias. Se comparó con Python byte a byte. |
| **Fallo propio / de una dependencia** | Solo recibe entradas inválidas, a las que responde FORMERR, NOTIMP, BADVERS o REFUSED según el caso. Nunca entra en pánico. |

### C4 nodo (`internal/node`)

C4 es el centro de cada nodo: recibe los eventos (tics, tramas, solicitudes) y decide las acciones, uniendo Raft, el estado
replicado, el almacén y las tramas. Corre solo en el bucle. Al ser una función pura, se conduce con un simulador y con trazas, y así se
comprobó que Go se comporta igual que Python.

| Campo | |
|-------|-|
| **Responsabilidad** | Es la función de eventos a acciones que une Raft, estado, almacén y tramas. Acepta escrituras, calcula el régimen, publica la vista, compara hashes y toma instantáneas. |
| **Ubicación** | Corre en cada nodo, solo en el bucle. |
| **Entradas → salidas** | Tic, trama, lote administrativo, lectura, instantánea lista → tramas, respuestas, vista, instantánea, detenerse |
| **Estado propio** | Raft y la máquina de estados, las solicitudes en espera, las zonas divergentes, el cubo de fichas (limitador de tasa) de escritura y la última hora en que estuvo al día. |
| **Dependencias** | C5, C6, C7 operaciones y C8. Usa el reloj, la aleatoriedad y el disco solo como puertos. |
| **Protocolo** | Solo escribe un líder que confirmó una entrada de su término. Un ID ya visto devuelve el resultado registrado. Un lote cuenta como una escritura y una trama por par. |
| **Cómo decide** | **Al día:** un seguidor lo está hasta que vence su lease, si aplicó lo anunciado; el líder, mientras una mayoría lo haya confirmado dentro de S. **Unknown:** si pierde el liderazgo o no aplica en 5 s. **Instantánea:** cada 1 000 entradas. |
| **Por qué** | Una función pura se conduce con un simulador y con trazas, y así se comprobó que Go se comporta igual que Python. El régimen se calcula con lo que el propio nodo sabe. |
| **Fallo propio / de una dependencia** | Ante un error de disco o una invariante rota, se detiene con el motivo. Un líder sin mayoría deja de estar fresco tras S y renuncia tras Q. |

### C5 Raft (`internal/raft`)

**Los papeles de un nodo en Raft.** Con Pre-Vote un nodo pregunta si lo votarían antes de subir el término, así que uno que estuvo aislado
no depone al líder al volver.

```mermaid
stateDiagram-v2
  direction TB
  state "Candidato: término + 1, voto en disco antes de pedirlo" as Candidato
  state "Líder: añade un no-op, listo al confirmarlo" as Líder
  [*] --> Seguidor
  Seguidor --> Precandidato: 1 a 2 s sin líder
  Precandidato --> Seguidor: una mayoría no lo votaría
  Precandidato --> Candidato: una mayoría lo votaría
  Candidato --> Líder: votos de una mayoría
  Candidato --> Seguidor: ve un líder o un término mayor
  Líder --> Seguidor: Q sin respuesta de una mayoría, o término mayor
```

**Por qué elegimos Raft.** Antes de escribir código fijamos qué debía cumplir la replicación
([ADR 0001](../adr/0001-replication-and-failure-model.md)): un cambio aceptado sobrevive al fallo de cualquier minoría; las consultas siguen
respondiéndose durante los fallos, con un atraso acotado; un nodo que vuelve sabe cuándo puede responder con autoridad; y las operaciones
repetidas o concurrentes tienen un resultado definido, incluidas las escrituras condicionales (`if_version`) y las reglas que cruzan registros,
como que un CNAME no comparte nombre con otros datos. Nuestro caso tiene además escrituras administrativas raras y consultas DNS constantes.
Con esos criterios evaluamos siete opciones:

- **Primario con copias asíncronas y conmutación manual**, el modelo clásico del DNS. Se descartó porque un cambio aceptado se pierde si se
  promueve una copia que aún no lo tenía, y porque todas las escrituras dependen de un único nodo.
- **Primario con elección automática sin regla de mayoría**, por ejemplo, que mande el nodo vivo de identificador más alto. Se descartó porque
  una partición puede producir dos líderes a la vez.
- **Multimaestro con LWW (*last writer wins*, gana la última escritura) o CRDT:** cualquier nodo acepta escrituras y las copias convergen
  después. Se descartó porque, sin coordinación, no puede proteger reglas como la del CNAME ni una escritura condicional, que es un
  compare-and-set y exige consenso; además, LWW depende de los relojes. Lo mismo vale para los quórums sin líder al estilo Dynamo.
- **Replicación en cadena.** Necesita a alguien que decida el orden de la cadena y la reconfigure ante fallos, y ese alguien ya necesita
  consenso.
- **Un almacén replicado existente** (etcd, Consul, ZooKeeper). Resolvería el consenso, pero el curso pide diseñar y justificar el algoritmo,
  y la regla del proyecto era construir todo salvo Ray.
- **Guardar el estado en Ray.** Un actor reiniciado pierde su estado y Ray no ofrece consenso, así que no cumple ningún criterio.
- **Un registro replicado con líder y confirmación por mayoría**, la familia de Raft, VR (*Viewstamped Replication*) y Multi-Paxos. Es la
  única que cumple todos los criterios: con 2f+1 = 5 nodos, una escritura confirmada sobrevive a dos caídas, y una mayoría solo puede elegir un
  líder por término. Un número par no añade tolerancia (4 nodos aguantan una caída, como 3); por eso el grupo es impar.

Dentro de esa familia elegimos Raft. VR resuelve lo mismo con una complejidad parecida, y la descripción publicada de Multi-Paxos deja huecos
que habríamos tenido que diseñar nosotros. Raft tiene publicado completo lo que necesitábamos (elección, replicación, instantáneas, Pre-Vote y
un argumento de seguridad) y separa la elección de la replicación, lo que permitió comprobar cada invariante por separado en el simulador. Su
costo no nos afecta: toda escritura pasa por el líder, pero las escrituras son raras, y las consultas no pasan por Raft, porque cada nodo
responde desde su copia según su régimen. Frente a CAP, las escrituras eligen consistencia y las lecturas eligen disponibilidad con un atraso
acotado (sección 1.4).

**Lo validamos antes de comprometernos.** Antes de construir el servicio, implementamos el núcleo de Raft y lo ejecutamos en el simulador:
2000 corridas con semilla, con 3 y 5 nodos, pérdida de mensajes, particiones, caídas y deriva de reloj de hasta el 2 %, sin romper ningún
invariante; tras cesar los fallos, una escritura quedaba confirmada en todos los nodos en 2.8 s como máximo. Esa prueba también descubrió que
faltaba la marca `ready` (sección 6.4). Si hubiera fallado, el plan B era el mismo registro replicado con la elección hecha a mano por un
operador; no hizo falta.

C5 Raft mantiene un único orden de entradas en todo el grupo: elige un líder, replica las entradas y las confirma cuando una
mayoría las tiene. Corre en cada nodo, en el bucle. Su seguridad se demuestra caso por caso y tolera la caída de cualquier minoría, por
las razones anteriores.

| Campo | |
|-------|-|
| **Responsabilidad** | Mantiene un único orden de entradas: elección, replicación, confirmación, instantáneas y lease del seguidor. |
| **Ubicación** | Corre en cada nodo, en el bucle. |
| **Entradas → salidas** | Tic, mensajes, propuestas → mensajes, entradas confirmadas en orden, escrituras al almacén |
| **Estado propio** | En disco guarda término, voto y registro. En memoria, papel, confirmación, índices por seguidor, lease y acuses. |
| **Dependencias** | Un puerto de almacenamiento (duradero al retornar), plazos aleatorios y las instantáneas del nodo. |
| **Protocolo** | Usa PreVote, RequestVote, AppendEntries (con la marca de líder listo) e InstallSnapshot en fragmentos de 256 KiB con SHA-256. Un líder nuevo queda listo al confirmar su no-op. |
| **Cómo decide** | Convoca una elección tras 1 a 2 s sin líder, si una mayoría lo votaría. Guarda el voto en disco antes de enviarlo. Confirma con una mayoría y en el término actual. El lease de un seguidor dura L desde un latido de líder listo. El líder está al día si una mayoría respondió dentro de S, y renuncia tras Q. |
| **Por qué** | Su seguridad se demuestra caso por caso y tolera la caída de cualquier minoría. Con S + L < E_min, el lease vence antes de que pueda haber otro líder (DS-02 sección 3). |
| **Fallo propio / de una dependencia** | Un fallo de almacenamiento lo detiene antes de enviar nada que dependa de él. La pérdida, el duplicado y el desorden de mensajes son parte del protocolo. |

**Detección de fallos.** Un seguidor sospecha del líder cuando no recibe un AppendEntries dentro de su plazo aleatorio de 1 a 2 s: deja de
considerarlo líder, concede Pre-Votes y lanza el suyo. El líder sospecha que perdió la mayoría cuando no recibe respuestas durante S: deja de
dar leases, deja de ser Fresh y renuncia tras Q. Ninguna sospecha se comunica al cliente de otro modo que a través del régimen.

**Reparación de una réplica.** Cada AppendEntries lleva el índice y el término de la entrada anterior. Si el seguidor no tiene esa entrada, la
rechaza; el líder retrocede hasta el punto en que ambos registros coinciden, y el seguidor descarta su parte distinta y copia la del líder.
Cada 1 000 entradas aplicadas el nodo guarda el estado como instantánea y descarta el registro anterior, salvo las últimas 1 000 entradas; un
seguidor que necesita entradas ya descartadas recibe la instantánea completa (InstallSnapshot). Un líder solo puede contar las réplicas de
entradas de su propio término; por eso confirma un no-op al ser elegido, y con él sabe qué entradas anteriores están confirmadas.

### C5 estado replicado (`internal/state`)

El estado replicado aplica a las zonas las entradas que Raft confirma, de modo que todos los nodos llegan al mismo resultado. Corre
en cada nodo, en el bucle. Es determinista y olvida los IDs por índice del registro, no por reloj, para que todos los nodos olviden los
mismos.

| Campo | |
|-------|-|
| **Responsabilidad** | Aplica las entradas confirmadas a las zonas de forma determinista, deduplica y serializa el estado como instantánea. |
| **Ubicación** | Corre en cada nodo, en el bucle. |
| **Entradas → salidas** | Entrada → resultado (applied, no_change, rechazo o el de un duplicado). Estado → instantánea en JSON canónico, idéntica en todos los nodos. |
| **Estado propio** | Las zonas (máximo 64) y los últimos 100 000 IDs, por índice del registro. |
| **Dependencias** | C1, C2, C7 operaciones y JSON canónico. |
| **Protocolo** | Una entrada lleva ID, principal (la identidad autenticada del administrador), hora y operación normalizada. La versión de una zona es el índice de su último cambio, y el serial del SOA es ese índice módulo 2^32. |
| **Cómo decide** | Solo usa la entrada y el estado. Un lote se aplica entero o no se aplica. Un ID repetido con la misma operación devuelve el primer resultado, y con otra, `id_reused`. Un defecto al aplicar da `internal_error` en todos los nodos. |
| **Por qué** | Por determinismo, las mismas entradas producen las mismas zonas. Se olvida por índice y no por reloj para que todos olviden los mismos IDs. |
| **Fallo propio / de una dependencia** | Una entrada fuera de orden detiene el nodo. Las entradas o instantáneas dañadas se rechazan, y una instantánea se valida entera antes de usarse. |

### C6 almacén (`internal/store`)

C6 guarda en disco lo que el nodo debe conservar (estado duro, registro e instantáneas) y lo recupera al arrancar. Corre en cada
nodo, en el bucle, a través de `FileStore`. Al arrancar comprueba todo antes de reparar nada, para no votar ni responder desde archivos
no confiables.

| Campo | |
|-------|-|
| **Responsabilidad** | Gestiona los archivos del nodo (estado duro, registro, instantáneas, pista, `meta`) y la recuperación al arrancar (DS-03 sección 6). |
| **Ubicación** | Corre en cada nodo, en el bucle, a través de `FileStore`. |
| **Entradas → salidas** | Escrituras de Raft → registros duraderos al retornar. Al arrancar, archivos → estado restaurado y reparaciones hechas. |
| **Estado propio** | Los archivos bajo `<data>/store`. |
| **Dependencias** | `FileStore` (A5, o uno en memoria en las pruebas). |
| **Protocolo** | Un registro lleva longitud, CRC-32 y carga. Una instantánea lleva `P18SNAP1`, longitud, cuerpo y SHA-256. Los segmentos miden 8 MiB y se conservan dos instantáneas. |
| **Cómo decide** | Vuelca y borra en un orden que nunca deja huecos. Al arrancar **comprueba todo antes de reparar**: corta una cola rota, pero un daño en medio detiene el nodo. |
| **Por qué** | Evita votar o responder desde archivos no confiables (C11) y los conserva intactos para el diagnóstico. |
| **Fallo propio / de una dependencia** | Una escritura fallida vuelve a Raft, que detiene el nodo. Tras una caída, la recuperación repara una cola rota o se niega a usar los archivos. |

### C7 operaciones (`internal/ops`)

C7 operaciones define las operaciones administrativas que el servicio acepta y las normaliza. Corre en cada nodo: A4 las construye
y la máquina de estados las aplica. Normalizar en el borde hace que dos solicitudes equivalentes produzcan los mismos bytes, y así la
deduplicación es exacta.

| Campo | |
|-------|-|
| **Responsabilidad** | Define las operaciones administrativas tipadas y normalizadas: zonas, conjuntos de registros y lotes de hasta 100. |
| **Ubicación** | Corre en cada nodo. A4 las construye y la máquina de estados las aplica. |
| **Entradas → salidas** | JSON → operación o motivo de rechazo. Operación → bytes canónicos y SHA-256. |
| **Estado propio** | Ninguno. |
| **Dependencias** | C1, C2 y JSON canónico. |
| **Protocolo** | Los valores se deduplican y ordenan, el serial del SOA que envía el cliente se pone a 0 y el rdata va en hexadecimal. |
| **Cómo decide** | Las solicitudes equivalentes producen los mismos bytes. Lo que depende de la zona lo decide la máquina de estados. |
| **Por qué** | Normalizar en el borde hace exacta la deduplicación de C4 y C5. |
| **Fallo propio / de una dependencia** | Solo recibe entradas inválidas, que rechaza con el motivo. |

### C7 núcleo de administración (`internal/admin`)

El núcleo de administración reúne las reglas de la interfaz administrativa: firmas, claves y permisos, límite de fallos y
auditoría. Corre en cada nodo, en las goroutines de A4. Usa un MAC por solicitud en lugar de certificados, y liga cada respuesta a su
solicitud para impedir colisiones y reproducciones.

| Campo | |
|-------|-|
| **Responsabilidad** | Expresa la interfaz administrativa como valores: operaciones y respuestas, firmas, claves y permisos, límite de fallos, auditoría encadenada y HTTP/1.0. |
| **Ubicación** | Corre en cada nodo, en las goroutines de A4. Las claves se leen al arrancar. |
| **Entradas → salidas** | Cuerpo → operación. Resultado → respuesta de DS-03 7.1. Solicitud firmada → identidad, o `too_large`, `unauthenticated`, `bad_time`. Permiso → sí o no. Solicitud → línea de auditoría encadenada. |
| **Estado propio** | Solo los fallos por dirección (`FailureLimit`, máximo 4 096), que guarda A4. |
| **Dependencias** | C1, C7 operaciones y JSON canónico. |
| **Protocolo** | Sigue DS-03 8: HMAC-SHA256 en `X-P18-Signature` sobre método, ruta, hora, clave y hash del cuerpo, y respuesta firmada en `X-P18-Response-Signature`. Las claves están en `admin-keys.json`, con permisos `read`, `write` y `zone_admin`. El cuerpo admite hasta 256 KiB. |
| **Cómo decide** | Comprueba en el orden de DS-03 8.2: tamaño, clave, firma (en tiempo constante) y hora, con menos de 300 s de diferencia. Con 20 fallos en un minuto, la dirección queda bloqueada un minuto. Un defecto en el archivo de claves lo invalida entero, y una cabecera ambigua se rechaza con su código HTTP. |
| **Por qué** | Un MAC por solicitud evita los certificados. Los campos de forma única y la respuesta ligada a su solicitud impiden colisiones y reproducciones. Una repetición lleva el mismo ID y tiene un solo efecto (C4). |
| **Fallo propio / de una dependencia** | Solo recibe entradas inválidas. La cadena delata una línea cambiada, borrada o insertada, pero no está firmada ni detecta cortes al final. |

### C8 tramas entre nodos (`internal/msg`, `internal/canonical`)

C8 define el protocolo entre nodos: cómo viajan los ocho mensajes de Raft como tramas autenticadas. Corre en cada nodo, en el
bucle. Usa una codificación exacta, el JSON canónico, porque de ella dependen el MAC y los hashes, y un número de arranque que separa
las vidas de cada par.

| Campo | |
|-------|-|
| **Responsabilidad** | Define el protocolo entre nodos: los ocho mensajes de Raft como tramas, y el JSON canónico. |
| **Ubicación** | Corre en cada nodo, en el bucle. |
| **Entradas → salidas** | Mensaje → trama. Trama → mensaje y emisor, o motivo de descarte (`bad_mac`, `wrong_cluster`, ...). |
| **Estado propio** | Su propia secuencia y, por cada par, el último número de arranque y la última secuencia vistos. |
| **Dependencias** | La máquina de estados, para validar la operación de una entrada. |
| **Protocolo** | Cada trama lleva una cabecera de 12 bytes (`P18N`), un cuerpo en JSON canónico (grupo, emisor, arranque, secuencia) y un HMAC-SHA256 con la clave del clúster. |
| **Cómo decide** | Descarta las tramas de otro grupo, con MAC incorrecto, no canónicas o de un proceso anterior del par. Un latido repetido no extiende el lease. |
| **Por qué** | Una codificación exacta define el MAC y los hashes y permite comparar byte a byte. El número de arranque separa las vidas de un par. |
| **Fallo propio / de una dependencia** | Las tramas inválidas se descartan y se cuentan, y Raft tolera la pérdida. |

---

### A1 servidor DNS (`internal/dnsserver`)

A1 recibe las consultas DNS por UDP y TCP y las responde a través de C3. Corre en cada nodo con sus propias goroutines y solo
comparte la vista con el bucle. Está pensado para resistir cualquier carga: con la cola llena responde REFUSED de inmediato, de modo que
la inundación perjudica a quien inunda.

| Campo | |
|-------|-|
| **Responsabilidad** | Sirve DNS por UDP y TCP a través de C3 y resiste cualquier carga. |
| **Ubicación** | Corre en cada nodo con un lector UDP, un trabajador por CPU y un aceptador TCP. Solo comparte la vista con el bucle. |
| **Entradas → salidas** | Consultas → respuestas desde la dirección consultada, y contadores para `/v1/metrics`. |
| **Estado propio** | Sockets, una cola de 1 024 datagramas, conexiones TCP y contadores. |
| **Dependencias** | C3, la vista de A8 y el reloj. |
| **Protocolo** | DNS por UDP y TCP (RFC 1035 4.2). Fija el origen con `IP_PKTINFO`/`IPV6_RECVPKTINFO` (R3.11). |
| **Cómo decide** | Con la cola llena responde REFUSED de inmediato. Por TCP admite 150 conexiones, 16 por dirección, y cierra las inactivas (2 s sin datos, 10 s inactiva). Cada consulta usa la vista y la hora del momento. |
| **Por qué** | La inundación perjudica a quien inunda (C12, R3.12). Un resolvedor ignora las respuestas que llegan desde otra dirección. |
| **Fallo propio / de una dependencia** | Nada detiene el servicio: un pánico responde SERVFAIL, y los fallos de red se reintentan con esperas de 50 ms a 1 s. Todo se registra en A6. |

### A4 punto de acceso administrativo (`internal/adminhttp`)

A4 es la entrada de los administradores: recibe las solicitudes HTTP, las comprueba, las pasa al nodo, responde y las audita.
Corre en cada nodo con un aceptador y 8 trabajadores, y solo llega al bucle a través de A8. Ninguna respuesta sale sin su registro, y la
sobrecarga se convierte en un 429.

| Campo | |
|-------|-|
| **Responsabilidad** | Sirve la interfaz administrativa por HTTP/1.0: comprueba, pasa al nodo, responde y audita. También construye las métricas. |
| **Ubicación** | Corre en cada nodo con un aceptador y 8 trabajadores. Solo llega al bucle a través de A8. |
| **Entradas → salidas** | `GET /v1/status`, `/v1/metrics`, `/v1/zones`, `/v1/ops/{id}` y `POST /v1/ops` → JSON de DS-03 7.1, firmado. Una línea de `audit.log` por solicitud. |
| **Estado propio** | Una cola de 32 conexiones, 256 cabeceras pendientes (32 por dirección), los fallos por dirección, una caché de 8 zonas y el archivo de auditoría. |
| **Dependencias** | C7, A8 (`Admin`, `Read`, `Stats`, `StoppedReason`) y A5. |
| **Protocolo** | Una escritura resulta aceptada, rechazada, denegada (`not_leader` con el líder, `no_leader`, `not_ready`, `rate_limited`) o desconocida (se resuelve con `/v1/ops/{id}`). Los bytes son idénticos a los del nodo Python. |
| **Cómo decide** | Una dirección bloqueada recibe 429 sin que se lea su solicitud. Comprueba cabecera y clave antes del cuerpo, y después firma, hora, permiso y nodo. Una lectura sin respuesta en 5 s da 503, nunca 404. Las escrituras que el nodo tomó (aceptadas, rechazadas o desconocidas) se auditan con fsync antes de responder; las lecturas y las denegaciones, en el volcado siguiente (con la próxima escritura, con cualquier registro pasado un segundo, o al parar). La auditoría rota a 64 MiB, con un máximo de 8 archivos. |
| **Por qué** | Un 404 invitaría a reenviar con otro ID (C4). Ninguna respuesta sale sin su registro, y los rechazos se registran sin requerir fsync. La sobrecarga se convierte en un 429 (C12). |
| **Fallo propio / de una dependencia** | Un pánico da 500 y queda registrado (A6). Si la auditoría no se puede reparar, todo lo siguiente recibe 500. Un cliente lento tiene 5 s para la cabecera y 10 s cada vez que el cuerpo se detiene. |

### A5 disco (`internal/fsstore`)

A5 lleva al disco real lo que piden el almacén y la auditoría de A4, mediante el puerto `FileStore`. Corre en cada nodo.
Sincroniza con el mismo descriptor que escribió, y también los directorios, porque en Linux un error diferido se informa una sola vez y
un renombrado sin sincronizar puede deshacerse.

| Campo | |
|-------|-|
| **Responsabilidad** | Implementa el puerto `FileStore` sobre un directorio real. |
| **Ubicación** | Corre en cada nodo. Lo usan el almacén y la auditoría de A4. |
| **Entradas → salidas** | Llamadas → archivos, duraderos cuando `Flush` o `Replace` retornan |
| **Estado propio** | Hasta 8 descriptores abiertos y los directorios ya sincronizados. |
| **Dependencias** | El sistema operativo y su disco. |
| **Protocolo** | Sigue DS-03 6.3: sincroniza con el mismo descriptor que escribió, y también los directorios. `Replace` escribe `<path>.tmp` y renombra. |
| **Cómo decide** | Con más de 8 archivos abiertos, sincroniza y cierra el más antiguo para no perder su error. |
| **Por qué** | En Linux, un error diferido se informa una sola vez, al descriptor abierto, y un renombrado sin sincronizar puede deshacerse. |
| **Fallo propio / de una dependencia** | Devuelve todo fallo sin reintentar, y el almacén detiene el nodo. |

### A6 eventos y errores (`internal/obs`)

A6 registra lo que ocurre en el nodo como eventos JSON, incluidos los errores. Corre en cada nodo y se usa desde cualquier
goroutine. Los eventos son la evidencia de una corrida, pero nunca deben frenar al nodo; por eso A6 nunca falla y cuenta lo que no logra
escribir.

| Campo | |
|-------|-|
| **Responsabilidad** | Escribe eventos JSON en `<data>/events.jsonl` y en la salida estándar, incluidos los eventos de error. |
| **Ubicación** | Corre en cada nodo y se usa desde cualquier goroutine. |
| **Entradas → salidas** | Registro → línea con hora. Fallo → evento `error`. |
| **Estado propio** | El archivo, su tamaño y los conteos. |
| **Dependencias** | El disco. |
| **Protocolo** | Un JSON por línea. El juez de escenarios (la parte del arnés que lee los eventos y da el veredicto) sigue cada operación por su ID. |
| **Cómo decide** | Rota a `.1` antes de 64 MiB y emite como máximo 20 eventos de error por segundo. |
| **Por qué** | Los eventos son la evidencia de una corrida, pero nunca deben frenar al nodo. |
| **Fallo propio / de una dependencia** | Nunca falla: lo que no logra escribir se cuenta. |

### A7 proceso del nodo (`cmd/p18-node`) y A10 configuración (`internal/config`)

A7 ejecuta el nodo como proceso, y A10 le da su configuración. Hay un proceso por nodo, uno por contenedor. Usa la misma interfaz
que el nodo Python, de modo que sirven el mismo arnés y el mismo despliegue.

| Campo | |
|-------|-|
| **Responsabilidad** | Ejecuta el nodo como proceso: se configura, se recupera, abre puertos y corre hasta recibir la orden de parar. |
| **Ubicación** | Un proceso por nodo, uno por contenedor. |
| **Entradas → salidas** | Banderas de `server.py` (`--id`, `--peer`, `--bootstrap`, `--data`, ...) → nodo en marcha, línea de arranque y estado de salida |
| **Estado propio** | Ninguno. |
| **Dependencias** | Todos los adaptadores y los archivos bajo `--data`. |
| **Protocolo** | Según [node-process.md](../architecture/node-process.md), sale con 0 ante SIGTERM/SIGINT, con 1 ante archivos no confiables o un nodo detenido, y con 2 ante una configuración inválida. |
| **Cómo decide** | Rechaza claves legibles por otros y temporizadores que violen S + L < E_min o S ≤ Q < E_min. Un nodo detenido sigue en pie para explicar por qué. |
| **Por qué** | Usar la misma interfaz que el nodo Python permite el mismo arnés y el mismo despliegue. La configuración define el grupo (A10). |
| **Fallo propio / de una dependencia** | Una caída se trata como tal: el siguiente proceso se recupera de `--data`, sin `--bootstrap`. |

### A8 entorno de ejecución (`internal/runtime`)

A8 ejecuta el núcleo: mantiene el bucle y las colas, y arranca y detiene A1 y A4. Corre en cada nodo. Un solo dueño evita los
cerrojos, y las colas acotadas responden a la sobrecarga sin que un par caído frene a los demás.

| Campo | |
|-------|-|
| **Responsabilidad** | Ejecuta el núcleo con colas acotadas, arranca y detiene A1 y A4, y abre la auditoría. |
| **Ubicación** | Corre en cada nodo: el bucle, una goroutine emisora por par y una para instantáneas. |
| **Entradas → salidas** | Tramas, solicitudes y reloj → núcleo. Acciones → tramas, respuestas, vista, instantáneas. |
| **Estado propio** | Un buzón de 1 024 tramas, una cola administrativa de 256, 64 tramas por par y la vista publicada. |
| **Dependencias** | C4, A9, A5, A1 y A4 (`*Runtime` es el `adminhttp.Node`). |
| **Protocolo** | En cada vuelta maneja las tramas llegadas, con su hora de llegada y antes del tic (SC-11c). Agrupa hasta 32 solicitudes en un lote y genera un tic cada 10 ms. El reloj del núcleo nunca retrocede. |
| **Cómo decide** | Con el buzón lleno descarta lo más nuevo. Con la cola administrativa llena responde `rate_limited`. Un AppendEntries nuevo reemplaza al pendiente del mismo par. |
| **Por qué** | Un solo dueño evita los cerrojos, las colas acotadas responden a la sobrecarga (C12) y un par caído no frena a los demás. |
| **Fallo propio / de una dependencia** | Un pánico en el bucle detiene el nodo y responde a todos los que esperan. Un pánico del transporte solo pierde una trama. |

### A9 transporte entre nodos (`internal/transport`)

A9 mueve las tramas entre los nodos por TCP. Corre en cada nodo, con un emisor por par y un servidor. `Send` nunca falla, porque
Raft reenvía lo perdido, y antes de escribir reabre una conexión que el par haya cerrado, porque sin esa regla se perdía el primer voto
tras un reinicio.

| Campo | |
|-------|-|
| **Responsabilidad** | Mueve tramas entre nodos por TCP. |
| **Ubicación** | Corre en cada nodo con un emisor por par y un servidor con una goroutine por conexión. |
| **Entradas → salidas** | `Send(peer, frame)` → bytes; bytes → `Deliver(frame)` al buzón de A8 |
| **Estado propio** | Una conexión por par y el último intento fallido. |
| **Dependencias** | La red. |
| **Protocolo** | Cada trama va precedida de su longitud en 4 bytes big-endian. No hay respuesta. |
| **Cómo decide** | Antes de escribir, reabre una conexión que el par haya cerrado, y reintenta una vez. Un par caído retrasa como máximo 0.5 s, con un intento cada 0.25 s. Admite hasta 64 conexiones. |
| **Por qué** | Sin la primera regla se perdía el primer voto tras un reinicio. `Send` nunca falla, porque Raft reenvía. |
| **Fallo propio / de una dependencia** | Lo perdido se cuenta. Una aceptación fallida se reintenta con esperas de hasta 1 s. |

---

### A13 cliente de administración (`p18.adapters.admin_client`)

Fuera del grupo, en Python: solo habla HTTP, y A4 responde igual byte a byte (`python3 -m p18.adapters.admin_client`). Firma cada
intento, verifica cada respuesta y busca el nodo que acepta: sigue a `not_leader`, deja al final los nodos que no responden o no son
confiables, y reintenta `no_leader`, `rate_limited` y Unknown con el mismo `{"id", "op"}` (espera de 0.25 s a 2 s, plazo de 60 s).
Reenviar es seguro porque el ID se aplica como máximo una vez (C4, C5); sin la firma, un "aceptada" podría ser falso. Sale con 0 (2xx),
1 (otra respuesta verificada) o 2 (ninguna confiable).

### A12 canal de control (`internal/control`)

Solo para pruebas: existe únicamente con `--faults --control HOST:PORT --control-token-file F`, nunca en un despliegue. Da al arnés el
estado, el DNS con régimen, los fallos, los contadores y la parada de un nodo, con una solicitud JSON por línea. El token, de un archivo
privado, se compara en tiempo constante antes de leer la orden.

### T4 envoltorios de fallos (`internal/faults`)

Solo para pruebas (`--faults`): inyectan fallos en el transporte, el reloj, el disco y el bucle (`block`, `loss`, `delay`, `drift`,
`pause`, `crash_at`, `fail_after`, ...), con la misma interfaz que los de Python, así que los escenarios corren sin cambios. Una semilla
hace repetible cada corrida. Llegan a donde un proxy no llega: el disco y el reloj.

### Evidencia por componente

La tabla siguiente reúne la prueba de que cada componente hace lo que dice su perfil. Cada fila es un componente, en el
mismo orden que los perfiles, y la columna Evidencia resume las pruebas y sus cifras. Gran parte de la evidencia compara Go con Python:
cuando una fila dice que ambos dan lo mismo, el paquete Go reproduce, byte a byte, los casos grabados del nodo Python en `tests/golden/`.
Una **mutación** es un defecto introducido a propósito en el código: que una prueba la detecte muestra que la prueba sirve. El *fuzzing*
prueba con entradas aleatorias masivas, y el detector de carreras de Go señala accesos concurrentes a memoria sin sincronizar.

| Componente | Evidencia |
|------------|-----------|
| C1 datos DNS | 4 061 mensajes y 3 000 rdata dan lo mismo en Go y en Python, incluidos los textos de error (`core-cases.jsonl.gz`). También se probó con fuzzing. |
| C2 zonas | Los hashes y resultados de 40 corridas son iguales a Python, y pasa `test_zonestate.py`. Se detectan las mutaciones de la regla CNAME y del hash. |
| C3 resolvedor | 9 814 consultas con semilla dan los mismos bytes en Go y Python (`resolver-cases.jsonl.gz`). Pasan 48 pruebas de `test_resolver.py`, se detectan 4 mutaciones y el fuzzing suma 2.6 millones de ejecuciones. |
| C4 nodo | 31 045 eventos del simulador de Python dan en Go las mismas acciones, tramas y archivos. Tres nodos Go sobreviven a la caída del líder, y se detectan 13 mutaciones. |
| C5 Raft | 86 148 llamadas en 10 corridas de caos son idénticas en Go. Los invariantes del simulador se comprueban con 20 semillas en CI y 300 a mano (`P18_SEEDS=300`). |
| C5 estado replicado | 40 corridas y 548 instantáneas, casi todas dañadas, dan lo mismo que en Python. Se detectan las mutaciones del tope, del principal y del serial. |
| C6 almacén | En 40 corridas con cortes y daños, Go deja **los mismos bytes en cada archivo**. 2 400 copias dañadas se leen igual, y nada devuelto se pierde (20 semillas de 150 pasos). |
| C7 operaciones | 3 000 operaciones dan los mismos bytes, o el mismo rechazo, que en Python. |
| C7 núcleo de administración | 18 931 casos son iguales en Go y Python (`admin-cases.jsonl.gz`). Hay 3 vectores de firma, comprobados también con `openssl`, se detectan 16 mutaciones y se usa fuzzing. |
| C8 tramas entre nodos | 40 000 tramas dañadas reciben el mismo veredicto en Go y Python. Hay 11 tramas de referencia y se usa fuzzing. |
| A1 servidor DNS | Pasan `test_frontend.py` y DNS-32 a DNS-35 y DNS-41, y Go y Python coinciden en 221 consultas. Sin la información de paquete fallan 4 pruebas. Se usa el detector de carreras. |
| A4 punto de acceso administrativo | Pasan 109 pruebas sobre sockets (SEC-01 a SEC-09), y 5 396 solicitudes son iguales byte a byte a Python (`endpoint-cases.jsonl.gz`). Se detectan 43 de 44 mutaciones, y 4.3 millones de casos de fuzzing nunca dan un 500. |
| A5 disco | Se prueban el contrato del puerto en disco y en memoria, el orden de sincronización y la recuperación entre procesos, con el detector de carreras. |
| A6 eventos y errores | Pasan `test_jsonl_sink.py` y `test_error_hook.py`, portadas. |
| A7 proceso del nodo, A10 | Con procesos reales se comprueban los estados 0, 1 y 2 y la nueva elección tras matar al líder. Cinco nodos corren en vivo (`tests/test_go_live.py`). |
| A8 entorno de ejecución | En tres entornos reales, un POST al líder se sirve por DNS en cada nodo, el reintento se trata como duplicado y un seguidor responde 421. Se recupera tras parar al líder, pasa el detector de carreras y se detectan 4 mutaciones. |
| A9 transporte entre nodos | La primera trama llega tras cinco reinicios seguidos, y llegan 1 600 tramas de 8 emisores. Quitar cualquier regla rompe una prueba. |
| A13 cliente de administración | Pasan las 20 pruebas de conmutación de `test_admin_client.py`, incluida la caída del líder. Se detectan 20 mutaciones. |
| A12 canal de control | Pausa, reanuda y detiene un proceso real, y rechaza tokens inválidos. El arnés conduce cinco nodos Go en CI. |
| T4 envoltorios de fallos | Pasan `test_faults.py`, `test_filefaults.py` y `test_control.py`. Una caída antes del estado duro deja el voto sin escribir. |

## 4. Una operación de extremo a extremo

Seguimos un `put_rrset` (`www.example.test. A 192.0.2.10`) firmado por `root` sobre cinco procesos Go: primero a un seguidor, luego al
líder y luego otra vez, como un cliente cuya respuesta se perdió. La corrida es [`trace_write.py`](trace_write.py), con las claves, opciones y
puertos de un despliegue. Los pasos no varían; los tiempos, en milisegundos, sí.

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    PYTHONPATH=src python3 docs/report/trace_write.py


### 4.1 Ejecución trazada

Los nodos son `n0` a `n4` (un despliegue los llama `n1` a `n5`). `n1` es el líder del término 1 y `n0` es el seguidor al que se dirige el
cliente. La tabla reúne, en orden temporal, lo que registraron el cliente y los nodos durante la ejecución. Cada fila es un hecho
observado: la columna *ms* da el instante, en ms desde la primera solicitud; *fuente* indica quién lo registró (*client* es el script,
*event* viene de `events.jsonl` y *audit* de `audit.log`); *nodo* es el nodo implicado, y la última columna describe el hecho.

| ms | fuente | nodo | qué ocurre |
|---:|--------|------|------|
| 0.0 | client | n0 | POST /v1/ops `trace-www`, firmado |
| 1.0 | event | n0 | respondió: denegada, `not_leader` |
| 1.1 | audit | n0 | seq 16: POST /v1/ops recibe 421, denegada, `not_leader` |
| 5.4 | client | n0 | respuesta: 421 `{"code": "not_leader", "leader": "n1", "status": "refused"}` |
| 5.4 | client | n1 | POST /v1/ops `trace-www` de nuevo, mismo ID |
| 9.9 | event | n1 | añadida: índice 3, término 1, principal `root` |
| 17.4 | event | n1 | aplicada: índice 3, versión de zona 3 |
| 19.1 | audit | n1 | seq 17: POST /v1/ops recibe 200, aceptada |
| 19.9 | event | n1 | respondió: aceptada, índice 3 |
| 24.3 | client | n1 | respuesta: 200 `{"code": "applied", "index": 3, "status": "accepted", "version": 3}` |
| 73.8 | event | n0, n2, n3, n4 | aplicada: índice 3, versión de zona 3 (los cuatro seguidores en menos de 0.1 ms) |
| 74.3 | client | n0 | `dig www.example.test. A`: NOERROR, aa, 192.0.2.10 |
| 75.0 | event | n1 | respondió al reintento: aceptada, índice 3, sin entrada nueva |
| 75.1 | audit | n1 | seq 18: POST /v1/ops recibe 200, aceptada |
| 79.1 | audit | n0 | seq 17: GET /v1/ops/trace-www recibe 200, lectura |
| 79.2 | client | n1 | respuesta al reintento: 200, `"duplicate": true`, índice 3, versión 3 |
| 80.0 | client | n0 | GET /v1/ops/trace-www: aceptada, índice 3, principal `root` |

### 4.2 Recorrido por los componentes

Cada paso nombra los componentes de la sección 3 que actúan.

**1. El cliente firma (A13).** El cuerpo es `{"id": "trace-www", "op": {...}}`; el ID lo elige el cliente y hace seguro reenviar. Las
cabeceras `X-P18-Key`, `X-P18-Time` y `X-P18-Signature` llevan un HMAC-SHA256 del método, la ruta, el tiempo, la clave y el SHA-256 del
cuerpo.

**2. El seguidor `n0` deniega y nombra al líder (A4, A8, C4).** El punto de acceso comprueba la firma, que el tiempo diste menos de 300 s, que
la dirección no esté bloqueada y que `root` tenga `write` sobre `example.test.`. `Runtime.Admin` (A8) pasa la solicitud a la goroutine
del bucle, única dueña del nodo, y esta al núcleo (C4), que responde `not_leader` con el líder `n1`. Antes de responder se escribe el
registro de auditoría, encadenado por SHA-256. El 421 va firmado para que el cliente confíe en el nombre del líder.

**3. El cliente reenvía a `n1`** con el mismo ID. El cliente de A13 con `--node` repetido lo hace solo.

**4. El líder `n1` añade la escritura (A4, A8, C4, C7, C5, C6, A5).** El núcleo comprueba que es líder con el no-op de su término
confirmado, que la operación es válida (C7), que el ID no está en la tabla de deduplicación (C5) y que la tasa deja margen. Raft añade
la entrada 3 del término 1; el almacén (C6) y el disco (A5) le hacen `fsync` **antes** de enviar tramas: un líder nunca cuenta una
entrada que podría perder (`appended`, 9.9 ms).

**5. Las tramas viajan (C8, A8, A9).** Cada `AppendEntries` va en una trama `P18N` autenticada con HMAC-SHA256 bajo la clave del grupo
(C8), por la conexión TCP de su par (A9).

**6. Cada seguidor guarda y confirma (A9, C8, A8, C5, C6).** C8 verifica la MAC antes de que nada lea la trama. Raft comprueba que el
registro coincide, añade la entrada 3 y hace `fsync`. Solo entonces responde `AppendReply`: el acuse promete que la entrada está en disco.

**7. El líder confirma y aplica (C5, C4).** Con dos acuses, la entrada está en tres de cinco discos y es de su término: queda
confirmada. Al aplicarla, la zona pasa de la versión 2 a la 3 (la versión es el índice de la última entrada que la cambió, y de ella
deriva el serial SOA) y la tabla de deduplicación guarda el resultado de `trace-www`. El núcleo publica una vista nueva que los trabajadores
DNS leen sin bloqueos (`applied`, 17.4 ms). Los 7.5 ms desde `appended` son dos saltos TCP y el `fsync` de los seguidores.

**8. El líder responde (A4).** La auditoría se hace durable (19.1 ms) y sale el 200 firmado (24.3 ms en el cliente).

**9. Los seguidores aplican y el DNS responde (C5, C4, A1, C3).** Los seguidores conocen la confirmación por el siguiente latido
(cada 100 ms), que llegó 56 ms después, y aplican a 73.8 ms. El `dig` en `n0` es Fresh: tiene un lease (arrendamiento) y
aplicó hasta la confirmación anunciada, así que responde con aa y la dirección nueva. Entre 24.3 y 73.8 ms `n0` respondía el dato
viejo: es la desactualización acotada de la sección 1.

**10. El reintento se responde, no se reaplica (C4, C5).** El líder encuentra `trace-www` en la tabla con el mismo principal y resumen
y devuelve el resultado marcado `duplicate`, sin índice nuevo. El mismo ID con otro contenido se deniega (Refused) como `id_reused`.

**11. Cualquier nodo sabe qué fue de la escritura.** `GET /v1/ops/trace-www` en `n0` lee su copia de la tabla, que es estado
replicado.

### 4.3 Efecto de un fallo durante la operación

La confirmación del paso 7 decide: antes no queda nada escrito, después la escritura está hecha. Con el mismo ID el cliente averigua
cuál ocurrió. La tabla recorre los puntos del camino donde puede ocurrir un fallo. Cada fila indica qué falla y en qué momento, qué
respuesta recibe el cliente y por qué ningún caso deja la escritura aplicada dos veces ni perdida tras confirmarse.

| El fallo | Qué recibe el cliente | Por qué es seguro |
|-------------|----------------------|----------------|
| El nodo con el que habla está caído, o es un seguidor | Ninguna respuesta, o 421 con el líder | No se añadió nada. El cliente reenvía |
| El líder falla antes de añadir (paso 4) | Ninguna respuesta, o 503 | No se añadió nada. El cliente reenvía |
| El líder falla después de añadir y antes de la confirmación | Ninguna respuesta, o 504 Unknown | La entrada está a lo sumo en una minoría, así que el siguiente líder la confirma o se pierde. El reintento con el mismo ID tiene un solo efecto |
| El líder falla después de la confirmación, antes de responder (paso 8) | Ninguna respuesta, o 504 Unknown | Todo líder posterior tiene la entrada (completitud del líder). El reintento recibe `duplicate` |
| Un seguidor falla, o se atrasa | Nada, porque basta una mayoría | Se pone al día desde el líder o con una instantánea. No es Fresh hasta alcanzar la confirmación (sección 5) |

`GET /v1/ops/{id}` en cualquier nodo responde lo mismo sin reenviar la escritura.

## 5. Dos fallos y recuperación

La regla del curso: *el sistema debe mantener la funcionalidad del lado del cliente y recuperarse cuando fallan dos componentes
cualesquiera a la vez* (procesos o nodos; perder un nodo hace caer sus procesos). Explicamos por qué el diseño cubre cada par, agrupando
los que se comportan igual, y seguimos un par representativo. La funcionalidad del cliente es el contrato de la sección 1: **respuestas
DNS** según el régimen y **escrituras** por el líder con uno de los cuatro resultados.


### 5.1 Modelo de fallos

En esta sección, los códigos C1 a C13 remiten a las garantías de la sección 1.4. Un grupo tiene cinco nodos por defecto (ver 5.4). Cada nodo es **un proceso en un contenedor** con su directorio, así que un par de
procesos es un par de nodos. Pueden fallar aparte su **disco**, sus **enlaces de red**, su **reloj** y sus goroutines. Fuera del grupo
fallan los **clientes** y las **herramientas** (`deploy.py`, el arnés). La tabla clasifica estos fallos en tres clases según su efecto
sobre el grupo. Cada fila es un tipo de fallo: la primera columna da la clase (indicada solo en su primera fila), la segunda nombra el
fallo, la tercera da ejemplos tomados de la biblioteca de fallos del curso y la última describe lo que observa el resto del grupo.

| Clase | Fallo de un componente | Ejemplo (fallo de la biblioteca del curso) | Lo que ve el grupo |
|-------|--------------------------|----------------------------------------|---------------------|
| **Fuera**: un nodo sale del grupo hasta que se recupera | **Caída** de un nodo | `docker kill`, `kill -9`, corte de corriente (F1, F2) | Deja de responder y vuelve desde sus archivos |
| | **Parada**: el nodo se detiene a sí mismo | Falla el disco (`fail_after`), se rompe un invariante | El proceso sigue vivo e informa del motivo. DNS responde Stale y, tras W, SERVFAIL |
| | **Rechazo** al arrancar | Archivos dañados (byte invertido, estado duro perdido, instantáneas dañadas) | Sale con código 1 y espera a un operador. Una cola truncada se repara |
| | **Aislado**: fallan sus enlaces con los demás | Partición (F5, F6) | Los demás lo ven caído. DNS responde Stale y luego SERVFAIL. No acepta escrituras |
| | **Pausa**: el proceso está congelado | `SIGSTOP`, máquina virtual congelada (F3) | Deja de responder. Al reanudarse vuelve; si era líder y entretanto se eligió otro (pausa de más de 1 s), pasa a seguidor. Un congelamiento del proceso entero tiene el límite de la sección 5.4 |
| **Degradado**: el nodo sigue en el grupo | Disco o red **lentos**, pérdida, duplicación, retardo | `slow`, `loss`, `delay` (F3, F4, F9) | La replicación es más lenta y Raft reenvía. Un líder sin mayoría durante Q renuncia |
| | **Deriva del reloj** dentro de la cota | `drift` de hasta 2 % | Nada: la regla S + L + μ < E_min deja el margen μ para la deriva acotada |
| | **Falla una goroutine** | Pánico de un trabajador DNS, un manejador HTTP o un emisor, o una conexión rota | Se recupera en el sitio (un SERVFAIL, una trama perdida, una conexión reabierta) y se reporta |
| **Externo** al grupo | Falla un **cliente** | El cliente muere tras enviar una escritura (F8) | Nada. El cliente queda en Unknown hasta que pregunta |
| | Falla una **herramienta** | `deploy.py` o el arnés mueren | Nada, porque no hay supervisor |

Un fallo en la goroutine del bucle se convierte en una **Parada**, de la clase Fuera.

### 5.2 Cobertura de cada par de componentes

**Por qué el servicio sobrevive a dos fallos.** El argumento tiene un punto de partida y tres razones.

El punto de partida es que **cada fallo individual saca del grupo a lo sumo un nodo**. Los nodos no comparten nada: cada uno tiene su
proceso, su disco, su contenedor y sus enlaces de red, así que un fallo de cualquiera de ellos afecta solo a su nodo. Un fallo dentro del
nodo, como el de una goroutine, se recupera en el sitio o detiene ese nodo (tabla de 5.1). Las herramientas (`deploy.py`, el arnés) están
fuera del grupo, y ningún nodo las necesita para funcionar. Por tanto, un par de fallos saca a lo sumo dos nodos de cinco, y quedan tres:
una mayoría que puede elegir líder, confirmar escrituras y mantener los leases de quienes responden DNS. Sobre esa base:

1. **No se pierde nada aceptado (C1, C9).** Una escritura se acepta solo cuando una mayoría la tiene en disco, y un candidato solo gana si su
   registro está tan completo como el de la mayoría que lo vota. Dos mayorías de cinco siempre comparten al menos un nodo, así que el nuevo
   líder tiene todas las escrituras aceptadas, aunque el antiguo haya caído.
2. **El DNS nunca responde datos viejos sin avisarlo (C7, C8).** Mientras falta un líder, un nodo no recibe leases y pasa de Fresh a Stale:
   sigue respondiendo, pero solo con datos de antigüedad acotada por W, y después deja de responder (Expired). Un cliente nunca recibe como
   actual un dato que no lo es.
3. **Volver y reintentar es seguro (C4, C10).** Un nodo que vuelve se recupera desde su disco, arranca en Stale o Expired y no responde como Fresh
   hasta ponerse al día con el líder y recibir un lease. Un cliente que no supo el resultado de una escritura la reenvía con el mismo ID, y
   la deduplicación replicada hace que se aplique una sola vez, aunque haya cambiado el líder.

La tabla aplica este argumento a cada par de fallos. Los pares posibles se reúnen en siete grupos, P1 a P7,
según la clase de cada fallo y según si afecta al líder. Cada fila es un grupo: indica qué par lo forma, por qué el servicio continúa,
qué observa un cliente y cómo se recupera el grupo.

| Grupo | El par | Por qué el servicio continúa | Lo que observa un cliente | Recuperación |
|-------|----------|------------------------|------------------------|----------|
| **P1** | Dos **Fuera**, ninguno el líder | El líder conserva mayoría: no hay elección | DNS responde Fresh sin cortes y las escrituras son Accepted. Los caídos responden según su clase | Vuelven desde sus archivos, se ponen al día (entradas o instantánea) y pasan a Fresh (C10) |
| **P2** | Dos **Fuera**, uno el líder | Hay elección en 1 a 2 s (Pre-Vote). Toda mayoría se solapa con la que confirmó cada entrada y un candidato sin ellas no gana: nada aceptado se pierde (C1, C9) | DNS Stale (con AA) durante la elección, luego Fresh. Las escrituras reciben 503 `no_leader`, 421 con el nuevo líder o Unknown. Reintentar produce un solo efecto (C4) | Como en P1. El antiguo líder ve el término mayor y pasa a seguidor |
| **P3** | Dos **Fuera** en el **mismo** nodo (proceso caído y disco dañado) | Solo queda un nodo fuera | Como un fallo individual | Espera a un operador si sus archivos no son fiables (C11). Con el disco vacío no vota hasta ponerse al día (DS-03 6.5) |
| **P4** | Fallan los enlaces de red de dos nodos: una partición los separa de los otros tres, juntos o cada uno por su lado | El lado de tres es P1 o P2 | En la mayoría, como P1 o P2. En la minoría no hay escrituras (Refused o Unknown, C13) y DNS responde Stale durante W y luego SERVFAIL (C8) | Al reparar la partición, la minoría sigue a la mayoría; Pre-Vote evitó que subiera el término |
| **P5** | Uno **Fuera** y uno **Degradado** | Queda mayoría sana | Como P1 o P2, quizás más lento. Un líder sin mayoría durante Q renuncia (P2) | Como P1 o P2 |
| **P6** | Dos **Degradados** | Ningún nodo fuera | Escrituras más lentas y quizás una elección. DNS responde según el régimen | Nada que recuperar |
| **P7** | Cualquier fallo y uno **Externo**, o dos **Externos** | Al grupo solo le afecta el primero | El cliente conoce su resultado con `GET /v1/ops/{id}` o reenviando el mismo ID (F8) | El cliente reintenta. Los nodos no necesitan herramientas |

**Pares agrupados.** Caída y corte de corriente solo difieren en lo que conserva el disco (C1, C11). Pausa y aislamiento se ven igual
desde fuera; al reanudar, un líder en pausa renuncia ante el término mayor. Un nodo lento se pone al día como uno que vuelve.

### 5.3 Verificación

Cada grupo es un escenario del plan de pruebas (ids del curso entre corchetes), ejecutado en el simulador (nivel 2, tiempo exacto), en
procesos reales (nivel 3) y, para Go, en procesos y contenedores Go. Cada fila de la tabla es un grupo de pares de 5.2: la segunda
columna da los escenarios y pruebas que lo ejercitan y la tercera, dónde se ejecutan. "Py" es simulador en CI y procesos a petición;
"Go ×3" son tres corridas en procesos Go.

| Grupo | Escenarios y pruebas | Se ejecuta en |
|-------|--------------------|---------|
| P1 | SC-14a, dos seguidores caen a la vez [F1, F2] | Py; **Go ×3 ([campaña](../testing/campaign.md))** |
| P2 | SC-14b, líder y seguidor caen a la vez [F1, F2, F15]; SC-02 [F15]; `GoDockerDeploymentTest`: se matan líder y otro de cinco contenedores Go, los tres restantes eligen líder y aceptan una escritura, y los dos vuelven con ella | Py; **Go ×3 (seguido en 5.5), contenedores en CI** |
| P2, P4 | `tests/test_go_live.py`: aísla, sana, pausa, mata y reinicia nodos Go. `tests/test_livecluster.py` sobre Go: escrituras firmadas, reintentos, redirección, fallos de disco | **Go, procesos, en CI** |
| P3 | SC-09a a SC-09e (archivos dañados); SC-13a (disco que falla); SC-15 (disco vacío); SC-07a a SC-07h (caída en cada punto de una escritura) | Py; **Go ×3 ([campaña](../testing/campaign.md))**; el almacenamiento Go reproduce byte a byte el de Python ante cortes y daños (CI) |
| P4 | SC-05a, SC-05b, SC-05c [F5, F6, F7, F11] | Py; **Go ×3 ([campaña](../testing/campaign.md))** |
| P5, P6 | SC-06 red con pérdidas [F4, F9]; SC-11a a SC-11c pausas [F3] (SC-11c solo en el QA, 5 de 5); SC-13b disco lento [F3]; SC-90 fallos aleatorios | Py (SC-13b solo procesos); **Go ×3 ([campaña](../testing/campaign.md))**; **Go: 80 semillas de SC-90 en 3 y 5 nodos ([QA](../testing/qa.md))** |
| P7 | SC-03 y SC-03b, reintento y respuesta perdida [F8, F9] | Py; **Go ×3 ([campaña](../testing/campaign.md))** |

En cada pull request los escenarios pasan por el simulador (`tests/test_scenarios.py`; SC-12a, SC-12b, SC-13b y SC-16 solo en procesos)
y seis por procesos Python (`tests/test_scenarios_live.py`); el resto se lanza a mano (`P18_LEVEL3=all`, `--node-command`). Todos
comprueban los invariantes del simulador (un líder por término, ninguna entrada confirmada perdida, ningún ID con dos efectos, cada respuesta
en el régimen de su nodo) y sus propias metas. Contra Go corren sin cambios 35 de 37 archivos
(SC-07c y SC-07d solo en el simulador). La corrida del 2026-12-23 ejecutó 34 y todos pasaron; la campaña del 2026-12-30 repitió cada uno
tres veces y pasaron 101 de 102 (el fallo de SC-05a se explica en la sección 6.6) ([resultados](../testing/results.md)). SC-11c, añadido
después, se comprobó en el QA (5 de 5).
Hallazgos:
- SC-13b y SC-11c reprodujeron el peligro del latido tardío: un nodo que procesa tarde un latido viejo cree tener un lease que ya venció.
  Un tic procesado antes que las tramas en espera, o
  tras una pausa larga, dejaba a un seguidor Fresh por detrás de la confirmación (INV-6). SC-13b pasó de fallar 3 de 5 a pasar 10 de 10;
  SC-11c, de fallar 5 de 5 en Go y 2 de 2 en Python a pasar todas ([QA](../testing/qa.md); [sección 6.4](#64-elección-y-frescura-de-las-lecturas)).
- SC-16 (P2 visto desde el administrador): con el cliente con conmutación (A13) el nuevo líder acepta la escritura una vez.

### 5.4 Casos excluidos

Los casos siguientes quedan fuera de la garantía de dos fallos, o se aclaran aquí porque podrían parecer excluidos:

- **Un grupo de tres.** Dos fallos dejan un solo nodo, sin mayoría. Las escrituras se detienen (C13) y DNS responde Stale durante W y
  luego SERVFAIL. Por eso `deploy up` crea cinco.
- **La máquina.** `deploy.py` pone los cinco contenedores en un host compartido. La regla cuenta procesos y nodos. `p18-node` recibe las
  direcciones de sus pares y puede ir uno por máquina; solo el lanzador es de un host.
- **Un nodo que miente, o un disco que confirma una escritura que no hizo.** Está fuera del modelo (ADR 0001 sección 5.2): Raft tolera
  caídas, no mentiras. El verificador del simulador muestra que lo notaría.
- **Un reloj más allá de la cota, o un congelamiento del proceso entero.** Un latido leído tras un congelamiento puede renovar un lease
  sobre datos viejos hasta L (límite conocido; la sección 7.1 del contrato indica cómo cerrarlo).
- **Dos fallos uno tras otro, más rápido de lo que se recupera un nodo.** Está cubierto: nunca hay más de dos fuera a la vez. Un tercero
  excede la regla.

### 5.5 Caso de estudio: caída simultánea del líder y un seguidor

El caso de estudio sigue el formato de registro de experimentos del curso: escenario, carga, afirmación, predicción, configuración, fallo,
evidencia, resultado observado, conclusión e incertidumbre restante.

**Escenario.** Es el par más difícil: **el líder y un seguidor caen a la vez** en un grupo de cinco (P2, SC-14b). Se pierde el único nodo que
acepta escrituras y una copia, y queda justo una mayoría.

**Afirmación.** Con dos nodos caídos, entre ellos el líder, el servicio no pierde ninguna escritura aceptada, vuelve a aceptar escrituras sin
efectos duplicados, sus consultas responden siempre según el régimen del nodo, y los nodos que vuelven no responden Fresh hasta ponerse al día.

**Predicción.** El escenario la fija antes de la corrida: un líder entre los supervivientes en menos de 3.5 s, al menos 20 escrituras
aceptadas, al menos 20 respuestas autoritativas por superviviente durante la caída, y los cinco nodos Fresh y convergidos en menos de 8 s tras
el reinicio. Por los temporizadores esperamos además que los supervivientes pasen a Stale unos 300 ms (L) tras la caída, que la elección tarde
de 1 a 2 s y que los nodos que vuelven, con datos más viejos que W, arranquen Expired.

**Configuración.** Cinco procesos Go en una máquina, con el escenario sin cambios (nodos `n0` a `n4`; un despliegue usa `n1` a `n5`), semilla 15
y los temporizadores de la sección 1.4 salvo W, que el escenario reduce a 5 s para que la caída de 7 s lo supere. Se ejecuta así:

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    PYTHONPATH=src python3 -m p18.adapters.scenario_cli --level 3 --node-command native/bin/p18-node \
        docs/testing/scenarios/sc-14b-leader-and-a-follower-crash-at-once.json

**Fallo.** El arnés envía SIGKILL al líder y a un seguidor a la vez, a los 3001 ms, y los vuelve a arrancar sobre sus archivos a los 10 002 ms.

**Evidencia.** Queda en `runs/<time>-sc-14b-...-L3-1/`: el historial de operaciones y consultas (`history.jsonl`), los eventos de cada nodo
(`events-<node>.jsonl`), los fallos inyectados (`faults.jsonl`) y el veredicto (`verdict.json`). La corrida es del 2026-12-22; los tiempos
están en ms desde que el grupo quedó estable.

**Carga.** Durante 20 s un cliente escribe dos veces por segundo (`load-N` pone `www.example.test.` en `10.1.0.N`; `pair-N` escribe
dos nombres que deben verse juntos). Si no recibe respuesta, prueba otro nodo; si recibe 421, va al líder nombrado. Siempre usa el mismo ID. Cada nodo
recibe diez rondas de consultas por segundo: en dos de cada tres, `www.example.test. A`; en la tercera, el SOA; y en todas, el par.

#### Cronología

La tabla sigue la ejecución en orden. Cada fila es un instante o un intervalo, en ms desde que el grupo quedó estable: la segunda
columna describe lo que ocurre en el grupo y la tercera, lo que responden las consultas DNS en ese momento. Una celda vacía en la
tercera columna indica que las respuestas DNS no cambian respecto de la fila anterior.

| ms | Lo que pasa | Lo que responde DNS |
|---:|--------------|------------------|
| 0 a 3000 | `n4` es líder del término 1. Últimas escrituras: `load-4` (índice 6, en 2025) y `pair-5` (índice 7, en 2522), confirmadas | Todos: NOERROR, aa, Fresh, `10.1.0.4` |
| 3001 | **SIGKILL a `n4` (líder) y `n0` (seguidor) juntos.** Sus archivos quedan | `n1`, `n2` y `n3` siguen Fresh por el último lease |
| hacia 3300 | Tras L (300 ms) sin latido, ya no pueden probar que están al día | NOERROR, aa, `10.1.0.4`, **Stale**, dentro de W |
| 3518, 3759 | `load-6` y `pair-7` van a `n4` (sin respuesta) y luego a `n2` y `n1`, que responden 421 y aún nombran a `n4` | |
| 3960 a 3966 | Tras 1 s sin `n4`, lo olvidan como líder (`role`, `leader: null`) y conceden Pre-Votes | Stale |
| 4015 | Vence el temporizador de `n2` (1 a 2 s). Con el Pre-Vote de `n1` y `n3` se presenta en el **término 2** | Stale |
| 4055 | `n2` es **líder del término 2** con tres de cinco votos, 1054 ms tras la caída. Tiene las entradas 1 a 7, como cada votante | |
| 4061, 4065 | `n1` y `n3` siguen a `n2` | |
| hacia 4100 | `n2` confirma el no-op del término 2 (índice 8); solo entonces acepta escrituras | `n2` pasa a Fresh a 4103; `n1` y `n3`, a 4302 |
| 4266, 4294 | `load-8` llega a `n1` y `pair-7` a `n3`; ambos responden 421 y nombran a `n2` | |
| 4522 a 4563 | `n2` acepta `pair-9`, `load-8`, `load-6` y `pair-7` (índices 9 a 12), cada una una vez con su ID original | `10.1.0.6` desde 4603 |
| 4055 a 10000 | Tres nodos aceptan cada escritura, 2 por segundo | `n1`, `n2` y `n3` responden Fresh, 38 veces cada uno (una respuesta Stale en `n1` y otra en `n3` durante el cambio) |
| 10002 | **`n4` y `n0` arrancan sobre sus archivos**, recuperan registro, término y voto, y esperan | |
| 10104 | Sus datos tienen 7 s, más que W (5 s): arrancan Expired | `n0`, `n4`: **SERVFAIL**, error extendido 24 |
| 10153 | Reciben `AppendEntries` de `n2` (término 2); `n4` pasa a seguidor. `n2` les envía las entradas desde la 8 | |
| 10301 | Están al día y tienen lease. El estado ya mostraba la convergencia 192 ms tras el reinicio; esta es su primera respuesta DNS Fresh | `n0`, `n4`: Fresh, `10.1.0.20`, como los demás |
| 10400 a 20000 | Cinco nodos, un líder, escrituras aceptadas | Todos responden Fresh, 64 veces cada uno |

#### Respuestas recibidas por el cliente

- 45 respuestas para 40 operaciones (zona y 39 escrituras): **40 aceptadas**, una vez cada una, y **5 `not_leader`** (una al inicio,
  cuatro en el cambio de líder), aceptadas luego con el mismo ID.
- Ningún Unknown y nada perdido: `load-4` y `pair-5`, aceptadas por `n4` justo antes de morir, están en todos los nodos.

#### Análisis

**Nada confirmado se perdió:** una escritura aceptada está en tres discos, dos caídas dejan al menos uno, y solo gana un candidato con
registro tan completo como el de sus votantes. **La elección esperó a que el líder desapareciera:** sin un tiempo de espera de silencio
nadie concede votos, así que no se destituye a un líder vivo; el candidato se presentó a 1 s y ganó 40 ms después. **DNS no respondió
nada sin respaldo:** los supervivientes respondieron Stale dentro de W (sección 1) y los reiniciados SERVFAIL en vez del viejo
`10.1.0.4` (C10). **Los reintentos fueron seguros:** la tabla de deduplicación es estado replicado y sobrevive al cambio de líder.

**El veredicto.** El escenario comprobó:
- los invariantes en todo momento (un líder por término, ninguna entrada confirmada perdida, mismas entradas en todas partes, cada
  respuesta en el régimen de su nodo, ningún ID con dos efectos);
- al menos 20 escrituras aceptadas (40);
- un líder entre los supervivientes en menos de 3.5 s (1.1 s);
- al menos 20 respuestas autoritativas por superviviente durante la caída (38 cada uno);
- los cinco Fresh y convergidos en menos de 8 s tras el reinicio (0.2 s).

Todas las comprobaciones pasaron, y la predicción se cumplió en cada punto.

**Incertidumbre restante.** El resultado detallado es de una corrida; las tres corridas de la campaña del 2026-12-30 y la prueba en contenedores confirman el
resultado, no los tiempos exactos. Todos los procesos comparten una máquina, así que los retrasos de red son menores que entre máquinas. Y el
caso no ejercita el congelamiento del proceso entero, cuyo límite se describe en la sección 5.4.

### 5.6 Observación visual con la consola

Además de las pruebas automáticas, el repositorio incluye una consola web (`ui/`, fuera del servicio) que levanta un grupo real de nodos Go en
Docker y muestra en vivo lo que ocurre: el papel y el régimen de cada nodo, las tramas que envían, el atraso de cada seguidor, los eventos que
escriben y cuánto tarda cada escritura en aplicarse en cada nodo. Nada está simulado: los datos salen del estado firmado de cada nodo, de sus
archivos de eventos y de Docker. Cada fallo de esta sección es una tarjeta que muestra el comando real antes de ejecutarlo, de modo que la
consola sirve para ver el comportamiento descrito aquí y para comprobarlo a mano. El [README](../../README.md) explica cómo arrancarla
(`python3 ui/server.py`, con Python 3.10 o superior).

La figura muestra el mapa un segundo después de la tarjeta "Dos fallas a la vez", que mata al líder y a un seguidor juntos, como en 5.5. Los dos
nodos caídos aparecen tachados; los tres supervivientes, que son mayoría, ya eligieron a `n4` como líder del término 3 y siguen en régimen Fresh.

![El mapa de la consola tras matar a la vez al líder y a un seguidor](../images/consola/02-dos-fallas.png)

Los eventos de los nodos explican cómo se llegó ahí. Leídos de abajo arriba: los seguidores dejan de oír al líder del término 2, `n4` se
postula en el término 3 y gana 4 ms después, y los demás lo siguen. La primera escritura posterior llega a `n2`, que la rechaza porque no es el
líder; el cliente la reenvía a `n4`, que la añade al registro en el índice 10, la aplica y responde `accepted`, y los seguidores la aplican.

![Los eventos de la elección y de la primera escritura posterior](../images/consola/03-eventos-eleccion.png)

## 6. Evolución del diseño

Las secciones 1 a 5 describen el servicio tal como se entrega. Esta sección explica cómo llegó a ser así: qué errores aparecieron
durante el desarrollo y qué decisiones tomamos a partir de ellos. Se organiza por temas. `#n` es el pull request *n* del
[repositorio en GitHub](https://github.com/RonaldAlfonso/Distributed-authoritative-DNS-service/pulls?q=is%3Apr); el resto de la evidencia
son archivos de este repositorio.

### 6.1 Modelo de replicación y de lectura

El requisito pedía que todo nodo respondiera por toda zona, que un cambio aceptado no se perdiera y que el servicio tolerara dos caídas
simultáneas. Elegimos Raft sobre un grupo fijo, de cinco nodos por defecto, el mínimo que conserva una mayoría con dos nodos caídos. Las copias
asíncronas pierden cambios aceptados al promover una copia, y LWW o los CRDT no pueden proteger reglas como la del CNAME. El costo es
que todas las escrituras pasan por un único líder y que la pertenencia es fija ([ADR 0001](../adr/0001-replication-and-failure-model.md)
§3 y §5; #26).

Al principio pensamos que un nodo solo debía responder si podía probar que estaba al día. Eso habría detenido el DNS entre 1 y 2 s en
cada elección, mientras que BIND, el servidor DNS más usado, responde hasta que vence el campo EXPIRE del SOA de la zona, que suele ser de semanas (#17). Por eso definimos tres regímenes: Fresh con un
lease del líder, Stale durante una ventana W, y Expired después, con SERVFAIL y el error extendido 24. W es al menos el triple de la
elección más larga, y el último instante al día se guarda en disco para que un reinicio no alargue la ventana. El costo es que una
minoría particionada puede leer datos con hasta W de antigüedad ([ADR 0001](../adr/0001-replication-and-failure-model.md) §4.5;
[semántica](../design/semantics.md); #27).

### 6.2 De Ray a Go

La Fase 1 exigía Ray, que no tiene API oficial para Go, y la Fase 2 debía funcionar sin Ray. Por eso escribimos un núcleo portable, sin
red, disco, hilos ni reloj, y dejamos Ray en adaptadores; `tests/test_boundaries.py` vigila ese límite
([ADR 0002](../adr/0002-language-and-tooling.md); #22, #23). Costó escribir el núcleo dos veces, pero permitió que el paso a Go fuera
una traducción comprobada: Go reproduce las entradas grabadas del nodo Python, entre ellas 86 148 llamadas de Raft y 9 814 consultas DNS
(casos grabados en [`tests/golden/`](../../tests/golden); #122 a #140).

La comunicación entre nodos usa tramas propias sobre TCP, con longitud y MAC y una conexión por par, en lugar de gRPC, que ocultaría las
conexiones y los reintentos. La primera medición de conmutación dio un p99 (el tiempo que no supera el 99 % de los casos) de 3.8 s: tras reiniciarse un par, la primera trama se perdía
en la conexión muerta, un error que Ray había ocultado. Comprobar la conexión antes de escribir redujo el p99 a 1.85 s (#85, #92;
[resultados](../testing/results.md), notas del 2026-11-24).

El acceso administrativo usa un servidor HTTP propio. Con 16 escritores, un hilo por solicitud saturaba el bucle y el líder renunciaba;
ahora hay 8 trabajadores, una cola de 32 y un 429 cuando se llena. En Go evitamos `net/http` porque crea goroutines sin límite y acepta
cabeceras repetidas, que harían ambigua la firma (decisión de Comunicación; [DS-03](../design/data-persistence-security.md) §7). Docker solo ejecuta los procesos: no se usan su resolución de nombres, su
reinicio ni su comprobación de salud, de modo que todo fallo lo maneja nuestro código (#87, #89, #97; [operaciones](../operations.md)).

Al unir las ramas apareció un problema que ninguna rama tenía por separado: la marca de fundador venía de Ray, y un grupo de procesos no
elegía líder. La solución fue la opción `--bootstrap` en el primer arranque (#119).

### 6.3 Estado y reintentos

Suponíamos que Ray nos daba los reinicios, pero un actor terminado con `kill -9` volvió a los 1.1 s con la memoria vacía. Decidimos que
la persistencia es nuestra y que un nodo vacío se pone al día antes de responder con autoridad
([resultados del prototipo](../architecture/prototype-results.md) §2; #24). Ray, además, reinicia un actor con sus argumentos
originales, así que un nodo con el disco vacío volvía a actuar como fundador y votaba; la completitud del líder se rompió en 5 de 5
semillas. Ahora un nodo sin archivos se está *uniendo* y no vota hasta ponerse al día; SC-15 lo prueba (#106;
[mapa de dependencias de Ray](../architecture/ray-dependency-map.md) §5).

Una llamada fallida podía haber escrito de todos modos: con los reintentos de Ray, la escritura se aplicó dos veces en 100 de 100 casos.
De ahí salen el resultado *Unknown* y el ID de operación, deduplicado en el estado replicado, que permite reintentar desde cualquier nodo
y obtener el resultado original ([experimento inicial](../architecture/initial-experiment.md) §4.1, §5, §6; #105). Por la misma razón,
un plazo agotado ya no responde 404, que invitaba a reenviar con otro ID, sino 503 con `Retry-After`, la cabecera HTTP que indica cuándo reintentar (#107, #110).

Optimizar el rendimiento puso en riesgo esta garantía. A 587 escrituras/s, la tabla de 100 000 IDs cubre 170 s, pero una solicitud
firmada es válida durante 600 s, así que una repetición tardía podía aplicarse dos veces. Limitamos las escrituras a 100 por segundo, con
ráfagas de 1000, lo que da como máximo 61 000 operaciones en 600 s; el nodo no arranca si la tabla no alcanza (#108;
[DS-03](../design/data-persistence-security.md) §4.3, §8.4).

### 6.4 Elección y frescura de las lecturas

La primera corrida de caos mostró que un líder reiniciado podía anunciar un índice de confirmación antiguo y hacer que los seguidores se
creyeran Fresh. Añadimos la marca `ready`: un líder solo sirve Fresh después de confirmar el no-op de su término. Con Pre-Vote, la peor
recuperación bajó de 2521 a 1739 ms, y siguieron 2000 corridas sin fallos
([resultados del prototipo de Raft](../architecture/raft-spike-results.md) §3; #25). Una auditoría posterior encontró que un solo
temporizador decidía a la vez dejar Fresh y renunciar, y un líder pausado entre 300 y 600 ms perdía el rol en 6 de 10 corridas.
Separarlo en S = 300 ms y Q = 800 ms redujo el fallo a 0 de 10 (#106).

El error más persistente apareció tres veces. Un nodo que despierta de una pausa procesa latidos acumulados, y un latido procesado tarde
renovaba su lease con datos antiguos: el nodo respondía como Fresh un serial ya superado. La primera vez, sobre Ray, la solución fue usar
el instante de llegada de cada trama (#65; SC-11a y SC-11b). La segunda, en Go, `select` podía procesar un tic antes que las tramas en
espera, y ahora las tramas van primero (#145). La tercera, en el QA, un seguidor despertó con 130 tramas en espera y el bucle tomaba 64
por vuelta; ahora procesa antes del tic toda trama ya llegada, y SC-11c lo prueba. En las tres ocasiones lo detectó el invariante INV-6
([QA](../testing/qa.md); #153).

### 6.5 Robustez y rendimiento

La primera auditoría, con 400 semillas, no rompió la replicación, pero sí encontró seis formas de detener un nodo desde fuera, como un
registro TXT gigante o el cálculo completo del hash de zona (120 ms con 9 000 registros). Añadimos límites, un hash incremental y una
deduplicación sin reloj de las últimas 100 000 operaciones, siempre con una prueba que reproducía el fallo antes de corregirlo. La
latencia mediana (p50) de escritura bajó de 105–167 ms a 12 ms (#104), y la confirmación en grupo llevó 16 escritores de 173 a 587 escrituras/s
(#106).

En la última semana, la revisión mostró que cada registro de auditoría, incluso de solicitudes rechazadas, hacía fsync y saturaba el
disco del registro de Raft. Ahora solo esperan al fsync las escrituras que el nodo tomó (aceptadas, rechazadas o desconocidas); las lecturas y las denegaciones se vuelven durables con el siguiente volcado, en
segmentos de 64 MiB, como máximo 8 (#147, #149; [DS-03](../design/data-persistence-security.md) §8.5). La comparación con Ray mostró
también escrituras más lentas en Go: 63 por segundo frente a 211. La causa era el disco, no el lenguaje: en macOS, `File.Sync` usa
`F_FULLFSYNC` (3.96 ms frente a 0.05 ms). En DNS, Go responde con un p99 de 0.32 ms frente a 4.36 ms ([comparación](../testing/comparison.md); #152).

### 6.6 Método de verificación

Las mediciones también fallaron: EXP-1 y EXP-7 clasificaban mal algunos resultados, y un disco lleno y la falta de memoria arruinaron
varias corridas. Decidimos no borrar ninguna corrida fallida, sino anotarla y repetirla ([resultados](../testing/results.md); #76). En la
campaña final, SC-05a falló una vez de 102 sin romper ningún invariante: su ventana de 100 ms era menor que el muestreo de 103 ms.
Ampliamos el final de la ventana, no la cota inicial, y pasó 10 de 10 veces (#152). SC-12a y SC-12b fallaban contra Go, pero fallaban
igual con Python: el error estaba en los escenarios, no en el servicio. SC-12a exigía que el nodo rechazara consultas bajo carga, pero el
nodo respondía unas 120 000 en 4 s y no llegaba a saturarse. SC-12b enviaba solicitudes sin firmar, que cuentan como fallos de
autenticación, y acababa bloqueando la dirección 127.0.0.1 desde la que trabaja el propio arnés. Los
corregimos en el #144: SC-12a ya no exige rechazos, y SC-12b va firmado y recibe 429. El QA encontró además que el juez no tenía en cuenta
los relojes ralentizados al medir W; ahora los considera (#153).

De todo esto sacamos cinco reglas de trabajo: escribir la predicción antes de medir, esperar los fallos en los bordes y no en el núcleo,
comprobar que una optimización no debilite otra garantía, conservar las corridas fallidas y usar una segunda implementación como prueba.

### 6.7 Límites aceptados

- Un proceso congelado puede renovar su lease con latidos acumulados ([sección 5.4](#5-dos-fallos-y-recuperación)). Aparte, la cota de C8 exige que un latido tarde menos de unos 480 ms ([sección 1.4](#1-servicio-y-garantías)).
- Una zona divergente responde SERVFAIL y no se repara sola ([semántica](../design/semantics.md)). La pertenencia es fija.
- El tráfico entre nodos está autenticado pero no cifrado, y la auditoría no está firmada ([DS-03](../design/data-persistence-security.md) §8).

## Registro de decisiones

La tabla responde las diecisiete preguntas del curso e indica *por qué un mecanismo omitido es innecesario*. El razonamiento completo está en [ADR 0001](../adr/0001-replication-and-failure-model.md)
(replicación y fallos), [DS-02](../design/semantics.md) (semántica) y [DS-03](../design/data-persistence-security.md) (datos, persistencia,
seguridad).

La [sección 6](#6-evolución-del-diseño) explica qué errores llevaron a cada decisión: *Replicación*, *Pertenencia*, *Consistencia* y *Política ante particiones* en [6.1](#61-modelo-de-replicación-y-de-lectura); *Comunicación* y *Descubrimiento y arranque* en [6.2](#62-de-ray-a-go); *Reintentos* y *Recuperación* en [6.3](#63-estado-y-reintentos); *Detección de fallos* en [6.4](#64-elección-y-frescura-de-las-lecturas); *Seguridad* en [6.5](#65-robustez-y-rendimiento).

| Requisito | Ray, Fase 1 | Candidatos nativos | Diseño seleccionado | Motivo y compromiso |
|-----------|-------------|--------------------|---------------------|---------------------|
| **Comunicación** | Nuestras tramas en llamadas a actores (`peer.deliver.remote`), sobre gRPC de Ray | gRPC (recomendado por el curso); tramas propias sobre TCP; UDP; `net/http` o servidor propio | DNS UDP/TCP; HTTP/1.0 firmado; tramas propias sobre TCP con longitud y MAC | Raft es unidireccional y tolera pérdidas (reenvía en el siguiente latido). Un marco RPC ocultaría conexiones y reintentos, que el curso pide controlar, y sería la primera dependencia. `net/http` no limita goroutines y acepta cabeceras repetidas, ambiguas al firmar (DS-03 7); el nuestro usa 8 trabajadores, responde 429 al llenarse y responde los mismos bytes que el servidor de Python (`httpserve.py`), salvo dos detalles documentados. Costo: la reconexión, el analizador y los límites quedan a nuestro cargo |
| **Identidad** | Nombres de actores en un namespace de Ray | Registro de servicios; direcciones; IDs en la configuración | `--id` de nodo; ID de operación; ID de clave por administrador; zona por su nombre y versión por índice del registro; clientes DNS anónimos | El ID no cambia con la dirección. Costo: no encontramos ninguno |
| **Descubrimiento y arranque** | `ray.get_actor` por nombre | Registro de servicios o gossip; nombres DNS; direcciones estáticas | Estático: `--peer ID=HOST:PORT`; el primer `up` arranca cada nodo con `--bootstrap` (fundadores) | Un grupo fijo no necesita descubrir; `--bootstrap` solo al inicio impide que un nodo sin disco funde otro grupo. Costo: cambiar el grupo es redesplegar |
| **Pertenencia** | Ninguna que el servicio leyera; usaba la lista fija `peers` | Reconfiguración por el registro (consenso conjunto); servicio de pertenencia | Grupo fijo de 3 a 9, por configuración | El contrato promete un grupo fijo (sección 7 del contrato); reconfigurar es difícil y no se pide. Costo: no se añaden nodos en ejecución |
| **Propiedad del estado** | Memoria del actor, perdida al reiniciar | Particionado de zonas entre grupos; primario por zona | Un registro replicado para todas las zonas; copia completa por nodo | Cada nodo responde cada zona (R1); las zonas son pequeñas. Costo: escrituras de zonas distintas esperan juntas; máximo 64 zonas |
| **Durabilidad** | Ninguna (Ray no es una base de datos) | Base de datos embebida; archivos propios | Archivos propios vía `FileStore`: segmentos con CRC-32, instantáneas con SHA-256, estado duro; fsync antes de reconocer | Las garantías exigen saber qué hay en disco; una biblioteca lo ocultaría. Costo: formato y recuperación son nuestros (comparados con Python) |
| **Replicación** | Ninguna | Primario-respaldo; elección sin mayoría; multimaestro (LWW, CRDT); cadena; almacén existente (etcd); Raft, VR, Paxos | Raft con Pre-Vote, no-op por término, lotes, compactación e instantáneas fragmentadas | La mayoría sobrevive a dos fallos en cinco, y la seguridad de Raft la probamos caso por caso (invariantes del simulador). Costo: un único líder escribe |
| **Consistencia** | Ninguna | Lecturas vía líder; lecturas en cualquier réplica | Escrituras linealizables; lecturas locales acotadas (C8): Fresh 500 ms, Stale W + 500 ms, luego nada | El DNS quiere respuesta inmediata de cualquier nodo; ir al líder añade un viaje y falla en particiones. Costo: hasta 500 ms de atraso, si un latido tarda menos de unos 480 ms (límite conocido) |
| **Reintentos** | Desactivados: con `-1` una escritura se ejecutaba dos veces | Operaciones idempotentes; ID con tabla de deduplicación; al menos una vez | Tabla de deduplicación replicada: últimos 100 000 IDs por orden del registro, sin reloj | El reintento encuentra su resultado en cualquier nodo; el techo de 100 escrituras por segundo garantiza no olvidar un ID con firma aún válida. Costo: ese techo |
| **Detección de fallos** | Ray detectaba un trabajador muerto; el servicio no lo consultaba | Latidos y tiempos de espera; leases; detector externo | Latidos de 100 ms, elección de 1 a 2 s con Pre-Vote, lease de 300 ms, y S y Q para el líder | Cada nodo decide con lo que oye; Pre-Vote evita que un nodo aislado perturbe al volver. Costo: 1 a 2 s para reemplazar al líder |
| **Política ante particiones** | No alcanzable en una sola máquina | Responder en todas partes (disponibilidad); detener a la minoría (consistencia) | La mayoría escribe y responde fresco; la minoría no escribe (C13) y responde Stale durante W, luego nada | Al DNS le es útil una respuesta con segundos de antigüedad, no con horas. Costo: la minoría sirve datos de hasta W de antigüedad, y el error extendido solo avisa pasado W |
| **Recuperación** | Ray reiniciaba el actor vacío; nuestro código lo reconstruía | Reconstruir desde pares; recuperar de archivos propios | Archivos propios (comprobar antes de reparar), luego ponerse al día con el líder; un nodo sin archivos se une sin votar hasta ponerse al día | Local es rápido; comprobar antes de reparar preserva los archivos dañados. Costo: con daño, el nodo espera a un operador |
| **Reconciliación** | Ninguna | Fusionar; último escritor gana; gana el registro del líder | Gana el registro del líder: AppendEntries comprueba la entrada anterior, el seguidor descarta su parte distinta y copia la del líder, o recibe una instantánea; una zona divergente se detecta por el hash en los latidos y responde SERVFAIL | Un solo registro no deja nada que fusionar; la divergencia indica un defecto o un disco dañado, y se reporta. Costo: reparación manual (reinicio sobre una instantánea) |
| **Planificación** | El planificador de Ray colocaba actores en una máquina | Planificador de trabajo; reglas de colocación | Ninguna: réplicas de larga vida con el mismo rol, un contenedor por nodo | **Por qué el mecanismo es innecesario:** con replicación completa cualquier nodo responde cualquier consulta, así que no hay nada que colocar |
| **Contrapresión** | Ninguna nuestra en el camino de Ray | Colas sin límite; bloquear al llamante; rechazo explícito | Colas acotadas: REFUSED en DNS, 429 o 503 en administración, y se descarta la trama nueva | Una cola creciente oculta la sobrecarga hasta agotar la memoria (R3.12); Raft reenvía lo descartado. Costo: rechazos bajo sobrecarga |
| **Observabilidad** | Logs de Ray, sin usar | Solo métricas; trazas; eventos estructurados | Eventos JSON por línea (operación seguida por su ID), vista de estado y métricas | El juez de escenarios lee esos eventos para verificar las garantías. Costo: sin trazado distribuido |
| **Seguridad** | Token de Ray para el entorno de ejecución; tramas y llamadas del controlador sin firmar | TLS entre nodos; MAC por mensaje; claves por cliente; TLS con certificados de cliente | Solicitudes firmadas con permisos por zona, ventana antirrepetición, auditoría encadenada y límite de fallos; HMAC-SHA256 por trama; claves en archivos privados | Un MAC autentica sin certificados. Costo: sin cifrado (zonas públicas; se envía la firma, no la clave); una repetición en 300 s tiene un solo efecto por su ID; la auditoría, al no estar firmada, solo revela ediciones casuales; un nodo que tiene la clave y miente queda fuera del modelo |

## Referencias

1. Ongaro, D., Ousterhout, J.: In search of an understandable consensus algorithm. In: USENIX Annual Technical Conference, pp. 305–319 (2014)
2. Mockapetris, P.: Domain names – concepts and facilities. RFC 1034 (1987)
3. Mockapetris, P.: Domain names – implementation and specification. RFC 1035 (1987)
4. Kumari, W., Hunt, E., Arends, R., Hardaker, W., Lawrence, D.: Extended DNS errors. RFC 8914 (2020)
5. Sistemas Distribuidos 2026, MatCom: Final project methodology. <https://matcom.github.io/distributed-systems-2026/projects/methodology/>
