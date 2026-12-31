# 5. Dos fallos y recuperación

La regla del curso, para ambas defensas orales: *el sistema debe mantener la funcionalidad del lado del cliente y recuperarse cuando fallan dos
componentes cualesquiera a la vez*: dos procesos, dos nodos, o un proceso y un nodo, donde perder un nodo hace caer todos los procesos que aloja. Esta
sección nos pide *explicar por qué el diseño cubre cada par de componentes* (agrupando los pares que se comportan igual, con una razón) y, *para un
par representativo, seguir la misma petición a través del fallo y la recuperación, decir qué observa el cliente y cómo lo verificamos*.

La "funcionalidad del lado del cliente" es el contrato de la sección 1: **respuestas DNS** de los nodos, según su régimen, y **escrituras** a través del líder,
cada una con uno de los cuatro resultados. Ambas deben continuar.


> **Cómo llegamos aquí.** El nodo que vuelve con el disco vacío y no vota (P3, SC-15) existe porque una vez uno fundó una
> segunda historia: Ray lo reinició con los argumentos de su primer arranque (episodio [6](0-story.md#6-ray-repite-los-argumentos-de-un-actor-reiniciado-así-que-un-nodo-borrado-fundó-una-segunda-historia) de la [sección 0](0-story.md)). Los escenarios de pausa
> SC-11a, SC-11b y SC-11c, y SC-13b, mantienen corregida cada uno una aparición del mismo peligro, un latido (heartbeat) procesado después de su llegada
> que renueva un lease (arrendamiento) sobre datos viejos, hallado en Ray, en el `select` de Go y en una cola acumulada tras una pausa larga ([8](0-story.md#8-un-nodo-en-pausa-despertó-y-afirmó-estar-al-día-la-primera-vez), [18](0-story.md#18-go-como-traducción-comprobada-contra-python), [22](0-story.md#22-un-nodo-en-pausa-afirmó-estar-al-día-la-tercera-vez-y-un-juez-que-se-equivocaba-con-los-relojes) y
> [el hilo](0-story.md#el-hilo-conductor-un-peligro-encontrado-tres-veces)).

## 5.1 Los componentes que pueden fallar

Un grupo tiene cinco nodos (el valor por defecto; por qué cinco y no tres se explica en 5.4). Cada nodo es **un proceso en un contenedor** con su propio directorio, así que
"un nodo" y "el proceso de un nodo" fallan juntos: un par de procesos del servicio es un par de nodos. Los componentes de la sección 3 viven
dentro de esos procesos; los que pueden fallar aparte de su proceso son el **disco** del nodo, sus **enlaces de red**, su **reloj** y las
goroutines que atienden una petición o una conexión. Fuera del grupo están los **clientes** (resolutores, el cliente del administrador) y las
**herramientas** que arrancan los nodos o los prueban (`deploy.py`, el arnés).

Cada forma en que uno de ellos puede fallar cae en una de tres clases, según lo que le hace al grupo:

| Clase | Fallo de un componente | Ejemplo (fallo de la biblioteca del curso) | Lo que ve el grupo |
|-------|--------------------------|----------------------------------------|---------------------|
| **Fuera**: un nodo sale del grupo hasta que se recupera | **Caída** de un nodo | `docker kill`, `kill -9`, un corte de corriente que pierde lo que no se había volcado a disco (F1, F2) | El nodo calla; vuelve a partir de sus archivos |
| | **Parada**: el nodo se detiene a sí mismo | Falla una escritura en su disco (`fail_after`), se rompe un invariante | El nodo sale del grupo pero su proceso sigue vivo: su estado dice por qué, sus respuestas DNS pasan a Stale (rancio) y luego a SERVFAIL después de W |
| | **Rechazo** al arrancar | Sus archivos están dañados en reposo: un byte invertido, un estado duro perdido, todas las instantáneas dañadas | El nodo no arranca (código de salida 1) y espera a un operador; una cola truncada, en cambio, se repara |
| | **Aislado**: fallan sus enlaces con los demás | Una partición que lo aísla (F5, F6) | Los demás lo ven caído; responde DNS como Stale, luego deja de responder, y no acepta escrituras |
| | **Pausa**: el proceso está congelado | `SIGSTOP`, una máquina virtual congelada (F3) | Calla mientras está en pausa; se reincorpora al reanudarse y renuncia si era líder |
| **Degradado**: el nodo sigue en el grupo | Disco o red **lentos**, pérdida, duplicación, retardo | `slow`, `loss`, `delay` (F3, F4, F9) | La replicación es más lenta; Raft reenvía lo perdido; un líder que no puede alcanzar una mayoría dentro de Q renuncia al rol |
| | **Deriva del reloj** dentro de la cota | `drift` de hasta 2 % | Nada: cada temporizador usa el reloj propio del nodo y ninguno se compara entre nodos |
| | **Falla una goroutine** | Un worker DNS o un manejador HTTP entra en pánico con una petición; se rompe una conexión con un par; el transporte de un emisor entra en pánico | Se recupera donde ocurre: una consulta recibe SERVFAIL, se pierde una trama, una conexión se cierra y se reabre; se cuenta y se reporta como evento |
| **Externo** al grupo | Falla un **cliente** | El cliente del administrador muere después de enviar una escritura (F8) | Nada en el grupo; el resultado del cliente es Unknown hasta que vuelva a preguntar |
| | Falla una **herramienta** | `deploy.py` o el arnés mueren | Nada: no hay supervisor del que dependan los nodos, ni política de reinicio |

Un fallo dentro de la propia goroutine del bucle no es una clase aparte: el runtime lo convierte en una **Parada**, así que es "Fuera".

## 5.2 Por qué se cubre cada par

Dos fallos a la vez son dos entradas de la tabla anterior. Con cinco nodos, una mayoría es tres. El argumento descansa en un hecho: **cada fallo
individual saca del grupo a lo sumo un nodo.** Por tanto, cualquier par saca a lo sumo dos nodos, y quedan al menos tres: una mayoría, que puede elegir
un líder, confirmar escrituras y mantener los leases de los nodos que responden DNS. Los pares se reparten entonces en siete grupos que se comportan igual.

| Grupo | El par | Por qué el servicio continúa | Lo que observa un cliente | Recuperación |
|-------|----------|------------------------|------------------------|----------|
| **P1** | Dos **Fuera**, ninguno de ellos el líder | El líder y dos seguidores son una mayoría: no hace falta elección | DNS: los tres responden Fresh (fresco), sin interrupción. Escrituras: Accepted como antes. Los dos que están fuera responden según su clase (nada, Stale, o SERVFAIL después de W) | Cada uno vuelve a partir de sus archivos, se pone al día con el líder (por entradas, o por una instantánea si el registro que necesita fue compactado) y vuelve a estar Fresh (C10) |
| **P2** | Dos **Fuera**, uno de ellos el líder | Los tres restantes eligen un líder en 1 a 2 s (Pre-Vote): cualquier mayoría de los cinco se solapa con la mayoría que confirmó cada entrada aceptada, y un candidato sin esas entradas no recibe voto, así que no se pierde nada aceptado (C1, C9) | DNS: los tres responden Stale durante la elección (desde sus datos, con AA activado), luego Fresh. Escrituras: 503 `no_leader` o 421 con el nombre del nuevo líder durante el intervalo, o Unknown para una escritura en curso; un reintento con el mismo ID tiene un solo efecto (C4) | Como P1. El antiguo líder, al volver, ve el término mayor y pasa a seguidor |
| **P3** | Dos **Fuera** en el **mismo** nodo (su proceso cae y su disco se daña) | Un nodo fuera | Como un fallo individual | El nodo espera a un operador si no se puede confiar en sus archivos (C11); un nodo reiniciado con el disco vacío se une y no vota hasta que se pone al día (DS-03 6.5) |
| **P4** | Dos enlaces cortados de modo que dos nodos quedan de un lado y tres del otro | El lado de tres es P1 o P2 | Lado mayoritario: como P1 o P2. Lado minoritario: no se acepta ninguna escritura (Refused o Unknown, C13); DNS desde sus datos como Stale durante W, luego SERVFAIL (C8) | Cuando la partición sana, la minoría sigue el registro de la mayoría; Pre-Vote le impidió subir el término mientras estaba aislada, así que no perturba al líder |
| **P5** | Uno **Fuera** y uno **Degradado** | Cuatro nodos en el grupo, uno de ellos lento: sigue habiendo una mayoría de nodos sanos | Como P1 o P2, quizás con escrituras más lentas. Un líder lento que pierde su mayoría durante Q renuncia al rol: entonces como P2 | Como P1 o P2 |
| **P6** | Dos **Degradados** | Ningún nodo está fuera | Escrituras más lentas, y una elección si el líder no puede mantener una mayoría; DNS según el régimen en todo momento. Las tramas perdidas, repetidas y retrasadas son parte del protocolo | Nada que recuperar |
| **P7** | Cualquier fallo y uno **Externo**, o dos **Externos** | Al grupo solo le afecta el primero, como un fallo individual | Un cliente que murió con una escritura en curso conoce su resultado con `GET /v1/ops/{id}` o enviándola de nuevo con el mismo ID (F8); una herramienta muerta no cambia nada | El cliente reintenta; los nodos no necesitan ninguna herramienta para continuar |

**Pares que agrupamos con otros, y por qué.** Una caída y un corte de corriente solo difieren en lo que conserva el disco, y la recuperación maneja ambos (C1, C11).
La pausa y el aislamiento se ven igual para los demás; la diferencia está al reanudar, cuando un líder en pausa renuncia con la primera trama de un término
mayor. Un nodo lento que se queda atrás se pone al día por entradas o por una instantánea, que es el mismo camino que el de un nodo que vuelve.

## 5.3 Cómo se verifica

Cada grupo se ejecuta como un escenario del plan de pruebas (los ids de la biblioteca del curso entre corchetes), en el simulador (nivel 2: tiempo simulado, exacto) y
en procesos reales (nivel 3) y, para el servicio en Go, en procesos y contenedores Go reales.

| Grupo | Escenarios y pruebas | Se ejecuta en |
|-------|--------------------|---------|
| P1 | SC-14a, dos seguidores de cinco caen a la vez [F1, F2] | Python: simulador en CI, procesos a petición; **Go: procesos, 3 corridas de cada uno ([campaña](../testing/campaign.md))** |
| P2 | SC-14b, el líder y un seguidor de cinco caen a la vez [F1, F2, F15]; SC-02 [F15]; `GoDockerDeploymentTest`: cinco contenedores Go ejecutan las escrituras de la demo, se matan a la vez el líder y otro, los otros tres eligen un líder en un término posterior, siguen respondiendo DNS y aceptan una escritura nueva, y los dos vuelven sobre sus archivos con esa escritura | Python: simulador en CI, procesos a petición; **Go: procesos, 3 corridas de cada uno (seguido en 5.5), contenedores en CI** |
| P2, P4 | `tests/test_go_live.py`: el arnés en vivo aísla al líder Go (se elige uno nuevo, el antiguo deja de estar Fresh), sana la partición, pausa un nodo (no responde ninguna consulta), mata al líder y lo reinicia. `tests/test_livecluster.py` sobre nodos Go: escrituras firmadas, reintentos, un seguidor que nombra al líder, fallos de disco, reinicios | **Go, procesos, en CI** |
| P3 | SC-09a a SC-09e (archivos dañados); SC-13a (disco que falla); SC-15 (un nodo con el disco vacío); SC-07a a SC-07h (una caída en cada punto de una escritura) | Python: simulador en CI, procesos a petición; **Go: procesos, 3 corridas de cada uno ([campaña](../testing/campaign.md))**; el almacenamiento Go reproduce byte a byte las corridas del almacenamiento Python con cortes de corriente y archivos dañados (CI) |
| P4 | SC-05a, SC-05b, SC-05c [F5, F6, F7, F11] | Python: simulador en CI, procesos a petición; **Go: procesos, 3 corridas de cada uno ([campaña](../testing/campaign.md))** |
| P5, P6 | SC-06 red con pérdidas [F4, F9]; SC-11a, SC-11b y SC-11c seguidor y líder en pausa, y una pausa lo bastante larga para dejar una cola acumulada [F3]; SC-13b disco lento [F3]; SC-90, fallos aleatorios sobre muchas semillas | Python: simulador en CI, procesos a petición (SC-13b solo en procesos); **Go: procesos, 3 corridas de cada uno ([campaña](../testing/campaign.md))**; **Go: 80 semillas de SC-90 en 3 y 5 nodos ([QA](../testing/qa.md))** |
| P7 | SC-03 y SC-03b, un reintento y una respuesta perdida [F8, F9] | Python: simulador en CI, procesos a petición; **Go: procesos, 3 corridas de cada uno ([campaña](../testing/campaign.md))** |

"En CI" significa en cada pull request: todo archivo de escenario que se ejecuta en el nivel 2 pasa por el simulador (`tests/test_scenarios.py`; cuatro
archivos, SC-12a, SC-12b, SC-13b y SC-16, necesitan sockets reales y solo se ejecutan en procesos), y seis de ellos se ejecutan en procesos Python reales
(`tests/test_scenarios_live.py`). El conjunto completo en procesos se ejecuta a mano (`P18_LEVEL3=all` para Python, `--node-command` para Go); las
corridas están en [resultados](../testing/results.md). Cada escenario comprueba los invariantes en todo momento (un líder por término, ninguna entrada confirmada perdida, todos los nodos aplican las mismas entradas, cada respuesta
DNS coincide con el régimen que reportó el nodo, ningún ID con dos efectos), y sus propias comprobaciones: escrituras aceptadas, un líder elegido dentro de una cota, los
nodos de nuevo Fresh tras la recuperación.

Los mismos archivos de escenario se ejecutan contra procesos Go mediante `--node-command`, sin cambios (`scenario_cli --level 3 --node-command
native/bin/p18-node`). De los 37 archivos, 35 se ejecutan en el nivel 3; SC-07c y SC-07d necesitan puntos dentro de una escritura y solo se ejecutan en el simulador.
Las corridas del 2026-12-23 y del 2026-12-30 (tres corridas de cada archivo), en macOS, están en [resultados](../testing/results.md):
- Todos los archivos que se ejecutan en el nivel 3 pasan. SC-16 es el par de P2 visto desde el administrador: el
  líder y el nodo que usa el administrador fallan juntos, y una escritura enviada justo después mediante el cliente con conmutación por error (A13) es aceptada
  una vez por el nuevo líder.
- SC-13b, un disco lento en un seguidor, encontró un error del runtime de Go en sus primeras corridas: el seguidor respondía Fresh por detrás de la confirmación
  (INV-6) en 3 de 5 corridas. El bucle de Go podía procesar un tick antes que tramas que ya estaban esperando, así que un latido que había esperado se tomaba
  como recién llegado y renovaba el lease con una confirmación vieja. El bucle ahora toma primero las tramas en espera, como hace el runtime de Python, y
  SC-13b pasa 10 de 10.
- El mismo peligro volvió el 2026-12-31, en ambos runtimes, encontrado por una semilla de fallos aleatorios: un nodo que despertó de una pausa de 13 s encontró más
  tramas (130) de las que toma una vuelta de su bucle (64), y las sobrantes se procesaron después del tick. Ahora se toma primero toda trama que llegó antes
  de la vuelta. SC-11c, un seguidor en pausa durante 12 s, lo reproduce: falló 5 de 5 corridas en Go y 2 de 2 en Python, y
  ahora las pasa todas ([QA](../testing/qa.md); [sección 0](0-story.md), episodio 22).
- SC-12a y SC-12b solo pasaron tras un cambio en los escenarios (#144). Antes de él fallaban del mismo modo con el nodo Python, así que la
  causa estaba en los escenarios, no en el nodo:
  - SC-12a, la inundación DNS, pedía al nodo rechazar al menos una consulta. Ahora un nodo responde toda la inundación de un generador (unas
    120 000 consultas en 4 s, igual en Go y en Python), así que no tenía nada que rechazar. La comprobación ahora es que el nodo no deja ninguna consulta leída
    sin una respuesta o un REFUSED.
  - SC-12b, la inundación de administración, no estaba firmada. Sus 20 autenticaciones fallidas bloqueaban 127.0.0.1 durante un minuto, como promete la sección 1, y las
    sondas del escenario también vienen de esa dirección. La inundación ahora está firmada, como un administrador que envía demasiado, y recibe 429.

## 5.4 Lo que no se cubre, y por qué

| Caso | Por qué queda fuera, y qué pasa |
|------|--------------------------------------|
| **Un grupo de tres.** Dos fallos dejan un nodo: no hay mayoría | Las escrituras se detienen (C13) y DNS responde Stale durante W, luego SERVFAIL. Por eso el grupo por defecto es de cinco, y por eso `deploy up` crea cinco |
| **La máquina.** `deploy.py` arranca todos los contenedores en un solo host, así que el host es un dominio de fallo compartido por los cinco | La regla cuenta procesos y nodos, y cada nodo es su propio proceso y contenedor. El nodo en sí no necesita un host compartido: recibe las direcciones de sus pares, así que el mismo `p18-node` puede ejecutarse uno por máquina; solo el lanzador es de un solo host |
| **Un nodo que miente, o un disco que confirma una escritura que no hizo** | Fuera del modelo de fallos (ADR 0001 sección 5.2): Raft tolera caídas, no mentiras. El verificador del simulador muestra lo que hace un disco mentiroso, para probar que lo notaría |
| **Un reloj más allá de la cota, o un congelamiento del proceso entero** | Un latido leído tras un congelamiento puede renovar un lease sobre datos viejos durante hasta L (límite conocido del contrato, 7.1). El diseño que lo cierra se indica allí |
| **Dos fallos uno tras otro, más rápido de lo que se recupera un nodo** | Sigue habiendo a lo sumo dos nodos fuera en cada momento, así que sigue cubierto; un tercer fallo antes de que uno de ellos vuelva son tres, más allá de la regla |

## 5.5 Un par seguido a través del fallo y la recuperación

El par: **el líder y un seguidor caen en el mismo instante**, en un grupo de cinco (grupo P2, escenario SC-14b). Es el par más difícil
para el servicio: pierde a la vez el único nodo que acepta escrituras y una segunda copia de los datos, y deja exactamente una mayoría.

La corrida es SC-14b sobre cinco procesos Go, con el archivo de escenario tal cual (el arnés nombra los nodos `n0` a `n4`; un despliegue los nombra `n1` a `n5`):

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    PYTHONPATH=src python3 -m p18.adapters.scenario_cli --level 3 --node-command native/bin/p18-node \
        docs/testing/scenarios/sc-14b-leader-and-a-follower-crash-at-once.json

La corrida guardó su evidencia en `runs/<time>-sc-14b-...-L3-1/`:
- `history.jsonl`: cada petición y cada respuesta DNS, con el régimen que reportó el nodo;
- `events-<node>.jsonl`: los eventos de cada nodo;
- `faults.jsonl`;
- `verdict.json`.

Lo que sigue es la corrida del 2026-12-22. Los tiempos son milisegundos desde el momento en que el grupo quedó estable.

**La carga.** Durante los 20 s del escenario, un cliente escribe dos veces por segundo y no se rinde. `load-N` asigna `www.example.test.` a
`10.1.0.N`, y `pair-N` escribe un par de nombres que siempre deben verse juntos. Envía cada escritura al nodo que cree que es líder. Cuando
no recibe respuesta prueba el siguiente nodo, y cuando recibe 421 va al líder nombrado, siempre con el mismo ID de operación. A cada uno de los cinco
nodos se le consulta `www.example.test. A` diez veces por segundo.

### La línea de tiempo

| ms | Lo que pasa | Lo que responde DNS |
|---:|--------------|------------------|
| 0 a 3000 | `n4` es líder en el término 1. Las escrituras las acepta `n4`. Las últimas antes de la caída son `load-4` (índice 6, en 2025) y `pair-5` (índice 7, en 2522), ambas confirmadas en una mayoría | Todos los nodos: NOERROR, aa, Fresh, `10.1.0.4` |
| 3001 | **`n4` (el líder) y `n0` (un seguidor) se matan con SIGKILL, juntos.** Sus procesos desaparecen; sus archivos quedan | `n1`, `n2`, `n3`: todavía Fresh, por el lease del último latido |
| hacia 3300 | No hay latido para el lease (L, 300 ms): `n1`, `n2` y `n3` ya no pueden probar que están al día | NOERROR, aa, `10.1.0.4`, ahora en el régimen **Stale**: los últimos datos que aplicaron, que están dentro de la ventana W |
| 3518, 3759 | `load-6` y `pair-7` del cliente llegan a `n4` (sin respuesta: está caído), luego a `n2` y `n1`, que responden 421 nombrando a `n4`. Todavía lo nombran: lo oyeron hace menos de un tiempo de espera de elección | |
| 3960 a 3966 | Sin contacto con `n4` durante el tiempo de espera mínimo de elección (1 s): `n1`, `n2` y `n3` lo olvidan como líder (eventos `role` con `leader: null`). A partir de ahora conceden Pre-Votes | Stale |
| 4015 | El temporizador de elección de `n2` vence primero (aleatorio, de 1 a 2 s). `n1` y `n3` le conceden su Pre-Vote, así que se presenta: vota por sí mismo en el **término 2**, guarda el término y el voto en disco, y pide votos | Stale |
| 4055 | `n2` tiene los votos de `n1` y `n3`: tres de cinco, una mayoría. Es **líder del término 2**, 1054 ms después de la caída. Su registro tiene las entradas 1 a 7, igual que el de cada votante: un votante rechaza a un candidato cuyo registro está por detrás del suyo | |
| 4061, 4065 | `n1` y `n3` siguen a `n2` | |
| hacia 4100 | `n2` añade el no-op del término 2 (índice 8) y lo confirma con `n1` y `n3`. Solo ahora acepta escrituras: la confirmación de su propio término prueba que conoce cada entrada confirmada | `n2` de nuevo Fresh (4103); `n1` y `n3` una vez que han aplicado hasta la confirmación de `n2` (4302) |
| 4266, 4294 | `load-8` en `n1` y `pair-7` en `n3`: 421, ahora nombrando a `n2` | |
| 4522 a 4563 | `pair-9`, `load-8`, `load-6` y `pair-7` son aceptadas por `n2` (índices 9 a 12). Las tres que antes se rechazaron conservan sus IDs, y cada una tiene efecto una sola vez | `10.1.0.6` desde 4603 |
| 4055 a 10000 | El grupo de tres acepta cada escritura: 2 por segundo, todas aceptadas | `n1`, `n2`, `n3`: NOERROR, aa, Fresh, 38 o 39 respuestas cada uno en este lapso (una respuesta Stale cada uno en `n1` y `n3`, en el cambio de líder) |
| 10002 | **`n4` y `n0` se arrancan de nuevo, sobre sus propios archivos.** No son fundadores: recuperan del disco su registro, término y voto, y esperan | |
| 10104 | Sus archivos estuvieron al día por última vez 7 s antes, más allá de la ventana W del escenario (5 s), así que arrancan Expired (expirado): no responderán desde datos que no pueden probar que están al día | `n0`, `n4`: **SERVFAIL** con error extendido 24, régimen Expired |
| 10153 | Ambos reciben `AppendEntries` de `n2` en el término 2. `n4` adopta el término mayor y pasa a seguidor (evento `role`: seguidor de `n2`, término 2). `n2` les envía desde su registro las entradas que se perdieron, de la 8 en adelante | |
| 10301 | Han aplicado hasta la confirmación de `n2` y tienen un lease: Fresh. El grupo ha convergido, 192 ms después del reinicio | `n0`, `n4`: NOERROR, aa, Fresh, `10.1.0.20`, lo mismo que los otros tres |
| 10400 a 20000 | Cinco nodos, un líder, escrituras aceptadas | Todos los nodos: NOERROR, aa, Fresh, 64 respuestas cada uno |

### Lo que recibió el cliente

- 45 respuestas a escrituras, para 40 operaciones (la creación de la zona y 39 escrituras de la carga). Una petición enviada a un nodo caído no
  recibió respuesta, y no se cuenta.
- **40 aceptadas**, cada operación una vez.
- **5 rechazadas con `not_leader`**: una al principio, cuando el cliente aún no conocía al líder, y cuatro durante el cambio de líder.
  Cada una de ellas fue aceptada después con el mismo ID.
- Ninguna escritura recibió Unknown, y ninguna se perdió.
- `load-4` y `pair-5`, aceptadas por `n4` justo antes de que lo mataran, están en el registro de `n2` y en todos los nodos al final.

### Por qué ocurrió así

**No se perdió nada confirmado.** Una escritura se acepta solo cuando está en los discos de una mayoría, es decir, en tres de los cinco nodos. Dos nodos
caídos cualesquiera dejan al menos uno de esos tres, y un nodo vota solo por un candidato cuyo registro esté al menos tan completo como el suyo. Así que el siguiente
líder tiene cada escritura aceptada: aquí `n2` tenía las entradas 1 a 7.

**La elección esperó a que el líder desapareciera.** Un seguidor concede un voto o un Pre-Vote solo tras un tiempo de espera de elección sin oír a un
líder. Por tanto, una elección no puede destituir a un líder que todavía habla con una mayoría. Aquí el primer candidato se presentó alrededor de 1 s después de la caída,
y fue elegido 40 ms más tarde.

**DNS nunca respondió algo que no pudiera respaldar.**
- En el 1 s sin líder, los tres supervivientes respondieron desde lo que habían aplicado, en el régimen Stale, dentro de W. La sección 1 promete
  exactamente eso: una desactualización acotada, nunca un valor que no fue confirmado.
- Los dos nodos reiniciados respondieron SERVFAIL hasta ponerse al día, porque sus archivos eran más viejos que W. No respondieron `10.1.0.4`,
  que escrituras posteriores habían reemplazado mucho antes. Esto es recuperación antes que autoridad (C10).

**Los reintentos fueron seguros.** El cliente envió `load-6`, `load-8` y `pair-7` a varios nodos antes de que uno pudiera aceptarlas. Cada una conservó su ID, y
la tabla de deduplicación, que es estado replicado y por tanto sobrevive al cambio de líder, da a cada ID un solo efecto.

**El veredicto.** El escenario comprobó:
- los invariantes en todo momento (un líder por término, ninguna entrada confirmada perdida, las mismas entradas aplicadas en todas partes, cada respuesta en el
  régimen que reportó su nodo, ningún ID con dos efectos);
- al menos 20 escrituras aceptadas (40);
- un líder entre los tres supervivientes en menos de 3.5 s (1.1 s);
- al menos 20 respuestas autoritativas en cada superviviente mientras los dos estaban caídos (38 o 39 cada uno);
- los cinco Fresh y convergidos en menos de 8 s tras el reinicio (0.2 s).

Todas las comprobaciones pasaron.
