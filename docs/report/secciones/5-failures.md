# 5. Dos fallos y recuperación

La regla del curso: *el sistema debe mantener la funcionalidad del lado del cliente y recuperarse cuando fallan dos componentes
cualesquiera a la vez* (procesos o nodos; perder un nodo hace caer sus procesos). Explicamos por qué el diseño cubre cada par, agrupando
los que se comportan igual, y seguimos un par representativo. La funcionalidad del cliente es el contrato de la sección 1: **respuestas
DNS** según el régimen y **escrituras** por el líder con uno de los cuatro resultados.


## 5.1 Modelo de fallos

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

## 5.2 Cobertura de cada par de componentes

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

## 5.3 Verificación

Cada grupo es un escenario del plan de pruebas (ids del curso entre corchetes), ejecutado en el simulador (nivel 2, tiempo exacto), en
procesos reales (nivel 3) y, para Go, en procesos y contenedores Go. Cada fila de la tabla es un grupo de pares de 5.2: la segunda
columna da los escenarios y pruebas que lo ejercitan y la tercera, dónde se ejecutan. "Py" es simulador en CI y procesos a petición;
"Go ×3" son tres corridas en procesos Go.

| Grupo | Escenarios y pruebas | Se ejecuta en |
|-------|--------------------|---------|
| P1 | SC-14a, dos seguidores caen a la vez [F1, F2] | Py; **Go ×3 ([campaña](../../testing/campaign.md))** |
| P2 | SC-14b, líder y seguidor caen a la vez [F1, F2, F15]; SC-02 [F15]; `GoDockerDeploymentTest`: se matan líder y otro de cinco contenedores Go, los tres restantes eligen líder y aceptan una escritura, y los dos vuelven con ella | Py; **Go ×3 (seguido en 5.5), contenedores en CI** |
| P2, P4 | `tests/test_go_live.py`: aísla, sana, pausa, mata y reinicia nodos Go. `tests/test_livecluster.py` sobre Go: escrituras firmadas, reintentos, redirección, fallos de disco | **Go, procesos, en CI** |
| P3 | SC-09a a SC-09e (archivos dañados); SC-13a (disco que falla); SC-15 (disco vacío); SC-07a a SC-07h (caída en cada punto de una escritura) | Py; **Go ×3 ([campaña](../../testing/campaign.md))**; el almacenamiento Go reproduce byte a byte el de Python ante cortes y daños (CI) |
| P4 | SC-05a, SC-05b, SC-05c [F5, F6, F7, F11] | Py; **Go ×3 ([campaña](../../testing/campaign.md))** |
| P5, P6 | SC-06 red con pérdidas [F4, F9]; SC-11a a SC-11c pausas [F3] (SC-11c solo en el QA, 5 de 5); SC-13b disco lento [F3]; SC-90 fallos aleatorios | Py (SC-13b solo procesos); **Go ×3 ([campaña](../../testing/campaign.md))**; **Go: 80 semillas de SC-90 en 3 y 5 nodos ([QA](../../testing/qa.md))** |
| P7 | SC-03 y SC-03b, reintento y respuesta perdida [F8, F9] | Py; **Go ×3 ([campaña](../../testing/campaign.md))** |

En cada pull request los escenarios pasan por el simulador (`tests/test_scenarios.py`; SC-12a, SC-12b, SC-13b y SC-16 solo en procesos)
y seis por procesos Python (`tests/test_scenarios_live.py`); el resto se lanza a mano (`P18_LEVEL3=all`, `--node-command`). Todos
comprueban los invariantes del simulador (un líder por término, ninguna entrada confirmada perdida, ningún ID con dos efectos, cada respuesta
en el régimen de su nodo) y sus propias metas. Contra Go corren sin cambios 35 de 37 archivos
(SC-07c y SC-07d solo en el simulador). La corrida del 2026-12-23 ejecutó 34 y todos pasaron; la campaña del 2026-12-30 repitió cada uno
tres veces y pasaron 101 de 102 (el fallo de SC-05a se explica en la sección 6.6) ([resultados](../../testing/results.md)). SC-11c, añadido
después, se comprobó en el QA (5 de 5).
Hallazgos:
- SC-13b y SC-11c reprodujeron el peligro del latido tardío: un nodo que procesa tarde un latido viejo cree tener un lease que ya venció.
  Un tic procesado antes que las tramas en espera, o
  tras una pausa larga, dejaba a un seguidor Fresh por detrás de la confirmación (INV-6). SC-13b pasó de fallar 3 de 5 a pasar 10 de 10;
  SC-11c, de fallar 5 de 5 en Go y 2 de 2 en Python a pasar todas ([QA](../../testing/qa.md); [sección 6.4](6-evolution.md#64-elección-y-frescura-de-las-lecturas)).
- SC-16 (P2 visto desde el administrador): con el cliente con conmutación (A13) el nuevo líder acepta la escritura una vez.

## 5.4 Casos excluidos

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

## 5.5 Caso de estudio: caída simultánea del líder y un seguidor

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

### Cronología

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

### Respuestas recibidas por el cliente

- 45 respuestas para 40 operaciones (zona y 39 escrituras): **40 aceptadas**, una vez cada una, y **5 `not_leader`** (una al inicio,
  cuatro en el cambio de líder), aceptadas luego con el mismo ID.
- Ningún Unknown y nada perdido: `load-4` y `pair-5`, aceptadas por `n4` justo antes de morir, están en todos los nodos.

### Análisis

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

## 5.6 Observación visual con la consola

Además de las pruebas automáticas, el repositorio incluye una consola web (`ui/`, fuera del servicio) que levanta un grupo real de nodos Go en
Docker y muestra en vivo lo que ocurre: el papel y el régimen de cada nodo, las tramas que envían, el atraso de cada seguidor, los eventos que
escriben y cuánto tarda cada escritura en aplicarse en cada nodo. Nada está simulado: los datos salen del estado firmado de cada nodo, de sus
archivos de eventos y de Docker. Cada fallo de esta sección es una tarjeta que muestra el comando real antes de ejecutarlo, de modo que la
consola sirve para ver el comportamiento descrito aquí y para comprobarlo a mano. El [README](../../../README.md) explica cómo arrancarla
(`python3 ui/server.py`, con Python 3.10 o superior).

La figura muestra el mapa un segundo después de la tarjeta "Dos fallas a la vez", que mata al líder y a un seguidor juntos, como en 5.5. Los dos
nodos caídos aparecen tachados; los tres supervivientes, que son mayoría, ya eligieron a `n4` como líder del término 3 y siguen en régimen Fresh.

![El mapa de la consola tras matar a la vez al líder y a un seguidor](../../images/consola/02-dos-fallas.png)

Los eventos de los nodos explican cómo se llegó ahí. Leídos de abajo arriba: los seguidores dejan de oír al líder del término 2, `n4` se
postula en el término 3 y gana 4 ms después, y los demás lo siguen. La primera escritura posterior llega a `n2`, que la rechaza porque no es el
líder; el cliente la reenvía a `n4`, que la añade al registro en el índice 10, la aplica y responde `accepted`, y los seguidores la aplican.

![Los eventos de la elección y de la primera escritura posterior](../../images/consola/03-eventos-eleccion.png)
