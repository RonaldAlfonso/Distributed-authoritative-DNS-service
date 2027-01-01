# 1. Servicio y garantías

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
y la [sección 3](3-components.md#c5-raft-internalraft) explica por qué lo elegimos frente a otras opciones.

El proyecto tuvo dos fases. En la Fase 1 construimos un prototipo en Python sobre Ray, un marco para ejecutar actores distribuidos que el
curso pedía usar; en la Fase 2, la de este informe, el servicio se reescribió en Go sin Ray.

El resto de esta sección resume el [contrato de comportamiento](../../architecture/behavioral-contract.md): clientes, operaciones y resultados
prometidos. El contrato se congeló al cerrar la Fase 1 y se actualizó el 31 de diciembre de 2026, por su propio control de cambios (sección 9), para el
servicio en Go: admite grupos de hasta 9 nodos, conexiones TCP de DNS más amplias y un archivo de auditoría acotado, y su sección 7.1 describe
ya el transporte de Go en lugar del de Ray. Ninguna de las garantías C1 a C13 cambió, y el servicio en Go las cumple igual que el prototipo con Ray.

A lo largo del informe, los códigos remiten a documentos del repositorio público: DS-02 a la
[semántica](../../design/semantics.md) y DS-03 a los [datos, persistencia y seguridad](../../design/data-persistence-security.md); INV-x a los
[invariantes](../../testing/test-plan.md#6-invariants) que comprueba el simulador; Fx al
[catálogo de fallos](../../adr/0001-replication-and-failure-model.md#51-assumed-failures); SC-xx a los
[escenarios de prueba](../../testing/scenarios/README.md); Rx a los [requisitos](../../requirements/requirements-and-scope.md); DNS-xx y SEC-xx a
casos del [plan de pruebas](../../testing/test-plan.md) y EXP-x a sus experimentos de medición; y #n a un pull request.
El **simulador** es un
programa en Python que ejecuta el núcleo de varios nodos con red, reloj y fallos simulados a partir de una semilla, de modo que cada corrida se
repite igual (nivel 2); el nivel 3 ejecuta los mismos escenarios con procesos reales. CI es la integración continua de GitHub, que ejecuta las
pruebas en cada cambio.

## 1.1 Descripción general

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

## 1.2 Clientes y operaciones

El servicio tiene tres tipos de cliente. Un resolvedor (p. ej. `dig`) consulta registros A, AAAA, CNAME, MX, NS, TXT, SOA o ANY por DNS sobre
UDP o TCP, en cualquier nodo (puerto 5353). Un administrador crea o borra zonas y conjuntos de registros, o envía un lote atómico de hasta 100
cambios, por HTTP/1.0 con JSON firmado con HMAC-SHA256 (un código calculado con una clave secreta que comparten el administrador y el servicio), dirigido al líder (puerto 8800); por la misma interfaz, en cualquier nodo, lee una
operación por ID y lista o lee zonas y versiones. Un operador usa también esa interfaz, en cualquier nodo y en cualquier estado, para leer el rol, el
régimen, los índices, las zonas y las métricas.

Cada escritura lleva un **ID de operación** (1 a 64 caracteres, p. ej. un UUID) y opcionalmente `if_version`: si se indica, el cambio solo se aplica si la zona sigue en esa versión, y si
no, se rechaza. La versión de una zona es el índice
en el registro de su último cambio; de ella sale el serial del SOA, igual en todos los nodos. Cada nodo recuerda el resultado de los últimos
100 000 IDs, de modo que un reintento con el mismo ID devuelve el primer resultado en lugar de repetir el cambio (deduplicación).

## 1.3 Resultados observables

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

## 1.4 Garantías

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

## 1.5 Tolerancia a dos fallos simultáneos

El curso exige que el servicio siga funcionando para sus clientes, y se recupere, cuando fallan a la vez dos componentes cualesquiera. En
nuestro diseño cada nodo es un proceso en su propio contenedor, con su propio disco, así que un fallo individual (una caída, un disco dañado,
un enlace cortado) deja fuera como mucho a un nodo, y dos fallos dejan fuera como mucho a dos. Con cinco nodos quedan tres, que siguen siendo
mayoría: eligen un líder nuevo si hacía falta, siguen aceptando escrituras (C13) y responden las consultas en régimen Fresh. Cuando los nodos
caídos vuelven, se recuperan desde sus archivos y se ponen al día antes de responder como Fresh (C10).

La [sección 5](5-failures.md) lo desarrolla. La [sección 5.2](5-failures.md#52-cobertura-de-cada-par-de-componentes) agrupa todos los pares
posibles de fallos en siete casos y explica, para cada uno, por qué el servicio continúa y qué observa el cliente; la
[sección 5.5](5-failures.md#55-caso-de-estudio-caída-simultánea-del-líder-y-un-seguidor) sigue paso a paso el caso más difícil, la caída
simultánea del líder y un seguidor. Además, una prueba automática que se ejecuta en CI (`GoDockerDeploymentTest`, en `tests/test_deploy.py`)
arranca cinco contenedores, mata a la vez al líder y a otro nodo, y comprueba que los tres restantes eligen líder y aceptan una escritura, y
que los dos caídos vuelven con ella.

## 1.6 Fuera del alcance

No prometemos lecturas linealizables (C8 da la cota), escrituras sin mayoría ni cambios del grupo en ejecución. Tampoco recursión (buscar la respuesta en
otros servidores), DNSSEC (firmas criptográficas de los registros), delegación de subzonas a otros servidores, comodines (`*.zona`),
transferencias de zona entre servidores o DNS UPDATE (cambios por el propio protocolo DNS), ni defensa ante un nodo que miente o un disco que confirma sin escribir. Los límites conocidos
están en la sección 7.1 del contrato.
