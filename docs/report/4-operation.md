# 4. Una operación de extremo a extremo

Un `put_rrset` (`www.example.test. A 192.0.2.10`), firmado por el administrador `root`, seguido desde el cliente hasta un `dig` en un seguidor,
sobre cinco procesos Go del servicio. Primero el cliente envía la escritura a un seguidor, como lo haría un cliente que no conoce al líder.
Luego envía la escritura al líder, y después la misma escritura una vez más, como lo haría un cliente cuya respuesta se perdió.

La corrida es [`trace_write.py`](trace_write.py). Arranca cinco procesos `p18-node` con el arnés en vivo, con las mismas claves, flags y
puertos que un despliegue, e imprime la tabla de abajo. Cualquier corrida da los mismos pasos; los tiempos varían en unos pocos milisegundos.

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    PYTHONPATH=src python3 docs/report/trace_write.py


> **Cómo llegamos aquí.** Dos pasos de esta traza existen por fallos. El reintento que recibe `"duplicate": true` y el mismo índice es
> la tabla de deduplicación, que el comportamiento de Ray nos impuso (episodio [5](0-story.md#5-una-llamada-en-curso-cuando-el-actor-muere-el-resultado-es-desconocido) de la [sección 0](0-story.md)); olvida según el orden del registro, no
> según el reloj, porque una vez un líder con el reloj un día adelantado hizo que un reintento se aplicara dos veces ([10](0-story.md#10-primera-auditoría-ningún-invariante-roto-seis-maneras-de-detener-un-nodo)). Y un nodo que no puede responder sobre una
> operación dice 503, nunca 404, porque "no encontrado" invitaba a una segunda escritura con un ID nuevo ([13](0-story.md#13-un-timeout-respondía-no-encontrado)).

## 4.1 La corrida

Cinco nodos, de `n0` a `n4` (el arnés en vivo cuenta desde `n0`; un despliegue los llama de `n1` a `n5`), `n1` es el líder en el término 1 y `n0` es el seguidor con el que habla el cliente. Los tiempos son milisegundos desde la primera solicitud. *event* es el
evento `op` que un nodo escribe en su `events.jsonl`; *audit* es el registro que el endpoint escribe en `audit.log`, con el tiempo en
milisegundos enteros.

| ms | fuente | nodo | qué |
|---:|--------|------|------|
| 0.0 | client | n0 | POST /v1/ops `trace-www`, firmado |
| 1.0 | event | n0 | respondió: rechazado, `not_leader` |
| 1.1 | audit | n0 | seq 16, POST /v1/ops → 421 rechazado `not_leader` |
| 5.4 | client | n0 | respuesta: 421 `{"code": "not_leader", "leader": "n1", "status": "refused"}` |
| 5.4 | client | n1 | POST /v1/ops `trace-www` de nuevo, mismo ID |
| 9.9 | event | n1 | añadida: índice 3, término 1, principal `root` |
| 17.4 | event | n1 | aplicada: índice 3, versión de zona 3 |
| 19.1 | audit | n1 | seq 17, POST /v1/ops → 200 aceptada |
| 19.9 | event | n1 | respondió: aceptada, índice 3 |
| 24.3 | client | n1 | respuesta: 200 `{"code": "applied", "index": 3, "status": "accepted", "version": 3}` |
| 73.8 | event | n0, n2, n3, n4 | aplicada: índice 3, versión de zona 3 (los cuatro seguidores en menos de 0.1 ms) |
| 74.3 | client | n0 | `dig www.example.test. A`: NOERROR, aa, 192.0.2.10 |
| 75.0 | event | n1 | respondió al reintento: aceptada, índice 3, sin entrada nueva |
| 75.1 | audit | n1 | seq 18, POST /v1/ops → 200 aceptada |
| 79.1 | audit | n0 | seq 17, GET /v1/ops/trace-www → 200 lectura |
| 79.2 | client | n1 | respuesta al reintento: 200, `"duplicate": true`, índice 3, versión 3 |
| 80.0 | client | n0 | GET /v1/ops/trace-www: aceptada, índice 3, principal `root` |

## 4.2 Paso a paso

Los componentes son los de la sección 3. Cada paso dice qué componente actúa, qué envía, qué decide y qué estado cambia.

**1. El cliente firma la solicitud (A13).** El cuerpo es `{"id": "trace-www", "op": {...}}`. El ID de operación lo elige el cliente y
hace que la escritura se pueda enviar de nuevo sin riesgo. La solicitud lleva `X-P18-Key` (el ID de clave `root-1`), `X-P18-Time` (el
tiempo en segundos) y `X-P18-Signature`. La firma es el HMAC-SHA256, bajo el secreto del administrador, del método, la ruta, el tiempo, el
ID de clave y el SHA-256 del cuerpo.

**2. El seguidor `n0` la rechaza y dice quién es el líder (A4, A8, C4).**
- El servidor HTTP del endpoint (A4) toma la conexión en uno de sus 8 workers y lee la cabecera (debe llegar en menos de 5 s).
- El endpoint comprueba la firma, que el tiempo esté a menos de 300 s del suyo, que la dirección no esté bloqueada por autenticaciones
  fallidas y que `root` tenga `write` sobre `example.test.`.
- Llama a `Runtime.Admin` (A8), que pone la solicitud en la cola de administración del bucle (como máximo 256 en espera). La goroutine
  del bucle, la única dueña del nodo, se la entrega al núcleo (C4).
- El núcleo ve que este nodo es un seguidor y responde `not_leader`, con el líder que conoce, `n1`. No se añade nada.
- El endpoint escribe el registro de auditoría antes de responder. Una escritura rechazada no cambió nada, así que su registro, como el
  de una lectura, se hace durable con el siguiente volcado, como mucho un segundo después; solo una escritura que el nodo aceptó espera
  su fsync. El registro contiene el principal, la clave, la solicitud y el resultado, y está encadenado al registro anterior mediante SHA-256.
- Responde 421 y firma la respuesta (`X-P18-Response-Signature`), para que el cliente pueda confiar en el nombre del líder.

**3. El cliente envía la misma solicitud a `n1`.** Envía el mismo ID y la misma operación, firmados de nuevo. El cliente con conmutación
por fallo de A13 (`--node` repetido) lo hace por sí solo. Aquí lo hace el script de traza, para que cada paso se vea.

**4. El líder `n1` añade la escritura (A4, A8, C4, C7, C5, C6, A5).**
- El endpoint hace las mismas comprobaciones que `n0`, y la solicitud llega al bucle de la misma forma. El bucle toma todas las
  solicitudes de administración que esperan en ese momento, hasta 32, como un solo lote, de modo que una escritura del registro y una
  trama a cada par sirven a todas.
- El núcleo comprueba, en orden:
  - que este nodo es el líder, y que el no-op de su término está confirmado, de modo que conoce toda entrada confirmada;
  - que la operación está bien formada (C7) y que la entrada cabe en el límite de tamaño;
  - que el ID no está en la tabla de deduplicación del estado replicado (C5), ni en una entrada del registro que aún no se ha aplicado;
  - que la tasa de escrituras deja margen.
- Construye el comando, formado por el ID de operación, el principal, el tiempo y la operación, y se lo da a Raft (C5, `ProposeMany`).
- Raft añade la entrada 3 del término 1 a su registro (log). El almacén (C6) la escribe en el segmento actual con un CRC, y el adaptador
  de disco (A5) le hace `fsync` **antes** de que salgan las tramas: un líder nunca cuenta una entrada que podría perder.
- Raft construye un `AppendEntries` por seguidor: el índice y el término previos, la entrada y el índice de confirmación del líder
  (todavía 2).
- El núcleo registra `appended` (9.9 ms).

**5. Las tramas viajan (C8, A8, A9).**
- Cada `AppendEntries` se convierte en una trama (C8): la cabecera `P18N`, el JSON canónico del mensaje y un HMAC-SHA256 bajo la clave
  del grupo.
- Va a la cola de salida de su par (A8, como máximo 64 tramas; un `AppendEntries` más nuevo reemplaza a uno que todavía espera). La
  goroutine de ese par la escribe en su conexión TCP, precedida por su longitud en 4 bytes (A9).

**6. Cada seguidor la guarda y confirma su recepción (A9, C8, A8, C5, C6).**
- El servidor de pares del seguidor lee la trama, y C8 comprueba su MAC y su forma antes de que nada más la lea.
- `Runtime.Deliver` la pone en la bandeja de entrada, y el bucle se la entrega al núcleo.
- Raft comprueba que su registro tiene el índice previo con el término previo, añade la entrada 3, y el almacén le hace `fsync`.
- Solo entonces responde `AppendReply` con índice de coincidencia 3: su acuse de recibo es una promesa de que la entrada está en su disco.

**7. El líder confirma y aplica (C5, C4).**
- Con su propia copia y los dos primeros acuses de recibo, la entrada 3 está en tres discos de cinco: una mayoría, y del término actual
  del líder. Raft mueve el índice de confirmación a 3.
- El núcleo aplica la entrada al estado replicado (C5):
  - `www.example.test.` recibe el nuevo registro A. La versión de una zona es el índice de la última entrada que la cambió, así que la
    zona pasa de la versión 2 (su creación) a la 3, y su serial SOA, derivado de la versión, pasa a ser 3 en todos los nodos;
  - la tabla de deduplicación registra `trace-www`: su principal, el resumen (digest) de su contenido y su resultado (aceptada, índice 3,
    versión 3).
- El núcleo publica una vista nueva (un puntero atómico que los workers DNS leen sin locks) y registra `applied` (17.4 ms). Los 7.5 ms
  desde `appended` son dos saltos TCP y el `fsync` de los seguidores.
- El núcleo entrega el resultado a la solicitud que lo esperaba.

**8. El líder responde (A4).** El registro de auditoría de la escritura aceptada se hace durable (19.1 ms), y luego sale la respuesta,
firmada: 200 aceptada, índice 3, versión 3 (el cliente la tiene a los 24.3 ms).

**9. Los seguidores la aplican y el DNS la responde (C5, C4, A1, C3).**
- Un seguidor se entera de que la entrada 3 está confirmada por el índice de confirmación del siguiente `AppendEntries`. Aquí ese es el
  latido (heartbeat), cada 100 ms, que llegó 56 ms después de la confirmación. Los cuatro seguidores aplican la entrada 3 dentro del mismo
  intervalo de 0.1 ms (73.8 ms) y publican sus vistas.
- `dig` en `n0`: el servidor DNS (A1) lee la vista y el resolvedor (C3) responde a partir de ella.
- La vista es Fresh (fresca): `n0` tiene un lease (arrendamiento) obtenido de los latidos del líder, y ha aplicado todo hasta el índice
  de confirmación que el líder anunció. Así que la respuesta es autoritativa (aa), con la dirección nueva (74.3 ms).
- Entre 24.3 ms y 73.8 ms, `n0` todavía respondía los datos viejos. Esa es la obsolescencia acotada de la sección 1: un seguidor responde
  lo que ha aplicado, y es Fresh solo mientras puede probar que no está muy atrasado.

**10. El reintento se responde, no se aplica de nuevo (C4, C5).**
- La misma solicitud llega otra vez al líder. El núcleo encuentra `trace-www` en la tabla de deduplicación, con el mismo principal y el
  mismo resumen.
- Responde el resultado registrado, marcado como `duplicate`, sin añadir nada: no hay evento `appended` ni índice nuevo.
- Un reintento con el mismo ID y un contenido distinto se rechazaría como `id_reused`.

**11. Cualquier nodo puede decir qué fue de la escritura.** `GET /v1/ops/trace-www` en el seguidor `n0` lee su propia copia de la tabla
de deduplicación. La tabla es estado replicado, así que todo nodo que aplicó el índice 3 la responde: aceptada, índice 3, principal `root`.

## 4.3 Dónde deja al cliente un fallo en este camino

El camino tiene un punto de decisión, la confirmación del paso 7. Un fallo antes de ella no deja nada escrito. Un fallo después de ella
deja la escritura hecha. En todos los casos el cliente puede averiguar cuál de los dos ocurrió, con el mismo ID de operación.

| El fallo | Qué recibe el cliente | Por qué es seguro |
|-------------|----------------------|----------------|
| El nodo con el que habla está caído, o es un seguidor | Ninguna respuesta, o 421 con el líder | No se añadió nada. Envía de nuevo, a otro nodo o al líder |
| El líder falla antes de añadir (paso 4) | Ninguna respuesta, o 503 | No se añadió nada. Envía de nuevo |
| El líder falla después de añadir y antes de la confirmación | Ninguna respuesta, o 504 Unknown | La entrada está como mucho en una minoría de discos. El siguiente líder o bien la tiene y la confirma, o bien no la tiene, y se pierde. Un reintento con el mismo ID o bien recibe el resultado registrado, o bien se añade por primera vez: un solo efecto en ambos casos |
| El líder falla después de la confirmación, antes de responder (paso 8) | Ninguna respuesta, o 504 Unknown | La entrada está en una mayoría de discos, y todo líder posterior la tiene (la completitud del líder de Raft). El reintento recibe el resultado registrado, marcado como `duplicate` |
| Un seguidor falla, o se atrasa | Nada: la escritura solo necesita una mayoría | El seguidor se pone al día desde el líder cuando vuelve, o desde una instantánea (snapshot). Hasta que haya aplicado hasta la confirmación anunciada no es Fresh, y sus respuestas DNS lo indican (sección 5) |

`GET /v1/ops/{id}` en cualquier nodo responde la misma pregunta sin enviar la escritura de nuevo.
