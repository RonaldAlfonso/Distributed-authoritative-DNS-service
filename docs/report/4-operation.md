# 4. Una operación de extremo a extremo

Seguimos un `put_rrset` (`www.example.test. A 192.0.2.10`) firmado por `root` sobre cinco procesos Go: primero a un seguidor, luego al
líder y luego otra vez, como un cliente cuya respuesta se perdió. La corrida es [`trace_write.py`](trace_write.py), con las claves, opciones y
puertos de un despliegue. Los pasos no varían; los tiempos, en milisegundos, sí.

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    PYTHONPATH=src python3 docs/report/trace_write.py


> **Cómo llegamos aquí.** El reintento con `"duplicate": true` es la tabla de deduplicación que Ray nos impuso (episodio [5](0-story.md#5-una-llamada-en-curso-cuando-el-actor-muere-el-resultado-es-desconocido) de la [sección 0](0-story.md)), que olvida según el registro y no el reloj tras un reintento aplicado dos veces ([10](0-story.md#10-primera-auditoría-ningún-invariante-roto-seis-maneras-de-detener-un-nodo)).
> Un nodo que no puede responder sobre una operación dice 503, nunca 404, porque "no encontrado" invitaba a una segunda escritura con un ID nuevo ([13](0-story.md#13-un-plazo-agotado-respondía-no-encontrado)).

## 4.1 La corrida

Los nodos son `n0` a `n4` (un despliegue los llama `n1` a `n5`). `n1` es el líder del término 1 y `n0` es el seguidor al que se dirige el
cliente. Los tiempos están en ms desde la primera solicitud; *event* viene de `events.jsonl` y *audit* de `audit.log`.

| ms | fuente | nodo | qué ocurre |
|---:|--------|------|------|
| 0.0 | client | n0 | POST /v1/ops `trace-www`, firmado |
| 1.0 | event | n0 | respondió: rechazado, `not_leader` |
| 1.1 | audit | n0 | seq 16: POST /v1/ops recibe 421, rechazado, `not_leader` |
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

## 4.2 Paso a paso

Cada paso nombra los componentes de la sección 3 que actúan.

**1. El cliente firma (A13).** El cuerpo es `{"id": "trace-www", "op": {...}}`; el ID lo elige el cliente y hace seguro reenviar. Las
cabeceras `X-P18-Key`, `X-P18-Time` y `X-P18-Signature` llevan un HMAC-SHA256 del método, la ruta, el tiempo, la clave y el SHA-256 del
cuerpo.

**2. El seguidor `n0` rechaza y nombra al líder (A4, A8, C4).** El punto de acceso comprueba la firma, que el tiempo diste menos de 300 s, que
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
viejo: es la obsolescencia acotada de la sección 1.

**10. El reintento se responde, no se reaplica (C4, C5).** El líder encuentra `trace-www` en la tabla con el mismo principal y resumen
y devuelve el resultado marcado `duplicate`, sin índice nuevo. El mismo ID con otro contenido se rechaza como `id_reused`.

**11. Cualquier nodo sabe qué fue de la escritura.** `GET /v1/ops/trace-www` en `n0` lee su copia de la tabla, que es estado
replicado.

## 4.3 Dónde deja al cliente un fallo en este camino

La confirmación del paso 7 decide: antes no queda nada escrito, después la escritura está hecha. Con el mismo ID el cliente averigua
cuál ocurrió.

| El fallo | Qué recibe el cliente | Por qué es seguro |
|-------------|----------------------|----------------|
| El nodo con el que habla está caído, o es un seguidor | Ninguna respuesta, o 421 con el líder | No se añadió nada. El cliente reenvía |
| El líder falla antes de añadir (paso 4) | Ninguna respuesta, o 503 | No se añadió nada. El cliente reenvía |
| El líder falla después de añadir y antes de la confirmación | Ninguna respuesta, o 504 Unknown | La entrada está a lo sumo en una minoría, así que el siguiente líder la confirma o se pierde. El reintento con el mismo ID tiene un solo efecto |
| El líder falla después de la confirmación, antes de responder (paso 8) | Ninguna respuesta, o 504 Unknown | Todo líder posterior tiene la entrada (completitud del líder). El reintento recibe `duplicate` |
| Un seguidor falla, o se atrasa | Nada, porque basta una mayoría | Se pone al día desde el líder o con una instantánea. No es Fresh hasta alcanzar la confirmación (sección 5) |

`GET /v1/ops/{id}` en cualquier nodo responde lo mismo sin reenviar la escritura.
