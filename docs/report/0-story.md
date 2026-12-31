# 0. Cómo llegamos aquí: los problemas que encontramos y las decisiones que nos obligaron a tomar

Las cinco secciones que siguen describen el servicio tal como es. Esta cuenta cómo llegó a ser así. Casi todo lo que hace el servicio se decidió a partir de algo que antes salió mal: una medición que contradijo una creencia, una prueba que falló, una revisión que encontró un hueco. Cada episodio de abajo tiene las mismas partes, para que se pueda leer por separado:

> **Creíamos** lo que esperábamos o estábamos haciendo · **Qué pasó** el fallo o la medición, con su número · **Cómo lo vimos**
> la prueba, el experimento o la revisión · **Decidimos** y por qué, con lo que descartamos · **Nos costó** el compromiso que aceptamos · **Evidencia**

`#n` es el pull request *n* del [repositorio en GitHub](https://github.com/RonaldAlfonso/Distributed-authoritative-DNS-service/pulls?q=is%3Apr); cualquier otra evidencia es un archivo de este repositorio.


---

## Acto I. Decidir qué garantizar, antes de escribir código (octubre y noviembre)

### 1. Un servicio DNS que debe seguir respondiendo, y no debe mentir

**Creíamos** que lo difícil sería la replicación. El requisito decía más: cada nodo responde por cada zona, un cambio hecho por un administrador nunca se pierde una vez aceptado, y el servicio sobrevive a la caída de dos nodos a la vez.

**Decidimos** usar un registro (log) replicado con líder y confirmación por mayoría (Raft) sobre un grupo fijo, de cinco nodos por defecto, porque soportar dos fallos requiere cinco. **Descartamos** un primario con copias asíncronas (pierde cambios aceptados cuando se promueve una copia), una elección sin regla de mayoría (dos líderes bajo una partición), last-writer-wins o CRDTs (no pueden proteger la regla de que un CNAME va solo, y necesitan relojes), y etcd o Consul (el curso nos pide construir nosotros mismos la parte distribuida). Viewstamped Replication habría hecho el mismo trabajo; Raft tiene la descripción publicada más completa.

**Nos costó** que cada escritura pase por un único líder, y una pertenencia que queda fija cuando se crea el grupo.

**Evidencia:** [ADR 0001](../adr/0001-replication-and-failure-model.md) §3 y §5; [registro de decisiones](decisions.md), filas *Replicación* y *Pertenencia*; #26.

### 2. Las lecturas no pueden esperar al líder: tres regímenes

**Creíamos** al principio que un nodo debía responder solo mientras pudiera probar que sus datos están al día. **Qué pasó** sobre el papel: cada cambio de líder detendría entonces las respuestas DNS durante un tiempo de elección, de uno a dos segundos, en todos los nodos. BIND hace lo contrario: un secundario sigue respondiendo hasta el EXPIRE de su zona.

**Decidimos** que cada nodo responde desde su propia copia, en uno de tres regímenes. **Fresh** (fresco) mientras tiene un lease (arrendamiento) de un líder con el que se ha puesto al día; **Stale** (rancio) durante una ventana W después de eso, todavía con la bandera de autoridad, porque una respuesta de hace unos segundos es mejor que ninguna; **Expired** (expirado) después de W, SERVFAIL con el error extendido 24, porque una respuesta de hace horas es peor que ninguna. W es al menos tres veces la elección más larga, así que una elección normal nunca hace expirar a un nodo. El momento en que un nodo estuvo al día por última vez se guarda en disco en tiempo de reloj de pared, de modo que un reinicio no puede alargar la ventana.

**Nos costó** que un cliente del lado minoritario de una partición pueda leer datos con una antigüedad de hasta W.

**Evidencia:** [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.5; [semántica](../design/semantics.md), la tabla de parámetros; #27, y el experimento con BIND en #17.

### 3. Ray ahora, Go después, y un solo núcleo para ambos

**Creíamos** que escribiríamos el servicio una sola vez. **Qué pasó:** la Fase 1 tenía que correr sobre Ray, y Ray no tiene API oficial para Go (GoRay es un proyecto de terceros que aún necesita el runtime de Python). La Fase 2 tenía que correr sin Ray.

**Decidimos** escribir un núcleo portable que no toca red, disco, hilos ni reloj, detrás de puertos, con Ray confinado a adaptadores delgados; `tests/test_boundaries.py` falla si Ray se filtra en el núcleo. **Descartamos** escribir en Python y luego reescribirlo todo en Go, un núcleo en Go supervisado por Ray (guardado como plan B), y GoRay.

**Nos costó** escribir el núcleo dos veces, en dos lenguajes. Se recuperó en el Acto V, cuando el nodo en Python se convirtió en la especificación del nodo en Go.

**Evidencia:** [ADR 0002](../adr/0002-language-and-tooling.md), *Options considered*; #22, #23.

---

## Acto II. Lo que Ray nos enseñó fallando (noviembre)

### 4. Ray reinicia un actor, no su estado

**Creíamos** que Ray nos daba los reinicios. **Qué pasó:** después de `kill -9`, la primera llamada falló con `ActorUnavailableError` 1.1 s más tarde, y la siguiente llegó a un proceso nuevo con la memoria **vacía**.

**Cómo lo vimos:** un prototipo desechable de cinco actores, antes de fijar ningún diseño.

**Decidimos** que la persistencia y la recuperación son responsabilidad nuestra, incluso sobre Ray, y que un nodo reiniciado sin nada es un estado normal: debe ponerse al día antes de responder con autoridad.

**Evidencia:** [resultados del prototipo](../architecture/prototype-results.md) §2; #24.

### 5. Una llamada en curso cuando el actor muere: el resultado es desconocido

**Creíamos**, y lo escribimos antes de ejecutarlo, que una llamada fallida significa que la escritura no ocurrió. **Qué pasó:** quien llamaba recibía el mismo error entre 1.1 y 2.0 s después de la caída, hubiera ocurrido la escritura o no. Con los reintentos automáticos de Ray activados, las escrituras que ya habían ocurrido se ejecutaron **dos veces**, 100 veces de 100.

**Cómo lo vimos:** el experimento inicial, con la predicción escrita antes de la corrida; tres de sus siete partes se cumplieron.

**Decidimos** que una respuesta administrativa puede ser *desconocida*, y que cada escritura lleva un ID de operación elegido por el cliente, guardado en una tabla de deduplicación que forma parte del estado replicado. Un reintento con el mismo ID obtiene el resultado registrado, desde cualquier nodo, después de cualquier cambio de líder. Los reintentos de Ray quedan desactivados. No fueron preferencias de diseño: el runtime nos obligó.

**Evidencia:** [experimento inicial](../architecture/initial-experiment.md) §4.1, §5, §6; [DS-03](../design/data-persistence-security.md) §4.3; #105.

### 6. Ray repite los argumentos de un actor reiniciado, así que un nodo borrado fundó una segunda historia

**Qué pasó:** un nodo reiniciado con el disco vacío votó de inmediato. En el simulador esto rompió la completitud del líder en 5 semillas de 5: un cambio que el grupo había aceptado podía perderse. La causa era Ray: reinicia un actor con los argumentos de su primer arranque, así que la bandera "este nodo fundó el grupo" volvía a ser verdadera.

**Cómo lo vimos:** la segunda auditoría del código.

**Decidimos** que un nodo sin archivos se está *uniendo*: no vota hasta que un líder lo ha puesto al día. Lo que lo decide es el propio archivo `meta` del nodo, no su configuración. SC-15 se convirtió en la prueba.

**Evidencia:** #106; [mapa de dependencias de Ray](../architecture/ray-dependency-map.md) §5; [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.4.

---

## Acto III. El simulador y las corridas de caos como nuestro revisor más duro (noviembre)

### 7. La primera corrida de caos: un líder reiniciado anunció una confirmación que no se había ganado

**Qué pasó:** en la primera corrida aleatoria del prototipo de Raft, un líder reiniciado anunció un índice de confirmación antiguo antes de confirmar nada en su propio término, y los seguidores se consideraron Fresh con base en él.

**Decidimos** que los heartbeats llevan una bandera `ready`, y que un líder sirve Fresh solo después de que se confirma el no-op de su término. También mantuvimos Pre-Vote, aunque no por seguridad: con él, la recuperación más lenta bajó de 2521 ms a 1739 ms. Después de la corrección, 2000 corridas no rompieron ningún invariante.

**Evidencia:** [resultados del prototipo de Raft](../architecture/raft-spike-results.md) §3.1 a §3.3; #25.

### 8. Un nodo en pausa despertó y afirmó estar al día (la primera vez)

**Qué pasó:** las corridas de caos 0 y 2 sobre Ray rompieron INV-6: un nodo respondió el serial 8 como Fresh cuando el 16 se había confirmado más de 500 ms antes. Mientras un nodo estaba en pausa, los heartbeats se acumularon en cola; cuando despertó, cada uno renovó el lease *desde ahora*, porque el bucle marcaba cada trama con el momento en que la sacaba de la cola.

**Cómo lo vimos:** el escenario de caos sobre Ray. El simulador lo había ocultado, porque descartaba las tramas enviadas a un nodo en pausa.

**Decidimos** que una trama se procesa con el momento en que llegó, nunca más tarde que eso y nunca antes del último evento que vio el núcleo. El simulador ahora conserva las tramas de un nodo en pausa, y SC-11a y SC-11b son las pruebas de regresión. Este peligro volvió dos veces más (episodios 18 y 22).

**Evidencia:** #65; [README de escenarios](../testing/scenarios/README.md), fila `sc-11a`, `sc-11b`.

### 9. Nuestras mediciones también estaban mal, y las conservamos

**Qué pasó:** el primer EXP-1 contaba las escrituras tardías como nunca visibles; el primer EXP-7 contaba como malformadas las respuestas REFUSED del descarte de carga; un disco lleno rompió dos filas de EXP-3; el killer de memoria agotada de Ray perdió escenarios en una laptop de 15 GB.

**Decidimos** no borrar nunca una corrida fallida: queda en los resultados con una nota que dice qué estaba mal, y la corrida se repite.

**Evidencia:** [resultados](../testing/results.md), las notas del 2026-11-21, 11-22 y 11-30; #76.

---

## Acto IV. El núcleo resistió; los bordes no (finales de noviembre)

### 10. Primera auditoría: ningún invariante roto, seis maneras de detener un nodo

**Qué pasó:** 400 semillas en seis configuraciones de caos no rompieron ningún invariante de la replicación. Los bordes eran otra cosa. Un TXT de más de 65 535 octetos detenía todos los nodos para siempre. Cada escritura calculaba el hash de la zona entera, 10 ms al principio y 120 ms con 9 000 registros, hasta que el líder renunciaba. Ocho conexiones inactivas detenían el endpoint administrativo. Un paquete de 4 KB de punteros de nombres costaba 54 ms de CPU. Y la tabla de deduplicación olvidaba entradas según el reloj de pared del líder, así que un solo líder con el reloj adelantado un día hacía que un reintento se aplicara dos veces.

**Decidimos**, cada cosa con una prueba que fallaba primero: tamaños de registro acotados, un hash de zona incremental, conexiones acotadas, y una tabla de deduplicación que guarda las últimas 100 000 operaciones según el orden del registro, sin ningún reloj. La latencia de escritura en p50 pasó de 105–167 ms a 12 ms.

**Evidencia:** #104; [DS-03](../design/data-persistence-security.md) §4.3.

### 11. Segunda auditoría: un temporizador hacía dos trabajos

**Qué pasó:** un líder en pausa durante 300 a 600 ms perdía su rol en 6 corridas de 10. Un solo temporizador decidía a la vez "ya no puedo probar que estoy al día" y "renuncio a ser líder".

**Decidimos** separarlos: S = 300 ms para dejar de responder como Fresh, Q = 800 ms para renunciar al rol. Las corridas con líder depuesto pasaron de 6 de 10 a 0. La misma auditoría añadió la confirmación en grupo: con 16 escritores, 173 escrituras por segundo se convirtieron en 587; con 64 escritores, el código antiguo perdía a su líder y rechazaba 1356 de 1920 escrituras, el nuevo las aceptó todas.

**Evidencia:** #106; [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.4.

### 12. Ir más rápido rompió una garantía de seguridad

**Qué pasó:** a 587 escrituras por segundo, la tabla de deduplicación de 100 000 IDs cubre unos 170 s. Pero una solicitud firmada es válida hasta 600 s (300 s a cada lado del reloj del nodo), así que una copia repetida tarde podía encontrar su ID ya olvidado y aplicarse dos veces. La optimización del episodio 11 había debilitado en silencio la protección contra repeticiones.

**Decidimos** limitar las escrituras en el líder a 100 por segundo con una ráfaga de 1000: en 600 s, como máximo 1000 + 100 × 600 = 61 000 operaciones, menos que las 100 000 que guarda la tabla. Un nodo se niega a arrancar con una configuración para la cual la tabla sería demasiado pequeña.

**Nos costó** un techo de 100 escrituras por segundo, al que una zona DNS no se acerca.

**Evidencia:** #108; [DS-03](../design/data-persistence-security.md) §4.3, §8.4; [registro de decisiones](decisions.md), fila *Reintentos*.

### 13. Un timeout respondía "no encontrado"

**Qué pasó:** preguntar a un nodo por una operación que no podía alcanzar a tiempo devolvía 404. Un cliente podía leerlo como "nunca se aplicó", enviar el cambio otra vez con un ID nuevo, y aplicarlo dos veces.

**Decidimos** que un nodo que no puede responder dice 503 con `Retry-After`, nunca 404.

**Evidencia:** #107, #110.

---

## Acto V. Dejar Ray (finales de noviembre a diciembre)

### 14. Nuestras propias tramas sobre TCP, y el bug que Ray había ocultado

**Decidimos** usar tramas con prefijo de longitud, cada una con un MAC bajo la clave del grupo, una conexión por par, enviar y olvidar. Los mensajes de Raft son de una sola vía y sobreviven a las pérdidas; un framework de RPC como gRPC ocultaría la gestión de conexiones y los reintentos, que según el curso nuestro código debe controlar, y sería la primera dependencia del módulo.

**Qué pasó** con procesos reales: la conmutación por fallo tardaba p99 3.8 s. El kernel acepta la primera escritura en una conexión que el par ya cerró, así que después de que un par se reiniciaba, la primera trama hacia él, a menudo una respuesta de Pre-Vote, desaparecía y hacía falta una segunda ronda de elección en 4 caídas de 6. Sobre Ray esto no podía pasar: su transporte no mantiene conexiones.

**Decidimos** comprobar si una conexión inactiva es legible antes de escribir en ella, y reconectar de inmediato. El p99 bajó a 1.85 s.

**Evidencia:** #85, #92; [resultados](../testing/results.md), notas del 2026-11-24; [registro de decisiones](decisions.md), fila *Comunicación*.

### 15. Nuestro propio servidor HTTP

**Qué pasó:** con dieciséis escritores, el servidor de la biblioteca estándar iniciaba un hilo por solicitud, dejaba sin tiempo al bucle del nodo, y el líder renunciaba.

**Decidimos** usar un servidor HTTP/1.0 estricto propio: 8 trabajadores, una cola de 32, 429 inmediato cuando está llena, plazos para la cabecera y el cuerpo. En Go lo mantuvimos en lugar de `net/http`, que inicia una goroutine por conexión sin límite y acepta una cabecera repetida, y una cabecera repetida haría ambiguo el texto firmado.

**Nos costó** escribir y probar nosotros mismos un parser, límites y timeouts.

**Evidencia:** #103; [registro de decisiones](decisions.md), fila *Comunicación*.

### 16. Docker puede ejecutar los procesos, y no decidir nada

**Decidimos** usar un `docker run` simple por nodo, sin Compose. Luego una auditoría de lo que Docker hacía por nosotros eliminó tres cosas que estaban haciendo nuestro trabajo: la resolución de nombres de Docker (ahora direcciones fijas en una subred propia), la política de reinicio, y el health check. Un nodo que muere sigue muerto hasta que un operador o una prueba lo arranca; quién está vivo, quién lidera y qué pasa entonces lo decide nuestro código.

**Nos costó** reiniciar a mano un nodo muerto; la ganancia es que cada fallo en una prueba es uno que manejó nuestro código.

**Evidencia:** #87, #89, #97; [operaciones](../operations.md); [comparación](../testing/comparison.md), fila *A node dies*.

### 17. Ramas que solo se encuentran al final

**Qué pasó** cuando el trabajo de la Fase 1 sin Ray se fusionó en `main` para la Fase 2: se fusionó sin conflictos y se rompió. Desde el episodio 6, un nodo sin archivos vota solo si fundó el grupo, y sobre Ray esa bandera venía de Ray; un grupo de procesos no tenía forma de fijarla, así que un grupo nuevo **no elegía a nadie**. Más tarde los escenarios de inundación fallaron en ambos nodos: la inundación administrativa no estaba firmada, así que después de 20 fallos el bloqueo por dirección dejaba fuera las propias sondas de la prueba. Cada funcionalidad era correcta; nunca se habían encontrado.

**Decidimos** usar una bandera `--bootstrap` que se da solo en el primer arranque de un grupo, y una inundación firmada (una corrida: 1353 escrituras aceptadas, 10 423 rechazadas con 429). La comprobación de la inundación DNS pedía al menos un REFUSED de un nodo que lo estaba respondiendo todo; ahora comprueba que no quede sin responder más de lo que cabe en una cola.

**Evidencia:** #119, #144.

### 18. Go como traducción, comprobada contra Python

**Creíamos** que el nodo en Go había que diseñarlo de nuevo. **Qué pasó:** Ray lo importaban solo tres adaptadores, y el núcleo era una función pura de un evento a acciones.

**Decidimos** traducir, no rediseñar, y hacer del nodo en Python la especificación: cada paquete de Go reproduce entradas grabadas desde Python y debe dar las mismas salidas. 86 148 llamadas de Raft en 66 nodos, 40 corridas del almacenamiento con cortes de energía, 9 814 consultas DNS byte a byte, 11 747 casos de archivos maestros con sus textos de error, 5 894 casos de endpoints. Los desajustes fueron instructivos: zlib en la máquina de CI comprimía el mismo texto en bytes distintos, una versión de parche de Python imprimía de otra forma las direcciones IPv4 mapeadas, y `encoding/json` de Go no puede producir JSON canónico, así que se escribió a mano.

Luego los escenarios encontraron un bug que solo tenía Go. En un seguidor con un disco lento, el nodo en Go respondía Fresh con una entrada faltante (3 corridas de 5; Python pasó 5 de 5). El `select` de Go elige al azar entre los canales listos, así que un tick podía ejecutarse antes que tramas que estaban esperando, mover el reloj a ahora, y dejar que un heartbeat en cola renovara el lease con una confirmación antigua: **el peligro del episodio 8, la segunda vez**. Ahora las tramas van primero, como en Python.

**Evidencia:** [plan de la Fase 2](../phase2-plan.md) §2, §5; #122 a #140; #145; [resultados](../testing/results.md), *The scenarios on the Go node, 2026-12-23*.

---

## Acto VI. La última semana: revisión, campaña, QA (29 a 31 de diciembre)

### 19. Cada solicitud rechazada costaba un fsync

**Qué pasó** en una revisión del nodo en Go: cada registro de auditoría se volcaba a disco antes de su respuesta, rechazos incluidos, así que un flujo de solicitudes rechazadas gastaba el disco del registro de Raft. Además, la ruta de envío esperaba 1 ms para detectar un par cerrado, lo que limitaba a un par por debajo de 1000 tramas por segundo, y el cuerpo de una solicitud administrativa se leía antes de comprobar su firma.

**Decidimos** que solo el registro de una escritura que el nodo aceptó espera su fsync; las lecturas y los rechazos se vuelcan de forma diferida, en menos de un segundo. La comprobación de par cerrado se convirtió en un peek no bloqueante, y la cabecera se comprueba antes de leer el cuerpo. Luego el archivo de auditoría se dividió en segmentos de 64 MiB, con un máximo de 8 conservados, y la cadena de hashes atravesándolos.

**Nos costó** perder, ante un corte de energía, los registros de las últimas lecturas y rechazos (nunca los de una escritura respondida), y perder los registros de auditoría más antiguos salvo que alguien los copie fuera.

**Evidencia:** #147, #149; [DS-03](../design/data-persistence-security.md) §8.5.

### 20. La campaña: una comprobación más estrecha que su propio reloj

**Qué pasó:** de 102 corridas de escenarios sobre Go, una falló: SC-05a. Todos los invariantes se cumplieron; la comprobación no encontró ninguna muestra en su ventana, porque en el nivel 3 la ventana se reduce 200 ms en cada extremo y quedaba de 100 ms de ancho, mientras que el estado se muestrea cada 103 ms.

**Decidimos** ensanchar el final de la ventana, no su inicio, que es la cota que importa. 10 de 10 después.

**Evidencia:** [resultados](../testing/results.md), notas del 2026-12-30; #152.

### 21. Escrituras más lentas en Go, y era el disco

**Qué pasó:** un escritor obtuvo 63 escrituras por segundo en Go frente a 211 en Ray. En macOS, `File.Sync` de Go vacía la caché de la unidad (`F_FULLFSYNC`, 3.96 ms), mientras que un `fsync` simple tarda 0.05 ms, y cada escritura espera tres de ellos. Las cifras de Ray se tomaron en Linux.

**Concluimos** que el experimento medía una durabilidad más fuerte, no el lenguaje, y lo dijimos en la comparación. Los experimentos que deciden los temporizadores del protocolo (conmutación por fallo, propagación, la antigüedad de las respuestas Stale) son iguales en ambos; los que decide el código son más rápidos en Go (reinicio, y DNS con p99 de 0.32 ms frente a 4.36 ms).

**Evidencia:** [comparación](../testing/comparison.md); #152.

### 22. Un nodo en pausa afirmó estar al día (la tercera vez), y un juez que se equivocaba con los relojes

**Qué pasó:** semilla de caos 0 con cinco nodos. Un seguidor en pausa durante 13 s despertó con 130 tramas; el bucle toma como máximo 64 por vuelta, así que el resto se procesó después del tick, con su tiempo, y un heartbeat antiguo renovó el lease: Fresh con el serial 29 mientras el 43 estaba confirmado. Ambos runtimes lo tenían; el simulador no, porque procesa cada trama en el momento de su llegada.

**Decidimos** que toda trama que llegó antes del tiempo de la vuelta se procesa antes del tick, pasando de 64 si hace falta, sin reordenar. SC-11c lo reproduce: 0 de 5 en Go y 0 de 2 en Python antes, todas pasan después.

El mismo barrido hizo fallar otras dos semillas, y esas fueron culpa nuestra: el juez contaba W en tiempo real, mientras que un nodo lo cuenta con su propio reloj, y esas semillas habían ralentizado ese reloj un 18 %. El nodo tenía razón. El juez ahora estira la cota según la tasa del reloj.

**Evidencia:** [QA](../testing/qa.md); #153.

---

## El hilo conductor: un peligro, encontrado tres veces

Los episodios 8, 18 y 22 son un mismo error visto desde tres lugares. Un lease dice "escuché al líder hace poco". Si un heartbeat se procesa con un tiempo posterior al de su llegada, un mensaje antiguo renueva el lease y el nodo responde Fresh con datos antiguos. Apareció primero en el runtime de Ray (marcado al sacarlo de la cola), luego en el `select` de Go (un tick antes de las tramas en espera), luego en el lote de 64 tramas (el resto después del tick). Cada vez la regla se acercó más al núcleo, y cada vez quedó un escenario para mantenerla corregida: SC-11a y SC-11b, SC-13b, SC-11c. Lo que lo encontró cada vez no fue leer el código. Fue el invariante INV-6, comprobado en cada respuesta de cada corrida.

## Lo que aceptamos y todavía cargamos

- Un lease puede ser renovado por heartbeats que se acumularon mientras el **proceso entero** estaba congelado, durante hasta un lease; la cota de frescura se cumple mientras el retraso de un heartbeat se mantenga por debajo de unos 480 ms ([sección 5](5-failures.md)).
- Una zona que difiere entre nodos se detecta y se responde con SERVFAIL, no se repara automáticamente ([semántica](../design/semantics.md)).
- El tráfico está autenticado, no cifrado; la cadena de auditoría no está firmada ([DS-03](../design/data-persistence-security.md) §8).
- La pertenencia es fija; el fallo del propio servicio de control de Ray nunca se midió, y ya no importa.

## Lo que nos diríamos a nosotros mismos al principio

1. **Escribir la predicción antes de la corrida.** El hallazgo más útil de la Fase 1, que una llamada fallida aún puede haber hecho la escritura, vino de un experimento cuya predicción estaba equivocada.
2. **Rara vez es el núcleo lo que se rompe.** Dos auditorías no encontraron nada en la replicación y una docena de maneras de detener un nodo en sus bordes.
3. **Una optimización puede debilitar una garantía en otro lugar.** La confirmación en grupo acortó la memoria de la tabla de deduplicación por debajo de la vida de una solicitud firmada.
4. **Conservar las corridas fallidas.** Son el registro de lo que las pruebas podían y no podían ver.
5. **Una segunda implementación es una prueba.** Traducir a Go contra el comportamiento grabado de Python encontró bugs en ambos.
