# 0. Cómo llegamos aquí: los problemas que encontramos y las decisiones que nos obligaron a tomar

Esta sección cuenta cómo el servicio llegó a ser como es: casi cada decisión nació de algo que salió mal. Cada episodio expone el problema, la decisión con su razón, su costo y su evidencia.

`#n` es el pull request *n* del [repositorio en GitHub](https://github.com/RonaldAlfonso/Distributed-authoritative-DNS-service/pulls?q=is%3Apr); cualquier otra evidencia es un archivo de este repositorio.


---

## Acto I. Decidir qué garantizar, antes de escribir código (octubre y noviembre)

### 1. Un servicio DNS que debe seguir respondiendo, y no debe mentir

Todo nodo debe responder por toda zona, sin perder cambios aceptados y tolerando dos caídas simultáneas. Elegimos Raft sobre cinco nodos fijos, el mínimo para dos fallos: las copias asíncronas pierden cambios y LWW o CRDTs no protegen la regla del CNAME. El costo es un único líder para las escrituras y una pertenencia fija ([ADR 0001](../adr/0001-replication-and-failure-model.md) §3 y §5; [registro de decisiones](decisions.md), filas *Replicación* y *Pertenencia*; #26).

### 2. Las lecturas no pueden esperar al líder: tres regímenes

Exigir estar al día detendría el DNS 1–2 s en cada elección. BIND, en cambio, responde hasta el EXPIRE. Decidimos tres regímenes: Fresh con lease del líder, Stale durante W con autoridad y Expired después, con SERVFAIL y error extendido 24. W es al menos el triple de la elección más larga, y el último instante al día se guarda en disco para que un reinicio no alargue W. El costo es que una minoría particionada puede leer datos con hasta W de antigüedad ([ADR 0001](../adr/0001-replication-and-failure-model.md) §4.5; [semántica](../design/semantics.md), la tabla de parámetros; #27, y el experimento con BIND en #17).

### 3. Ray ahora, Go después, y un solo núcleo para ambos

La Fase 1 exigía Ray, sin API oficial para Go, y la Fase 2 debía funcionar sin Ray. Decidimos un núcleo portable, sin red, disco, hilos ni reloj, con Ray solo en adaptadores y vigilado por `tests/test_boundaries.py`. El costo fue escribir el núcleo dos veces, una inversión que se recuperó en el Acto V ([ADR 0002](../adr/0002-language-and-tooling.md), *Options considered*; #22, #23).

---

## Acto II. Lo que Ray nos enseñó fallando (noviembre)

### 4. Ray reinicia un actor, no su estado

Creíamos que Ray nos daba los reinicios, pero en un prototipo de cinco actores, tras `kill -9`, el actor volvió a 1.1 s con la memoria vacía. Decidimos que la persistencia es nuestra y que un nodo vacío se pone al día antes de responder con autoridad ([resultados del prototipo](../architecture/prototype-results.md) §2; #24).

### 5. Una llamada en curso cuando el actor muere: el resultado es desconocido

Una llamada fallida podía haber escrito de todos modos. Con los reintentos de Ray, la escritura se aplicó dos veces en 100 de 100 casos. Decidimos respuestas *desconocidas*, sin reintentos de Ray, y un ID de operación deduplicado en el estado replicado, para que un reintento obtenga el resultado original desde cualquier nodo ([experimento inicial](../architecture/initial-experiment.md) §4.1, §5, §6; [DS-03](../design/data-persistence-security.md) §4.3; #105).

### 6. Ray repite los argumentos de un actor reiniciado, así que un nodo borrado fundó una segunda historia

Ray reinicia un actor con sus argumentos originales. Así, un nodo con disco vacío volvía a ser "fundador" y votaba, y la completitud del líder se rompió en 5 de 5 semillas. Decidimos que un nodo sin archivos se está *uniendo* y no vota hasta ponerse al día, según su archivo `meta`. SC-15 lo prueba (#106; [mapa de dependencias de Ray](../architecture/ray-dependency-map.md) §5; [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.4).

---

## Acto III. El simulador y las corridas de caos como nuestro revisor más duro (noviembre)

### 7. La primera corrida de caos: un líder reiniciado anunció una confirmación que no se había ganado

Un líder reiniciado anunció un índice de confirmación antiguo y los seguidores se creyeron Fresh. Añadimos una bandera `ready`: el líder sirve Fresh solo después de confirmar el no-op de su término. Pre-Vote bajó la peor recuperación de 2521 a 1739 ms, y siguieron 2000 corridas sin fallos ([resultados del prototipo de Raft](../architecture/raft-spike-results.md) §3.1 a §3.3; #25).

### 8. Un nodo en pausa despertó y afirmó estar al día (la primera vez)

El caos sobre Ray rompió INV-6: un nodo dio el serial 8 como Fresh con el 16 confirmado, porque los latidos encolados en su pausa renovaron el lease al desencolarse. Decidimos usar el instante de llegada de cada trama, con SC-11a y SC-11b como regresión. Volvió en los episodios 18 y 22 (#65; [README de escenarios](../testing/scenarios/README.md), fila `sc-11a`, `sc-11b`).

### 9. Nuestras mediciones también estaban mal, y las conservamos

Las mediciones también fallaron: EXP-1 y EXP-7 clasificaban mal resultados, y un disco lleno y la falta de memoria, que llevó a Ray a terminar procesos, arruinaron varias corridas. Decidimos no borrar ninguna corrida fallida: cada una se anota y se repite ([resultados](../testing/results.md), las notas del 2026-11-21, 11-22 y 11-30; #76).

---

## Acto IV. El núcleo resistió; los bordes no (finales de noviembre)

### 10. Primera auditoría: ningún invariante roto, seis maneras de detener un nodo

Con 400 semillas no se rompió la replicación, pero sí los bordes, como un TXT gigante o el hash de zona completo (120 ms con 9 000 registros). Cada corrección se escribió después de una prueba que reproducía el fallo. Añadimos límites, un hash incremental y una deduplicación sin reloj de las últimas 100 000 operaciones. El p50 de escritura bajó de 105–167 a 12 ms (#104; [DS-03](../design/data-persistence-security.md) §4.3).

### 11. Segunda auditoría: un temporizador hacía dos trabajos

Un líder pausado 300–600 ms perdía el rol en 6 de 10 corridas: un solo temporizador decidía dejar Fresh y renunciar. Los separamos en S = 300 ms para Fresh y Q = 800 ms para renunciar, y el fallo bajó a 0 de 10. La confirmación en grupo llevó 16 escritores de 173 a 587 escrituras/s (#106; [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.4).

### 12. Ir más rápido rompió una garantía de seguridad

A 587 escrituras/s, 100 000 IDs cubren 170 s, pero una solicitud firmada vale 600 s: una repetición tardía podía aplicarse dos veces. Limitamos a 100 escrituras/s con ráfaga 1000, como máximo 61 000 operaciones en 600 s; el nodo no arranca si la tabla es insuficiente. El costo es ese límite, muy superior a lo que necesita un servicio DNS (#108; [DS-03](../design/data-persistence-security.md) §4.3, §8.4; [registro de decisiones](decisions.md), fila *Reintentos*).

### 13. Un plazo agotado respondía "no encontrado"

Al agotarse el plazo, el servidor devolvía 404, y el cliente, creyendo que la escritura no existía, podía reenviarla con otro ID. Decidimos responder 503 con `Retry-After` (#107, #110).

---

## Acto V. Dejar Ray (finales de noviembre a diciembre)

### 14. Nuestras propias tramas sobre TCP, y el error que Ray había ocultado

Usamos tramas propias sobre TCP, con longitud y MAC y una conexión por par, porque gRPC ocultaría conexiones y reintentos. La conmutación dio p99 de 3.8 s: tras reiniciarse un par, la primera trama se perdía en la conexión muerta. Comprobar la conexión antes de escribir redujo el p99 a 1.85 s (#85, #92; [resultados](../testing/results.md), notas del 2026-11-24; [registro de decisiones](decisions.md), fila *Comunicación*).

### 15. Nuestro propio servidor HTTP

Con 16 escritores, un hilo por solicitud saturaba el bucle y el líder renunciaba. Decidimos HTTP/1.0 estricto con 8 trabajadores, cola de 32 y 429 si se llena; en Go evitamos `net/http` por sus goroutines sin límite y sus cabeceras repetidas, ambiguas para la firma. El costo es mantener un analizador y unos límites propios (#103; [registro de decisiones](decisions.md), fila *Comunicación*).

### 16. Docker puede ejecutar los procesos, y no decidir nada

Docker podía ejecutar los procesos, pero no queríamos que decidiera vida ni liderazgo. Usamos un `docker run` por nodo, sin la resolución de nombres, el reinicio ni la comprobación de salud de Docker, para que todo fallo lo maneje nuestro código. El costo es reiniciar los nodos a mano (#87, #89, #97; [operaciones](../operations.md); [comparación](../testing/comparison.md), fila *A node dies*).

### 17. Ramas que solo se encuentran al final

Al fusionar las ramas, la bandera de fundador venía de Ray y un grupo de procesos no elegía a ningún líder. Además, la inundación sin firmar bloqueaba las sondas de la prueba. Decidimos `--bootstrap` en el primer arranque e inundación firmada: 1353 solicitudes aceptadas y 10 423 rechazadas con 429 (#119, #144).

### 18. Go como traducción, comprobada contra Python

El núcleo era una función pura, así que lo tradujimos con Python como especificación: Go reproduce entradas grabadas, entre ellas 86 148 llamadas de Raft y 9 814 consultas DNS. Un error exclusivo de Go repitió el peligro del episodio 8: `select` podía procesar un tic antes que las tramas en espera. Ahora las tramas se procesan primero ([plan de la Fase 2](../phase2-plan.md) §2, §5; #122 a #140; #145; [resultados](../testing/results.md), *The scenarios on the Go node, 2026-12-23*).

---

## Acto VI. La última semana: revisión, campaña, QA (29 a 31 de diciembre)

### 19. Cada solicitud rechazada costaba un fsync

Cada registro de auditoría, incluso de solicitudes rechazadas, hacía fsync y saturaba el disco del log de Raft. Decidimos hacer fsync solo para las escrituras aceptadas; el resto se vuelve durable en menos de un segundo. La auditoría usa segmentos de 64 MiB, como máximo 8. El costo es que un corte de energía puede perder los últimos registros de lecturas y rechazos (#147, #149; [DS-03](../design/data-persistence-security.md) §8.5).

### 20. La campaña: una comprobación más estrecha que su propio reloj

De 102 corridas de la campaña falló SC-05a, sin invariantes rotos: su ventana de 100 ms era menor que el muestreo de 103 ms. Decidimos ampliar el final de la ventana y no la cota inicial, y el escenario pasó 10 de 10 veces ([resultados](../testing/results.md), notas del 2026-12-30; #152).

### 21. Escrituras más lentas en Go, y era el disco

Go hacía 63 escrituras/s frente a 211 en Ray, porque en macOS `File.Sync` usa `F_FULLFSYNC` (3.96 ms frente a 0.05 ms). Concluimos que se medía durabilidad y no lenguaje: en DNS, Go da p99 de 0.32 ms frente a 4.36 ms ([comparación](../testing/comparison.md); #152).

### 22. Un nodo en pausa afirmó estar al día (la tercera vez), y un juez que se equivocaba con los relojes

Un seguidor despertó con 130 tramas en espera. El bucle toma 64 por vuelta, y un latido antiguo renovó el lease: el nodo dio el serial 29 como Fresh con el 43 confirmado. Decidimos procesar antes del tic toda trama ya llegada, y SC-11c pasa. Además, el juez ahora ajusta W a relojes ralentizados ([QA](../testing/qa.md); #153).

---

## El hilo conductor: un peligro, encontrado tres veces

Los episodios 8, 18 y 22 son el mismo error: un latido procesado tarde renueva el lease con datos antiguos. Cada arreglo dejó un escenario (SC-11a y SC-11b, SC-13b, SC-11c), y siempre lo detectó INV-6.

## Lo que aceptamos y todavía cargamos

- Un proceso congelado puede renovar su lease con latidos acumulados; la cota exige retrasos menores de 480 ms ([sección 5](5-failures.md)).
- Una zona divergente responde SERVFAIL sin repararse ([semántica](../design/semantics.md)); la pertenencia es fija.
- El tráfico está autenticado pero no cifrado, y la auditoría no está firmada ([DS-03](../design/data-persistence-security.md) §8).

## Lo que nos diríamos a nosotros mismos al principio

Escribir la predicción antes de medir. Esperar fallos en los bordes, no en el núcleo. Comprobar que una optimización no debilite otra garantía. Conservar las corridas fallidas. Usar una segunda implementación como prueba.
