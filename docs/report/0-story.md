# 0. Cómo llegamos aquí: los problemas que encontramos y las decisiones que nos obligaron a tomar

Esta sección cuenta cómo el servicio llegó a ser como es: casi cada decisión nació de algo que salió mal. Cada episodio se lee por separado:

> **Creíamos** · **Qué pasó** (con su número) · **Cómo lo vimos** · **Decidimos** y por qué
> · **Descartamos** · **Nos costó** · **Evidencia**

`#n` es el pull request *n* del [repositorio en GitHub](https://github.com/RonaldAlfonso/Distributed-authoritative-DNS-service/pulls?q=is%3Apr); cualquier otra evidencia es un archivo de este repositorio.


---

## Acto I. Decidir qué garantizar, antes de escribir código (octubre y noviembre)

### 1. Un servicio DNS que debe seguir respondiendo, y no debe mentir

**Creíamos** que lo difícil sería replicar. El requisito pedía más: todo nodo responde por toda zona, ningún cambio aceptado se pierde, y se toleran dos caídas simultáneas.

**Decidimos** Raft (log replicado, líder, mayoría) sobre cinco nodos fijos, el mínimo para dos fallos. **Descartamos** copias asíncronas (pierden cambios), elección sin mayoría (dos líderes), LWW o CRDTs (no protegen la regla del CNAME) y etcd o Consul (el curso exige construirlo). Viewstamped Replication serviría igual; Raft está mejor documentado.

**Nos costó** un único líder para escrituras y pertenencia fija.

**Evidencia:** [ADR 0001](../adr/0001-replication-and-failure-model.md) §3 y §5; [registro de decisiones](decisions.md), filas *Replicación* y *Pertenencia*; #26.

### 2. Las lecturas no pueden esperar al líder: tres regímenes

**Creíamos** que un nodo debía responder solo si probaba estar al día. **Qué pasó:** cada elección habría parado el DNS 1–2 s; BIND responde hasta el EXPIRE.

**Decidimos** tres regímenes: **Fresh** con lease del líder; **Stale** durante W, aún con autoridad; **Expired** después, SERVFAIL con error extendido 24. W es al menos el triple de la elección más larga, y el último instante al día se guarda en disco para que un reinicio no alargue W.

**Nos costó** que una minoría particionada lea datos de hasta W.

**Evidencia:** [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.5; [semántica](../design/semantics.md), la tabla de parámetros; #27, y el experimento con BIND en #17.

### 3. Ray ahora, Go después, y un solo núcleo para ambos

**Qué pasó:** la Fase 1 exigía Ray, sin API oficial para Go; la Fase 2, sin Ray.

**Decidimos** un núcleo portable sin red, disco, hilos ni reloj, con Ray en adaptadores; `tests/test_boundaries.py` lo vigila. **Descartamos** reescribir todo, Go supervisado por Ray (plan B) y GoRay.

**Nos costó** escribir el núcleo dos veces; se recuperó en el Acto V.

**Evidencia:** [ADR 0002](../adr/0002-language-and-tooling.md), *Options considered*; #22, #23.

---

## Acto II. Lo que Ray nos enseñó fallando (noviembre)

### 4. Ray reinicia un actor, no su estado

**Creíamos** que Ray nos daba los reinicios. **Qué pasó:** tras `kill -9`, el actor volvió a 1.1 s con memoria **vacía**.

**Cómo lo vimos:** un prototipo de cinco actores.

**Decidimos** que la persistencia es nuestra y que un nodo vacío se pone al día antes de responder con autoridad.

**Evidencia:** [resultados del prototipo](../architecture/prototype-results.md) §2; #24.

### 5. Una llamada en curso cuando el actor muere: el resultado es desconocido

**Creíamos** que una llamada fallida no escribía. **Qué pasó:** el error llegaba igual si la escritura ocurrió; con reintentos de Ray se aplicó **dos veces**, 100 de 100.

**Cómo lo vimos:** el experimento inicial, con predicción previa.

**Decidimos** respuestas *desconocidas* y un ID de operación por escritura, deduplicado en el estado replicado: un reintento obtiene el resultado original desde cualquier nodo. Reintentos de Ray desactivados.

**Evidencia:** [experimento inicial](../architecture/initial-experiment.md) §4.1, §5, §6; [DS-03](../design/data-persistence-security.md) §4.3; #105.

### 6. Ray repite los argumentos de un actor reiniciado, así que un nodo borrado fundó una segunda historia

**Qué pasó:** Ray reinicia con los argumentos originales, así que un nodo con disco vacío volvía a ser "fundador" y votaba: completitud del líder rota en 5 de 5 semillas.

**Cómo lo vimos:** la segunda auditoría.

**Decidimos** que un nodo sin archivos se está *uniendo* y no vota hasta ponerse al día; lo decide su archivo `meta`. SC-15 lo prueba.

**Evidencia:** #106; [mapa de dependencias de Ray](../architecture/ray-dependency-map.md) §5; [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.4.

---

## Acto III. El simulador y las corridas de caos como nuestro revisor más duro (noviembre)

### 7. La primera corrida de caos: un líder reiniciado anunció una confirmación que no se había ganado

**Qué pasó:** un líder reiniciado anunció un índice de confirmación antiguo y los seguidores se creyeron Fresh.

**Decidimos** una bandera `ready`: el líder sirve Fresh tras confirmar el no-op de su término. Pre-Vote bajó la peor recuperación de 2521 a 1739 ms. Después, 2000 corridas sin fallos.

**Evidencia:** [resultados del prototipo de Raft](../architecture/raft-spike-results.md) §3.1 a §3.3; #25.

### 8. Un nodo en pausa despertó y afirmó estar al día (la primera vez)

**Qué pasó:** se rompió INV-6: un nodo dio el serial 8 como Fresh con el 16 confirmado. Los heartbeats encolados en la pausa renovaron el lease al desencolarse.

**Cómo lo vimos:** caos sobre Ray; el simulador descartaba esas tramas.

**Decidimos** usar el instante de llegada de cada trama. SC-11a y SC-11b son la regresión. Volvió dos veces (episodios 18 y 22).

**Evidencia:** #65; [README de escenarios](../testing/scenarios/README.md), fila `sc-11a`, `sc-11b`.

### 9. Nuestras mediciones también estaban mal, y las conservamos

**Qué pasó:** EXP-1 y EXP-7 clasificaban mal resultados; un disco lleno y el killer de memoria de Ray estropearon corridas.

**Decidimos** no borrar ninguna corrida fallida: se anota y se repite.

**Evidencia:** [resultados](../testing/results.md), las notas del 2026-11-21, 11-22 y 11-30; #76.

---

## Acto IV. El núcleo resistió; los bordes no (finales de noviembre)

### 10. Primera auditoría: ningún invariante roto, seis maneras de detener un nodo

**Qué pasó:** 400 semillas no rompieron la replicación, pero los bordes sí: un TXT gigante, el hash de zona completo (120 ms con 9 000 registros), conexiones inactivas, punteros de nombres costosos y deduplicación según el reloj del líder.

**Decidimos**, cada caso con una prueba previa: límites, hash incremental y deduplicación de las últimas 100 000 operaciones sin reloj. Escritura p50: de 105–167 a 12 ms.

**Evidencia:** #104; [DS-03](../design/data-persistence-security.md) §4.3.

### 11. Segunda auditoría: un temporizador hacía dos trabajos

**Qué pasó:** un líder pausado 300–600 ms perdía el rol en 6 de 10 corridas: un temporizador decidía a la vez dejar Fresh y renunciar.

**Decidimos** S = 300 ms para Fresh y Q = 800 ms para renunciar: 0 de 10. La confirmación en grupo llevó 16 escritores de 173 a 587 escrituras/s.

**Evidencia:** #106; [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.4.

### 12. Ir más rápido rompió una garantía de seguridad

**Qué pasó:** a 587 escrituras/s, 100 000 IDs cubren 170 s, pero una solicitud firmada vale 600 s: una repetición tardía podía aplicarse dos veces.

**Decidimos** limitar a 100 escrituras/s, ráfaga 1000: como máximo 61 000 operaciones en 600 s. El nodo no arranca si la tabla queda corta.

**Nos costó** un techo de 100 escrituras/s, lejano para DNS.

**Evidencia:** #108; [DS-03](../design/data-persistence-security.md) §4.3, §8.4; [registro de decisiones](decisions.md), fila *Reintentos*.

### 13. Un timeout respondía "no encontrado"

**Qué pasó:** un timeout devolvía 404, y el cliente podía reenviar con otro ID.

**Decidimos** 503 con `Retry-After`.

**Evidencia:** #107, #110.

---

## Acto V. Dejar Ray (finales de noviembre a diciembre)

### 14. Nuestras propias tramas sobre TCP, y el bug que Ray había ocultado

**Decidimos** tramas con longitud y MAC, una conexión por par; gRPC ocultaría conexiones y reintentos.

**Qué pasó:** conmutación p99 de 3.8 s: tras reiniciarse un par, la primera trama se perdía en la conexión muerta.

**Decidimos** comprobar la conexión antes de escribir: p99 1.85 s.

**Evidencia:** #85, #92; [resultados](../testing/results.md), notas del 2026-11-24; [registro de decisiones](decisions.md), fila *Comunicación*.

### 15. Nuestro propio servidor HTTP

**Qué pasó:** con 16 escritores, un hilo por solicitud ahogaba el bucle y el líder renunciaba.

**Decidimos** HTTP/1.0 estricto: 8 trabajadores, cola de 32, 429 si se llena. En Go evitamos `net/http`: goroutines sin límite y cabeceras repetidas, ambiguas para la firma.

**Nos costó** mantener parser y límites propios.

**Evidencia:** #103; [registro de decisiones](decisions.md), fila *Comunicación*.

### 16. Docker puede ejecutar los procesos, y no decidir nada

**Decidimos** un `docker run` por nodo, sin resolución de nombres, reinicio ni health check de Docker: vida y liderazgo los decide nuestro código.

**Nos costó** reiniciar nodos a mano; a cambio, cada fallo lo maneja nuestro código.

**Evidencia:** #87, #89, #97; [operaciones](../operations.md); [comparación](../testing/comparison.md), fila *A node dies*.

### 17. Ramas que solo se encuentran al final

**Qué pasó:** al fusionar, la bandera de fundador venía de Ray y un grupo de procesos **no elegía a nadie**; la inundación sin firmar bloqueaba las sondas de la prueba.

**Decidimos** `--bootstrap` en el primer arranque e inundación firmada (1353 aceptadas, 10 423 rechazadas con 429).

**Evidencia:** #119, #144.

### 18. Go como traducción, comprobada contra Python

**Creíamos** que Go requería rediseño. **Qué pasó:** el núcleo era una función pura.

**Decidimos** traducir con Python como especificación: Go reproduce entradas grabadas (86 148 llamadas de Raft, 9 814 consultas DNS, entre otras). Un bug solo de Go: `select` podía procesar un tick antes de tramas en espera, **el peligro del episodio 8, la segunda vez**. Ahora las tramas van primero.

**Evidencia:** [plan de la Fase 2](../phase2-plan.md) §2, §5; #122 a #140; #145; [resultados](../testing/results.md), *The scenarios on the Go node, 2026-12-23*.

---

## Acto VI. La última semana: revisión, campaña, QA (29 a 31 de diciembre)

### 19. Cada solicitud rechazada costaba un fsync

**Qué pasó:** cada registro de auditoría, incluso de rechazos, hacía fsync y consumía el disco del log.

**Decidimos** fsync solo para escrituras aceptadas; el resto en menos de un segundo. Auditoría en segmentos de 64 MiB, máximo 8.

**Nos costó** perder, ante un corte, los últimos registros de lecturas y rechazos.

**Evidencia:** #147, #149; [DS-03](../design/data-persistence-security.md) §8.5.

### 20. La campaña: una comprobación más estrecha que su propio reloj

**Qué pasó:** de 102 corridas falló SC-05a, sin invariantes rotos: su ventana de 100 ms era menor que el muestreo de 103 ms.

**Decidimos** ensanchar el final, no la cota inicial: 10 de 10.

**Evidencia:** [resultados](../testing/results.md), notas del 2026-12-30; #152.

### 21. Escrituras más lentas en Go, y era el disco

**Qué pasó:** 63 escrituras/s en Go frente a 211 en Ray: en macOS, `File.Sync` usa `F_FULLFSYNC` (3.96 ms frente a 0.05 ms).

**Concluimos** que se medía durabilidad, no lenguaje; DNS p99 es 0.32 ms en Go frente a 4.36 ms.

**Evidencia:** [comparación](../testing/comparison.md); #152.

### 22. Un nodo en pausa afirmó estar al día (la tercera vez), y un juez que se equivocaba con los relojes

**Qué pasó:** un seguidor despertó con 130 tramas; el bucle toma 64 por vuelta y un heartbeat antiguo renovó el lease: serial 29 Fresh con el 43 confirmado.

**Decidimos** procesar antes del tick toda trama ya llegada: SC-11c pasa. Además, el juez ahora ajusta W a relojes ralentizados.

**Evidencia:** [QA](../testing/qa.md); #153.

---

## El hilo conductor: un peligro, encontrado tres veces

Los episodios 8, 18 y 22 son el mismo error: un heartbeat procesado tarde renueva el lease con datos antiguos. Cada arreglo dejó un escenario (SC-11a y SC-11b, SC-13b, SC-11c); siempre lo detectó INV-6.

## Lo que aceptamos y todavía cargamos

- Un proceso entero congelado puede renovar su lease con heartbeats acumulados; la cota exige retrasos menores de 480 ms ([sección 5](5-failures.md)).
- Una zona divergente responde SERVFAIL sin repararse ([semántica](../design/semantics.md)).
- Tráfico autenticado, no cifrado; auditoría sin firma ([DS-03](../design/data-persistence-security.md) §8).
- Pertenencia fija.

## Lo que nos diríamos a nosotros mismos al principio

1. Escribir la predicción antes de medir.
2. Rara vez falla el núcleo; fallan los bordes.
3. Una optimización puede debilitar otra garantía.
4. Conservar las corridas fallidas.
5. Una segunda implementación es una prueba.
