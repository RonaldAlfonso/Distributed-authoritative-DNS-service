# 6. Evolución del diseño

Las secciones 1 a 5 describen el servicio tal como se entrega. Esta sección explica cómo llegó a ser así: qué errores aparecieron
durante el desarrollo y qué decisiones tomamos a partir de ellos. Se organiza por temas. `#n` es el pull request *n* del
[repositorio en GitHub](https://github.com/RonaldAlfonso/Distributed-authoritative-DNS-service/pulls?q=is%3Apr); el resto de la evidencia
son archivos de este repositorio.

## 6.1 Modelo de replicación y de lectura

El requisito pedía que todo nodo respondiera por toda zona, que un cambio aceptado no se perdiera y que el servicio tolerara dos caídas
simultáneas. Elegimos Raft sobre un grupo fijo, de cinco nodos por defecto, el mínimo que conserva una mayoría con dos nodos caídos. Las copias
asíncronas pierden cambios aceptados al promover una copia, y LWW o los CRDT no pueden proteger reglas como la del CNAME. El costo es
que todas las escrituras pasan por un único líder y que la pertenencia es fija ([ADR 0001](../../adr/0001-replication-and-failure-model.md)
§3 y §5; #26).

Al principio pensamos que un nodo solo debía responder si podía probar que estaba al día. Eso habría detenido el DNS entre 1 y 2 s en
cada elección, mientras que BIND, el servidor DNS más usado, responde hasta que vence el campo EXPIRE del SOA de la zona, que suele ser de semanas (#17). Por eso definimos tres regímenes: Fresh con un
lease del líder, Stale durante una ventana W, y Expired después, con SERVFAIL y el error extendido 24. W es al menos el triple de la
elección más larga, y el último instante al día se guarda en disco para que un reinicio no alargue la ventana. El costo es que una
minoría particionada puede leer datos con hasta W de antigüedad ([ADR 0001](../../adr/0001-replication-and-failure-model.md) §4.5;
[semántica](../../design/semantics.md); #27).

## 6.2 De Ray a Go

La Fase 1 exigía Ray, que no tiene API oficial para Go, y la Fase 2 debía funcionar sin Ray. Por eso escribimos un núcleo portable, sin
red, disco, hilos ni reloj, y dejamos Ray en adaptadores; `tests/test_boundaries.py` vigila ese límite
([ADR 0002](../../adr/0002-language-and-tooling.md); #22, #23). Costó escribir el núcleo dos veces, pero permitió que el paso a Go fuera
una traducción comprobada: Go reproduce las entradas grabadas del nodo Python, entre ellas 86 148 llamadas de Raft y 9 814 consultas DNS
(casos grabados en [`tests/golden/`](../../../tests/golden/); #122 a #140).

La comunicación entre nodos usa tramas propias sobre TCP, con longitud y MAC y una conexión por par, en lugar de gRPC, que ocultaría las
conexiones y los reintentos. La primera medición de conmutación dio un p99 (el tiempo que no supera el 99 % de los casos) de 3.8 s: tras reiniciarse un par, la primera trama se perdía
en la conexión muerta, un error que Ray había ocultado. Comprobar la conexión antes de escribir redujo el p99 a 1.85 s (#85, #92;
[resultados](../../testing/results.md), notas del 2026-11-24).

El acceso administrativo usa un servidor HTTP propio. Con 16 escritores, un hilo por solicitud saturaba el bucle y el líder renunciaba;
ahora hay 8 trabajadores, una cola de 32 y un 429 cuando se llena. En Go evitamos `net/http` porque crea goroutines sin límite y acepta
cabeceras repetidas, que harían ambigua la firma (decisión de Comunicación; [DS-03](../../design/data-persistence-security.md) §7). Docker solo ejecuta los procesos: no se usan su resolución de nombres, su
reinicio ni su comprobación de salud, de modo que todo fallo lo maneja nuestro código (#87, #89, #97; [operaciones](../../operations.md)).

Al unir las ramas apareció un problema que ninguna rama tenía por separado: la marca de fundador venía de Ray, y un grupo de procesos no
elegía líder. La solución fue la opción `--bootstrap` en el primer arranque (#119).

## 6.3 Estado y reintentos

Suponíamos que Ray nos daba los reinicios, pero un actor terminado con `kill -9` volvió a los 1.1 s con la memoria vacía. Decidimos que
la persistencia es nuestra y que un nodo vacío se pone al día antes de responder con autoridad
([resultados del prototipo](../../architecture/prototype-results.md) §2; #24). Ray, además, reinicia un actor con sus argumentos
originales, así que un nodo con el disco vacío volvía a actuar como fundador y votaba; la completitud del líder se rompió en 5 de 5
semillas. Ahora un nodo sin archivos se está *uniendo* y no vota hasta ponerse al día; SC-15 lo prueba (#106;
[mapa de dependencias de Ray](../../architecture/ray-dependency-map.md) §5).

Una llamada fallida podía haber escrito de todos modos: con los reintentos de Ray, la escritura se aplicó dos veces en 100 de 100 casos.
De ahí salen el resultado *Unknown* y el ID de operación, deduplicado en el estado replicado, que permite reintentar desde cualquier nodo
y obtener el resultado original ([experimento inicial](../../architecture/initial-experiment.md) §4.1, §5, §6; #105). Por la misma razón,
un plazo agotado ya no responde 404, que invitaba a reenviar con otro ID, sino 503 con `Retry-After`, la cabecera HTTP que indica cuándo reintentar (#107, #110).

Optimizar el rendimiento puso en riesgo esta garantía. A 587 escrituras/s, la tabla de 100 000 IDs cubre 170 s, pero una solicitud
firmada es válida durante 600 s, así que una repetición tardía podía aplicarse dos veces. Limitamos las escrituras a 100 por segundo, con
ráfagas de 1000, lo que da como máximo 61 000 operaciones en 600 s; el nodo no arranca si la tabla no alcanza (#108;
[DS-03](../../design/data-persistence-security.md) §4.3, §8.4).

## 6.4 Elección y frescura de las lecturas

La primera corrida de caos mostró que un líder reiniciado podía anunciar un índice de confirmación antiguo y hacer que los seguidores se
creyeran Fresh. Añadimos la marca `ready`: un líder solo sirve Fresh después de confirmar el no-op de su término. Con Pre-Vote, la peor
recuperación bajó de 2521 a 1739 ms, y siguieron 2000 corridas sin fallos
([resultados del prototipo de Raft](../../architecture/raft-spike-results.md) §3; #25). Una auditoría posterior encontró que un solo
temporizador decidía a la vez dejar Fresh y renunciar, y un líder pausado entre 300 y 600 ms perdía el rol en 6 de 10 corridas.
Separarlo en S = 300 ms y Q = 800 ms redujo el fallo a 0 de 10 (#106).

El error más persistente apareció tres veces. Un nodo que despierta de una pausa procesa latidos acumulados, y un latido procesado tarde
renovaba su lease con datos antiguos: el nodo respondía como Fresh un serial ya superado. La primera vez, sobre Ray, la solución fue usar
el instante de llegada de cada trama (#65; SC-11a y SC-11b). La segunda, en Go, `select` podía procesar un tic antes que las tramas en
espera, y ahora las tramas van primero (#145). La tercera, en el QA, un seguidor despertó con 130 tramas en espera y el bucle tomaba 64
por vuelta; ahora procesa antes del tic toda trama ya llegada, y SC-11c lo prueba. En las tres ocasiones lo detectó el invariante INV-6
([QA](../../testing/qa.md); #153).

## 6.5 Robustez y rendimiento

La primera auditoría, con 400 semillas, no rompió la replicación, pero sí encontró seis formas de detener un nodo desde fuera, como un
registro TXT gigante o el cálculo completo del hash de zona (120 ms con 9 000 registros). Añadimos límites, un hash incremental y una
deduplicación sin reloj de las últimas 100 000 operaciones, siempre con una prueba que reproducía el fallo antes de corregirlo. La
latencia mediana (p50) de escritura bajó de 105–167 ms a 12 ms (#104), y la confirmación en grupo llevó 16 escritores de 173 a 587 escrituras/s
(#106).

En la última semana, la revisión mostró que cada registro de auditoría, incluso de solicitudes rechazadas, hacía fsync y saturaba el
disco del registro de Raft. Ahora solo esperan al fsync las escrituras que el nodo tomó (aceptadas, rechazadas o desconocidas); las lecturas y las denegaciones se vuelven durables con el siguiente volcado, en
segmentos de 64 MiB, como máximo 8 (#147, #149; [DS-03](../../design/data-persistence-security.md) §8.5). La comparación con Ray mostró
también escrituras más lentas en Go: 63 por segundo frente a 211. La causa era el disco, no el lenguaje: en macOS, `File.Sync` usa
`F_FULLFSYNC` (3.96 ms frente a 0.05 ms). En DNS, Go responde con un p99 de 0.32 ms frente a 4.36 ms ([comparación](../../testing/comparison.md); #152).

## 6.6 Método de verificación

Las mediciones también fallaron: EXP-1 y EXP-7 clasificaban mal algunos resultados, y un disco lleno y la falta de memoria arruinaron
varias corridas. Decidimos no borrar ninguna corrida fallida, sino anotarla y repetirla ([resultados](../../testing/results.md); #76). En la
campaña final, SC-05a falló una vez de 102 sin romper ningún invariante: su ventana de 100 ms era menor que el muestreo de 103 ms.
Ampliamos el final de la ventana, no la cota inicial, y pasó 10 de 10 veces (#152). SC-12a y SC-12b fallaban contra Go, pero fallaban
igual con Python: el error estaba en los escenarios, no en el servicio. SC-12a exigía que el nodo rechazara consultas bajo carga, pero el
nodo respondía unas 120 000 en 4 s y no llegaba a saturarse. SC-12b enviaba solicitudes sin firmar, que cuentan como fallos de
autenticación, y acababa bloqueando la dirección 127.0.0.1 desde la que trabaja el propio arnés. Los
corregimos en el #144: SC-12a ya no exige rechazos, y SC-12b va firmado y recibe 429. El QA encontró además que el juez no tenía en cuenta
los relojes ralentizados al medir W; ahora los considera (#153).

De todo esto sacamos cinco reglas de trabajo: escribir la predicción antes de medir, esperar los fallos en los bordes y no en el núcleo,
comprobar que una optimización no debilite otra garantía, conservar las corridas fallidas y usar una segunda implementación como prueba.

## 6.7 Límites aceptados

- Un proceso congelado puede renovar su lease con latidos acumulados ([sección 5.4](5-failures.md)). Aparte, la cota de C8 exige que un latido tarde menos de unos 480 ms ([sección 1.4](1-service.md)).
- Una zona divergente responde SERVFAIL y no se repara sola ([semántica](../../design/semantics.md)). La pertenencia es fija.
- El tráfico entre nodos está autenticado pero no cifrado, y la auditoría no está firmada ([DS-03](../../design/data-persistence-security.md) §8).
