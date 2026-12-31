# 3. Perfiles de los componentes

El curso pide, para cada componente: su responsabilidad, su ubicación, sus entradas y salidas, el estado que posee, sus dependencias y su protocolo; cómo
toma decisiones y por qué se diseñó así; y cómo maneja su propio fallo o el fallo de una dependencia. Cada perfil de abajo responde
a esas preguntas en el mismo orden, con una forma fija, y termina con la evidencia de que hace lo que dice.

**Dos hechos valen para cada componente del núcleo** (C1 a C8) y no se repiten en cada perfil. Corren dentro de un proceso de nodo, en su
goroutine del bucle (o, en el caso del códec DNS, el resolvedor y la vista, en las goroutines DNS, leyendo valores inmutables). Y no hacen entrada ni
salida por su cuenta: ni reloj, ni socket, ni archivo, ni goroutine (`native/boundary_test.go`). Por eso **un componente del núcleo no puede fallar por sí solo
como falla un proceso o un disco**: lo que puede pasarle es recibir una entrada mala, que rechaza como un valor, o una invariante rota, que detiene el nodo y
dice por qué (el núcleo del nodo la convierte en una acción `Stop`). Su manejo de fallos trata de sus entradas.

**Dos convenciones de las tablas.** C5 y C7 nombran cada uno dos paquetes de Go (Raft y el estado replicado; las operaciones y el núcleo de administración):
es un componente del [mapa](../architecture/component-map.md), cuyo código Go está dividido en dos. Y donde una celda de *Evidencia* nombra un archivo de
pruebas de Python (`tests/test_zonestate.py`, `tests/test_resolver.py`, …), el paquete Go tiene sus propias pruebas portadas de él, que lo nombran, en
`native/internal/<package>/*_test.go` (por ejemplo `internal/zone/zonestate_test.go`, `internal/resolver/resolver_test.go`,
`internal/dnsserver/server_test.go`); los casos grabados en `tests/golden/` los reproducen ambos.

| Capa | Componentes |
|-------|------------|
| El núcleo: lo que el servicio decide | [C1 datos DNS](#c1-datos-dns-internaldns) · [C2 zonas](#c2-zonas-internalzone) · [C3 resolvedor](#c3-resolvedor-internalresolver) · [C4 nodo](#c4-nodo-internalnode) · [C5 Raft](#c5-raft-internalraft) · [C5 estado replicado](#c5-estado-replicado-internalstate) · [C6 almacén](#c6-almacén-internalstore) · [C7 operaciones](#c7-operaciones-internalops) · [C7 núcleo de administración](#c7-núcleo-de-administración-internaladmin) · [C8 tramas](#c8-tramas-entre-nodos-internalmsg-internalcanonical) |
| Los adaptadores: cómo toca el mundo | [A1 servidor DNS](#a1-servidor-dns-internaldnsserver) · [A4 punto de acceso de administración](#a4-punto-de-acceso-administrativo-internaladminhttp) · [A5 disco](#a5-disco-internalfsstore) · [A6 eventos](#a6-eventos-y-errores-internalobs) · [A7 proceso del nodo](#a7-proceso-del-nodo-cmdp18-node-y-a10-configuración-internalconfig) · [A8 entorno de ejecución](#a8-entorno-de-ejecución-internalruntime) · [A9 transporte](#a9-transporte-entre-nodos-internaltransport) |
| Fuera de los nodos, mantenido en Python | [A13 cliente de administración](#a13-cliente-de-administración-p18adaptersadmin_client) |
| Solo para pruebas | [A12 canal de control](#a12-canal-de-control-internalcontrol) · [T4 envoltorios de fallos](#t4-envoltorios-de-fallos-internalfaults) |

**Cómo encajan.** La figura muestra un nodo por dentro. Una consulta DNS nunca entra al bucle: A1 y C3 la responden leyendo la vista que el bucle
publica. Una escritura sí entra: pasa por A4, que comprueba firma y permiso, y llega al bucle, donde Raft la replica y la guarda en disco.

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

**Una escritura, de principio a fin.** La respuesta 200 sale solo cuando una mayoría tiene la entrada en disco; los seguidores la aplican con el
latido siguiente. La [sección 4](4-operation.md) sigue este camino con tiempos medidos.

```mermaid
sequenceDiagram
  participant Cl as A13 cliente
  participant A4 as A4 del líder
  participant L as bucle del líder
  participant F as cada seguidor
  participant Q as cliente DNS
  Cl->>A4: POST /v1/ops firmado, con su ID de operación
  A4->>A4: firma, hora, permiso, límite de tasa
  A4->>L: Admin(op)
  par
    L->>L: añade al registro, en disco
  and
    L->>F: AppendEntries
    F->>F: añade al registro, en disco
    F-->>L: lo tengo hasta el índice i
  end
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

## C1 datos DNS (`internal/dns`)

| Campo | |
|-------|-|
| **Responsabilidad** | Los nombres de dominio, el códec de mensajes DNS y las formas canónicas de la sección 6 de RFC 4034 que usan los hashes y las comparaciones |
| **Ubicación** | Cada nodo: lo usa el resolvedor en las goroutines DNS y la máquina de estados en el bucle |
| **Entradas → salidas** | Bytes del cable → un mensaje tipado, o un error; un mensaje tipado → bytes del cable, con compresión de nombres; un valor → sus bytes canónicos y el resumen de 256 bits de un conjunto de registros |
| **Estado propio** | Ninguno: todo valor es inmutable |
| **Dependencias** | Ninguna fuera de la biblioteca estándar |
| **Protocolo** | DNS, RFC 1035 secciones 4.1 y 4.2, y RFC 2181. Los nombres se comparan sin distinguir mayúsculas y conservan las mayúsculas con que se escribieron |
| **Cómo decide** | Un decodificador nunca entra en pánico: cualquier secuencia de bytes da un mensaje o un error. Un puntero de compresión debe apuntar estrictamente hacia atrás, y un mensaje puede seguir como máximo 8 punteros por cada nombre que contiene más 64, de modo que ninguna entrada hace un ciclo ni cuesta millones de pasos. Una etiqueta tiene de 1 a 63 octetos, un nombre como máximo 255 |
| **Por qué** | Un servidor DNS lee bytes de cualquiera. Acotar cada bucle por lo que el propio mensaje declara impide que un paquete fabricado se convierta en una denegación de servicio, y los errores como valores impiden que un paquete malo afecte al siguiente |
| **Fallo propio / de una dependencia** | Solo entrada mala: se rechaza como un error, que el resolvedor convierte en FORMERR cuando todavía puede responder, o en silencio |
| **Evidencia** | 4 061 mensajes (los 31 vectores DNS de referencia, otros aleatorios y copias dañadas) y 3 000 valores de rdata dan el mismo resultado en Go que en Python, incluidos los textos de error (`core-cases.jsonl.gz`); las respuestas de referencia se recodifican byte a byte; fuzzing del decodificador |

## C2 zonas (`internal/zone`)

| Campo | |
|-------|-|
| **Responsabilidad** | La zona como valor inmutable y sus reglas de validez; el hash de la zona; el estado de cada zona en el estado del nodo (carril B). Los archivos maestros (carril A) |
| **Ubicación** | Cada nodo: la construye la máquina de estados en el bucle, la lee el resolvedor en las goroutines DNS |
| **Entradas → salidas** | Conjuntos de registros → una zona o la regla que viola (`cname_conflict`, `soa_invalid`, `name_outside_zone`, ...); un cambio → una zona nueva que comparte lo que no tocó; una zona → su hash |
| **Estado propio** | Ninguno propio: una zona es un valor. Cada zona guarda la suma acumulada de los resúmenes de sus conjuntos de registros |
| **Dependencias** | C1 |
| **Protocolo** | El hash es SHA-256 sobre `P18-ZH2`, el ápice, el número de conjuntos de registros y la suma módulo 2^256 de sus resúmenes, de modo que depende del contenido y no del orden |
| **Cómo decide** | Un cambio comprueba solo lo que puede romper: el conjunto nuevo, la cantidad de registros (como máximo 10 000), los demás datos en ese propietario. Los valores se deduplican y se conserva la primera grafía |
| **Por qué** | Los valores inmutables permiten que las goroutines DNS lean una zona sin cerrojo mientras el bucle construye la siguiente (C3, versiones atómicas). El hash aditivo cuesta dos resúmenes por cambio en lugar de una pasada sobre la zona, así que el líder puede enviar el hash de cada zona con cada latido |
| **Fallo propio / de una dependencia** | Una regla violada es un valor (el motivo, con su código), que la máquina de estados convierte en un resultado Rejected idéntico en todos los nodos |
| **Evidencia** | Los hashes de zona y cada resultado de 40 corridas de la máquina de estados son iguales a los de Python (`core-cases.jsonl.gz`); las pruebas de decisión de `test_zonestate.py`; se detectaron las mutaciones de la regla CNAME y del hash |

## C3 resolvedor (`internal/resolver`)

**Qué responde un nodo según su régimen.** El resolvedor decide primero el régimen y después la respuesta. Un nodo pasa a Stale si deja de oír a un
líder listo, y a Expired si eso dura más de W. Vuelve a Fresh en cuanto recibe un lease y aplica lo que el líder anunció.

```mermaid
stateDiagram-v2
  direction TB
  state "Starting: SERVFAIL, error 14" as Starting
  state "Fresh: responde, con AA" as Fresh
  state "Stale: última versión aplicada, con AA" as Stale
  state "Expired: SERVFAIL, error 24" as Expired
  [*] --> Starting
  Starting --> Stale: disco comprobado, fresco hace menos de W
  Starting --> Expired: disco comprobado, fresco hace más de W
  Fresh --> Stale: sin latido de un líder listo durante L
  Stale --> Expired: pasa W sin volver a Fresh
  Stale --> Fresh: lease, y aplicado lo anunciado
  Expired --> Fresh: lease, y aplicado lo anunciado
```


| Campo | |
|-------|-|
| **Responsabilidad** | Responder una consulta DNS a partir de la vista del nodo: los bytes de una consulta y la hora → los bytes de la respuesta, o ninguno |
| **Ubicación** | Cada nodo, en las goroutines del servidor DNS (A1), cada consulta por separado; lee la vista publicada y nunca el bucle |
| **Entradas → salidas** | La vista (las zonas, la hora hasta la cual el nodo está al día, las zonas halladas divergentes), la hora del reloj del nodo, los bytes de una consulta y si llegó por UDP → los bytes de la respuesta; nada para un datagrama más corto que una cabecera o que sea él mismo una respuesta. `Refused` construye, solo a partir de la cabecera, el REFUSED que A1 envía cuando su cola está llena |
| **Estado propio** | Ninguno: la vista y sus zonas son inmutables |
| **Dependencias** | C1, C2, la vista de C4 |
| **Protocolo** | DNS, RFC 1035 y 2181, con respuestas negativas como dice RFC 2308 (el SOA, con su TTL igual al menor entre el suyo y su MINIMUM), RFC 8020 (un nombre que tiene nombres por debajo existe), EDNS(0) de RFC 6891 (solo la versión 0; este servidor anuncia 1 232 octetos) y los errores extendidos de RFC 8914. Una respuesta cabe en 512 octetos por UDP, o en el tamaño que anunció el cliente hasta 1 232, y en 65 535 por TCP |
| **Cómo decide** | **Primero el régimen**, a la hora de la consulta: Starting es SERVFAIL; un nombre fuera de toda zona alojada es REFUSED; Expired (expirado), o una zona hallada divergente, es SERVFAIL; Fresh (fresco) y Stale (rancio) responden a partir de los datos. **Luego la zona alojada más cercana** responde con el conjunto de registros, NODATA o NXDOMAIN. Un CNAME se sigue a través de las zonas que aloja el nodo, como máximo 16 eslabones, y un ciclo es SERVFAIL; las direcciones de los destinos NS y MX que aloja el nodo van en la sección adicional. Una respuesta que no cabe pierde primero sus registros adicionales, luego conjuntos de registros enteros desde el final, y recibe TC. El error extendido (`node is starting`, `not authoritative for this name`, `zone data is not current`) se añade solo cuando la consulta traía un registro OPT |
| **Por qué** | Cada respuesta debe corresponder al régimen en que está el nodo en ese momento (C7), y más allá de W un nodo no debe responder a partir de sus datos (C8): el régimen es el contrato hecho visible a un cliente DNS. Una función pura de una vista inmutable permite que todos los trabajadores respondan a la vez sin cerrojo y que nunca muestren parte de un cambio (C3, versiones atómicas); también es lo que permitió comparar el resolvedor de Go con el de Python byte a byte. Recortar conjuntos de registros enteros mantiene correcta una respuesta truncada, y TC envía al cliente a TCP |
| **Fallo propio / de una dependencia** | Solo entrada mala: un mensaje que no se puede leer es FORMERR (NOTIMP para otro opcode); un segundo OPT o uno dañado es FORMERR y una versión mayor que 0 es BADVERS; una transferencia de zona o una clase distinta de IN es REFUSED. Nunca entra en pánico, sean cuales sean los bytes |
| **Evidencia** | 9 814 consultas generadas con semilla (limpias, con ruido, dañadas y bytes aleatorios) a siete zonas y siete vistas en cada régimen obtienen los mismos bytes en Go que en Python (`resolver-cases.jsonl.gz`); las 48 pruebas de `test_resolver.py` y los 31 vectores DNS de referencia, byte a byte; 4 mutaciones, cada una detectada por 29 a 295 casos; fuzzing, 2.6 millones de ejecuciones |

## C4 nodo (`internal/node`)

| Campo | |
|-------|-|
| **Responsabilidad** | El nodo como función de eventos a acciones: une Raft, la máquina de estados, el almacén y las tramas; acepta escrituras; calcula el régimen y publica la vista; comprueba los hashes de zona; toma instantáneas (snapshots) y escribe la pista |
| **Ubicación** | Cada nodo, solo en la goroutine del bucle |
| **Entradas → salidas** | Eventos: un tic, una trama, un lote de solicitudes administrativas, una lectura, una instantánea preparada → acciones: enviar una trama, responder, contestar una lectura, publicar una vista, preparar una instantánea, detenerse |
| **Estado propio** | El nodo Raft y la máquina de estados; las solicitudes que esperan su entrada (con un plazo); las zonas halladas divergentes; el cubo de fichas del límite de tasa de escritura; la última hora en que estuvo al día |
| **Dependencias** | C5, C6 (a través del puerto de almacenamiento), C7 operaciones, C8; el reloj, la aleatoriedad y el disco solo como argumentos y puertos |
| **Protocolo** | Las escrituras las acepta solo un líder que haya confirmado una entrada de su propio término. Una escritura busca primero su ID en la tabla y en las entradas aún no aplicadas, de modo que un reintento obtiene el resultado registrado; las solicitudes nuevas de un lote se añaden como una sola escritura del registro (log) y una trama por par. La respuesta espera a que se aplique la entrada |
| **Cómo decide** | **Al día hasta:** para un seguidor, el fin de su lease (arrendamiento), y solo mientras haya aplicado todo lo que el líder anunció; para el líder, el (mayoría − 1)-ésimo acuse más reciente más S. El régimen se deriva de ahí (Starting, Fresh, Stale, Expired). **Responde Unknown** cuando el nodo deja de ser líder o la entrada no se aplica en 5 s. **Instantánea** cada 1 000 entradas, conservando 1 000 anteriores en el registro. **Pista** como máximo cada segundo mientras está fresco y una vez cuando deja de estarlo. **Número de arranque** siempre posterior al último que recuerdan los archivos y posterior a la última hora de pared del proceso anterior |
| **Por qué** | Una función pura puede ser conducida por un simulador y por trazas grabadas, que es como se probó que el nodo Go es igual al de Python. El régimen se calcula a partir de lo que el propio nodo sabe, así que ningún otro componente tiene que decirle si puede responder |
| **Fallo propio / de una dependencia** | Un error de almacenamiento o una invariante rota detiene el nodo con el motivo (el entorno de ejecución sigue respondiendo su estado). Un líder que pierde su mayoría deja de estar fresco después de S y renuncia al papel después de Q. Una trama vieja (de un proceso anterior del emisor, o un latido repetido) se descarta o no extiende el lease |
| **Evidencia** | 31 045 eventos del simulador de nodos de Python (5 corridas con particiones, 13 cortes de energía, reintentos, lotes, lecturas, instantáneas) dan las mismas acciones en Go, incluidos los bytes de las tramas, y los mismos archivos; tres nodos Go en un proceso eligen líder, aceptan una escritura que sirven todos los nodos y sobreviven a la caída de su líder; 14 mutaciones detectadas |

## C5 Raft (`internal/raft`)

> **Cómo llegamos aquí.** La marca `ready` en los latidos vino de la primera corrida de caos, donde un líder reiniciado anunció una confirmación que no se había ganado ([7](0-story.md#7-la-primera-corrida-de-caos-un-líder-reiniciado-anunció-una-confirmación-que-no-se-había-ganado)); S y Q son dos temporizadores porque un solo temporizador que hacía ambos trabajos depuso a un líder pausado 300 ms en 6 corridas de 10 ([11](0-story.md#11-segunda-auditoría-un-temporizador-hacía-dos-trabajos)).

**Los papeles de un nodo en Raft.** Pre-Vote añade un paso antes de la elección: un nodo pregunta si lo votarían antes de subir el término, así que
un nodo que estuvo aislado no tumba al líder cuando vuelve.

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

> **Por qué Raft.** Nuestro caso: escrituras administrativas raras, consultas DNS constantes, reglas que cruzan registros (un CNAME va solo,
> `if_version`) y dos fallos a la vez.
>
> - **Hace falta consenso.** Una escritura condicional (`if_version`) es un compare-and-set, y eso no se puede construir sin consenso. Quedan fuera
>   LWW, los CRDT y los quórums sin líder al estilo Dynamo, que solo dan leer y escribir.
> - **Mayoría, no copias.** Con 2f+1 = 5 nodos, una escritura confirmada sobrevive a dos caídas. Un primario con copias asíncronas pierde lo
>   aceptado al promover una copia. La replicación en cadena necesita alguien que decida la cadena, y ese alguien ya necesita consenso.
> - **Su costo no nos toca.** Toda escritura pasa por el líder, pero las escrituras son raras. Las consultas no pasan por Raft: cada nodo responde
>   desde su copia, según su régimen.
> - **Raft y no VR o Multi-Paxos.** Resuelven lo mismo. Raft tiene publicado completo lo que necesitábamos (elección, instantáneas, Pre-Vote) y
>   separa la elección de la replicación, así que el simulador comprobó cada invariante por separado.
> - **Frente a CAP.** Las escrituras eligen consistencia: sin mayoría no se escribe. Las lecturas eligen disponibilidad con un retraso acotado:
>   Stale durante W, después SERVFAIL.
> - **Probado antes de comprometernos.** 2000 corridas del prototipo con semilla, con particiones, caídas y deriva de reloj, sin romper un
>   invariante ([ADR 0001](../adr/0001-replication-and-failure-model.md) §8).

| Campo | |
|-------|-|
| **Responsabilidad** | Acordar un único orden de entradas entre los nodos: elecciones, replicación del registro, confirmación, compactación e instantáneas enviadas por fragmentos, el lease de un seguidor |
| **Ubicación** | Cada nodo, dentro del núcleo del nodo, en el bucle |
| **Entradas → salidas** | Un tic, un mensaje de un par, entradas a proponer → mensajes a enviar, entradas confirmadas (entregadas en orden a la máquina de estados), escrituras al puerto de almacenamiento |
| **Estado propio** | Persistente: el término, el voto y el registro (a través del puerto de almacenamiento). En memoria: el papel, el índice de confirmación, los índices de cada seguidor, el lease y la hora del último acuse de cada par |
| **Dependencias** | El puerto de almacenamiento (duradero cuando una llamada retorna), una fuente de plazos de elección aleatorios, las instantáneas del nodo |
| **Protocolo** | Raft con Pre-Vote: PreVote, RequestVote, AppendEntries (entradas o latido, con la confirmación y si el líder está listo), InstallSnapshot en fragmentos de 256 KiB con un SHA-256, y sus respuestas. Un líder nuevo añade un no-op y queda listo cuando lo confirma |
| **Cómo decide** | Una elección tras 1 a 2 s sin líder, solo si una mayoría votaría (Pre-Vote). Un voto se escribe en disco antes de enviarse. Una entrada se confirma cuando una mayoría la tiene y es del término actual. El lease de un seguidor dura L desde la llegada de un latido de un líder listo; un líder está al día mientras una mayoría lo haya reconocido dentro de S, y renuncia después de Q. Un seguidor que necesita una entrada compactada recibe la instantánea, reenviada desde donde se detuvo, con una espera que se duplica tras un rechazo |
| **Por qué** | La seguridad de Raft se puede probar caso por caso, y su quórum de mayoría sigue funcionando con cualquier minoría caída. Pre-Vote impide que un nodo que estuvo aislado aumente el término cuando regresa. Los temporizadores S + L < E_min hacen que un lease termine antes de que se pueda elegir otro líder (DS-02 sección 3) |
| **Fallo propio / de una dependencia** | Una llamada de almacenamiento que falla detiene el nodo para siempre, con el error, antes de que salga cualquier mensaje que dependa de ella. Los mensajes perdidos, repetidos, tardíos y desordenados forman parte del protocolo |
| **Evidencia** | 86 148 llamadas sobre 66 nodos en 10 corridas de caos del simulador de Python dan los mismos sorteos, escrituras, entradas, mensajes y estado en Go; las comprobaciones del simulador (seguridad de la elección, completitud del líder, seguridad de la máquina de estados, lease, coincidencia de registros) se cumplen sobre 20 semillas en CI y 300 ejecutadas a mano (`P18_SEEDS=300`); el verificador detecta un disco que miente y un lease roto |

## C5 estado replicado (`internal/state`)

> **Cómo llegamos aquí.** La tabla de deduplicación guarda las últimas 100 000 operaciones por orden del registro, sin reloj, después de que el reloj de un líder adelantado un día hizo que un reintento se aplicara dos veces ([10](0-story.md#10-primera-auditoría-ningún-invariante-roto-seis-maneras-de-detener-un-nodo)); el límite de escritura la protege ([12](0-story.md#12-ir-más-rápido-rompió-una-garantía-de-seguridad)).

| Campo | |
|-------|-|
| **Responsabilidad** | Aplicar las entradas confirmadas a las zonas, de forma determinista; mantener la tabla de deduplicación; codificar y decodificar todo el estado como una instantánea |
| **Ubicación** | Cada nodo, en el bucle |
| **Entradas → salidas** | Una entrada en el índice siguiente → un resultado (applied, no_change, un código de rechazo, o el resultado registrado de un duplicado); el estado → el cuerpo de su instantánea, JSON canónico idéntico en todos los nodos en un mismo índice |
| **Estado propio** | Las zonas (como máximo 64) y la tabla de los últimos 100 000 IDs de operación, ordenados por índice del registro |
| **Dependencias** | C1, C2, C7 operaciones, JSON canónico |
| **Protocolo** | Una entrada lleva el ID de operación, el principal, la hora y la operación normalizada. La versión de una zona es el índice de su último cambio, y el serial del SOA es ese índice módulo 2^32 |
| **Cómo decide** | Aplicar no usa nada más que la entrada y el estado. Un lote cambia la zona una vez o se rechaza entero. Un ID visto con el mismo principal y contenido devuelve su primer resultado; con otro contenido, `id_reused`. Un defecto durante la aplicación se convierte en `internal_error`, igual en todos los nodos, así que una entrada no puede detener el grupo |
| **Por qué** | El determinismo es lo que hace que "cada nodo aplica las mismas entradas" signifique "cada nodo tiene las mismas zonas". Olvidar IDs por orden del registro y no por un reloj significa que todos los nodos olvidan los mismos |
| **Fallo propio / de una dependencia** | Una entrada fuera de orden es un defecto de quien llama y detiene el nodo. Una entrada o instantánea dañada se rechaza como un valor: una entrada malformada se rechaza igual en todos los nodos; una instantánea se comprueba completa (forma, reglas, seriales, hash de cada zona) antes de que reemplace nada |
| **Evidencia** | 40 corridas de la máquina de estados (el resultado y cada hash de zona después de cada entrada, los bytes de la instantánea al final) y 548 instantáneas, la mayoría dañadas, son iguales a las de Python; el tope de la tabla, la comprobación del principal y el serial módulo 2^32 se mutaron y se detectaron |

## C6 almacén (`internal/store`)

| Campo | |
|-------|-|
| **Responsabilidad** | Los archivos del nodo: el estado duro, el registro en segmentos, las instantáneas, la pista y `meta`; y la recuperación al arrancar (DS-03 sección 6) |
| **Ubicación** | Cada nodo, en el bucle, escribiendo a través del puerto `FileStore` |
| **Entradas → salidas** | Las escrituras de Raft (término y voto; reemplazar el registro desde un índice) → registros en disco, duraderos cuando la llamada retorna; al arrancar, los archivos → el término, el voto y el registro restaurados, la instantánea buena más reciente, la pista y las reparaciones hechas |
| **Estado propio** | Los archivos bajo `<data>/store` |
| **Dependencias** | El puerto `FileStore` (A5 sobre un disco real, uno en memoria en las pruebas) |
| **Protocolo** | Un registro es una longitud de 4 bytes, un CRC-32 sobre la longitud y la carga útil, y la carga útil. Una instantánea es `P18SNAP1`, una longitud, el cuerpo y su SHA-256. Segmentos de 8 MiB nombrados por su primer índice; se conservan las dos instantáneas más recientes |
| **Cómo decide** | Un segmento se vuelca antes de escribir el siguiente, y los segmentos se eliminan desde el último hacia atrás, de modo que una caída a mitad de una llamada nunca deja un hueco. Al arrancar **toda comprobación va antes de cualquier reparación**: una cola rota del último segmento se corta, un `.tmp` dejado por una caída se borra; un daño en el medio, un registro que termina antes de la pista de confirmación, o una instantánea que no se puede reconstruir detiene el nodo |
| **Por qué** | Un nodo nunca debe votar ni responder a partir de archivos en los que no puede confiar (C11), y un operador necesita los archivos exactamente como estaban para ver qué pasó |
| **Fallo propio / de una dependencia** | Una escritura que falla se devuelve a Raft, que detiene el nodo. Una caída en cualquier punto deja archivos que la recuperación o bien repara (una cola rota) o bien rechaza |
| **Evidencia** | 40 corridas del almacén de Python con cortes de energía, archivos dañados y los archivos de otro nodo dan los mismos resultados en Go y **los mismos bytes en cada archivo** después de cada paso; 2 400 copias dañadas se leen de la misma manera; nada que una llamada haya devuelto se pierde en una caída, sobre 20 semillas de 150 pasos |

## C7 operaciones (`internal/ops`)

| Campo | |
|-------|-|
| **Responsabilidad** | Las operaciones administrativas como valores tipados y normalizados: crear y borrar una zona, poner y borrar un conjunto de registros, un lote de hasta 100 |
| **Ubicación** | Cada nodo: el punto de acceso de administración las construye, la máquina de estados las aplica |
| **Entradas → salidas** | JSON → una operación o el motivo por el que está malformada (rechazada antes de añadirse); una operación → sus bytes canónicos y su resumen SHA-256 |
| **Estado propio** | Ninguno |
| **Dependencias** | C1, C2, JSON canónico |
| **Protocolo** | Los valores se deduplican y se ordenan por sus bytes canónicos, el serial del SOA enviado por el cliente se pone en 0, el rdata viaja como hexadecimal en minúsculas |
| **Cómo decide** | Dos solicitudes que significan lo mismo dan los mismos bytes, así que un reintento se reconoce por su resumen. Lo que depende del estado de una zona se deja a la máquina de estados, donde es igual en todos los nodos |
| **Por qué** | Normalizar una sola vez, en el borde, es lo que hace exacta la deduplicación de C4 y C5 |
| **Fallo propio / de una dependencia** | Solo entrada mala, rechazada con el motivo |
| **Evidencia** | 3 000 operaciones, la mayoría dañadas, se normalizan a los mismos bytes y resumen que en Python o se rechazan con el mismo texto |

## C7 núcleo de administración (`internal/admin`)

| Campo | |
|-------|-|
| **Responsabilidad** | La interfaz administrativa como valores: cuerpos de solicitud a operaciones y resultados a respuestas; solicitudes firmadas, el archivo de claves y sus permisos, el límite de autenticaciones fallidas; el registro de auditoría y su cadena; el formato HTTP/1.0 en el cable |
| **Ubicación** | Cada nodo, en las goroutines del punto de acceso administrativo (A4); el archivo de claves se lee cuando arranca el nodo |
| **Entradas → salidas** | Un cuerpo de solicitud → una operación (C7 operaciones) o el motivo por el que está malformado; un resultado del nodo → el estado y el cuerpo de DS-03 7.1; una zona → su JSON para `GET /v1/zones/{zone}`. Una solicitud (método, destino, tres cabeceras, cuerpo), las claves y la hora → la identidad y la clave, o `too_large`, `unauthenticated`, `bad_time`; una identidad, una zona y un permiso → permitido o no. Los campos de una solicitud y su respuesta → su línea de auditoría, encadenada a la línea anterior. Los bytes de una cabecera HTTP → la cabecera, o el estado que la rechaza |
| **Estado propio** | Ninguno propio salvo los fallos por dirección (`FailureLimit`, como máximo 4 096 direcciones), un valor que el punto de acceso guarda y al que le da la hora |
| **Dependencias** | C1, C7 operaciones, JSON canónico |
| **Protocolo** | DS-03 8. Una solicitud lleva `X-P18-Key`, `X-P18-Time` y `X-P18-Signature`: un HMAC-SHA256 con la clave sobre cinco líneas (método, ruta y consulta, hora, ID de la clave, SHA-256 del cuerpo). La respuesta lleva `X-P18-Response-Signature`, un HMAC sobre la firma de la solicitud, el estado y el hash de la respuesta. El archivo de claves, `admin-keys.json`, lista identidades, cada una con claves de 32 bytes aleatorios y permisos (`read`, `write`, `zone_admin`) sobre una zona o sobre `*`. Una línea de auditoría es JSON canónico con su `seq` y su `prev`, el SHA-256 de la línea anterior. El formato en el cable es HTTP/1.0 (se acepta 1.1), una solicitud por conexión, una cabecera de como máximo 16 KiB y 64 campos, un cuerpo de como máximo 256 KiB |
| **Cómo decide** | Una solicitud se comprueba en el orden de DS-03 8.2: el tamaño del cuerpo, un ID de clave conocido, la firma (comparada en tiempo constante), luego la hora, que debe estar a menos de 300 s del reloj del nodo. 20 fallos en un minuto desde una dirección la bloquean por un minuto, con respuesta `rate_limited` sin comprobar la firma. Un permiso sobre una zona cubre solo esa zona. El archivo de claves se rechaza entero en su primer defecto, indicando su lugar; un ID de clave o un secreto que aparece dos veces es un defecto. Una cabecera con un campo repetido, un salto de línea suelto, una línea continuada o `Transfer-Encoding` se rechaza con el estado que dice por qué (400, 414, 417, 431, 501, 505) |
| **Por qué** | Un MAC por solicitud no necesita certificados. Cada campo firmado tiene una sola forma y ninguno puede contener un salto de línea, así que dos solicitudes distintas nunca firman el mismo texto; la respuesta se firma para una solicitud, así que una respuesta vieja no puede pasar por una nueva. Un campo de cabecera repetido se rechaza en lugar de elegir uno de sus valores, porque la firma cubre algunos campos y dos valores serían una ambigüedad explotable. Una copia reproducida dentro de la ventana lleva el mismo ID de operación, que tiene un solo efecto (C4). Un archivo de claves rechazado entero significa que un error de tecleo nunca deja a un nodo con permisos que nadie quiso dar |
| **Fallo propio / de una dependencia** | Solo entrada mala, rechazada como un valor con las palabras del núcleo de Python. La cadena de auditoría muestra una línea cambiada, eliminada o insertada en la línea que la sigue; no está firmada, así que muestra un cambio casual y no uno hecho por alguien que controla el nodo, y no puede mostrar un cambio en la última línea ni líneas cortadas del final |
| **Evidencia** | 18 931 casos del núcleo de Python (cuerpos de solicitud, archivos de claves, solicitudes firmadas, cabeceras HTTP, registros y archivos de auditoría, zonas; la mayoría dañados a propósito) dan los mismos resultados en Go, incluidos los textos de error (`admin-cases.jsonl.gz`); las pruebas de `test_admin.py`, `test_auth.py`, `test_audit.py` y `test_httpwire.py`; los 3 vectores de firma de referencia, comprobados también con `openssl`; 16 mutaciones detectadas; fuzzing del analizador de cabeceras y de la cadena de auditoría |

## C8 tramas entre nodos (`internal/msg`, `internal/canonical`)

| Campo | |
|-------|-|
| **Responsabilidad** | El protocolo entre nodos: los ocho tipos de mensaje de Raft como tramas; JSON canónico |
| **Ubicación** | Cada nodo: se construyen y se leen en el bucle |
| **Entradas → salidas** | Un mensaje → una trama; una trama → el mensaje y quién lo envió, o por qué se descarta (`bad_magic`, `bad_mac`, `wrong_cluster`, `malformed`, ...) |
| **Estado propio** | El número de secuencia del emisor; para cada par, el número de arranque y la secuencia más recientes vistos |
| **Dependencias** | La máquina de estados, para comprobar que una operación dentro de una entrada se puede leer |
| **Protocolo** | Una cabecera de 12 bytes (`P18N`, versión, tipo, banderas, longitud), un cuerpo JSON canónico con el grupo, el emisor, su número de arranque y una secuencia, y un HMAC-SHA256 de todo lo anterior con la clave del clúster. JSON canónico: claves ordenadas por punto de código, solo enteros, una única codificación exacta por valor |
| **Cómo decide** | Una trama de otro grupo, con un MAC incorrecto, o que no está en forma canónica se descarta. Una trama de un proceso anterior de un par (un número de arranque menor) se descarta; un latido repetido o tardío se procesa pero no extiende el lease. Un emisor no puede construir una trama que el receptor descartaría |
| **Por qué** | Una única codificación exacta hace que el MAC y los hashes estén bien definidos y permite comparar dos implementaciones byte a byte. El número de arranque permite que un nodo ignore la vida anterior de un par después de un reinicio |
| **Fallo propio / de una dependencia** | Las tramas malas se descartan y se cuentan, nunca se lanzan como error; el protocolo de arriba tolera la pérdida |
| **Evidencia** | 40 000 tramas dañadas obtienen el mismo veredicto y código en Go que en Python; las 11 tramas de referencia hacen el viaje de ida y vuelta; 5 000 valores aleatorios se recodifican byte a byte; fuzzing |

---

## A1 servidor DNS (`internal/dnsserver`)

| Campo | |
|-------|-|
| **Responsabilidad** | Servir DNS por UDP y TCP: leer consultas, hacer que el resolvedor las responda, enviar las respuestas y mantenerse en pie bajo cualquier carga |
| **Ubicación** | Cada nodo: un lector UDP, un conjunto de trabajadores (uno por CPU), un aceptador TCP y una goroutine por conexión TCP. No comparte nada con el bucle salvo la vista publicada |
| **Entradas → salidas** | Datagramas y mensajes TCP → las respuestas de C3, enviadas desde la dirección a la que se envió la consulta; contadores para `/v1/metrics` (`Stats()`: respuestas por RCODE y con AA, datagramas y conexiones rechazados, errores) |
| **Estado propio** | Los sockets, la cola de datagramas (1 024), las conexiones TCP y su número por dirección, los contadores |
| **Dependencias** | C3; la vista que publica el entorno de ejecución (A8) y el reloj del nodo, leídos en cada consulta |
| **Protocolo** | DNS por UDP, y por TCP con una longitud de dos octetos antes de cada mensaje y varios mensajes en una conexión (RFC 1035 4.2). En un socket ligado a todas las direcciones, el origen de una respuesta se fija a partir de la información de paquete de su consulta (`IP_PKTINFO`, `IPV6_RECVPKTINFO`; R3.11), solo con la biblioteca estándar |
| **Cómo decide** | **Una cola de datagramas llena** se responde REFUSED de inmediato por el lector, solo a partir de la cabecera, y el lector sigue. **TCP** acepta 150 conexiones, 16 por dirección (por /64 en IPv6), y cierra las demás de inmediato; una conexión que no envía nada en 2 s, queda inactiva 10 s, o tarda más que eso en un mensaje se cierra. **Cada consulta** toma la vista y la hora cuando un trabajador la recoge, así que se responde en el régimen en que está el nodo en ese momento. Un nodo pausado por una prueba no responde nada |
| **Por qué** | Una inundación debe costarle al que inunda, no a los demás clientes: rechazar de inmediato mantiene acotados el lector y la memoria (C12, R3.12), y un cliente TCP lento ocupa solo su propia conexión, nunca UDP. Los trabajadores corren de verdad en paralelo (en Python se turnaban en el cerrojo del intérprete), así que hay uno por CPU. Un resolvedor ignora una respuesta que viene de una dirección distinta de la que consultó, que es lo que el núcleo del sistema operativo puede elegir en un host con varias direcciones: de ahí la información de paquete |
| **Fallo propio / de una dependencia** | Nada termina el servicio. Un pánico al responder se cuenta y se responde SERVFAIL, para que el cliente no espere en vano; una aceptación o una recepción que falla (sin descriptores libres) se cuenta y se intenta de nuevo tras una espera que se duplica de 50 ms a 1 s; cada fallo va a los eventos de error del nodo (A6) |
| **Evidencia** | Las pruebas de `test_frontend.py` y las pruebas de conformidad DNS-32 a DNS-35 y DNS-41, sobre sockets reales; el servidor Go y el de Python, sirviendo la misma zona, dan los mismos bytes a 221 consultas por UDP y por TCP; `dig` contra el binario; sin la información de paquete fallan 4 pruebas; el detector de carreras, 12 corridas seguidas con 1, 2 y 4 CPUs |

## A4 punto de acceso administrativo (`internal/adminhttp`)

> **Cómo llegamos aquí.** Un servidor propio, no `net/http`, después de que un servidor estándar dejó sin tiempo al bucle ([15](0-story.md#15-nuestro-propio-servidor-http)); solo los registros de las escrituras esperan un fsync, después de descubrir que cada solicitud rechazada costaba uno ([19](0-story.md#19-cada-solicitud-rechazada-costaba-un-fsync)).

| Campo | |
|-------|-|
| **Responsabilidad** | Servir la interfaz administrativa por HTTP/1.0: comprobar cada solicitud, entregar escrituras y lecturas al nodo, responder y mantener el archivo de auditoría; construir el documento de métricas |
| **Ubicación** | Cada nodo: un aceptador, una goroutine por conexión hasta que llega su cabecera, y un conjunto de 8 trabajadores. Llega al bucle solo a través del entorno de ejecución (A8) |
| **Entradas → salidas** | `GET /v1/status`, `/v1/metrics`, `/v1/zones`, `/v1/zones/{zone}`, `/v1/ops/{id}` y `POST /v1/ops` → respuestas JSON con los estados de DS-03 7.1, firmadas cuando la solicitud lo estaba; una línea de `audit.log` por solicitud; contadores (`Stats()`) |
| **Estado propio** | La cola de conexiones (32) y los trabajadores; las conexiones que esperan su cabecera (como máximo 256, 32 por dirección); los fallos por dirección (C7); los últimos 8 cuerpos de zona, por zona, versión, hash y régimen; el archivo de auditoría, su próximo `seq` y el hash de su última línea |
| **Dependencias** | C7 núcleo de administración y operaciones; el entorno de ejecución a través de `Admin(op, id, principal, timeout)`, `Read(what, zone, id, timeout)`, `Stats()` y `StoppedReason()`; A5 para el archivo de auditoría |
| **Protocolo** | El subconjunto de HTTP/1.0 y las firmas de C7, una solicitud por conexión. Una escritura se responde con su resultado: aceptada, rechazada, denegada (`not_leader` con el ID del líder, `no_leader`, `not_ready`, `rate_limited`) o desconocida, que el cliente resuelve leyendo `/v1/ops/{id}`. 429 y 503 llevan `Retry-After: 1`. Los cuerpos se escriben como los escribe `json.dumps` de Python, así que ellos y sus firmas son los del nodo Python, byte a byte |
| **Cómo decide** | **En orden:** una dirección bloqueada por sus fallos recibe 429 antes de que se lea su cuerpo; el cuerpo debe declarar su longitud y caber en 256 KiB; lo que necesita solo la cabecera (los tres campos de firma, su forma, una clave conocida) se comprueba antes de leer el cuerpo, así que un cliente que no sabe firmar no puede retener a un trabajador con un cuerpo lento; luego vienen la firma sobre el cuerpo y la hora, el permiso sobre la zona, y solo entonces el nodo. **Una lectura que el nodo no puede responder** en 5 s es 503 `the node did not answer`, nunca 404. **Un nodo detenido** sigue respondiendo su estado, con el motivo, y rechaza zonas y operaciones como `not_ready`. **El registro de auditoría** de una escritura que el nodo aceptó (aceptada, rechazada o desconocida) se vuelca antes de que salga la respuesta; el de una lectura o un rechazo, que no cambiaron nada, con el siguiente volcado, como máximo un segundo después, así que una inundación de rechazos no es una inundación de fsyncs en el disco del registro. Una solicitud que el servidor rechaza antes de cualquier manejador (una cabecera mala, demasiado larga o tardía, una conexión rechazada), y una solicitud desde una dirección bloqueada, también se registran, como máximo 20 registros por segundo, y el siguiente dice cuántos se omitieron. **El archivo de auditoría está acotado:** un registro que lo llevaría más allá de 64 MiB inicia un archivo nuevo, `audit.log.<seq>`, y la cadena continúa a través de los archivos; se conservan como máximo 8, se elimina el más antiguo, y `audit_check` comprueba los archivos de un nodo como una sola cadena y dice desde qué `seq` empiezan los registros conservados. **Sobrecarga:** una conexión que encuentra la cola llena, o 256 conexiones esperando sus cabeceras, o 32 desde su propia dirección, recibe 429 `rate_limited` de inmediato; una cabecera que no ha llegado 5 s después de la conexión recibe 408 |
| **Por qué** | Un 404 sobre una operación dice "nunca aceptada", y un cliente que lo lee puede enviar el cambio de nuevo con otro ID: solo un nodo que respondió puede decir "no encontrada" (C4). Ninguna respuesta sale sin su registro, así que cada solicitud respondida está en el archivo; una caída entre ambos deja una línea rota, cortada en el siguiente arranque, de una solicitud que nunca se respondió. Los rechazos se registran porque son el aspecto que tiene un ataque, pero una inundación de ellos no debe convertirse en una inundación de escrituras en disco. Los trabajadores acotados y un 429 explícito convierten la sobrecarga en una respuesta (C12), y un 429 que da el servidor no se cuenta como fallo del cliente |
| **Fallo propio / de una dependencia** | Un pánico en un manejador se responde 500 con el tipo del fallo, se registra y se reporta (A6). Un registro que no se puede escribir convierte la respuesta en 500, y si el archivo no se puede devolver a su último registro completo, toda solicitud posterior recibe 500, ya que ninguna respuesta puede salir sin su registro. Una cabecera que llega lentamente ocupa uno de los 256 lugares durante como máximo 5 s y nunca un trabajador; un cuerpo que se detiene durante 10 s libera a su trabajador. Tras una respuesta temprana el servidor espera un poco antes de cerrar, para que el cliente lea la respuesta y no un reinicio de la conexión |
| **Evidencia** | 109 pruebas sobre sockets reales, de `test_httpserve.py`, `test_httpserve_hardening.py`, `test_audit_log.py`, `test_admin_http.py`, `test_admin_auth_http.py` (SEC-01 a SEC-08), `test_admin_rate_limit.py` (SEC-09) y `test_admin_zone_cache.py`; 5 396 solicitudes enviadas en orden a 1 380 puntos de acceso delante de un nodo guionizado obtienen el mismo estado, cabeceras, cuerpo, llamadas al nodo y líneas de auditoría que en Python, byte a byte (`endpoint-cases.jsonl.gz`); 43 de 44 mutaciones detectadas (la otra no puede cambiar ninguna respuesta); fuzzing, 4.3 millones de solicitudes: nunca un 500, siempre un registro de auditoría |

## A5 disco (`internal/fsstore`)

| Campo | |
|-------|-|
| **Responsabilidad** | El puerto `FileStore` sobre un directorio real: leer, añadir, volcar, reemplazar, listar, eliminar, truncar |
| **Ubicación** | Cada nodo, usado por el almacén en el bucle (y por el archivo de auditoría del punto de acceso de administración) |
| **Entradas → salidas** | Las llamadas del puerto → los archivos, duraderos cuando `Flush` o `Replace` retornan |
| **Estado propio** | Hasta 8 descriptores abiertos para añadir, y qué archivos ya han tenido sus directorios sincronizados |
| **Dependencias** | El sistema operativo y su disco |
| **Protocolo** | DS-03 6.3: el descriptor que escribió un archivo es el que lo sincroniza; el primer volcado de un archivo sincroniza también su directorio y cada directorio hasta la raíz; `Replace` escribe `<path>.tmp`, lo sincroniza, lo renombra y sincroniza el directorio; `Remove` sincroniza el directorio |
| **Cómo decide** | Cuando hay más de 8 archivos abiertos, el usado hace más tiempo se sincroniza y luego se cierra, de modo que un error en él todavía se oye |
| **Por qué** | En Linux un error de escritura diferida se reporta una sola vez, a un descriptor abierto en ese momento: una sincronización en un descriptor nuevo diría que todo está bien para datos que nunca llegaron al disco. Un renombrado sin sincronizar el directorio puede deshacerse con un corte de energía |
| **Fallo propio / de una dependencia** | Cualquier fallo del disco se devuelve y nunca se reintenta (tras un fsync fallido el contenido es desconocido); el almacén entonces detiene el nodo |
| **Evidencia** | El contrato del puerto se cumple sobre el disco y en memoria; se prueban el orden de las sincronizaciones, el tope de descriptores y su desalojo, y 6 goroutines escribiendo 24 archivos, con el detector de carreras; un almacén escrito por un proceso lo recupera el siguiente |

## A6 eventos y errores (`internal/obs`)

| Campo | |
|-------|-|
| **Responsabilidad** | Los eventos de un nodo como líneas JSON, hacia `<data>/events.jsonl` y hacia la salida estándar; los eventos de error de cada goroutine que capturó un fallo |
| **Ubicación** | Cada nodo; se llama desde cada goroutine |
| **Entradas → salidas** | Un registro (como mínimo `event` y `node`) → una línea con su hora; un fallo y dónde se capturó → un evento `error` |
| **Estado propio** | El archivo abierto y su tamaño; los conteos de eventos escritos y perdidos |
| **Dependencias** | El disco |
| **Protocolo** | Un objeto JSON por línea, con las claves en orden; el juez de escenarios los lee, y una operación se sigue a través de los nodos por su ID |
| **Cómo decide** | El archivo se rota a `.1` antes de pasar de 64 MiB; como máximo 20 eventos de error por segundo, y el siguiente dice cuántos se omitieron |
| **Por qué** | Los eventos son la evidencia de una corrida, pero escribirlos nunca debe ser la razón de que un nodo falle o se ralentice hasta detenerse |
| **Fallo propio / de una dependencia** | Nunca falla: un evento que no se puede escribir se cuenta y se pierde |
| **Evidencia** | Las pruebas de `test_jsonl_sink.py` y `test_error_hook.py`, portadas |

## A7 proceso del nodo (`cmd/p18-node`) y A10 configuración (`internal/config`)

| Campo | |
|-------|-|
| **Responsabilidad** | Un nodo como un proceso del sistema operativo: leer la línea de comandos y las claves, recuperarse, abrir los puertos, correr hasta que se le ordene parar |
| **Ubicación** | Un proceso por nodo, uno por contenedor |
| **Entradas → salidas** | Las banderas de `server.py` (`--id`, `--peer ID=HOST:PORT`, `--bootstrap`, `--data`, `--cluster-key-file`, puertos, temporizadores) → un nodo en marcha, una línea `ready` en la salida estándar, y un estado de salida |
| **Estado propio** | Ninguno más allá de los componentes que arranca |
| **Dependencias** | Todos los adaptadores; los archivos bajo `--data` |
| **Protocolo** | [node-process.md](../architecture/node-process.md): la línea de listo `{"admin": ..., "dns": [...], "event": "ready", "node": ..., "peers": ...}`; sale con 0 ante SIGTERM o SIGINT, con 1 cuando no se puede confiar en sus archivos o el nodo se detuvo por sí mismo, con 2 ante un argumento malo, una clave ilegible o un puerto que no se puede abrir |
| **Cómo decide** | Un archivo de claves que otros pueden leer se rechaza. Los temporizadores que violan S + L < E_min o S ≤ Q < E_min se rechazan. Un nodo que se detiene por sí mismo mantiene el proceso en pie, para que su estado siga diciendo por qué |
| **Por qué** | La misma interfaz que el nodo Python permite que el mismo arnés y el mismo despliegue conduzcan a cualquiera de los dos; el grupo es la configuración (A10), así que no hay nada que descubrir |
| **Fallo propio / de una dependencia** | Una caída es una caída: el siguiente proceso sobre el mismo `--data` se recupera a partir de los archivos, y nunca se le vuelve a dar `--bootstrap` |
| **Evidencia** | Procesos reales: la línea de listo tal como la lee el arnés; los estados 0, 1 y 2; tres procesos eligen un líder y otro después de matar al líder; el arnés en vivo conduce cinco de ellos (`tests/test_go_live.py`) |

## A8 entorno de ejecución (`internal/runtime`)

> **Cómo llegamos aquí.** La regla de que una trama se maneja con la hora en que llegó, antes del tic, se encontró ausente tres veces: en Ray, en el `select` de Go y en una cola acumulada de más de 64 tramas ([8](0-story.md#8-un-nodo-en-pausa-despertó-y-afirmó-estar-al-día-la-primera-vez), [18](0-story.md#18-go-como-traducción-comprobada-contra-python), [22](0-story.md#22-un-nodo-en-pausa-afirmó-estar-al-día-la-tercera-vez-y-un-juez-que-se-equivocaba-con-los-relojes)).

| Campo | |
|-------|-|
| **Responsabilidad** | Ejecutar el núcleo del nodo: darle eventos, llevar a cabo sus acciones y mantener acotada cada cola. Construir, arrancar y detener el servidor DNS (A1) y el punto de acceso administrativo (A4), y abrir el archivo de auditoría en el disco propio del nodo |
| **Ubicación** | Cada nodo: una goroutine del bucle, una goroutine emisora por par, y una goroutine que codifica instantáneas cuando hay alguna |
| **Entradas → salidas** | Tramas del transporte, solicitudes del punto de acceso de administración, el reloj → llamadas al núcleo; sus acciones → tramas al transporte, respuestas a quienes esperan, la vista para el servidor DNS, instantáneas escritas por el bucle |
| **Estado propio** | El buzón de entrada (1 024 tramas), la cola administrativa (256), una cola de 64 tramas por par, la vista publicada, quienes esperan una respuesta |
| **Dependencias** | C4, A9, A5 y el almacén, A1, A4 (que llama de vuelta a `Admin`, `Read`, `Stats` y `StoppedReason`: `*Runtime` es el `adminhttp.Node` que necesita, y `adminhttp` no importa el entorno de ejecución) |
| **Protocolo** | En cada vuelta: cada trama que llegó antes de la vuelta (normalmente como máximo 64; pasado eso solo las tramas más viejas que el tic, de modo que una cola acumulada tras una pausa nunca se maneja con la hora del tic, SC-11c), luego hasta 32 solicitudes (las escrituras entre ellas como un solo lote), luego un tic cada 10 ms. Una trama lleva la hora en que llegó, y el reloj del núcleo nunca retrocede |
| **Cómo decide** | Un buzón lleno descarta la trama más nueva; una cola administrativa llena responde `rate_limited` de inmediato; un AppendEntries más nuevo reemplaza a uno que todavía espera para el mismo par; una lectura que el nodo no puede aceptar es "sin respuesta", nunca "no encontrada" |
| **Por qué** | Un solo dueño significa que el núcleo no necesita cerrojo. Las colas acotadas convierten la sobrecarga en una respuesta explícita (C12) en lugar de crecimiento de memoria. Una goroutine por par impide que un par muerto retenga a los demás o al bucle |
| **Fallo propio / de una dependencia** | Un pánico en el bucle detiene el nodo con el motivo y responde a todos los que esperan; un transporte que entra en pánico cuesta una trama, no su emisor; una parada responde a todos de inmediato |
| **Evidencia** | Tres entornos de ejecución sobre TCP, discos y sockets DNS reales: un cambio aceptado por el líder lo responde por UDP cada nodo; el mismo cambio enviado con POST por HTTP al punto de acceso del líder lo responde por DNS cada nodo, su reintento es un duplicado, un seguidor responde 421 con el líder, y el `audit.log` del líder contiene los registros; el grupo sigue cuando su líder se detiene y el nodo se pone al día desde su directorio; cada regla de colas probada, con el detector de carreras. Cuatro mutaciones del cableado del punto de acceso (sin arranque, sin parada, sin archivo de auditoría, sin estadísticas) hacen fallar cada una una prueba |

## A9 transporte entre nodos (`internal/transport`)

> **Cómo llegamos aquí.** Una conexión inactiva se comprueba antes de cada escritura porque el núcleo del sistema operativo acepta la primera escritura en una conexión que el par ha cerrado, y esa trama perdida costó una segunda ronda de elección ([14](0-story.md#14-nuestras-propias-tramas-sobre-tcp-y-el-bug-que-ray-había-ocultado)).

| Campo | |
|-------|-|
| **Responsabilidad** | Mover tramas entre nodos por TCP |
| **Ubicación** | Cada nodo: un emisor usado por las goroutines de cada par; un servidor con un aceptador y una goroutine por conexión |
| **Entradas → salidas** | `Send(peer, frame)` → bytes en una conexión; bytes en una conexión → `Deliver(frame)` hacia el buzón del entorno de ejecución |
| **Estado propio** | Una conexión por par y la hora del último intento de conexión fallido |
| **Dependencias** | La red |
| **Protocolo** | Una longitud de 4 bytes big-endian, luego la trama. Nunca se envía nada de vuelta por una conexión |
| **Cómo decide** | Antes de una escritura, una conexión inactiva que se puede leer fue cerrada por el par, así que se abre una nueva; una escritura que falla se envía una vez más por una conexión nueva; un par caído cuesta como máximo 0.5 s de conexión y un intento cada 0.25 s; una longitud de 0 o por encima del límite, un mensaje detenido a la mitad durante 10 s, y las conexiones por encima de 64 se cierran |
| **Por qué** | Sin la primera regla, la primera trama después de que un par se reiniciaba iba a una conexión muerta y se perdía; esa trama suele ser un voto, y una elección esperaba un plazo completo. `Send` nunca falla, porque una red nunca promete la entrega y Raft reenvía |
| **Fallo propio / de una dependencia** | Las tramas perdidas y descartadas se cuentan; un receptor que entra en pánico conserva la conexión; una aceptación que falla se reintenta tras una espera que se duplica hasta un segundo |
| **Evidencia** | La primera trama después de que un par se reinicia llega, cinco reinicios seguidos; 1 600 tramas de 8 emisores llegan todas; cada regla se quitó por turno y una prueba falló |

---

## A13 cliente de administración (`p18.adapters.admin_client`)

| Campo | |
|-------|-|
| **Responsabilidad** | Permitir que una persona administre el grupo: firmar cada solicitud, no creer ninguna respuesta antes de comprobar su firma, y encontrar el nodo que puede aceptar la solicitud, de modo que una escritura salga adelante cuando el nodo al que se envió, o el líder, ha fallado |
| **Ubicación** | Fuera del grupo: un comando que el administrador ejecuta en cualquier máquina que alcance los puntos de acceso administrativos (`python3 -m p18.adapters.admin_client`). Mantenido en Python: solo habla HTTP con los nodos, y el punto de acceso de Go da las respuestas del de Python, byte a byte (A4) |
| **Entradas → salidas** | Los nodos del grupo (`--node ID=HOST:PORT`, una vez por nodo), un archivo de credenciales con una clave (hecho por `admin_keys.py`), y un comando: `status`, `zones`, `zone NAME`, `op ID` o `submit ID OPERATION` → la respuesta verificada como JSON en la salida estándar; lo que dijo cada nodo en la salida de error estándar, cuando se consultó más de uno; sale con 0 para una respuesta 2xx, con 1 para cualquier otra respuesta verificada, con 2 cuando no se pudo confiar en ninguna respuesta |
| **Estado propio** | El orden en que consultar a los nodos, que aprende sobre la marcha: primero el nodo que decidió la última escritura, al final un nodo que no pudo responder. Nada en disco |
| **Dependencias** | El punto de acceso A4 de cada nodo; el esquema de firmas de C7 (`p18.core.auth`) |
| **Protocolo** | DS-03 7.1 y 8.2. Cada intento se firma con la hora en que se envía, y su respuesta debe llevar `X-P18-Response-Signature` para esa misma solicitud. Una escritura envía `{"id", "op"}`, el mismo cuerpo en cada intento |
| **Cómo decide** | **Una escritura** va al primer nodo, y al líder en cuanto un nodo lo nombra con `not_leader`. A un líder nombrado por un ID que no se le dio al cliente no se le puede consultar, así que ese 421 es la respuesta, a menos que valga la pena esperar a otro nodo. **Un nodo** que no responde, cuya respuesta no merece confianza, o que no puede responder ahora (detenido, no listo, su bucle no respondió) se deja por el siguiente y pasa al final. **`no_leader`, `rate_limited` y Unknown** se reintentan una vez que se ha consultado a todos los nodos, tras una espera que se duplica de 0.25 s a 2 s. **Cualquier otra respuesta es final**, y no se consulta a ningún otro nodo: aceptada, rechazada, y los rechazos que otro nodo repetiría (`malformed`, `forbidden`, `unauthenticated`, `bad_time`, `id_reused`). **Al vencer el plazo** (60 s) devuelve la última respuesta en la que pudo confiar, o lo que dijo cada nodo |
| **Por qué** | El administrador no debería necesitar saber qué nodo es el líder, y el líder puede cambiar en cualquier momento. Enviar una escritura de nuevo es seguro solo porque cada intento lleva el mismo ID de operación: un nodo responde a un ID que ya vio con el resultado que registró (C4, C5), así que una escritura cuya respuesta se perdió se aplica una vez. Nunca se cree una respuesta que no esté firmada para esta solicitud, ya que cualquiera en el camino podría escribir un falso "aceptada". Esperar solo después de consultar a todos los nodos mantiene breve un cambio de líder, y la espera que se duplica impide inundar a un grupo que está en elección |
| **Fallo propio / de una dependencia** | Falla solo. Si el cliente muere durante una escritura, la escritura se aplicó o no se aplicó; el mismo comando de nuevo, con el mismo ID, da el resultado registrado. Un nodo caído, lento (`--timeout`, 15 s) o que envía una respuesta que no merece confianza se salta; cuando fallan todos los nodos, el estado de salida es 2 y el cliente dice lo que dijo cada uno. Un Unknown al vencer el plazo se imprime tal cual, y `op ID` lo resuelve |
| **Evidencia** | `test_admin_client.py`: se rechazan las respuestas sin firmar, falsificadas y reproducidas. 20 pruebas de la conmutación: 14 contra nodos falsos que responden lo que dice cada prueba (firmado), un nodo que nunca responde y un puerto donde nada escucha, con un reloj falso para las esperas; 3 sobre tres nodos en proceso, donde una escritura dada a un seguidor llega al líder, una escritura sale adelante después de detener al líder, y la línea de comandos hace lo mismo; 3 de la lista de nodos y de los argumentos. 20 mutaciones, una por regla: cada una hizo fallar una prueba |

---

## A12 canal de control (`internal/control`)

| Campo | |
|-------|-|
| **Responsabilidad** | Permitir que un arnés de pruebas alcance un nodo que arrancó para pruebas de fallos: estado, una pregunta DNS con el régimen en que se respondió, órdenes de fallo, contadores, parada |
| **Ubicación** | Solo un nodo arrancado con `--faults --control HOST:PORT --control-token-file F`; nunca en un despliegue |
| **Entradas → salidas** | Una solicitud JSON por línea → una respuesta JSON por línea |
| **Estado propio** | El token |
| **Dependencias** | A8 (lee y actúa a través del entorno de ejecución), T4 |
| **Protocolo** | `{"token", "cmd", ...}` → `{"ok": true, "data"}` o `{"ok": false, "error"}`; una solicitud tiene como máximo 64 KiB |
| **Cómo decide** | El token, leído de un archivo que otros no pueden leer, se compara en tiempo constante antes de mirar la orden |
| **Por qué** | El arnés debe hacerle a un proceso real lo que pide un escenario (pausarlo, cortar su red, hacer fallar su disco) y ver lo que no puede ver desde fuera, sin que eso sea posible en un nodo desplegado |
| **Fallo propio / de una dependencia** | Una orden que falla es una respuesta con el error, nunca un canal muerto; un nodo que no responde a tiempo es "sin respuesta" |
| **Evidencia** | A través de él se lee, se pausa, se reanuda y se detiene un proceso real; se rechazan un token incorrecto y un archivo de token legible; el arnés en vivo conduce cinco nodos Go a través de él en CI |

## T4 envoltorios de fallos (`internal/faults`)

| Campo | |
|-------|-|
| **Responsabilidad** | Poner los fallos donde el nodo ya está: delante de su transporte, alrededor de su reloj y su disco, y en su bucle |
| **Ubicación** | Solo un nodo arrancado con `--faults` |
| **Entradas → salidas** | Órdenes (`block`, `heal`, `loss`, `duplicate`, `delay`, `drift`, `pause`, `resume`, `corrupt`, `crash_at`, `fail_after`, `slow`, `reset`) → el nodo se comporta en consecuencia a partir de entonces; el estado de los fallos con cada respuesta |
| **Estado propio** | Los pares bloqueados, las tasas, el retardo, la deriva del reloj, la pausa, el punto de caída armado, los tiempos de cada fsync |
| **Dependencias** | El transporte, el reloj y el `FileStore` del nodo |
| **Protocolo** | Como los envoltorios de Python, así que los escenarios corren sin cambios |
| **Cómo decide** | Un generador con semilla elige las tramas que se pierden o se retrasan, de modo que una corrida se puede repetir. Un punto de caída termina el proceso (estado 137) la n-ésima vez que el nodo lo alcanza, antes o después de la escritura que nombra |
| **Por qué** | Los fallos dentro del nodo no necesitan un proxy entre los nodos y llegan a lugares a los que un proxy no puede llegar: el disco y el reloj |
| **Fallo propio / de una dependencia** | Una orden mala se rechaza con el motivo y no cambia nada |
| **Evidencia** | Las pruebas de `test_faults.py`, `test_filefaults.py` y `test_control.py`; un punto de caída antes del estado duro termina un proceso real con 137 y deja el voto sin escribir |
