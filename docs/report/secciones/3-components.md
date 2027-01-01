# 3. Perfiles de los componentes

Esta sección describe los componentes del servicio en tres partes. Primero, dos figuras dan la visión de conjunto: cómo se conectan
los componentes dentro de un nodo y qué camino sigue una escritura. Después, cada componente tiene un perfil que responde, en el orden
que pide el curso, qué hace, dónde corre, qué recibe y produce, qué estado y dependencias tiene, cómo decide y por qué, y cómo maneja los
fallos. Al final, una tabla reúne la evidencia de que cada componente cumple su perfil. A13, A12 y T4, que no forman parte del servicio
desplegado, se describen en un párrafo cada uno. A11, el lanzador (`deploy.py`), no tiene perfil: crea la red y los contenedores, y no
interviene en ninguna solicitud.

Los componentes se agrupan en cuatro capas. **El núcleo**, que contiene lo que el servicio decide, reúne
[C1 datos DNS](#c1-datos-dns-internaldns), [C2 zonas](#c2-zonas-internalzone), [C3 resolvedor](#c3-resolvedor-internalresolver),
[C4 nodo](#c4-nodo-internalnode), [C5 Raft](#c5-raft-internalraft), [C5 estado replicado](#c5-estado-replicado-internalstate),
[C6 almacén](#c6-almacén-internalstore), [C7 operaciones](#c7-operaciones-internalops),
[C7 núcleo de administración](#c7-núcleo-de-administración-internaladmin) y
[C8 tramas](#c8-tramas-entre-nodos-internalmsg-internalcanonical). **Los adaptadores**, que conectan el núcleo con el exterior, son
[A1 servidor DNS](#a1-servidor-dns-internaldnsserver),
[A4 punto de acceso administrativo](#a4-punto-de-acceso-administrativo-internaladminhttp), [A5 disco](#a5-disco-internalfsstore),
[A6 eventos](#a6-eventos-y-errores-internalobs),
[A7 proceso del nodo](#a7-proceso-del-nodo-cmdp18-node-y-a10-configuración-internalconfig),
[A8 entorno de ejecución](#a8-entorno-de-ejecución-internalruntime) y [A9 transporte](#a9-transporte-entre-nodos-internaltransport).
**Fuera de los nodos**, y mantenido en Python, está [A13 cliente de administración](#a13-cliente-de-administración-p18adaptersadmin_client).
**Solo para pruebas** existen [A12 canal de control](#a12-canal-de-control-internalcontrol) y
[T4 envoltorios de fallos](#t4-envoltorios-de-fallos-internalfaults).

El núcleo (C1 a C8) corre en la goroutine del bucle (el códec DNS, el resolvedor y la vista, en las goroutines DNS, y la verificación de
firmas de C7, en las de A4, siempre sobre valores inmutables) y no hace entrada ni salida (`native/boundary_test.go`). Por eso **no falla como un proceso o un disco**: devuelve una
entrada inválida como un valor de error, y si se rompe una invariante detiene el nodo con el motivo (acción `Stop`).

C5 y C7 son un componente del [mapa](../../architecture/component-map.md) cada uno, con el código Go en dos paquetes. Las pruebas de Python
citadas (`tests/test_zonestate.py`, `tests/test_resolver.py`, …) tienen sus versiones portadas en `native/internal/<package>/*_test.go`
(por ejemplo `internal/zone/zonestate_test.go`, `internal/resolver/resolver_test.go`, `internal/dnsserver/server_test.go`), y ambas
reproducen `tests/golden/`: casos grabados del nodo Python, con la entrada y la salida esperada byte a byte.

**Cómo encajan.** La figura muestra un nodo por dentro. Una consulta DNS nunca entra al bucle: A1 y C3 leen la vista que el bucle
publica. Una escritura sí entra: A4 comprueba firma y permiso, y en el bucle Raft la replica y la guarda en disco.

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

**Una escritura, de principio a fin.** El 200 sale solo cuando una mayoría tiene la entrada en disco; los seguidores la aplican con el
latido siguiente. La [sección 4](4-operation.md) mide este camino.

```mermaid
sequenceDiagram
  participant Cl as A13 cliente
  participant A4 as A4 del líder
  participant L as bucle del líder
  participant F as cada seguidor
  participant Q as cliente DNS
  Cl->>A4: POST /v1/ops firmado, con su ID de operación
  A4->>A4: firma, hora y permiso
  A4->>L: Admin(op)
  L->>L: ID repetido y límite de tasa, luego añade al registro, en disco
  L->>F: AppendEntries
  F->>F: añade al registro, en disco
  F-->>L: lo tengo hasta el índice i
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

C1 traduce entre los bytes que viajan por la red y los mensajes DNS que usa el resto del servicio, y calcula las formas canónicas
de los hashes y las comparaciones. Corre en cada nodo, y lo usan tanto el resolvedor como la máquina de estados. Como lee bytes de
cualquier origen, nunca entra en pánico (el error fatal de Go, que detendría el proceso): acota sus bucles y devuelve los errores como valores.
Un nombre DNS se compone de **etiquetas** (`www`, `example`, `test`), y la **compresión de nombres** sustituye un sufijo repetido por un puntero
a su primera aparición en el mensaje.

| Campo | |
|-------|-|
| **Responsabilidad** | Maneja los nombres de dominio, el códec DNS y las formas canónicas (RFC 4034 §6) que se usan en hashes y comparaciones. |
| **Ubicación** | Corre en cada nodo. Lo usan el resolvedor, en las goroutines DNS, y la máquina de estados, en el bucle. |
| **Entradas → salidas** | Bytes ↔ mensaje tipado (o error), con compresión de nombres. Valor → bytes canónicos y resumen de 256 bits. |
| **Estado propio** | Ninguno, porque todo valor es inmutable. |
| **Dependencias** | Solo la biblioteca estándar. |
| **Protocolo** | Sigue RFC 1035 §4.1–4.2 y RFC 2181. Los nombres se comparan sin distinguir mayúsculas, pero conservan su grafía. |
| **Cómo decide** | Nunca entra en pánico. Los punteros solo apuntan hacia atrás, y el mensaje entero admite como máximo 8 por registro más 64. Las etiquetas miden de 1 a 63 octetos y los nombres, hasta 255. |
| **Por qué** | Lee bytes de cualquier origen. Los bucles acotados impiden una denegación de servicio, y devolver los errores como valores aísla cada paquete. |
| **Fallo propio / de una dependencia** | Solo puede recibir una entrada inválida. Devuelve un error, que C3 convierte en FORMERR o en silencio. |

## C2 zonas (`internal/zone`)

C2 representa cada zona como un valor inmutable, con sus reglas de validez y su hash. Corre en cada nodo: el bucle construye las
zonas y el resolvedor las lee. Al ser inmutable, se lee sin cerrojo, y su hash aditivo es tan barato de recalcular que viaja en cada
latido. El **ápice** es el nombre raíz de la zona (`example.test.`); el **propietario** de un registro es el nombre al que pertenece; y los
**rdata** son sus datos (una dirección, un nombre de destino, un texto).

| Campo | |
|-------|-|
| **Responsabilidad** | Representa la zona como valor inmutable, con sus reglas de validez y su hash (carril B). También lee los archivos maestros (carril A). |
| **Ubicación** | Corre en cada nodo. El bucle construye las zonas y el resolvedor las lee. |
| **Entradas → salidas** | Conjuntos de registros → zona o regla violada (`cname_conflict`, `soa_invalid`, ...). Cambio → zona nueva que comparte lo no modificado. Zona → hash. |
| **Estado propio** | Ninguno. Cada zona guarda la suma acumulada de los resúmenes de sus conjuntos. |
| **Dependencias** | C1. |
| **Protocolo** | El hash es SHA-256 sobre `P18-ZH2`, el ápice, el número de conjuntos y la suma módulo 2^256 de sus resúmenes, así que no depende del orden. |
| **Cómo decide** | Un cambio comprueba solo lo que puede romper: el conjunto nuevo, el máximo de 10 000 registros y el propietario. Al deduplicar conserva la primera grafía. |
| **Por qué** | Al ser inmutable, se lee sin cerrojo. El hash aditivo recalcula dos resúmenes por cambio, y es tan barato que viaja en cada latido. |
| **Fallo propio / de una dependencia** | Una regla violada es un valor con código, que produce el mismo Rejected en todos los nodos. |

## C3 resolvedor (`internal/resolver`)

C3 es nuestro módulo que calcula la respuesta a una consulta; no es un resolvedor recursivo como el de la sección 1. Además de los códigos
de la sección 1, usa FORMERR (consulta mal formada), NOTIMP (operación no implementada) y BADVERS (versión de EDNS no soportada). Una
respuesta NOERROR sin datos, porque el nombre existe pero no tiene ese tipo, se llama NODATA; la bandera TC indica que la respuesta no cabía en
UDP y el cliente debe repetirla por TCP.

**Qué responde un nodo según su régimen.** Un nodo pasa a Stale si deja de oír a un líder listo, y a Expired si eso dura más de W.
Vuelve a Fresh al recibir un lease y aplicar lo anunciado.

```mermaid
stateDiagram-v2
  direction TB
  state "Starting: SERVFAIL, error 14" as Starting
  state "Fresh: responde, con AA" as Fresh
  state "Stale: última versión aplicada, con AA" as Stale
  state "Expired: SERVFAIL, error 24" as Expired
  [*] --> Starting: sin datos
  [*] --> Stale: con datos, fresco hace menos de W
  [*] --> Expired: con datos, fresco hace más de W
  Starting --> Fresh: lease, y aplicado lo anunciado
  Fresh --> Stale: sin latido de un líder listo durante L
  Stale --> Expired: pasa W sin volver a Fresh
  Stale --> Fresh: lease, y aplicado lo anunciado
  Expired --> Fresh: lease, y aplicado lo anunciado
```

C3 decide qué respuesta recibe cada consulta DNS a partir de la vista del nodo y de la hora. Corre en cada nodo, en las goroutines
de A1, y lee la vista publicada sin pasar nunca por el bucle. Primero mira el régimen de la figura anterior y luego la zona; al ser una
función pura sobre una vista inmutable, responde en paralelo sin cerrojos.

| Campo | |
|-------|-|
| **Responsabilidad** | Convierte una consulta y la hora en una respuesta, o en ninguna, a partir de la vista del nodo. |
| **Ubicación** | Corre en cada nodo, en las goroutines de A1. Lee la vista publicada y nunca el bucle. |
| **Entradas → salidas** | Vista, hora, consulta y si llegó por UDP → respuesta. No responde a un datagrama demasiado corto para una cabecera ni a una respuesta. `Refused` construye el REFUSED que A1 envía con la cola llena. |
| **Estado propio** | Ninguno, porque la vista es inmutable. |
| **Dependencias** | C1, C2 y la vista de C4. |
| **Protocolo** | Sigue RFC 1035, 2181, 2308, 8020, 6891 (EDNS(0), anuncia 1 232 octetos) y 8914. Responde hasta 512 octetos por UDP (o lo anunciado, máximo 1 232) y 65 535 por TCP. |
| **Cómo decide** | **Primero mira el régimen.** En Starting responde SERVFAIL; fuera de zona, REFUSED; en Expired o con la zona divergente, SERVFAIL. Fresh y Stale responden. **Luego mira la zona:** devuelve datos, NODATA o NXDOMAIN, y sigue un CNAME hasta 16 eslabones. Si la respuesta no cabe, recorta los adicionales y conjuntos enteros, y marca TC. |
| **Por qué** | El régimen hace visible el contrato (C7, C8). Una función pura de una vista inmutable responde en paralelo sin cerrojos ni cambios a medias. Se comparó con Python byte a byte. |
| **Fallo propio / de una dependencia** | Solo recibe entradas inválidas, a las que responde FORMERR, NOTIMP, BADVERS o REFUSED según el caso. Nunca entra en pánico. |

## C4 nodo (`internal/node`)

C4 es el centro de cada nodo: recibe los eventos (tics, tramas, solicitudes) y decide las acciones, uniendo Raft, el estado
replicado, el almacén y las tramas. Corre solo en el bucle. Al ser una función pura, se conduce con un simulador y con trazas, y así se
comprobó que Go se comporta igual que Python.

| Campo | |
|-------|-|
| **Responsabilidad** | Es la función de eventos a acciones que une Raft, estado, almacén y tramas. Acepta escrituras, calcula el régimen, publica la vista, compara hashes y toma instantáneas. |
| **Ubicación** | Corre en cada nodo, solo en el bucle. |
| **Entradas → salidas** | Tic, trama, lote administrativo, lectura, instantánea lista → tramas, respuestas, vista, instantánea, detenerse |
| **Estado propio** | Raft y la máquina de estados, las solicitudes en espera, las zonas divergentes, el cubo de fichas (limitador de tasa) de escritura y la última hora en que estuvo al día. |
| **Dependencias** | C5, C6, C7 operaciones y C8. Usa el reloj, la aleatoriedad y el disco solo como puertos. |
| **Protocolo** | Solo escribe un líder que confirmó una entrada de su término. Un ID ya visto devuelve el resultado registrado. Un lote cuenta como una escritura y una trama por par. |
| **Cómo decide** | **Al día:** un seguidor lo está hasta que vence su lease, si aplicó lo anunciado; el líder, mientras una mayoría lo haya confirmado dentro de S. **Unknown:** si pierde el liderazgo o no aplica en 5 s. **Instantánea:** cada 1 000 entradas. |
| **Por qué** | Una función pura se conduce con un simulador y con trazas, y así se comprobó que Go se comporta igual que Python. El régimen se calcula con lo que el propio nodo sabe. |
| **Fallo propio / de una dependencia** | Ante un error de disco o una invariante rota, se detiene con el motivo. Un líder sin mayoría deja de estar fresco tras S y renuncia tras Q. |

## C5 Raft (`internal/raft`)

**Los papeles de un nodo en Raft.** Con Pre-Vote un nodo pregunta si lo votarían antes de subir el término, así que uno que estuvo aislado
no depone al líder al volver.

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

**Por qué elegimos Raft.** Antes de escribir código fijamos qué debía cumplir la replicación
([ADR 0001](../../adr/0001-replication-and-failure-model.md)): un cambio aceptado sobrevive al fallo de cualquier minoría; las consultas siguen
respondiéndose durante los fallos, con un atraso acotado; un nodo que vuelve sabe cuándo puede responder con autoridad; y las operaciones
repetidas o concurrentes tienen un resultado definido, incluidas las escrituras condicionales (`if_version`) y las reglas que cruzan registros,
como que un CNAME no comparte nombre con otros datos. Nuestro caso tiene además escrituras administrativas raras y consultas DNS constantes.
Con esos criterios evaluamos siete opciones:

- **Primario con copias asíncronas y conmutación manual**, el modelo clásico del DNS. Se descartó porque un cambio aceptado se pierde si se
  promueve una copia que aún no lo tenía, y porque todas las escrituras dependen de un único nodo.
- **Primario con elección automática sin regla de mayoría**, por ejemplo, que mande el nodo vivo de identificador más alto. Se descartó porque
  una partición puede producir dos líderes a la vez.
- **Multimaestro con LWW (*last writer wins*, gana la última escritura) o CRDT:** cualquier nodo acepta escrituras y las copias convergen
  después. Se descartó porque, sin coordinación, no puede proteger reglas como la del CNAME ni una escritura condicional, que es un
  compare-and-set y exige consenso; además, LWW depende de los relojes. Lo mismo vale para los quórums sin líder al estilo Dynamo.
- **Replicación en cadena.** Necesita a alguien que decida el orden de la cadena y la reconfigure ante fallos, y ese alguien ya necesita
  consenso.
- **Un almacén replicado existente** (etcd, Consul, ZooKeeper). Resolvería el consenso, pero el curso pide diseñar y justificar el algoritmo,
  y la regla del proyecto era construir todo salvo Ray.
- **Guardar el estado en Ray.** Un actor reiniciado pierde su estado y Ray no ofrece consenso, así que no cumple ningún criterio.
- **Un registro replicado con líder y confirmación por mayoría**, la familia de Raft, VR (*Viewstamped Replication*) y Multi-Paxos. Es la
  única que cumple todos los criterios: con 2f+1 = 5 nodos, una escritura confirmada sobrevive a dos caídas, y una mayoría solo puede elegir un
  líder por término. Un número par no añade tolerancia (4 nodos aguantan una caída, como 3); por eso el grupo es impar.

Dentro de esa familia elegimos Raft. VR resuelve lo mismo con una complejidad parecida, y la descripción publicada de Multi-Paxos deja huecos
que habríamos tenido que diseñar nosotros. Raft tiene publicado completo lo que necesitábamos (elección, replicación, instantáneas, Pre-Vote y
un argumento de seguridad) y separa la elección de la replicación, lo que permitió comprobar cada invariante por separado en el simulador. Su
costo no nos afecta: toda escritura pasa por el líder, pero las escrituras son raras, y las consultas no pasan por Raft, porque cada nodo
responde desde su copia según su régimen. Frente a CAP, las escrituras eligen consistencia y las lecturas eligen disponibilidad con un atraso
acotado (sección 1.4).

**Lo validamos antes de comprometernos.** Antes de construir el servicio, implementamos el núcleo de Raft y lo ejecutamos en el simulador:
2000 corridas con semilla, con 3 y 5 nodos, pérdida de mensajes, particiones, caídas y deriva de reloj de hasta el 2 %, sin romper ningún
invariante; tras cesar los fallos, una escritura quedaba confirmada en todos los nodos en 2.8 s como máximo. Esa prueba también descubrió que
faltaba la marca `ready` (sección 6.4). Si hubiera fallado, el plan B era el mismo registro replicado con la elección hecha a mano por un
operador; no hizo falta.

C5 Raft mantiene un único orden de entradas en todo el grupo: elige un líder, replica las entradas y las confirma cuando una
mayoría las tiene. Corre en cada nodo, en el bucle. Su seguridad se demuestra caso por caso y tolera la caída de cualquier minoría, por
las razones anteriores.

| Campo | |
|-------|-|
| **Responsabilidad** | Mantiene un único orden de entradas: elección, replicación, confirmación, instantáneas y lease del seguidor. |
| **Ubicación** | Corre en cada nodo, en el bucle. |
| **Entradas → salidas** | Tic, mensajes, propuestas → mensajes, entradas confirmadas en orden, escrituras al almacén |
| **Estado propio** | En disco guarda término, voto y registro. En memoria, papel, confirmación, índices por seguidor, lease y acuses. |
| **Dependencias** | Un puerto de almacenamiento (duradero al retornar), plazos aleatorios y las instantáneas del nodo. |
| **Protocolo** | Usa PreVote, RequestVote, AppendEntries (con la marca de líder listo) e InstallSnapshot en fragmentos de 256 KiB con SHA-256. Un líder nuevo queda listo al confirmar su no-op. |
| **Cómo decide** | Convoca una elección tras 1 a 2 s sin líder, si una mayoría lo votaría. Guarda el voto en disco antes de enviarlo. Confirma con una mayoría y en el término actual. El lease de un seguidor dura L desde un latido de líder listo. El líder está al día si una mayoría respondió dentro de S, y renuncia tras Q. |
| **Por qué** | Su seguridad se demuestra caso por caso y tolera la caída de cualquier minoría. Con S + L < E_min, el lease vence antes de que pueda haber otro líder (DS-02 sección 3). |
| **Fallo propio / de una dependencia** | Un fallo de almacenamiento lo detiene antes de enviar nada que dependa de él. La pérdida, el duplicado y el desorden de mensajes son parte del protocolo. |

**Detección de fallos.** Un seguidor sospecha del líder cuando no recibe un AppendEntries dentro de su plazo aleatorio de 1 a 2 s: deja de
considerarlo líder, concede Pre-Votes y lanza el suyo. El líder sospecha que perdió la mayoría cuando no recibe respuestas durante S: deja de
dar leases, deja de ser Fresh y renuncia tras Q. Ninguna sospecha se comunica al cliente de otro modo que a través del régimen.

**Reparación de una réplica.** Cada AppendEntries lleva el índice y el término de la entrada anterior. Si el seguidor no tiene esa entrada, la
rechaza; el líder retrocede hasta el punto en que ambos registros coinciden, y el seguidor descarta su parte distinta y copia la del líder.
Cada 1 000 entradas aplicadas el nodo guarda el estado como instantánea y descarta el registro anterior, salvo las últimas 1 000 entradas; un
seguidor que necesita entradas ya descartadas recibe la instantánea completa (InstallSnapshot). Un líder solo puede contar las réplicas de
entradas de su propio término; por eso confirma un no-op al ser elegido, y con él sabe qué entradas anteriores están confirmadas.

## C5 estado replicado (`internal/state`)

El estado replicado aplica a las zonas las entradas que Raft confirma, de modo que todos los nodos llegan al mismo resultado. Corre
en cada nodo, en el bucle. Es determinista y olvida los IDs por índice del registro, no por reloj, para que todos los nodos olviden los
mismos.

| Campo | |
|-------|-|
| **Responsabilidad** | Aplica las entradas confirmadas a las zonas de forma determinista, deduplica y serializa el estado como instantánea. |
| **Ubicación** | Corre en cada nodo, en el bucle. |
| **Entradas → salidas** | Entrada → resultado (applied, no_change, rechazo o el de un duplicado). Estado → instantánea en JSON canónico, idéntica en todos los nodos. |
| **Estado propio** | Las zonas (máximo 64) y los últimos 100 000 IDs, por índice del registro. |
| **Dependencias** | C1, C2, C7 operaciones y JSON canónico. |
| **Protocolo** | Una entrada lleva ID, principal (la identidad autenticada del administrador), hora y operación normalizada. La versión de una zona es el índice de su último cambio, y el serial del SOA es ese índice módulo 2^32. |
| **Cómo decide** | Solo usa la entrada y el estado. Un lote se aplica entero o no se aplica. Un ID repetido con la misma operación devuelve el primer resultado, y con otra, `id_reused`. Un defecto al aplicar da `internal_error` en todos los nodos. |
| **Por qué** | Por determinismo, las mismas entradas producen las mismas zonas. Se olvida por índice y no por reloj para que todos olviden los mismos IDs. |
| **Fallo propio / de una dependencia** | Una entrada fuera de orden detiene el nodo. Las entradas o instantáneas dañadas se rechazan, y una instantánea se valida entera antes de usarse. |

## C6 almacén (`internal/store`)

C6 guarda en disco lo que el nodo debe conservar (estado duro, registro e instantáneas) y lo recupera al arrancar. Corre en cada
nodo, en el bucle, a través de `FileStore`. Al arrancar comprueba todo antes de reparar nada, para no votar ni responder desde archivos
no confiables.

| Campo | |
|-------|-|
| **Responsabilidad** | Gestiona los archivos del nodo (estado duro, registro, instantáneas, pista, `meta`) y la recuperación al arrancar (DS-03 sección 6). |
| **Ubicación** | Corre en cada nodo, en el bucle, a través de `FileStore`. |
| **Entradas → salidas** | Escrituras de Raft → registros duraderos al retornar. Al arrancar, archivos → estado restaurado y reparaciones hechas. |
| **Estado propio** | Los archivos bajo `<data>/store`. |
| **Dependencias** | `FileStore` (A5, o uno en memoria en las pruebas). |
| **Protocolo** | Un registro lleva longitud, CRC-32 y carga. Una instantánea lleva `P18SNAP1`, longitud, cuerpo y SHA-256. Los segmentos miden 8 MiB y se conservan dos instantáneas. |
| **Cómo decide** | Vuelca y borra en un orden que nunca deja huecos. Al arrancar **comprueba todo antes de reparar**: corta una cola rota, pero un daño en medio detiene el nodo. |
| **Por qué** | Evita votar o responder desde archivos no confiables (C11) y los conserva intactos para el diagnóstico. |
| **Fallo propio / de una dependencia** | Una escritura fallida vuelve a Raft, que detiene el nodo. Tras una caída, la recuperación repara una cola rota o se niega a usar los archivos. |

## C7 operaciones (`internal/ops`)

C7 operaciones define las operaciones administrativas que el servicio acepta y las normaliza. Corre en cada nodo: A4 las construye
y la máquina de estados las aplica. Normalizar en el borde hace que dos solicitudes equivalentes produzcan los mismos bytes, y así la
deduplicación es exacta.

| Campo | |
|-------|-|
| **Responsabilidad** | Define las operaciones administrativas tipadas y normalizadas: zonas, conjuntos de registros y lotes de hasta 100. |
| **Ubicación** | Corre en cada nodo. A4 las construye y la máquina de estados las aplica. |
| **Entradas → salidas** | JSON → operación o motivo de rechazo. Operación → bytes canónicos y SHA-256. |
| **Estado propio** | Ninguno. |
| **Dependencias** | C1, C2 y JSON canónico. |
| **Protocolo** | Los valores se deduplican y ordenan, el serial del SOA que envía el cliente se pone a 0 y el rdata va en hexadecimal. |
| **Cómo decide** | Las solicitudes equivalentes producen los mismos bytes. Lo que depende de la zona lo decide la máquina de estados. |
| **Por qué** | Normalizar en el borde hace exacta la deduplicación de C4 y C5. |
| **Fallo propio / de una dependencia** | Solo recibe entradas inválidas, que rechaza con el motivo. |

## C7 núcleo de administración (`internal/admin`)

El núcleo de administración reúne las reglas de la interfaz administrativa: firmas, claves y permisos, límite de fallos y
auditoría. Corre en cada nodo, en las goroutines de A4. Usa un MAC por solicitud en lugar de certificados, y liga cada respuesta a su
solicitud para impedir colisiones y reproducciones.

| Campo | |
|-------|-|
| **Responsabilidad** | Expresa la interfaz administrativa como valores: operaciones y respuestas, firmas, claves y permisos, límite de fallos, auditoría encadenada y HTTP/1.0. |
| **Ubicación** | Corre en cada nodo, en las goroutines de A4. Las claves se leen al arrancar. |
| **Entradas → salidas** | Cuerpo → operación. Resultado → respuesta de DS-03 7.1. Solicitud firmada → identidad, o `too_large`, `unauthenticated`, `bad_time`. Permiso → sí o no. Solicitud → línea de auditoría encadenada. |
| **Estado propio** | Solo los fallos por dirección (`FailureLimit`, máximo 4 096), que guarda A4. |
| **Dependencias** | C1, C7 operaciones y JSON canónico. |
| **Protocolo** | Sigue DS-03 8: HMAC-SHA256 en `X-P18-Signature` sobre método, ruta, hora, clave y hash del cuerpo, y respuesta firmada en `X-P18-Response-Signature`. Las claves están en `admin-keys.json`, con permisos `read`, `write` y `zone_admin`. El cuerpo admite hasta 256 KiB. |
| **Cómo decide** | Comprueba en el orden de DS-03 8.2: tamaño, clave, firma (en tiempo constante) y hora, con menos de 300 s de diferencia. Con 20 fallos en un minuto, la dirección queda bloqueada un minuto. Un defecto en el archivo de claves lo invalida entero, y una cabecera ambigua se rechaza con su código HTTP. |
| **Por qué** | Un MAC por solicitud evita los certificados. Los campos de forma única y la respuesta ligada a su solicitud impiden colisiones y reproducciones. Una repetición lleva el mismo ID y tiene un solo efecto (C4). |
| **Fallo propio / de una dependencia** | Solo recibe entradas inválidas. La cadena delata una línea cambiada, borrada o insertada, pero no está firmada ni detecta cortes al final. |

## C8 tramas entre nodos (`internal/msg`, `internal/canonical`)

C8 define el protocolo entre nodos: cómo viajan los ocho mensajes de Raft como tramas autenticadas. Corre en cada nodo, en el
bucle. Usa una codificación exacta, el JSON canónico, porque de ella dependen el MAC y los hashes, y un número de arranque que separa
las vidas de cada par.

| Campo | |
|-------|-|
| **Responsabilidad** | Define el protocolo entre nodos: los ocho mensajes de Raft como tramas, y el JSON canónico. |
| **Ubicación** | Corre en cada nodo, en el bucle. |
| **Entradas → salidas** | Mensaje → trama. Trama → mensaje y emisor, o motivo de descarte (`bad_mac`, `wrong_cluster`, ...). |
| **Estado propio** | Su propia secuencia y, por cada par, el último número de arranque y la última secuencia vistos. |
| **Dependencias** | La máquina de estados, para validar la operación de una entrada. |
| **Protocolo** | Cada trama lleva una cabecera de 12 bytes (`P18N`), un cuerpo en JSON canónico (grupo, emisor, arranque, secuencia) y un HMAC-SHA256 con la clave del clúster. |
| **Cómo decide** | Descarta las tramas de otro grupo, con MAC incorrecto, no canónicas o de un proceso anterior del par. Un latido repetido no extiende el lease. |
| **Por qué** | Una codificación exacta define el MAC y los hashes y permite comparar byte a byte. El número de arranque separa las vidas de un par. |
| **Fallo propio / de una dependencia** | Las tramas inválidas se descartan y se cuentan, y Raft tolera la pérdida. |

---

## A1 servidor DNS (`internal/dnsserver`)

A1 recibe las consultas DNS por UDP y TCP y las responde a través de C3. Corre en cada nodo con sus propias goroutines y solo
comparte la vista con el bucle. Está pensado para resistir cualquier carga: con la cola llena responde REFUSED de inmediato, de modo que
la inundación perjudica a quien inunda.

| Campo | |
|-------|-|
| **Responsabilidad** | Sirve DNS por UDP y TCP a través de C3 y resiste cualquier carga. |
| **Ubicación** | Corre en cada nodo con un lector UDP, un trabajador por CPU y un aceptador TCP. Solo comparte la vista con el bucle. |
| **Entradas → salidas** | Consultas → respuestas desde la dirección consultada, y contadores para `/v1/metrics`. |
| **Estado propio** | Sockets, una cola de 1 024 datagramas, conexiones TCP y contadores. |
| **Dependencias** | C3, la vista de A8 y el reloj. |
| **Protocolo** | DNS por UDP y TCP (RFC 1035 4.2). Fija el origen con `IP_PKTINFO`/`IPV6_RECVPKTINFO` (R3.11). |
| **Cómo decide** | Con la cola llena responde REFUSED de inmediato. Por TCP admite 150 conexiones, 16 por dirección, y cierra las inactivas (2 s sin datos, 10 s inactiva). Cada consulta usa la vista y la hora del momento. |
| **Por qué** | La inundación perjudica a quien inunda (C12, R3.12). Un resolvedor ignora las respuestas que llegan desde otra dirección. |
| **Fallo propio / de una dependencia** | Nada detiene el servicio: un pánico responde SERVFAIL, y los fallos de red se reintentan con esperas de 50 ms a 1 s. Todo se registra en A6. |

## A4 punto de acceso administrativo (`internal/adminhttp`)

A4 es la entrada de los administradores: recibe las solicitudes HTTP, las comprueba, las pasa al nodo, responde y las audita.
Corre en cada nodo con un aceptador y 8 trabajadores, y solo llega al bucle a través de A8. Ninguna respuesta sale sin su registro, y la
sobrecarga se convierte en un 429.

| Campo | |
|-------|-|
| **Responsabilidad** | Sirve la interfaz administrativa por HTTP/1.0: comprueba, pasa al nodo, responde y audita. También construye las métricas. |
| **Ubicación** | Corre en cada nodo con un aceptador y 8 trabajadores. Solo llega al bucle a través de A8. |
| **Entradas → salidas** | `GET /v1/status`, `/v1/metrics`, `/v1/zones`, `/v1/ops/{id}` y `POST /v1/ops` → JSON de DS-03 7.1, firmado. Una línea de `audit.log` por solicitud. |
| **Estado propio** | Una cola de 32 conexiones, 256 cabeceras pendientes (32 por dirección), los fallos por dirección, una caché de 8 zonas y el archivo de auditoría. |
| **Dependencias** | C7, A8 (`Admin`, `Read`, `Stats`, `StoppedReason`) y A5. |
| **Protocolo** | Una escritura resulta aceptada, rechazada, denegada (`not_leader` con el líder, `no_leader`, `not_ready`, `rate_limited`) o desconocida (se resuelve con `/v1/ops/{id}`). Los bytes son idénticos a los del nodo Python. |
| **Cómo decide** | Una dirección bloqueada recibe 429 sin que se lea su solicitud. Comprueba cabecera y clave antes del cuerpo, y después firma, hora, permiso y nodo. Una lectura sin respuesta en 5 s da 503, nunca 404. Las escrituras que el nodo tomó (aceptadas, rechazadas o desconocidas) se auditan con fsync antes de responder; las lecturas y las denegaciones, en el volcado siguiente (con la próxima escritura, con cualquier registro pasado un segundo, o al parar). La auditoría rota a 64 MiB, con un máximo de 8 archivos. |
| **Por qué** | Un 404 invitaría a reenviar con otro ID (C4). Ninguna respuesta sale sin su registro, y los rechazos se registran sin requerir fsync. La sobrecarga se convierte en un 429 (C12). |
| **Fallo propio / de una dependencia** | Un pánico da 500 y queda registrado (A6). Si la auditoría no se puede reparar, todo lo siguiente recibe 500. Un cliente lento tiene 5 s para la cabecera y 10 s cada vez que el cuerpo se detiene. |

## A5 disco (`internal/fsstore`)

A5 lleva al disco real lo que piden el almacén y la auditoría de A4, mediante el puerto `FileStore`. Corre en cada nodo.
Sincroniza con el mismo descriptor que escribió, y también los directorios, porque en Linux un error diferido se informa una sola vez y
un renombrado sin sincronizar puede deshacerse.

| Campo | |
|-------|-|
| **Responsabilidad** | Implementa el puerto `FileStore` sobre un directorio real. |
| **Ubicación** | Corre en cada nodo. Lo usan el almacén y la auditoría de A4. |
| **Entradas → salidas** | Llamadas → archivos, duraderos cuando `Flush` o `Replace` retornan |
| **Estado propio** | Hasta 8 descriptores abiertos y los directorios ya sincronizados. |
| **Dependencias** | El sistema operativo y su disco. |
| **Protocolo** | Sigue DS-03 6.3: sincroniza con el mismo descriptor que escribió, y también los directorios. `Replace` escribe `<path>.tmp` y renombra. |
| **Cómo decide** | Con más de 8 archivos abiertos, sincroniza y cierra el más antiguo para no perder su error. |
| **Por qué** | En Linux, un error diferido se informa una sola vez, al descriptor abierto, y un renombrado sin sincronizar puede deshacerse. |
| **Fallo propio / de una dependencia** | Devuelve todo fallo sin reintentar, y el almacén detiene el nodo. |

## A6 eventos y errores (`internal/obs`)

A6 registra lo que ocurre en el nodo como eventos JSON, incluidos los errores. Corre en cada nodo y se usa desde cualquier
goroutine. Los eventos son la evidencia de una corrida, pero nunca deben frenar al nodo; por eso A6 nunca falla y cuenta lo que no logra
escribir.

| Campo | |
|-------|-|
| **Responsabilidad** | Escribe eventos JSON en `<data>/events.jsonl` y en la salida estándar, incluidos los eventos de error. |
| **Ubicación** | Corre en cada nodo y se usa desde cualquier goroutine. |
| **Entradas → salidas** | Registro → línea con hora. Fallo → evento `error`. |
| **Estado propio** | El archivo, su tamaño y los conteos. |
| **Dependencias** | El disco. |
| **Protocolo** | Un JSON por línea. El juez de escenarios (la parte del arnés que lee los eventos y da el veredicto) sigue cada operación por su ID. |
| **Cómo decide** | Rota a `.1` antes de 64 MiB y emite como máximo 20 eventos de error por segundo. |
| **Por qué** | Los eventos son la evidencia de una corrida, pero nunca deben frenar al nodo. |
| **Fallo propio / de una dependencia** | Nunca falla: lo que no logra escribir se cuenta. |

## A7 proceso del nodo (`cmd/p18-node`) y A10 configuración (`internal/config`)

A7 ejecuta el nodo como proceso, y A10 le da su configuración. Hay un proceso por nodo, uno por contenedor. Usa la misma interfaz
que el nodo Python, de modo que sirven el mismo arnés y el mismo despliegue.

| Campo | |
|-------|-|
| **Responsabilidad** | Ejecuta el nodo como proceso: se configura, se recupera, abre puertos y corre hasta recibir la orden de parar. |
| **Ubicación** | Un proceso por nodo, uno por contenedor. |
| **Entradas → salidas** | Banderas de `server.py` (`--id`, `--peer`, `--bootstrap`, `--data`, ...) → nodo en marcha, línea de arranque y estado de salida |
| **Estado propio** | Ninguno. |
| **Dependencias** | Todos los adaptadores y los archivos bajo `--data`. |
| **Protocolo** | Según [node-process.md](../../architecture/node-process.md), sale con 0 ante SIGTERM/SIGINT, con 1 ante archivos no confiables o un nodo detenido, y con 2 ante una configuración inválida. |
| **Cómo decide** | Rechaza claves legibles por otros y temporizadores que violen S + L < E_min o S ≤ Q < E_min. Un nodo detenido sigue en pie para explicar por qué. |
| **Por qué** | Usar la misma interfaz que el nodo Python permite el mismo arnés y el mismo despliegue. La configuración define el grupo (A10). |
| **Fallo propio / de una dependencia** | Una caída se trata como tal: el siguiente proceso se recupera de `--data`, sin `--bootstrap`. |

## A8 entorno de ejecución (`internal/runtime`)

A8 ejecuta el núcleo: mantiene el bucle y las colas, y arranca y detiene A1 y A4. Corre en cada nodo. Un solo dueño evita los
cerrojos, y las colas acotadas responden a la sobrecarga sin que un par caído frene a los demás.

| Campo | |
|-------|-|
| **Responsabilidad** | Ejecuta el núcleo con colas acotadas, arranca y detiene A1 y A4, y abre la auditoría. |
| **Ubicación** | Corre en cada nodo: el bucle, una goroutine emisora por par y una para instantáneas. |
| **Entradas → salidas** | Tramas, solicitudes y reloj → núcleo. Acciones → tramas, respuestas, vista, instantáneas. |
| **Estado propio** | Un buzón de 1 024 tramas, una cola administrativa de 256, 64 tramas por par y la vista publicada. |
| **Dependencias** | C4, A9, A5, A1 y A4 (`*Runtime` es el `adminhttp.Node`). |
| **Protocolo** | En cada vuelta maneja las tramas llegadas, con su hora de llegada y antes del tic (SC-11c). Agrupa hasta 32 solicitudes en un lote y genera un tic cada 10 ms. El reloj del núcleo nunca retrocede. |
| **Cómo decide** | Con el buzón lleno descarta lo más nuevo. Con la cola administrativa llena responde `rate_limited`. Un AppendEntries nuevo reemplaza al pendiente del mismo par. |
| **Por qué** | Un solo dueño evita los cerrojos, las colas acotadas responden a la sobrecarga (C12) y un par caído no frena a los demás. |
| **Fallo propio / de una dependencia** | Un pánico en el bucle detiene el nodo y responde a todos los que esperan. Un pánico del transporte solo pierde una trama. |

## A9 transporte entre nodos (`internal/transport`)

A9 mueve las tramas entre los nodos por TCP. Corre en cada nodo, con un emisor por par y un servidor. `Send` nunca falla, porque
Raft reenvía lo perdido, y antes de escribir reabre una conexión que el par haya cerrado, porque sin esa regla se perdía el primer voto
tras un reinicio.

| Campo | |
|-------|-|
| **Responsabilidad** | Mueve tramas entre nodos por TCP. |
| **Ubicación** | Corre en cada nodo con un emisor por par y un servidor con una goroutine por conexión. |
| **Entradas → salidas** | `Send(peer, frame)` → bytes; bytes → `Deliver(frame)` al buzón de A8 |
| **Estado propio** | Una conexión por par y el último intento fallido. |
| **Dependencias** | La red. |
| **Protocolo** | Cada trama va precedida de su longitud en 4 bytes big-endian. No hay respuesta. |
| **Cómo decide** | Antes de escribir, reabre una conexión que el par haya cerrado, y reintenta una vez. Un par caído retrasa como máximo 0.5 s, con un intento cada 0.25 s. Admite hasta 64 conexiones. |
| **Por qué** | Sin la primera regla se perdía el primer voto tras un reinicio. `Send` nunca falla, porque Raft reenvía. |
| **Fallo propio / de una dependencia** | Lo perdido se cuenta. Una aceptación fallida se reintenta con esperas de hasta 1 s. |

---

## A13 cliente de administración (`p18.adapters.admin_client`)

Fuera del grupo, en Python: solo habla HTTP, y A4 responde igual byte a byte (`python3 -m p18.adapters.admin_client`). Firma cada
intento, verifica cada respuesta y busca el nodo que acepta: sigue a `not_leader`, deja al final los nodos que no responden o no son
confiables, y reintenta `no_leader`, `rate_limited` y Unknown con el mismo `{"id", "op"}` (espera de 0.25 s a 2 s, plazo de 60 s).
Reenviar es seguro porque el ID se aplica como máximo una vez (C4, C5); sin la firma, un "aceptada" podría ser falso. Sale con 0 (2xx),
1 (otra respuesta verificada) o 2 (ninguna confiable).

## A12 canal de control (`internal/control`)

Solo para pruebas: existe únicamente con `--faults --control HOST:PORT --control-token-file F`, nunca en un despliegue. Da al arnés el
estado, el DNS con régimen, los fallos, los contadores y la parada de un nodo, con una solicitud JSON por línea. El token, de un archivo
privado, se compara en tiempo constante antes de leer la orden.

## T4 envoltorios de fallos (`internal/faults`)

Solo para pruebas (`--faults`): inyectan fallos en el transporte, el reloj, el disco y el bucle (`block`, `loss`, `delay`, `drift`,
`pause`, `crash_at`, `fail_after`, ...), con la misma interfaz que los de Python, así que los escenarios corren sin cambios. Una semilla
hace repetible cada corrida. Llegan a donde un proxy no llega: el disco y el reloj.

## Evidencia por componente

La tabla siguiente reúne la prueba de que cada componente hace lo que dice su perfil. Cada fila es un componente, en el
mismo orden que los perfiles, y la columna Evidencia resume las pruebas y sus cifras. Gran parte de la evidencia compara Go con Python:
cuando una fila dice que ambos dan lo mismo, el paquete Go reproduce, byte a byte, los casos grabados del nodo Python en `tests/golden/`.
Una **mutación** es un defecto introducido a propósito en el código: que una prueba la detecte muestra que la prueba sirve. El *fuzzing*
prueba con entradas aleatorias masivas, y el detector de carreras de Go señala accesos concurrentes a memoria sin sincronizar.

| Componente | Evidencia |
|------------|-----------|
| C1 datos DNS | 4 061 mensajes y 3 000 rdata dan lo mismo en Go y en Python, incluidos los textos de error (`core-cases.jsonl.gz`). También se probó con fuzzing. |
| C2 zonas | Los hashes y resultados de 40 corridas son iguales a Python, y pasa `test_zonestate.py`. Se detectan las mutaciones de la regla CNAME y del hash. |
| C3 resolvedor | 9 814 consultas con semilla dan los mismos bytes en Go y Python (`resolver-cases.jsonl.gz`). Pasan 48 pruebas de `test_resolver.py`, se detectan 4 mutaciones y el fuzzing suma 2.6 millones de ejecuciones. |
| C4 nodo | 31 045 eventos del simulador de Python dan en Go las mismas acciones, tramas y archivos. Tres nodos Go sobreviven a la caída del líder, y se detectan 13 mutaciones. |
| C5 Raft | 86 148 llamadas en 10 corridas de caos son idénticas en Go. Los invariantes del simulador se comprueban con 20 semillas en CI y 300 a mano (`P18_SEEDS=300`). |
| C5 estado replicado | 40 corridas y 548 instantáneas, casi todas dañadas, dan lo mismo que en Python. Se detectan las mutaciones del tope, del principal y del serial. |
| C6 almacén | En 40 corridas con cortes y daños, Go deja **los mismos bytes en cada archivo**. 2 400 copias dañadas se leen igual, y nada devuelto se pierde (20 semillas de 150 pasos). |
| C7 operaciones | 3 000 operaciones dan los mismos bytes, o el mismo rechazo, que en Python. |
| C7 núcleo de administración | 18 931 casos son iguales en Go y Python (`admin-cases.jsonl.gz`). Hay 3 vectores de firma, comprobados también con `openssl`, se detectan 16 mutaciones y se usa fuzzing. |
| C8 tramas entre nodos | 40 000 tramas dañadas reciben el mismo veredicto en Go y Python. Hay 11 tramas de referencia y se usa fuzzing. |
| A1 servidor DNS | Pasan `test_frontend.py` y DNS-32 a DNS-35 y DNS-41, y Go y Python coinciden en 221 consultas. Sin la información de paquete fallan 4 pruebas. Se usa el detector de carreras. |
| A4 punto de acceso administrativo | Pasan 109 pruebas sobre sockets (SEC-01 a SEC-09), y 5 396 solicitudes son iguales byte a byte a Python (`endpoint-cases.jsonl.gz`). Se detectan 43 de 44 mutaciones, y 4.3 millones de casos de fuzzing nunca dan un 500. |
| A5 disco | Se prueban el contrato del puerto en disco y en memoria, el orden de sincronización y la recuperación entre procesos, con el detector de carreras. |
| A6 eventos y errores | Pasan `test_jsonl_sink.py` y `test_error_hook.py`, portadas. |
| A7 proceso del nodo, A10 | Con procesos reales se comprueban los estados 0, 1 y 2 y la nueva elección tras matar al líder. Cinco nodos corren en vivo (`tests/test_go_live.py`). |
| A8 entorno de ejecución | En tres entornos reales, un POST al líder se sirve por DNS en cada nodo, el reintento se trata como duplicado y un seguidor responde 421. Se recupera tras parar al líder, pasa el detector de carreras y se detectan 4 mutaciones. |
| A9 transporte entre nodos | La primera trama llega tras cinco reinicios seguidos, y llegan 1 600 tramas de 8 emisores. Quitar cualquier regla rompe una prueba. |
| A13 cliente de administración | Pasan las 20 pruebas de conmutación de `test_admin_client.py`, incluida la caída del líder. Se detectan 20 mutaciones. |
| A12 canal de control | Pausa, reanuda y detiene un proceso real, y rechaza tokens inválidos. El arnés conduce cinco nodos Go en CI. |
| T4 envoltorios de fallos | Pasan `test_faults.py`, `test_filefaults.py` y `test_control.py`. Una caída antes del estado duro deja el voto sin escribir. |
