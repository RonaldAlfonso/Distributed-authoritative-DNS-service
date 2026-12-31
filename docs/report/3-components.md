# 3. Perfiles de los componentes

Cada perfil responde, en el orden que pide el curso, qué hace el componente, dónde corre, qué recibe y produce, qué estado y
dependencias tiene, cómo decide y por qué, cómo maneja los fallos y qué evidencia lo respalda.

**El núcleo** (C1 a C8) corre en la goroutine del bucle (el códec DNS, el resolvedor y la vista, en las goroutines DNS, sobre valores
inmutables) y no hace entrada ni salida (`native/boundary_test.go`). Por eso **no falla como un proceso o un disco**: rechaza una
entrada mala como un valor, o una invariante rota detiene el nodo con el motivo (acción `Stop`).

C5 y C7 son un componente del [mapa](../architecture/component-map.md) cada uno, con el código Go en dos paquetes. Las pruebas de Python
citadas (`tests/test_zonestate.py`, `tests/test_resolver.py`, …) tienen sus versiones portadas en `native/internal/<package>/*_test.go`
(por ejemplo `internal/zone/zonestate_test.go`, `internal/resolver/resolver_test.go`, `internal/dnsserver/server_test.go`), y ambas
reproducen `tests/golden/`.

| Capa | Componentes |
|-------|------------|
| El núcleo: lo que el servicio decide | [C1 datos DNS](#c1-datos-dns-internaldns) · [C2 zonas](#c2-zonas-internalzone) · [C3 resolvedor](#c3-resolvedor-internalresolver) · [C4 nodo](#c4-nodo-internalnode) · [C5 Raft](#c5-raft-internalraft) · [C5 estado replicado](#c5-estado-replicado-internalstate) · [C6 almacén](#c6-almacén-internalstore) · [C7 operaciones](#c7-operaciones-internalops) · [C7 núcleo de administración](#c7-núcleo-de-administración-internaladmin) · [C8 tramas](#c8-tramas-entre-nodos-internalmsg-internalcanonical) |
| Los adaptadores: cómo toca el mundo | [A1 servidor DNS](#a1-servidor-dns-internaldnsserver) · [A4 punto de acceso de administración](#a4-punto-de-acceso-administrativo-internaladminhttp) · [A5 disco](#a5-disco-internalfsstore) · [A6 eventos](#a6-eventos-y-errores-internalobs) · [A7 proceso del nodo](#a7-proceso-del-nodo-cmdp18-node-y-a10-configuración-internalconfig) · [A8 entorno de ejecución](#a8-entorno-de-ejecución-internalruntime) · [A9 transporte](#a9-transporte-entre-nodos-internaltransport) |
| Fuera de los nodos, mantenido en Python | [A13 cliente de administración](#a13-cliente-de-administración-p18adaptersadmin_client) |
| Solo para pruebas | [A12 canal de control](#a12-canal-de-control-internalcontrol) · [T4 envoltorios de fallos](#t4-envoltorios-de-fallos-internalfaults) |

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
| **Responsabilidad** | Nombres de dominio, códec DNS y formas canónicas (RFC 4034 §6) para hashes y comparaciones |
| **Ubicación** | Cada nodo: lo usan el resolvedor (goroutines DNS) y la máquina de estados (bucle) |
| **Entradas → salidas** | Bytes ↔ mensaje tipado (o error), con compresión de nombres; valor → bytes canónicos y resumen de 256 bits |
| **Estado propio** | Ninguno: todo valor es inmutable |
| **Dependencias** | Solo la biblioteca estándar |
| **Protocolo** | RFC 1035 §4.1–4.2 y RFC 2181; nombres comparados sin distinguir mayúsculas, conservando su grafía |
| **Cómo decide** | Nunca entra en pánico. Punteros solo hacia atrás, como máximo 8 por nombre más 64; etiquetas de 1 a 63 octetos, nombres de hasta 255 |
| **Por qué** | Lee bytes de cualquiera: los bucles acotados impiden una denegación de servicio y los errores como valores aíslan cada paquete |
| **Fallo propio / de una dependencia** | Solo entrada mala: un error, que C3 convierte en FORMERR o en silencio |
| **Evidencia** | 4 061 mensajes y 3 000 rdata iguales en Go y Python, textos de error incluidos (`core-cases.jsonl.gz`); fuzzing |

## C2 zonas (`internal/zone`)

| Campo | |
|-------|-|
| **Responsabilidad** | La zona como valor inmutable, sus reglas de validez y su hash (carril B); los archivos maestros (carril A) |
| **Ubicación** | Cada nodo: la construye el bucle, la lee el resolvedor |
| **Entradas → salidas** | Conjuntos de registros → zona o regla violada (`cname_conflict`, `soa_invalid`, ...); cambio → zona nueva que comparte lo no tocado; zona → hash |
| **Estado propio** | Ninguno; cada zona guarda la suma acumulada de los resúmenes de sus conjuntos |
| **Dependencias** | C1 |
| **Protocolo** | SHA-256 sobre `P18-ZH2`, ápice, número de conjuntos y suma módulo 2^256 de sus resúmenes: no depende del orden |
| **Cómo decide** | Un cambio comprueba solo lo que puede romper (conjunto nuevo, máximo 10 000 registros, propietario); deduplica conservando la primera grafía |
| **Por qué** | Inmutable: se lee sin cerrojo. Hash aditivo: dos resúmenes por cambio, tan barato que viaja en cada latido |
| **Fallo propio / de una dependencia** | Una regla violada es un valor con código, que da un Rejected idéntico en todos los nodos |
| **Evidencia** | Hashes y resultados de 40 corridas iguales a Python; `test_zonestate.py`; mutaciones de la regla CNAME y del hash detectadas |

## C3 resolvedor (`internal/resolver`)

**Qué responde un nodo según su régimen.** Un nodo pasa a Stale si deja de oír a un líder listo, y a Expired si eso dura más de W.
Vuelve a Fresh al recibir un lease y aplicar lo anunciado.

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
| **Responsabilidad** | Consulta y hora → respuesta (o ninguna), a partir de la vista del nodo |
| **Ubicación** | Cada nodo, en las goroutines de A1; lee la vista publicada, nunca el bucle |
| **Entradas → salidas** | Vista, hora, consulta y si llegó por UDP → respuesta; nada ante un datagrama truncado o una respuesta. `Refused` arma el REFUSED de A1 con la cola llena |
| **Estado propio** | Ninguno: la vista es inmutable |
| **Dependencias** | C1, C2, la vista de C4 |
| **Protocolo** | RFC 1035, 2181, 2308, 8020, 6891 (EDNS(0), anuncia 1 232 octetos) y 8914. Hasta 512 octetos por UDP (o lo anunciado, máximo 1 232) y 65 535 por TCP |
| **Cómo decide** | **Primero el régimen:** Starting → SERVFAIL; fuera de zona → REFUSED; Expired o zona divergente → SERVFAIL; Fresh y Stale responden. **Luego la zona:** datos, NODATA o NXDOMAIN; CNAME hasta 16 eslabones. Si no cabe, recorta adicionales y conjuntos enteros, con TC |
| **Por qué** | El régimen hace visible el contrato (C7, C8). Una función pura de una vista inmutable responde en paralelo sin cerrojo ni cambios a medias, y se comparó con Python byte a byte |
| **Fallo propio / de una dependencia** | Solo entrada mala: FORMERR, NOTIMP, BADVERS o REFUSED según el caso; nunca entra en pánico |
| **Evidencia** | 9 814 consultas con semilla dan los mismos bytes en Go y Python (`resolver-cases.jsonl.gz`); 48 pruebas de `test_resolver.py`; 4 mutaciones detectadas; fuzzing, 2.6 millones de ejecuciones |

## C4 nodo (`internal/node`)

| Campo | |
|-------|-|
| **Responsabilidad** | Función de eventos a acciones que une Raft, estado, almacén y tramas: acepta escrituras, calcula el régimen, publica la vista, compara hashes, toma instantáneas |
| **Ubicación** | Cada nodo, solo en el bucle |
| **Entradas → salidas** | Tic, trama, lote administrativo, lectura, instantánea lista → tramas, respuestas, vista, instantánea, detenerse |
| **Estado propio** | Raft y máquina de estados; solicitudes en espera; zonas divergentes; cubo de fichas de escritura; última hora al día |
| **Dependencias** | C5, C6, C7 operaciones, C8; reloj, aleatoriedad y disco solo como puertos |
| **Protocolo** | Solo escribe un líder que confirmó una entrada de su término. Un ID ya visto devuelve el resultado registrado; un lote es una escritura y una trama por par |
| **Cómo decide** | **Al día hasta:** seguidor, fin del lease (si aplicó lo anunciado); líder, (mayoría − 1)-ésimo acuse + S. **Unknown** si pierde el liderazgo o no aplica en 5 s. **Instantánea** cada 1 000 entradas |
| **Por qué** | Una función pura se conduce con simulador y trazas: así se probó Go igual a Python. El régimen sale de lo que el propio nodo sabe |
| **Fallo propio / de una dependencia** | Error de disco o invariante rota: se detiene con el motivo. Líder sin mayoría: deja de estar fresco tras S y renuncia tras Q |
| **Evidencia** | 31 045 eventos del simulador de Python dan las mismas acciones, tramas y archivos en Go; tres nodos Go sobreviven a la caída del líder; 14 mutaciones detectadas |

## C5 Raft (`internal/raft`)

> **Cómo llegamos aquí.** La marca `ready` vino de un líder reiniciado que anunció una confirmación no ganada ([7](0-story.md#7-la-primera-corrida-de-caos-un-líder-reiniciado-anunció-una-confirmación-que-no-se-había-ganado)). S y Q son dos temporizadores porque uno solo depuso a un líder pausado 300 ms en 6 corridas de 10 ([11](0-story.md#11-segunda-auditoría-un-temporizador-hacía-dos-trabajos)).

**Los papeles de un nodo en Raft.** Con Pre-Vote un nodo pregunta si lo votarían antes de subir el término, así que uno que estuvo aislado
no tumba al líder al volver.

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
| **Responsabilidad** | Un único orden de entradas: elección, replicación, confirmación, instantáneas y lease del seguidor |
| **Ubicación** | Cada nodo, en el bucle |
| **Entradas → salidas** | Tic, mensajes, propuestas → mensajes, entradas confirmadas en orden, escrituras al almacén |
| **Estado propio** | En disco: término, voto, registro. En memoria: papel, confirmación, índices por seguidor, lease, acuses |
| **Dependencias** | Puerto de almacenamiento (duradero al retornar), plazos aleatorios, instantáneas del nodo |
| **Protocolo** | PreVote, RequestVote, AppendEntries (con la marca de líder listo), InstallSnapshot en fragmentos de 256 KiB con SHA-256. Un líder nuevo queda listo al confirmar su no-op |
| **Cómo decide** | Elección tras 1 a 2 s sin líder, si una mayoría votaría. Voto en disco antes de enviarlo. Confirma con mayoría y término actual. Lease: L desde un latido de líder listo; líder al día con mayoría dentro de S, renuncia tras Q |
| **Por qué** | Seguridad demostrable caso por caso y tolerancia a cualquier minoría caída. S + L < E_min: el lease vence antes de que pueda haber otro líder (DS-02 sección 3) |
| **Fallo propio / de una dependencia** | Un fallo de almacenamiento lo detiene antes de enviar nada que dependa de él. Pérdida, duplicado y desorden de mensajes son parte del protocolo |
| **Evidencia** | 86 148 llamadas en 10 corridas de caos, idénticas en Go; invariantes del simulador en 20 semillas en CI y 300 a mano (`P18_SEEDS=300`) |

## C5 estado replicado (`internal/state`)

> **Cómo llegamos aquí.** La deduplicación guarda las últimas 100 000 operaciones por orden del registro, sin reloj, después de que un líder adelantado un día aplicara dos veces un reintento ([10](0-story.md#10-primera-auditoría-ningún-invariante-roto-seis-maneras-de-detener-un-nodo)). El límite de escritura la protege ([12](0-story.md#12-ir-más-rápido-rompió-una-garantía-de-seguridad)).

| Campo | |
|-------|-|
| **Responsabilidad** | Aplicar las entradas confirmadas a las zonas de forma determinista; deduplicar; serializar el estado como instantánea |
| **Ubicación** | Cada nodo, en el bucle |
| **Entradas → salidas** | Entrada → resultado (applied, no_change, rechazo o el de un duplicado); estado → instantánea en JSON canónico, idéntica en todos los nodos |
| **Estado propio** | Zonas (máximo 64) y los últimos 100 000 IDs, por índice del registro |
| **Dependencias** | C1, C2, C7 operaciones, JSON canónico |
| **Protocolo** | Entrada = ID, principal, hora y operación normalizada. Versión de zona = índice de su último cambio; serial del SOA = ese índice módulo 2^32 |
| **Cómo decide** | Solo usa entrada y estado. Un lote se aplica entero o nada. ID repetido igual → primer resultado; distinto → `id_reused`. Defecto al aplicar → `internal_error` en todos |
| **Por qué** | Determinismo: mismas entradas, mismas zonas. Olvidar por índice y no por reloj: todos olvidan los mismos IDs |
| **Fallo propio / de una dependencia** | Una entrada fuera de orden detiene el nodo. Entradas o instantáneas dañadas se rechazan; una instantánea se valida entera antes de usarse |
| **Evidencia** | 40 corridas y 548 instantáneas, casi todas dañadas, iguales a Python; mutaciones del tope, del principal y del serial detectadas |

## C6 almacén (`internal/store`)

| Campo | |
|-------|-|
| **Responsabilidad** | Los archivos del nodo (estado duro, registro, instantáneas, pista, `meta`) y la recuperación al arrancar (DS-03 sección 6) |
| **Ubicación** | Cada nodo, en el bucle, a través de `FileStore` |
| **Entradas → salidas** | Escrituras de Raft → registros duraderos al retornar; al arrancar, archivos → estado restaurado y reparaciones hechas |
| **Estado propio** | Los archivos bajo `<data>/store` |
| **Dependencias** | `FileStore` (A5, o uno en memoria en pruebas) |
| **Protocolo** | Registro: longitud, CRC-32 y carga. Instantánea: `P18SNAP1`, longitud, cuerpo y SHA-256. Segmentos de 8 MiB; se conservan dos instantáneas |
| **Cómo decide** | Vuelca y borra en un orden que nunca deja huecos. Al arrancar **comprueba todo antes de reparar**: corta una cola rota; un daño en medio detiene el nodo |
| **Por qué** | No votar ni responder desde archivos no confiables (C11) y conservarlos intactos para el diagnóstico |
| **Fallo propio / de una dependencia** | Una escritura fallida vuelve a Raft, que detiene el nodo. Tras una caída, la recuperación repara la cola o rechaza |
| **Evidencia** | 40 corridas con cortes y daños: **los mismos bytes en cada archivo** en Go; 2 400 copias dañadas se leen igual; nada devuelto se pierde (20 semillas de 150 pasos) |

## C7 operaciones (`internal/ops`)

| Campo | |
|-------|-|
| **Responsabilidad** | Operaciones administrativas tipadas y normalizadas: zonas, conjuntos de registros, lotes de hasta 100 |
| **Ubicación** | Cada nodo: las construye A4, las aplica la máquina de estados |
| **Entradas → salidas** | JSON → operación o motivo de rechazo; operación → bytes canónicos y SHA-256 |
| **Estado propio** | Ninguno |
| **Dependencias** | C1, C2, JSON canónico |
| **Protocolo** | Valores deduplicados y ordenados; serial del SOA del cliente a 0; rdata en hexadecimal |
| **Cómo decide** | Solicitudes equivalentes dan los mismos bytes; lo que depende de la zona lo decide la máquina de estados |
| **Por qué** | Normalizar en el borde hace exacta la deduplicación de C4 y C5 |
| **Fallo propio / de una dependencia** | Solo entrada mala, rechazada con el motivo |
| **Evidencia** | 3 000 operaciones dan los mismos bytes, o el mismo rechazo, que en Python |

## C7 núcleo de administración (`internal/admin`)

| Campo | |
|-------|-|
| **Responsabilidad** | La interfaz administrativa como valores: operaciones y respuestas, firmas, claves y permisos, límite de fallos, auditoría encadenada, HTTP/1.0 |
| **Ubicación** | Cada nodo, en las goroutines de A4; las claves se leen al arrancar |
| **Entradas → salidas** | Cuerpo → operación; resultado → respuesta de DS-03 7.1; solicitud firmada → identidad, o `too_large`, `unauthenticated`, `bad_time`; permiso → sí o no; solicitud → línea de auditoría encadenada |
| **Estado propio** | Solo los fallos por dirección (`FailureLimit`, máximo 4 096), que guarda A4 |
| **Dependencias** | C1, C7 operaciones, JSON canónico |
| **Protocolo** | DS-03 8: HMAC-SHA256 en `X-P18-Signature` sobre método, ruta, hora, clave y hash del cuerpo; respuesta firmada en `X-P18-Response-Signature`. Claves en `admin-keys.json` con permisos `read`, `write`, `zone_admin`. Cuerpo de hasta 256 KiB |
| **Cómo decide** | Orden de DS-03 8.2: tamaño, clave, firma (tiempo constante), hora a menos de 300 s. 20 fallos en un minuto bloquean la dirección un minuto. El archivo de claves se rechaza entero ante un defecto; una cabecera ambigua, con su código HTTP |
| **Por qué** | Un MAC por solicitud evita certificados; campos de forma única y respuesta ligada a su solicitud impiden colisiones y reproducciones. Una repetición lleva el mismo ID, con un solo efecto (C4) |
| **Fallo propio / de una dependencia** | Solo entrada mala. La cadena delata una línea cambiada, borrada o insertada, pero no está firmada ni detecta cortes al final |
| **Evidencia** | 18 931 casos iguales en Go y Python (`admin-cases.jsonl.gz`); 3 vectores de firma, también con `openssl`; 16 mutaciones detectadas; fuzzing |

## C8 tramas entre nodos (`internal/msg`, `internal/canonical`)

| Campo | |
|-------|-|
| **Responsabilidad** | El protocolo entre nodos: los ocho mensajes de Raft como tramas; JSON canónico |
| **Ubicación** | Cada nodo, en el bucle |
| **Entradas → salidas** | Mensaje → trama; trama → mensaje y emisor, o motivo de descarte (`bad_mac`, `wrong_cluster`, ...) |
| **Estado propio** | Secuencia propia; por par, último número de arranque y secuencia vistos |
| **Dependencias** | La máquina de estados, para validar la operación de una entrada |
| **Protocolo** | Cabecera de 12 bytes (`P18N`), cuerpo JSON canónico (grupo, emisor, arranque, secuencia) y HMAC-SHA256 con la clave del clúster |
| **Cómo decide** | Descarta tramas de otro grupo, con MAC malo, no canónicas o de un proceso anterior del par. Un latido repetido no extiende el lease |
| **Por qué** | Una codificación exacta define MAC y hashes y permite comparar byte a byte; el número de arranque separa las vidas de un par |
| **Fallo propio / de una dependencia** | Las tramas malas se descartan y cuentan; Raft tolera la pérdida |
| **Evidencia** | 40 000 tramas dañadas reciben el mismo veredicto en Go y Python; 11 tramas de referencia; fuzzing |

---

## A1 servidor DNS (`internal/dnsserver`)

| Campo | |
|-------|-|
| **Responsabilidad** | Servir DNS por UDP y TCP a través de C3 y aguantar cualquier carga |
| **Ubicación** | Cada nodo: lector UDP, un trabajador por CPU, aceptador TCP. Solo comparte la vista con el bucle |
| **Entradas → salidas** | Consultas → respuestas desde la dirección consultada; contadores para `/v1/metrics` |
| **Estado propio** | Sockets, cola de 1 024 datagramas, conexiones TCP, contadores |
| **Dependencias** | C3; la vista de A8 y el reloj |
| **Protocolo** | DNS por UDP y TCP (RFC 1035 4.2). Origen fijado con `IP_PKTINFO`/`IPV6_RECVPKTINFO` (R3.11) |
| **Cómo decide** | Cola llena → REFUSED inmediato. TCP: 150 conexiones, 16 por dirección; cierra las inactivas (2 s sin datos, 10 s inactiva). Cada consulta usa la vista y la hora del momento |
| **Por qué** | La inundación le cuesta al que inunda (C12, R3.12). Un resolvedor ignora respuestas que vienen de otra dirección |
| **Fallo propio / de una dependencia** | Nada termina el servicio: un pánico responde SERVFAIL; los fallos de red se reintentan con espera de 50 ms a 1 s; todo va a A6 |
| **Evidencia** | `test_frontend.py` y DNS-32 a DNS-35, DNS-41; Go y Python iguales en 221 consultas; sin la información de paquete fallan 4 pruebas; detector de carreras |

## A4 punto de acceso administrativo (`internal/adminhttp`)

> **Cómo llegamos aquí.** Un servidor propio, no `net/http`, porque el estándar dejó sin tiempo al bucle ([15](0-story.md#15-nuestro-propio-servidor-http)). Solo los registros de escrituras esperan un fsync, tras descubrir que cada rechazo costaba uno ([19](0-story.md#19-cada-solicitud-rechazada-costaba-un-fsync)).

| Campo | |
|-------|-|
| **Responsabilidad** | Servir la interfaz administrativa por HTTP/1.0: comprobar, pasar al nodo, responder, auditar; construir las métricas |
| **Ubicación** | Cada nodo: un aceptador y 8 trabajadores; llega al bucle solo por A8 |
| **Entradas → salidas** | `GET /v1/status`, `/v1/metrics`, `/v1/zones`, `/v1/ops/{id}` y `POST /v1/ops` → JSON de DS-03 7.1, firmado; una línea de `audit.log` por solicitud |
| **Estado propio** | Cola de 32 conexiones, 256 cabeceras pendientes (32 por dirección), fallos por dirección, caché de 8 zonas, archivo de auditoría |
| **Dependencias** | C7; A8 (`Admin`, `Read`, `Stats`, `StoppedReason`); A5 |
| **Protocolo** | Una escritura resulta aceptada, rechazada, denegada (`not_leader` con el líder, `no_leader`, `not_ready`, `rate_limited`) o desconocida (se resuelve con `/v1/ops/{id}`). Bytes idénticos a los del nodo Python |
| **Cómo decide** | Dirección bloqueada → 429 sin leer; cabecera y clave antes del cuerpo; luego firma, hora, permiso y nodo. Lectura sin respuesta en 5 s → 503, nunca 404. Escrituras auditadas con fsync antes de responder; lecturas y rechazos en el volcado siguiente (≤ 1 s). Auditoría rotada a 64 MiB, máximo 8 archivos |
| **Por qué** | Un 404 invitaría a reenviar con otro ID (C4). Ninguna respuesta sale sin su registro, y los rechazos se registran sin costar fsyncs. La sobrecarga se convierte en un 429 (C12) |
| **Fallo propio / de una dependencia** | Pánico → 500, registrado (A6). Auditoría irreparable → 500 para todo lo siguiente. Un cliente lento tiene 5 s para la cabecera y 10 s por cuerpo detenido |
| **Evidencia** | 109 pruebas sobre sockets (SEC-01 a SEC-09); 5 396 solicitudes iguales byte a byte a Python (`endpoint-cases.jsonl.gz`); 43 de 44 mutaciones detectadas; fuzzing, 4.3 millones: nunca un 500 |

## A5 disco (`internal/fsstore`)

| Campo | |
|-------|-|
| **Responsabilidad** | El puerto `FileStore` sobre un directorio real |
| **Ubicación** | Cada nodo: lo usan el almacén y la auditoría de A4 |
| **Entradas → salidas** | Llamadas → archivos, duraderos cuando `Flush` o `Replace` retornan |
| **Estado propio** | Hasta 8 descriptores abiertos; directorios ya sincronizados |
| **Dependencias** | El sistema operativo y su disco |
| **Protocolo** | DS-03 6.3: sincroniza con el mismo descriptor que escribió, y los directorios; `Replace` escribe `<path>.tmp` y renombra |
| **Cómo decide** | Pasados 8 archivos, sincroniza y cierra el más antiguo, para no perder su error |
| **Por qué** | En Linux un error diferido se reporta una sola vez, al descriptor abierto; un renombrado sin sincronizar puede deshacerse |
| **Fallo propio / de una dependencia** | Todo fallo se devuelve, sin reintento; el almacén detiene el nodo |
| **Evidencia** | Contrato del puerto en disco y en memoria; orden de sincronización; detector de carreras; recuperación entre procesos |

## A6 eventos y errores (`internal/obs`)

| Campo | |
|-------|-|
| **Responsabilidad** | Eventos JSON hacia `<data>/events.jsonl` y la salida estándar; eventos de error |
| **Ubicación** | Cada nodo, desde cualquier goroutine |
| **Entradas → salidas** | Registro → línea con hora; fallo → evento `error` |
| **Estado propio** | Archivo, tamaño y conteos |
| **Dependencias** | El disco |
| **Protocolo** | Un JSON por línea; el juez de escenarios sigue cada operación por su ID |
| **Cómo decide** | Rota a `.1` antes de 64 MiB; máximo 20 eventos de error por segundo |
| **Por qué** | Son la evidencia de una corrida, pero nunca deben frenar al nodo |
| **Fallo propio / de una dependencia** | Nunca falla: lo que no se escribe se cuenta |
| **Evidencia** | `test_jsonl_sink.py` y `test_error_hook.py`, portadas |

## A7 proceso del nodo (`cmd/p18-node`) y A10 configuración (`internal/config`)

| Campo | |
|-------|-|
| **Responsabilidad** | El nodo como proceso: configurarse, recuperarse, abrir puertos y correr hasta la orden de parar |
| **Ubicación** | Un proceso por nodo, uno por contenedor |
| **Entradas → salidas** | Banderas de `server.py` (`--id`, `--peer`, `--bootstrap`, `--data`, ...) → nodo en marcha, línea `ready` y estado de salida |
| **Estado propio** | Ninguno propio |
| **Dependencias** | Todos los adaptadores; los archivos bajo `--data` |
| **Protocolo** | [node-process.md](../architecture/node-process.md): sale con 0 ante SIGTERM/SIGINT, 1 con archivos no confiables o nodo detenido, 2 ante configuración inválida |
| **Cómo decide** | Rechaza claves legibles por otros y temporizadores que violan S + L < E_min o S ≤ Q < E_min. Un nodo detenido sigue en pie para explicar por qué |
| **Por qué** | La misma interfaz que el nodo Python permite el mismo arnés y despliegue. El grupo es la configuración (A10) |
| **Fallo propio / de una dependencia** | Una caída es una caída: el siguiente proceso se recupera de `--data`, sin `--bootstrap` |
| **Evidencia** | Procesos reales: estados 0, 1 y 2; nueva elección tras matar al líder; cinco nodos en vivo (`tests/test_go_live.py`) |

## A8 entorno de ejecución (`internal/runtime`)

> **Cómo llegamos aquí.** La regla de manejar una trama con su hora de llegada, antes del tic, faltó tres veces: en Ray, en el `select` de Go y en una cola de más de 64 tramas ([8](0-story.md#8-un-nodo-en-pausa-despertó-y-afirmó-estar-al-día-la-primera-vez), [18](0-story.md#18-go-como-traducción-comprobada-contra-python), [22](0-story.md#22-un-nodo-en-pausa-afirmó-estar-al-día-la-tercera-vez-y-un-juez-que-se-equivocaba-con-los-relojes)).

| Campo | |
|-------|-|
| **Responsabilidad** | Ejecutar el núcleo con colas acotadas; arrancar y detener A1 y A4; abrir la auditoría |
| **Ubicación** | Cada nodo: el bucle, una goroutine emisora por par y una para instantáneas |
| **Entradas → salidas** | Tramas, solicitudes y reloj → núcleo; acciones → tramas, respuestas, vista, instantáneas |
| **Estado propio** | Buzón de 1 024 tramas, cola administrativa de 256, 64 tramas por par, vista publicada |
| **Dependencias** | C4, A9, A5, A1, A4 (`*Runtime` es el `adminhttp.Node`) |
| **Protocolo** | Por vuelta: las tramas llegadas, con su hora de llegada y antes del tic (SC-11c); hasta 32 solicitudes en lote; un tic cada 10 ms. El reloj del núcleo nunca retrocede |
| **Cómo decide** | Buzón lleno: descarta lo más nuevo. Cola administrativa llena: `rate_limited`. Un AppendEntries nuevo reemplaza al pendiente del mismo par |
| **Por qué** | Un solo dueño evita cerrojos; las colas acotadas responden a la sobrecarga (C12); un par muerto no frena a los demás |
| **Fallo propio / de una dependencia** | Pánico en el bucle: detiene el nodo y responde a todos. Pánico del transporte: cuesta una trama |
| **Evidencia** | Tres entornos reales: un POST al líder se sirve por DNS en cada nodo, el reintento es duplicado, un seguidor responde 421; recuperación tras parar al líder; detector de carreras; 4 mutaciones detectadas |

## A9 transporte entre nodos (`internal/transport`)

> **Cómo llegamos aquí.** Una conexión inactiva se comprueba antes de escribir porque el sistema operativo acepta la primera escritura en una conexión cerrada por el par, y esa trama perdida costó una segunda ronda de elección ([14](0-story.md#14-nuestras-propias-tramas-sobre-tcp-y-el-bug-que-ray-había-ocultado)).

| Campo | |
|-------|-|
| **Responsabilidad** | Mover tramas entre nodos por TCP |
| **Ubicación** | Cada nodo: un emisor por par y un servidor con una goroutine por conexión |
| **Entradas → salidas** | `Send(peer, frame)` → bytes; bytes → `Deliver(frame)` al buzón de A8 |
| **Estado propio** | Una conexión por par; último intento fallido |
| **Dependencias** | La red |
| **Protocolo** | Longitud de 4 bytes big-endian y la trama; nada de vuelta |
| **Cómo decide** | Reabre antes de escribir una conexión cerrada por el par; reintenta una vez; un par caído cuesta como máximo 0.5 s y un intento cada 0.25 s; máximo 64 conexiones |
| **Por qué** | Sin la primera regla se perdía el primer voto tras un reinicio. `Send` nunca falla: Raft reenvía |
| **Fallo propio / de una dependencia** | Lo perdido se cuenta; una aceptación fallida se reintenta con espera de hasta 1 s |
| **Evidencia** | La primera trama llega tras cinco reinicios seguidos; 1 600 tramas de 8 emisores llegan; quitar cada regla rompe una prueba |

---

## A13 cliente de administración (`p18.adapters.admin_client`)

| Campo | |
|-------|-|
| **Responsabilidad** | Administrar el grupo: firmar, verificar respuestas y hallar el nodo que acepta, aunque falle el líder |
| **Ubicación** | Fuera del grupo (`python3 -m p18.adapters.admin_client`). Sigue en Python: solo habla HTTP y A4 responde igual byte a byte |
| **Entradas → salidas** | Nodos (`--node`), credenciales y comando (`status`, `zones`, `zone`, `op`, `submit`) → JSON verificado; sale con 0 (2xx), 1 (otra respuesta) o 2 (ninguna confiable) |
| **Estado propio** | El orden de consulta, aprendido; nada en disco |
| **Dependencias** | A4 de cada nodo; las firmas de C7 (`p18.core.auth`) |
| **Protocolo** | DS-03 7.1 y 8.2: cada intento firmado y su respuesta verificada; el mismo `{"id", "op"}` en cada intento |
| **Cómo decide** | Sigue a `not_leader`; deja al final nodos mudos o no confiables; reintenta `no_leader`, `rate_limited` y Unknown tras consultar a todos (espera de 0.25 s a 2 s); lo demás es final; plazo de 60 s |
| **Por qué** | No hace falta saber quién lidera; reenviar es seguro con el mismo ID (C4, C5); sin firma, un "aceptada" podría ser falso |
| **Fallo propio / de una dependencia** | Si muere, repetir el comando da el resultado registrado; si fallan todos los nodos, sale con 2; un Unknown lo resuelve `op ID` |
| **Evidencia** | `test_admin_client.py`; 20 pruebas de conmutación, incluida la caída del líder; 20 mutaciones detectadas |

---

## A12 canal de control (`internal/control`)

| Campo | |
|-------|-|
| **Responsabilidad** | Dar al arnés acceso a un nodo de pruebas: estado, DNS con régimen, fallos, contadores, parada |
| **Ubicación** | Solo con `--faults --control HOST:PORT --control-token-file F`; nunca en un despliegue |
| **Entradas → salidas** | Una solicitud JSON por línea → una respuesta JSON por línea |
| **Estado propio** | El token |
| **Dependencias** | A8, T4 |
| **Protocolo** | `{"token", "cmd", ...}` → `{"ok": true, "data"}` o `{"ok": false, "error"}`; máximo 64 KiB |
| **Cómo decide** | El token, de un archivo privado, se compara en tiempo constante antes de mirar la orden |
| **Por qué** | Permite romper un proceso real y ver su interior, sin que eso sea posible en un despliegue |
| **Fallo propio / de una dependencia** | Una orden fallida es una respuesta con error; un nodo que no contesta a tiempo es "sin respuesta" |
| **Evidencia** | Pausa, reanuda y detiene un proceso real; rechaza tokens malos; el arnés conduce cinco nodos Go en CI |

## T4 envoltorios de fallos (`internal/faults`)

| Campo | |
|-------|-|
| **Responsabilidad** | Inyectar fallos en el transporte, el reloj, el disco y el bucle |
| **Ubicación** | Solo un nodo arrancado con `--faults` |
| **Entradas → salidas** | Órdenes (`block`, `loss`, `delay`, `drift`, `pause`, `crash_at`, `fail_after`, ...) → el nodo se comporta así; estado de los fallos |
| **Estado propio** | Pares bloqueados, tasas, deriva, pausa, punto de caída |
| **Dependencias** | El transporte, el reloj y el `FileStore` del nodo |
| **Protocolo** | Como los envoltorios de Python: los escenarios corren sin cambios |
| **Cómo decide** | Una semilla hace repetible la corrida; un punto de caída termina con 137 la n-ésima vez |
| **Por qué** | Llega a donde un proxy no llega: el disco y el reloj |
| **Fallo propio / de una dependencia** | Una orden mala se rechaza sin efecto |
| **Evidencia** | `test_faults.py`, `test_filefaults.py`, `test_control.py`; una caída antes del estado duro deja el voto sin escribir |
