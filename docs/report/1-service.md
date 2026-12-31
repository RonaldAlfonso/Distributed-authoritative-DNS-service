# 1. Servicio y garantías

Esta sección resume el [contrato de comportamiento](../architecture/behavioral-contract.md): clientes, operaciones y resultados prometidos. El
servicio en Go lo cumple igual que el prototipo con Ray.

> **Cómo llegamos aquí.** Los regímenes Fresh y Stale evitan silenciar el DNS en cada cambio de líder
> ([2](0-story.md#2-las-lecturas-no-pueden-esperar-al-líder-tres-regímenes), [sección 0](0-story.md)); el resultado *desconocido* y el ID de
> operación los impuso Ray ([5](0-story.md#5-una-llamada-en-curso-cuando-el-actor-muere-el-resultado-es-desconocido)), y el techo de 100
> escrituras por segundo impide olvidar un ID aún firmado válido ([12](0-story.md#12-ir-más-rápido-rompió-una-garantía-de-seguridad)).

## 1.1 El servicio en un párrafo

DNS autoritativo sobre un grupo fijo de 3, 5, 7 o 9 nodos (5 por defecto, para tolerar dos fallos). Cada nodo responde cada zona desde su copia.
Un administrador escribe por una interfaz firmada. Un cambio se **acepta** cuando una mayoría lo tiene en disco y es **visible** en cada nodo al
aplicarlo. Cada nodo indica si sus datos están al día.

## 1.2 Clientes y operaciones

| Cliente | Operación | Interfaz |
|---------|-----------|----------|
| Resolutor (p. ej. `dig`) | Consultar A, AAAA, CNAME, MX, NS, TXT, SOA o ANY | DNS UDP/TCP, cualquier nodo (5353) |
| Administrador | Crear o borrar zonas y conjuntos de registros; lote atómico de hasta 100 cambios | HTTP/1.0 JSON con HMAC-SHA256, al líder (8800) |
| Administrador | Leer una operación por ID; listar o leer zonas y versiones | Igual, cualquier nodo |
| Operador | Leer rol, régimen, índices, zonas y métricas | Igual, cualquier nodo y régimen |

Cada escritura lleva un **ID de operación** (1 a 64 caracteres, p. ej. un UUID) y opcionalmente `if_version`. La versión de una zona es el índice
en el registro de su último cambio; de ella sale el serial del SOA, igual en todos los nodos.

## 1.3 Lo que observa un cliente

**Cada escritura termina en uno de cuatro resultados,** lo que hace seguro reintentar.

| Resultado | Significado | HTTP | Lo que el cliente puede concluir |
|-----------|-------------|------|----------------------------------|
| **Accepted** | Confirmada en mayoría y aplicada (`applied` o `no_change`) | 200 | Sobrevive a cualquier minoría caída |
| **Rejected** | Confirmada, pero inválida igual en todos (CNAME con otros datos, `if_version` distinto…) | 409 | Nada cambió |
| **Refused** | Nunca entró al registro (malformada, sin firma, no es el líder, sin líder, saturado…) | 400, 401, 403, 409, 413, 421, 429, 503 | No se aplicó; puede reintentar |
| **Unknown** | Sin respuesta a tiempo | 504 o ninguna | Leer `GET /v1/ops/{id}` o reenviar **con el mismo ID** (efecto máximo una vez) |

**La respuesta DNS depende del régimen del nodo:**

| Régimen del nodo | Condición | Respuesta para una zona alojada |
|------------------|-----------|---------------------------------|
| Starting | Comprobando su disco | SERVFAIL (error extendido 14) |
| Fresh | Lease de un líder listo y todo lo anunciado aplicado | Sus datos, con AA |
| Stale | Fresco hace menos de W (30 s) | Última versión aplicada, con AA |
| Expired | No fresco hace más de W, o hash de zona erróneo | SERVFAIL (error extendido 24) |

Fuera de las zonas: REFUSED; nombre inexistente: NXDOMAIN con SOA; nodo saturado: REFUSED sin encolar.

## 1.4 Las garantías

Cada una es refutable por una prueba; el contrato (sección 6) indica cuál.

| # | Garantía |
|---|----------|
| C1 | **Durabilidad** de lo aceptado ante el fallo de cualquier minoría |
| C2 | **Un solo orden** en todos los nodos; tras una partición, hashes iguales |
| C3 | **Versiones atómicas:** un lote se ve entero o no se ve |
| C4 | **Un efecto por ID,** con reintentos y cambios de líder |
| C5 | **Concurrencia definida:** el segundo administrador puede ser Rechazado con motivo |
| C6 | **Visible** en cada nodo fresco en unos dos latidos más un viaje, sin fallos |
| C7 | **Respuestas honestas** según la tabla de regímenes |
| C8 | **Desactualización acotada:** fresco, 500 ms; rancio, W + 500 ms; pasado W, sin respuesta |
| C9 | **Un líder por término,** con todo lo confirmado |
| C10 | **Recuperación antes que autoridad:** no fresco hasta tener lease y ponerse al día |
| C11 | **Daño detectado al arrancar:** una cola rota se repara; otro daño detiene el nodo |
| C12 | **Sobrecarga explícita:** REFUSED o 429 inmediato; nada crece sin límite |
| C13 | **Escribir exige mayoría;** las consultas siguen según C7 y C8 |

Temporizadores, con el reloj monotónico de cada nodo: latido H = 100 ms, elección de 1 a 2 s, lease L = 300 ms, el líder deja de dar leases tras
S = 300 ms y renuncia tras Q = 800 ms sin mayoría, W = 30 s. El nodo rechaza valores inseguros (S + L < E_min, S ≤ Q < E_min).

## 1.5 Dos fallos a la vez

El curso exige *mantener la funcionalidad del lado del cliente y recuperarse cuando dos componentes cualesquiera fallan simultáneamente*. Con cinco
nodos, dos caídos dejan una mayoría de tres: eligen líder, siguen escribiendo (C13) y respondiendo frescos; los caídos vuelven desde sus archivos
(C10). Un nodo es un proceso en un contenedor, así que fallos de procesos son el mismo caso; la sección 5 cubre cada par. Lo comprueba
`tests/test_deploy.py`, `GoDockerDeploymentTest`, en CI ("Five Go containers take writes and survive two failures at once").

## 1.6 Lo que no se promete

Lecturas linealizables (C8 es la cota); escrituras sin mayoría; cambiar el grupo en ejecución; recursión, DNSSEC, delegación, comodines,
transferencias o DNS UPDATE; defensa ante un nodo que miente o un disco que confirma sin escribir. Límites conocidos: contrato, sección 7.1.
