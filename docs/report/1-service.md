# 1. Servicio y garantías

Esta sección resume el [contrato de comportamiento](../architecture/behavioral-contract.md): clientes, operaciones y resultados prometidos. El
servicio en Go lo cumple igual que el prototipo con Ray.

> **Cómo llegamos aquí.** Los regímenes Fresh y Stale evitan silenciar el DNS en cada cambio de líder
> ([2](0-story.md#2-las-lecturas-no-pueden-esperar-al-líder-tres-regímenes), [sección 0](0-story.md)); el resultado *desconocido* y el ID de
> operación los impuso Ray ([5](0-story.md#5-una-llamada-en-curso-cuando-el-actor-muere-el-resultado-es-desconocido)), y el techo de 100
> escrituras por segundo impide olvidar un ID cuya firma aún es válida ([12](0-story.md#12-ir-más-rápido-rompió-una-garantía-de-seguridad)).

## 1.1 El servicio en un párrafo

El servicio es un DNS autoritativo sobre un grupo fijo de 3, 5, 7 o 9 nodos (5 por defecto, para tolerar dos fallos). Cada nodo responde cada zona desde su copia.
Un administrador escribe por una interfaz firmada. Un cambio se **acepta** cuando una mayoría lo tiene en disco y es **visible** en cada nodo al
aplicarlo. Cada nodo indica si sus datos están al día.

## 1.2 Clientes y operaciones

| Cliente | Operación | Interfaz |
|---------|-----------|----------|
| Resolvedor (p. ej. `dig`) | Consultar A, AAAA, CNAME, MX, NS, TXT, SOA o ANY | DNS UDP/TCP, cualquier nodo (5353) |
| Administrador | Crear o borrar zonas y conjuntos de registros; lote atómico de hasta 100 cambios | HTTP/1.0 JSON con HMAC-SHA256, al líder (8800) |
| Administrador | Leer una operación por ID; listar o leer zonas y versiones | La misma, en cualquier nodo |
| Operador | Leer rol, régimen, índices, zonas y métricas | La misma, en cualquier nodo y régimen |

Cada escritura lleva un **ID de operación** (1 a 64 caracteres, p. ej. un UUID) y opcionalmente `if_version`. La versión de una zona es el índice
en el registro de su último cambio; de ella sale el serial del SOA, igual en todos los nodos.

## 1.3 Lo que observa un cliente

**Cada escritura termina en uno de cuatro resultados,** lo que hace seguro reintentar.

| Resultado | Significado | HTTP | Lo que el cliente puede concluir |
|-----------|-------------|------|----------------------------------|
| **Accepted** | Confirmada en mayoría y aplicada (`applied` o `no_change`) | 200 | Sobrevive a cualquier minoría caída |
| **Rejected** | Confirmada, pero inválida igual en todos (CNAME con otros datos, `if_version` distinto…) | 409 | Nada cambió |
| **Refused** | Nunca entró al registro (malformada, sin firma, no es el líder, sin líder, saturado…) | 400, 401, 403, 409, 413, 421, 429, 503 | No se aplicó; puede reintentar |
| **Unknown** | Sin respuesta a tiempo | 504 o ninguna | Leer `GET /v1/ops/{id}` o reenviar **con el mismo ID** (el efecto ocurre a lo sumo una vez) |

**La respuesta DNS depende del régimen del nodo:**

| Régimen del nodo | Condición | Respuesta para una zona alojada |
|------------------|-----------|---------------------------------|
| Starting | Comprobando su disco | SERVFAIL (error extendido 14) |
| Fresh | Tiene el lease de un líder listo y aplicó todo lo anunciado | Sus datos, con AA |
| Stale | Fue fresco por última vez hace menos de W (30 s) | Última versión aplicada, con AA |
| Expired | Lleva más de W sin ser fresco, o el hash de una zona es erróneo | SERVFAIL (error extendido 24) |

Una consulta fuera de las zonas recibe REFUSED; un nombre inexistente, NXDOMAIN con SOA. Un nodo saturado responde REFUSED sin encolar.

## 1.4 Las garantías

Cada una puede refutarse con una prueba, que el contrato indica en su sección 6.

| # | Garantía |
|---|----------|
| C1 | **Durabilidad** de lo aceptado ante el fallo de cualquier minoría |
| C2 | **Un solo orden** en todos los nodos. Tras una partición, los hashes coinciden |
| C3 | **Versiones atómicas:** un lote se ve entero o no se ve |
| C4 | **Un efecto por ID,** con reintentos y cambios de líder |
| C5 | **Concurrencia definida:** el segundo administrador puede ser Rechazado con motivo |
| C6 | **Visibilidad** en cada nodo fresco en unos dos latidos más un viaje, si no hay fallos |
| C7 | **Respuestas honestas** según la tabla de regímenes |
| C8 | **Desactualización acotada:** hasta 500 ms en Fresh y W + 500 ms en Stale; pasado W, el nodo no responde |
| C9 | **Un líder por término,** con todo lo confirmado |
| C10 | **Recuperación antes que autoridad:** un nodo no es fresco hasta tener lease y ponerse al día |
| C11 | **Daño detectado al arrancar:** se repara una cola rota; cualquier otro daño detiene el nodo |
| C12 | **Sobrecarga explícita:** REFUSED o 429 inmediato; nada crece sin límite |
| C13 | **Escribir exige mayoría;** las consultas siguen según C7 y C8 |

Los temporizadores usan el reloj monotónico de cada nodo: latido H = 100 ms, elección de 1 a 2 s, lease L = 300 ms, el líder deja de dar leases tras
S = 300 ms y renuncia tras Q = 800 ms sin mayoría, W = 30 s. El nodo rechaza valores inseguros (S + L < E_min, S ≤ Q < E_min).

## 1.5 Dos fallos a la vez

El curso exige *mantener la funcionalidad del lado del cliente y recuperarse cuando dos componentes cualesquiera fallan simultáneamente*. Con cinco
nodos, si caen dos queda una mayoría de tres, que elige líder, sigue escribiendo (C13) y responde en régimen Fresh. Los nodos caídos vuelven desde
sus archivos (C10). Como un nodo es un proceso en un contenedor, el fallo de procesos es el mismo caso; la sección 5 cubre cada par de fallos. Lo
comprueba `GoDockerDeploymentTest`, de `tests/test_deploy.py`, en CI ("Five Go containers take writes and survive two failures at once").

## 1.6 Lo que no se promete

No prometemos lecturas linealizables (C8 da la cota), escrituras sin mayoría ni cambios del grupo en ejecución. Tampoco recursión, DNSSEC,
delegación, comodines, transferencias o DNS UPDATE, ni defensa ante un nodo que miente o un disco que confirma sin escribir. Los límites conocidos
están en la sección 7.1 del contrato.
