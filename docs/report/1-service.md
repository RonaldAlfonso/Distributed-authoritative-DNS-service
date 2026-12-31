# 1. Servicio y garantías

El curso pide a esta sección *identificar los clientes, las operaciones que necesitan y los resultados observables que el sistema promete*. El
enunciado completo y congelado es el [contrato de comportamiento](../architecture/behavioral-contract.md). Esta sección es su versión corta. Se
cumple para el servicio en Go del 2027-01-01 exactamente como se cumplía para el prototipo con Ray: quitar Ray cambió cómo funciona el servicio, no
aquello con lo que un cliente puede contar.


> **Cómo llegamos aquí.** Tres de las promesas de abajo no fueron las primeras opciones. Responder desde la copia propia de cada nodo, como Fresh
> (fresco), luego Stale (rancio) durante W, y luego no responder, reemplazó a "responder solo mientras se está al día", que habría silenciado el DNS
> en cada cambio de líder (episodio [2](0-story.md#2-las-lecturas-no-pueden-esperar-al-líder-tres-regímenes) de la
> [sección 0](0-story.md)). El resultado *desconocido* y el ID de operación los impuso Ray, que reportaba una llamada fallida hubiera ocurrido o no
> la escritura, y ejecutaba las escrituras dos veces cuando reintentaba ([5](0-story.md#5-una-llamada-en-curso-cuando-el-actor-muere-el-resultado-es-desconocido)). El techo de 100 escrituras por segundo existe porque un grupo
> más rápido podía olvidar un ID antes de que expirara una copia firmada de la solicitud ([12](0-story.md#12-ir-más-rápido-rompió-una-garantía-de-seguridad)).

## 1.1 El servicio en un párrafo

Un servicio DNS autoritativo para un conjunto de zonas, ejecutado por un grupo fijo de 3, 5, 7 o 9 nodos independientes (5 por defecto, para que
dos cualesquiera puedan fallar a la vez). Cada nodo responde consultas DNS para cada zona desde su propia copia. Un administrador cambia los datos
de las zonas a través de una única interfaz firmada. Un cambio queda **aceptado** cuando una mayoría de los nodos lo tiene en disco, y se vuelve
**visible** en cada nodo cuando ese nodo lo aplica. Un nodo siempre dice, por lo que responde y a través de su estado, si puede garantizar que sus
datos están al día.

## 1.2 Clientes y operaciones

| Cliente | Operación | Interfaz |
|---------|-----------|----------|
| Un resolutor o stub (cualquier cliente DNS, por ejemplo `dig`) | Pedir un conjunto de registros de tipo A, AAAA, CNAME, MX, NS, TXT o SOA, o ANY | DNS sobre UDP y TCP, en cada nodo (puerto 5353 en el contenedor) |
| Un administrador | Crear o borrar una zona; poner o borrar un conjunto de registros; aplicar un lote de hasta 100 cambios a una zona, todos o ninguno | HTTP/1.0 y JSON, cada solicitud firmada con HMAC-SHA256, enviada al líder (puerto 8800) |
| Un administrador | Leer el resultado de una operación por su ID; listar las zonas; leer una zona y su versión | La misma interfaz, en cualquier nodo |
| Un operador | Leer el rol, el régimen, los índices y el estado de cada zona de un nodo; leer sus métricas | La misma interfaz, en cualquier nodo, en cualquier régimen |

Cada escritura lleva un **ID de operación** elegido por el cliente (de 1 a 64 caracteres; se recomienda un UUID), y puede llevar `if_version`,
una condición sobre la versión de su zona. La versión de una zona es el índice, en el registro (log) replicado, del último cambio hecho a ella, y el
serial del SOA se deriva de ella, por lo que es el mismo en cada nodo.

## 1.3 Lo que observa un cliente

**Cada escritura termina en exactamente uno de cuatro resultados.** Son lo que permite a un cliente reintentar con seguridad.

| Resultado | Significado | HTTP | Lo que el cliente puede concluir |
|-----------|-------------|------|----------------------------------|
| **Accepted** (aceptada) | Confirmada en una mayoría y aplicada: la zona cambió (`applied`) o ya tenía ese contenido (`no_change`). Se devuelve con la versión de la zona | 200 | El cambio sobrevive al fallo de cualquier minoría |
| **Rejected** (rechazada) | Confirmada, y una regla de validez falló en todos los nodos por igual (un CNAME con otros datos, un `if_version` que no coincide, la zona ausente, etc.) | 409 | No cambió nada; enviarla de nuevo da la misma respuesta |
| **Refused** (denegada) | Nunca se añadió al registro: malformada, demasiado grande, sin firma, sin autorización, ID reutilizado para otro contenido, no es el líder (con el nombre del líder), no hay líder, demasiadas solicitudes | 400, 401, 403, 409, 413, 421, 429, 503 | Garantizado que no se aplicó; el cliente puede reintentar, en otro nodo si se le indica |
| **Unknown** (desconocida) | Sin respuesta a tiempo | 504 o ninguna | Puede haberse aplicado o no: el cliente lee `GET /v1/ops/{id}` o la envía de nuevo **con el mismo ID**, que se aplica como máximo una vez |

**Cada respuesta DNS depende del régimen del nodo,** que el cliente ve en el cable.

| Régimen del nodo | Condición | Respuesta para una zona alojada |
|------------------|-----------|---------------------------------|
| Starting (arrancando) | Cargando y comprobando su disco | SERVFAIL (error extendido 14) |
| Fresh | Tiene un lease (arrendamiento) válido de un líder listo, y ha aplicado todo lo que ese líder anunció | Desde sus datos, con AA activado |
| Stale | No está fresco, pero lo estuvo hace menos de W (30 s) | Desde la última versión que aplicó, con AA activado |
| Expired (expirado) | No está fresco desde hace más de W, o la zona falló la comprobación de hash | SERVFAIL (error extendido 24) |

Un nombre fuera de todas las zonas alojadas recibe REFUSED; un nombre que no existe recibe NXDOMAIN con el SOA; un nodo que no puede aceptar más
respuestas responde REFUSED de inmediato en lugar de encolar.

## 1.4 Las garantías

Cada una está escrita de modo que una prueba pueda hacerla fallar. El contrato (sección 6) nombra el invariante o escenario que comprueba cada una.

| # | Garantía |
|---|----------|
| C1 | **Lo aceptado es durable.** Un cambio aceptado no se pierde cuando cualquier minoría de los nodos falla o se reinicia |
| C2 | **Un solo orden.** Cada nodo aplica las mismas operaciones en el mismo orden; después de que sana una partición, los hashes de las zonas son iguales |
| C3 | **Versiones atómicas.** Ninguna respuesta muestra parte de un cambio; un lote se ve completo o no se ve |
| C4 | **Un efecto por ID.** Sean cuales sean los reintentos y los cambios de líder, un ID de operación tiene un solo efecto |
| C5 | **Concurrencia definida.** Dos administradores a la vez obtienen un orden, y el segundo puede ser Rechazado con un motivo |
| C6 | **Visible dentro de una cota.** Sin fallos, un cambio aceptado es visible en cada nodo fresco en unos dos latidos más un viaje de ida y vuelta |
| C7 | **Respuestas honestas.** Cada respuesta DNS coincide con la tabla de arriba para el régimen que el nodo reporta en ese momento |
| C8 | **Desactualización acotada.** Un nodo fresco responde con un serial al menos tan nuevo como el más nuevo confirmado más de 500 ms antes; uno rancio, más de W + 500 ms antes; pasado W un nodo no responde desde sus datos |
| C9 | **Un líder por término,** que tiene cada entrada confirmada antes |
| C10 | **Recuperación antes que autoridad.** Un nodo que se reinicia no está fresco hasta que tiene un lease y ha aplicado hasta la confirmación que anunció un líder |
| C11 | **Daño detectado.** Un registro, una instantánea (snapshot) o un estado duro dañados se detectan al arrancar: una cola rota se repara, cualquier otra cosa detiene el nodo en lugar de responder desde archivos no confiables |
| C12 | **La sobrecarga es explícita.** Una cola llena responde REFUSED o 429 de inmediato; nada crece sin límite |
| C13 | **Las escrituras necesitan una mayoría.** Sin ella, no se acepta ninguna escritura; las consultas continúan según C7 y C8 |

Se apoyan en unos pocos temporizadores, iguales en cada nodo y medidos con el reloj monotónico propio de cada nodo: un latido cada H = 100 ms, un
tiempo de espera de elección sorteado entre 1 y 2 s, un lease L = 300 ms, un líder que deja de conceder leases después de S = 300 ms y abandona el
rol después de Q = 800 ms sin mayoría, y la ventana de desactualización W = 30 s. El nodo se niega a arrancar con temporizadores que romperían la
seguridad de los leases (S + L < E_min, S ≤ Q < E_min).

## 1.5 Dos fallos a la vez

La regla del curso para ambas defensas orales es que *el sistema debe mantener la funcionalidad del lado del cliente y recuperarse cuando dos
componentes cualesquiera fallan simultáneamente*. Con el grupo por defecto de cinco nodos:

- **Dos nodos cualesquiera caídos:** quedan tres, una mayoría. Eligen un líder si el líder era uno de los dos, las escrituras continúan (C13), y
  cada nodo restante responde fresco. Cada uno de los dos, cuando vuelve, se recupera desde sus propios archivos y se pone al día antes de responder
  como fresco (C10).
- **Dos procesos de un nodo, o un proceso y un nodo:** un nodo es un proceso del sistema operativo en un contenedor, así que estos son los mismos
  casos de arriba. La sección 5 de este informe cubre cada par de componentes, incluidos los procesos fuera del grupo (el cliente, el arnés).

Esto se comprueba en el servicio en Go con contenedores reales: `tests/test_deploy.py`, `GoDockerDeploymentTest`, mata al líder y a un segundo nodo
a la vez, y los otros tres eligen un nuevo líder y siguen respondiendo DNS (CI, el paso "Five Go containers take writes and survive two failures at once").

## 1.6 Lo que no se promete

Para que nadie, ni siquiera una prueba, lo suponga: las lecturas no son linealizables (C8 es la cota); no hay escrituras sin mayoría; el grupo es
fijo (no se añade un nodo en tiempo de ejecución, y uno que perdió su disco se reincorpora con el mismo nombre sin votar hasta que se pone al día);
no hay recursión, DNSSEC, delegación, comodines, transferencias de zona ni DNS UPDATE; no hay protección contra un nodo que miente ni contra un disco
que confirma una escritura que no hizo. Los límites conocidos están listados en el contrato, sección 7.1.
