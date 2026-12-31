# El informe de arquitectura: el servicio sin Ray

Parte 2 del proyecto (entrega el 2027-01-01): *un informe que explica la arquitectura sin Ray y cada uno de sus componentes en profundidad*. Sigue la
plantilla de la [metodología](https://matcom.github.io/distributed-systems-2026/projects/methodology/) del curso, con un archivo por sección, y
describe el servicio en Go de [`native/`](../../native), que es el servicio entregado.

El informe completo en formato LNCS, en un solo PDF, es [informe.pdf](informe.pdf); se genera de estos archivos con
`python3 docs/report/lncs/build.py` (necesita pandoc y tectonic).

**Empiece por la [sección 0](0-story.md)**: cómo el servicio llegó a ser lo que es, contado a través de los problemas que encontramos y de las
decisiones que nos obligaron a tomar, cada una con su evidencia. Las secciones 1 a 5 son la plantilla del curso y describen el resultado.

| # | Sección de la plantilla | Archivo | Estado |
|---|-------------------------|---------|--------|
| 0 | Cómo llegamos aquí: los problemas, las decisiones y por qué (no forma parte de la plantilla) | [0-story.md](0-story.md) | Escrita |
| 1 | Servicio y garantías | [1-service.md](1-service.md) | Escrita |
| 2 | Arquitectura sin Ray: nodos, procesos, vías de comunicación, qué reemplaza cada responsabilidad de Ray | [2-architecture.md](2-architecture.md) | Escrita |
| 3 | Perfil de cada componente | [3-components.md](3-components.md) | Escrita, para cada componente del servicio en Go y para el cliente de administración (A13), que sigue en Python |
| 4 | Operación de extremo a extremo: un `put_rrset` seguido desde el cliente hasta un `dig` en un seguidor | [4-operation.md](4-operation.md) | Escrita, a partir de una corrida de cinco procesos Go ([trace_write.py](trace_write.py)) |
| 5 | Dos fallos y recuperación: cada par de componentes, y un par seguido a través del fallo y la recuperación | [5-failures.md](5-failures.md) | Escrita. El par seguido es el líder y un seguidor que caen a la vez (SC-14b), en cinco procesos Go |
| | Registro de decisiones: las diecisiete preguntas | [decisions.md](decisions.md) | Escrito |

## Dónde está la evidencia

El informe cita evidencia que un lector puede ejecutar. Las piezas principales:

- **El nodo en Go es el nodo en Python, traducido y comprobado.** Cada paquete del núcleo se comparó con la versión en Python sobre entradas
  grabadas: las trazas de Raft (86 148 llamadas), las trazas del almacenamiento (40 corridas con cortes de energía), las trazas del nodo (31 045
  eventos con particiones, caídas e instantáneas (snapshots)), y los casos de la máquina de estados y del códec DNS (12 473). Los archivos están en
  `tests/golden/`, y las pruebas en Go que los reproducen están en `native/internal/*/`.
- **El mismo arnés juzga a ambos.** `tests/test_go_live.py` maneja cinco procesos Go con el arnés en vivo de los escenarios: elecciones, una
  partición del líder, una pausa, una caída y un reinicio.
- **Los mismos escenarios juzgan a ambos.** Los 37 archivos de escenarios corren sobre procesos Go mediante `--node-command`, sin cambios: los 35
  que corren sobre procesos pasan, dos de ellos después de un cambio en los escenarios de inundación que se aplica a ambos nodos (sección 5.3, y las
  corridas en [resultados](../testing/results.md)).
- **La campaña de fallos.** Cada archivo tres veces sobre procesos Go y los siete experimentos, cada fallo de la biblioteca del curso con un
  registro de diez campos ([campaña](../testing/campaign.md)), y los mismos experimentos puestos al lado de los de Ray
  ([comparación](../testing/comparison.md)).
- **El QA.** 80 semillas de fallos aleatorios sobre 3 y 5 nodos Go; el servidor DNS frente al de Python, byte a byte, y bajo 12 000
  paquetes malformados; cinco contenedores Go observados en busca de fallos falsos bajo carga y estrés de CPU ([QA](../testing/qa.md)). Encontró el
  defecto que ahora cubre SC-11c. `tests/test_livecluster.py` corre sobre nodos Go en
  CI: escrituras firmadas, reintentos, fallos de disco, reinicios.
- **Dos fallos a la vez, en contenedores.** `tests/test_deploy.py`, `GoDockerDeploymentTest`: cinco contenedores Go reciben las escrituras de la
  demostración, se matan dos juntos (el líder entre ellos), los otros tres eligen un líder, responden DNS y aceptan una escritura nueva, y los dos
  vuelven con ella.
- **CI** ejecuta todo esto en cada pull request: el módulo Go con el detector de condiciones de carrera, la suite de Python y los contenedores.

## Documentos relacionados

[Contrato de comportamiento](../architecture/behavioral-contract.md) (congelado en la Fase 1: aquello con lo que un cliente puede contar) ·
[Mapa de dependencias de Ray](../architecture/ray-dependency-map.md) (qué hacía Ray, con evidencia) ·
[Mapa de componentes](../architecture/component-map.md) (cada componente y su paquete Go) ·
[Proceso del nodo](../architecture/node-process.md) (la interfaz de un nodo) ·
[Operaciones](../operations.md) (cómo ejecutar el grupo) ·
[Plan de la Fase 2](../phase2-plan.md) ·
[Campaña de fallos](../testing/campaign.md) (Fase 3: un registro por cada fallo, sobre el nodo Go) ·
[Ray y nativo comparados](../testing/comparison.md) (los mismos experimentos en ambos) ·
[QA del nodo Go](../testing/qa.md) (fallos aleatorios, DNS frente a la referencia, fallos falsos)
