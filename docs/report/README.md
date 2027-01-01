# El informe de arquitectura: el servicio sin Ray

Parte 2 del proyecto (entrega el 2027-01-01): *un informe que explica la arquitectura sin Ray y cada uno de sus componentes en profundidad*. Sigue la
[metodología](https://matcom.github.io/distributed-systems-2026/projects/methodology/) del curso y describe el servicio entregado, en Go, de
[`native/`](../../native).

El PDF en formato LNCS es [informe.pdf](informe.pdf), y se genera con `python3 docs/report/lncs/build.py` (pandoc y tectonic).

Las secciones 1 a 5 siguen la plantilla del curso. La sección 6 explica cómo evolucionó el diseño: los errores que aparecieron y las decisiones que tomamos a partir de ellos.

La tabla relaciona cada sección de la plantilla con su archivo y su estado.

| # | Sección de la plantilla | Archivo | Estado |
|---|-------------------------|---------|--------|
| 1 | Servicio y garantías | [1-service.md](1-service.md) | Escrita |
| 2 | Arquitectura sin Ray | [2-architecture.md](2-architecture.md) | Escrita |
| 3 | Perfil de cada componente | [3-components.md](3-components.md) | Escrita, con el cliente de administración (A13) |
| 4 | Un `put_rrset` de extremo a extremo | [4-operation.md](4-operation.md) | Escrita ([trace_write.py](trace_write.py)) |
| 5 | Dos fallos y recuperación | [5-failures.md](5-failures.md) | Escrita. Sigue a un líder y a un seguidor (SC-14b) |
| 6 | Evolución del diseño (fuera de la plantilla) | [6-evolution.md](6-evolution.md) | Escrita |
| | Registro de decisiones | [decisions.md](decisions.md) | Escrito |

## Evidencia

- **Go equivale a Python**, comparado sobre entradas grabadas: trazas de Raft (86 148 llamadas), del almacenamiento (40 corridas con cortes de
  energía), del nodo (31 045 eventos) y casos de la máquina de estados y del códec DNS (12 473). Los datos están en `tests/golden/` y las pruebas en
  `native/internal/*/`.
- **Mismo arnés y mismos escenarios.** `tests/test_go_live.py` maneja cinco procesos Go. Los 37 archivos de escenarios corren sobre Go con
  `--node-command`; los 35 que usan procesos pasan (sección 5.3, [resultados](../testing/results.md)).
- **Campaña de fallos**: cada fallo tiene un registro de diez campos ([campaña](../testing/campaign.md)), comparado con Ray
  ([comparación](../testing/comparison.md)).
- **QA**: 80 semillas de fallos aleatorios. El DNS se comparó byte a byte con Python y se probó con 12 000 paquetes malformados. También se
  buscaron fallos falsos bajo carga ([QA](../testing/qa.md)). Encontró el defecto que cubre SC-11c.
- **Dos fallos en contenedores**: `tests/test_deploy.py`, `GoDockerDeploymentTest` mata dos de cinco contenedores, líder incluido; los tres
  restantes siguen respondiendo y escribiendo.
- **CI** ejecuta todo en cada pull request, con el detector de condiciones de carrera.

## Documentos relacionados

[Contrato de comportamiento](../architecture/behavioral-contract.md) ·
[Mapa de dependencias de Ray](../architecture/ray-dependency-map.md) ·
[Mapa de componentes](../architecture/component-map.md) ·
[Proceso del nodo](../architecture/node-process.md) ·
[Operaciones](../operations.md) ·
[Plan de la Fase 2](../phase2-plan.md) ·
[Campaña de fallos](../testing/campaign.md) ·
[Ray y nativo comparados](../testing/comparison.md) ·
[QA del nodo Go](../testing/qa.md)
