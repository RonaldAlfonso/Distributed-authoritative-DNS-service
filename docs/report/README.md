# El informe de arquitectura: el servicio sin Ray

Parte 2 del proyecto (entrega el 2027-01-01): *un informe que explica la arquitectura sin Ray y cada uno de sus componentes en profundidad*. Sigue la
[metodología](https://matcom.github.io/distributed-systems-2026/projects/methodology/) del curso y describe el servicio entregado, en Go, de
[`native/`](../../native).

PDF en formato LNCS: [informe.pdf](informe.pdf), generado con `python3 docs/report/lncs/build.py` (pandoc y tectonic).

**Empiece por la [sección 0](0-story.md)**: los problemas que encontramos y las decisiones que forzaron. Las secciones 1 a 5 siguen la plantilla.

| # | Sección de la plantilla | Archivo | Estado |
|---|-------------------------|---------|--------|
| 0 | Cómo llegamos aquí (fuera de la plantilla) | [0-story.md](0-story.md) | Escrita |
| 1 | Servicio y garantías | [1-service.md](1-service.md) | Escrita |
| 2 | Arquitectura sin Ray | [2-architecture.md](2-architecture.md) | Escrita |
| 3 | Perfil de cada componente | [3-components.md](3-components.md) | Escrita, con el cliente de administración (A13) |
| 4 | Un `put_rrset` de extremo a extremo | [4-operation.md](4-operation.md) | Escrita ([trace_write.py](trace_write.py)) |
| 5 | Dos fallos y recuperación | [5-failures.md](5-failures.md) | Escrita; par seguido: líder y seguidor (SC-14b) |
| | Registro de decisiones | [decisions.md](decisions.md) | Escrito |

## Dónde está la evidencia

- **Go equivale a Python**, comparado sobre entradas grabadas: trazas de Raft (86 148 llamadas), del almacenamiento (40 corridas con cortes de
  energía), del nodo (31 045 eventos) y casos de la máquina de estados y del códec DNS (12 473). Datos en `tests/golden/`; pruebas en
  `native/internal/*/`.
- **Mismo arnés y escenarios.** `tests/test_go_live.py` maneja cinco procesos Go. Los 37 archivos de escenarios corren sobre Go con
  `--node-command`; los 35 que usan procesos pasan (sección 5.3, [resultados](../testing/results.md)).
- **Campaña de fallos**: un registro de diez campos por fallo ([campaña](../testing/campaign.md)), comparado con Ray
  ([comparación](../testing/comparison.md)).
- **QA**: 80 semillas de fallos aleatorios; DNS byte a byte frente a Python y bajo 12 000 paquetes malformados; fallos falsos bajo carga
  ([QA](../testing/qa.md)). Encontró el defecto que cubre SC-11c.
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
