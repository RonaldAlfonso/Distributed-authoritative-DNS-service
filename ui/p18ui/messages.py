"""Los mensajes que la consola le da a una persona, cada uno con una clave estable.

El servidor responde el texto, la clave y los parámetros, para que la página y los tests puedan reconocer el caso sin leer el texto. Los parámetros
que nombran un campo de un formulario (``field``) son códigos (``ttl``, ``nodes``...), y FIELDS dice cómo se escriben.
"""
from __future__ import annotations

FIELDS = {"ttl": "el TTL", "nodes": "el número de nodos", "wait": "la espera", "data": "los datos", "address": "la dirección", "clients": "los clientes",
          "seconds": "los segundos"}

MESSAGES = {
    # lo que un formulario puede tener mal
    "zone_empty": "la zona necesita un nombre",
    "zone_bad": "%(name)r no es un nombre de zona: etiquetas de letras, dígitos, - y _, separadas por puntos",
    "rname_empty": "el registro necesita un nombre (@ para la zona misma)",
    "rname_bad": "%(name)r no es un nombre de registro",
    "int_nan": "%(what)s tiene que ser un número entero",
    "int_range": "%(what)s va de %(low)d a %(high)d",
    "values_none": "%(what)s necesita al menos un valor",
    "values_many": "%(what)s: como mucho %(max)d valores",
    "values_bad": "%(what)s: un valor tiene más de 255 caracteres o caracteres que no son ASCII imprimibles",
    "op_id_bad": "un identificador de operación tiene de 1 a 64 caracteres de A-Z a-z 0-9 - _",
    "op_kind": "la operación es una de %(options)s",
    "rtype": "el tipo es uno de %(options)s",
    "nodes_size": "el grupo tiene %(options)s nodos",
    "one_address": "escribe una sola dirección",
    "via_bad": "la escritura va por «todos» (el cliente busca al líder) o por un nodo del grupo",
    # lo que no se puede hacer ahora
    "no_group": "no hay un grupo desplegado: levántalo primero (tarjeta «Levantar el grupo»)",
    "group_exists": "ya hay un grupo desplegado en %(dir)s: apágalo primero, o sigue usándolo",
    "no_leader": "ningún nodo es líder ahora: espera la elección, o mira el mapa",
    "no_follower": "no hay ningún seguidor activo ahora",
    "no_node": "no hay un nodo %(node)r en el grupo",
    "dig_missing": "dig no está instalado en esta máquina",
    "job_not_running": "ese trabajo no está corriendo",
    "no_action": "no hay una acción %(action)r",
    "busy": "ya hay un trabajo corriendo que cambia el grupo: espera a que termine",
    "docker_missing": "no encuentro el comando docker, o Docker no está corriendo",
    "nothing_down": "no hay ningún nodo caído para levantar",
    "nothing_isolated": "no hay ningún nodo aislado",
    "nothing_paused": "no hay ningún nodo congelado",
    "two_needed": "para dos fallas a la vez hacen falta un líder y un seguidor activos",
    # quién pregunta
    "host": "esta dirección no es la de la consola",
    "token": "falta el token o no es el correcto: abre la dirección que imprimió la consola",
    "origin": "el pedido viene de otro origen",
    "too_big": "el pedido es demasiado grande",
    "need_json": "manda JSON",
    "not_json": "eso no es JSON",
    "not_object": "manda un objeto JSON",
    "not_found": "no existe",
    "job_none": "no existe ese trabajo",
    "bad_request": "pedido incorrecto",
}


def render(key: str, params: dict | None = None) -> str:
    shown = dict(params or {})
    if "field" in shown:
        shown["what"] = FIELDS[shown["field"]]
    return MESSAGES[key] % shown


class Problem(Exception):
    """Algo que hay que decirle a la persona, con su clave."""

    def __init__(self, key: str, **params):
        if key not in MESSAGES:
            raise KeyError(key)
        self.key, self.params = key, params
        super().__init__(render(key, params))

    @property
    def payload(self) -> dict:
        return {"error": str(self), "key": self.key, "params": self.params}


class Invalid(Problem, ValueError):
    """Un parámetro que no se puede usar."""


class Conflict(Problem):
    """La acción no se puede hacer ahora: el mensaje dice qué hacer antes."""
