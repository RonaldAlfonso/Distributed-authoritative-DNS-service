"""El recorrido: capítulos de tarjetas, de lo simple a lo complejo.

Cada tarjeta corre una acción real de la consola (``Console.run``), muestra antes el comando exacto que va a correr, explica qué hace y por qué,
y dice qué mirar en el mapa mientras pasa. Un test revisa que cada acción y cada parámetro de una tarjeta existan.

Campos de una tarjeta:
  id, title       su nombre
  body            párrafos: qué hace y por qué (lo que se aprende)
  action          la acción de Console.run
  params          valores fijos de la acción
  fields          lo que la persona puede elegir: (nombre, etiqueta, tipo, valor por defecto, opciones)
  watch           qué mirar en el mapa y en los eventos
"""
from __future__ import annotations

NODE_CHOICES = ("líder", "un seguidor", "n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8", "n9")

CHAPTERS = [
    {"id": "levantar", "title": "1. Levantar el grupo", "cards": [
        {"id": "build", "title": "Construir la imagen del nodo Go",
         "body": ["La imagen se construye en dos etapas. La primera usa la imagen oficial de Go, fijada por su hash, y compila un solo binario "
                  "estático con la librería estándar. La segunda parte de una imagen vacía (scratch) y copia ese binario: unos 6 MB, sin sistema "
                  "operativo ni shell.",
                  "La primera vez tarda uno o dos minutos; después Docker reutiliza lo que no cambió."],
         "action": "build", "params": {}, "fields": [],
         "watch": "Abajo aparece la salida de docker build. Al final: «built p18-node-go:latest»."},
        {"id": "up", "title": "Levantar el grupo",
         "body": ["deploy up crea las claves (la del grupo, 32 bytes al azar, y la del administrador root), una red de Docker propia con un rango "
                  "de direcciones nuestro, y un contenedor por nodo con un docker run simple: dirección fija, carpeta de datos, claves en solo "
                  "lectura, y los puertos DNS y de administración publicados solo en 127.0.0.1.",
                  "A cada nodo se le dice la dirección de sus vecinos. No hay Compose, ni política de reinicio, ni health check: Docker solo corre "
                  "los procesos y les da red. Quién es líder lo deciden los nodos.",
                  "Es el primer arranque del grupo, así que los nodos son fundadores (--bootstrap): pueden votar sin tener archivos. El grupo es "
                  "fijo: se elige el tamaño ahora y no se agregan nodos en marcha."],
         "action": "up", "params": {}, "fields": [["nodes", "Nodos", "choice", "5", ["3", "5", "7", "9"]]],
         "watch": "Los nodos aparecen en el mapa. En uno o dos segundos uno se postula, gana y queda como líder del término 1: míralo en los eventos."},
        {"id": "status", "title": "Ver el estado de cada nodo",
         "body": ["deploy status le pide a cada nodo su estado firmado: rol, régimen, término, quién cree que es el líder y hasta qué índice aplicó.",
                  "Es lo mismo que el mapa lee cada medio segundo."],
         "action": "status", "params": {}, "fields": [],
         "watch": "La tabla de la salida coincide con el mapa: un líder, los demás seguidores, todos Fresh, el mismo término."},
    ]},
    {"id": "escribir", "title": "2. Escribir y replicar", "cards": [
        {"id": "zone", "title": "Crear la zona example.test",
         "body": ["Tres escrituras firmadas: crear la zona, y poner ns1 y www. Las manda el cliente con failover, que recibe la lista de nodos "
                  "y sigue al que le digan que es el líder.",
                  "Cada escritura viaja así: el líder revisa la firma y el permiso, la agrega a su log y la guarda en disco con fsync, manda un "
                  "AppendEntries a cada seguidor, y cuando la mayoría la tiene en disco la da por comprometida, la aplica y responde «accepted». "
                  "Los seguidores la aplican cuando el siguiente latido les anuncia el commit."],
         "action": "example_zone", "params": {}, "fields": [],
         "watch": "En «Replicación» aparece cada operación: cuándo la agregó el líder y cuántos milisegundos después la aplicó cada nodo."},
        {"id": "write", "title": "Escribir un registro",
         "body": ["Una sola escritura: www con la dirección que elijas. Se ve completa en los eventos: agregada en el líder, aplicada en cada "
                  "nodo, respondida al cliente.",
                  "El cliente firma la petición con HMAC-SHA256 y la hora; una firma vale 300 segundos. El identificador de operación lo elige el "
                  "cliente: mandar la misma escritura otra vez con el mismo identificador es seguro, se aplica una sola vez."],
         "action": "write", "params": {"via": "todos"}, "fields": [["name", "Nombre", "text", "www", None], ["address", "Dirección", "text", "192.0.2.20", None]],
         "watch": "La diferencia entre «aplicada en el líder» y «aplicada en los seguidores» es de unos milisegundos: el atraso acotado que promete el contrato."},
        {"id": "write_follower", "title": "Escribir por un seguidor",
         "body": ["Ahora la escritura va solo a un seguidor, sin la lista de nodos. Un seguidor no acepta escrituras: responde 421 not_leader y "
                  "dice quién es el líder. No agrega nada a su log.",
                  "Con la lista completa (la tarjeta anterior), el cliente habría seguido esa pista y repetido la escritura en el líder."],
         "action": "write", "params": {"via": "un seguidor"}, "fields": [["name", "Nombre", "text", "www", None], ["address", "Dirección", "text", "192.0.2.30", None]],
         "watch": "En la salida: status 421, code not_leader y el líder. En los eventos: el seguidor «respondió refused»."},
        {"id": "dig_all", "title": "Preguntar por DNS a cada nodo",
         "body": ["dig le pregunta a cada nodo por www.example.test. Todos los nodos responden todas las zonas, desde su propia copia.",
                  "La bandera aa (authoritative answer) dice que el nodo responde con autoridad: está Fresh, tiene un lease vigente del líder y "
                  "aplicó todo lo anunciado."],
         "action": "dig_all", "params": {}, "fields": [["name", "Nombre", "text", "www.example.test", None], ["type", "Tipo", "choice", "A", ["A", "SOA", "NS"]]],
         "watch": "Cada nodo responde la misma dirección, con flags: qr aa."},
    ]},
    {"id": "caer", "title": "3. Fallas: nodos que caen", "cards": [
        {"id": "kill_follower", "title": "Matar un seguidor",
         "body": ["deploy kill hace docker kill: el proceso muere de golpe, como un corte de luz para ese nodo. Sus archivos quedan en el disco.",
                  "Con un seguidor menos, el líder sigue teniendo mayoría y las escrituras se siguen aceptando."],
         "action": "node", "params": {"op": "kill", "node": "un seguidor"}, "fields": [],
         "watch": "El nodo se apaga en el mapa. El líder no cambia, el término tampoco. Prueba escribir: se acepta."},
        {"id": "kill_leader", "title": "Matar al líder",
         "body": ["Sin el líder, los seguidores dejan de recibir latidos. Durante unos 300 ms todavía tienen lease; después pasan a Stale y "
                  "siguen respondiendo DNS con lo último que aplicaron.",
                  "Tras 1 a 2 segundos sin latidos, uno hace un Pre-Vote, lo consigue, sube el término, pide votos y gana. El nuevo líder agrega "
                  "una entrada vacía de su término y, cuando está confirmada, vuelve a aceptar escrituras."],
         "action": "node", "params": {"op": "kill", "node": "líder"}, "fields": [],
         "watch": "En los eventos: «se postula», «ganó la elección: líder del término N+1». El término sube en todos los nodos."},
        {"id": "kill_two", "title": "Dos fallas a la vez",
         "body": ["La regla del curso: el servicio tiene que seguir cuando fallan dos componentes a la vez. Se matan juntos el líder y un seguidor.",
                  "Con cinco nodos, quedan tres: son mayoría, eligen un líder y siguen escribiendo. Con tres nodos no alcanza: queda uno solo, sin "
                  "mayoría, y las escrituras se detienen (pruébalo con un grupo de 3)."],
         "action": "kill_two", "params": {}, "fields": [],
         "watch": "Dos nodos apagados. Los que quedan eligen un líder nuevo. Después escribe un registro: se acepta con los tres."},
        {"id": "start_all", "title": "Volver a levantar los caídos",
         "body": ["deploy start crea un contenedor nuevo con la misma carpeta de datos, sin --bootstrap. El nodo recupera su término, su voto y su "
                  "log del disco, y espera.",
                  "Mientras no tenga lease ni haya aplicado lo que el líder anuncia, no responde Fresh. El líder le manda lo que le falta, desde su "
                  "log o con un snapshot, y se pone al día."],
         "action": "start_down", "params": {}, "fields": [],
         "watch": "Los nodos vuelven como seguidores del líder actual. Sus eventos muestran la recuperación del disco. En segundos están Fresh."},
    ]},
    {"id": "aislar", "title": "4. Fallas: red y procesos", "cards": [
        {"id": "isolate_leader", "title": "Aislar al líder (partición)",
         "body": ["docker network disconnect saca al contenedor de la red del grupo: no le llega ni sale nada. El proceso sigue vivo y sigue "
                  "creyendo que es líder un momento.",
                  "Pero sin confirmaciones de la mayoría, a los 300 ms deja de dar leases y a los 800 ms deja el rol. Los demás eligen otro líder. "
                  "Como está aislado, la consola tampoco le llega por red: lo que hace se ve en sus eventos, que escribe en el disco."],
         "action": "node", "params": {"op": "isolate", "node": "líder"}, "fields": [],
         "watch": "En los eventos del aislado: pierde al líder, se postula una y otra vez sin éxito (Pre-Vote no le alcanza). El resto elige otro."},
        {"id": "heal", "title": "Reconectar el nodo aislado",
         "body": ["docker network connect lo devuelve a la red con la misma dirección fija. Ve un término mayor, pasa a seguidor del líder nuevo, "
                  "y se pone al día con lo que se escribió mientras estuvo afuera.",
                  "Gracias al Pre-Vote, mientras estuvo aislado no subió su término: al volver no destituye al líder nuevo."],
         "action": "heal_all", "params": {}, "fields": [],
         "watch": "El nodo vuelve como seguidor. El líder no cambia."},
        {"id": "pause_leader", "title": "Congelar al líder",
         "body": ["docker pause congela el proceso: no ejecuta nada, como un proceso detenido por el sistema operativo. No muere, no pierde nada.",
                  "Para los demás es igual que si hubiera caído: eligen otro líder. Al descongelarlo, el viejo líder despierta, ve el término "
                  "nuevo y pasa a seguidor."],
         "action": "node", "params": {"op": "pause", "node": "líder"}, "fields": [],
         "watch": "El nodo aparece congelado. Hay una elección. Después usa «Descongelar»."},
        {"id": "unpause", "title": "Descongelar",
         "body": ["docker unpause lo despierta. Lo primero que procesa son los mensajes del líder nuevo, con un término mayor: baja a seguidor."],
         "action": "unpause_all", "params": {}, "fields": [],
         "watch": "En sus eventos: «es seguidor del término N (líder: …)»."},
        {"id": "stop_restart", "title": "Detener con orden y reiniciar",
         "body": ["deploy stop manda SIGTERM: el nodo termina ordenadamente (código 0), sin cortar nada a medias. deploy start lo vuelve a "
                  "levantar sobre sus archivos.",
                  "Compáralo con kill: los dos dejan los archivos, pero kill no avisa. El sistema tiene que aguantar los dos."],
         "action": "stop_start", "params": {"node": "un seguidor"}, "fields": [],
         "watch": "El nodo se apaga, vuelve, recupera su log y se pone al día."},
    ]},
    {"id": "terminar", "title": "5. Tamaño y apagado", "cards": [
        {"id": "resize", "title": "Cambiar el tamaño del grupo",
         "body": ["El grupo es fijo: no se agregan nodos a un grupo en marcha (es una de las cosas que el contrato no promete). Para probar con "
                  "otro tamaño, se apaga el grupo y se borran sus datos, y se levanta uno nuevo.",
                  "Con 3 nodos aguanta una falla; con 5, dos; con 7, tres; con 9, cuatro."],
         "action": "resize", "params": {}, "fields": [["nodes", "Nodos", "choice", "3", ["3", "5", "7", "9"]]],
         "watch": "El mapa se vacía y vuelve con el tamaño nuevo, con un líder del término 1."},
        {"id": "down", "title": "Apagar el grupo",
         "body": ["deploy down borra los contenedores y la red. Con «borrar los datos», también las carpetas de los nodos; sin eso, un deploy up "
                  "posterior vuelve con los mismos archivos y las mismas zonas."],
         "action": "down", "params": {}, "fields": [["purge", "Borrar los datos", "choice", "no", ["no", "sí"]]],
         "watch": "Los contenedores desaparecen del mapa."},
    ]},
]


def cards() -> list:
    return [card for chapter in CHAPTERS for card in chapter["cards"]]
