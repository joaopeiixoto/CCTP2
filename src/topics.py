
LEVEL_MAX = 16



def level_ok(nivel):
    return (bool(nivel) and len(nivel.encode("utf-8")) <= LEVEL_MAX
        and "*" not in nivel 
        and "\x00" not in nivel
        and not any(c.isspace() for c in nivel)
        )


def valid_topic(topic):
    parts = topic.split("/")
    return len(parts) == 3 and all(level_ok(p) for p in parts)

def validarFiltro(filtro):
    if "*" not in filtro:
        return valid_topic(filtro)
    if not filtro.endswith("/*"): #north/*/temperature não é válido
        return False
    prefix = filtro[:-2].split("/")
    return 1 <= len(prefix) <= 2 and all(level_ok(p) for p in prefix)

def matches(filtro, topic):
    if filtro.endswith("/*"):
        return topic.startswith(filtro[:-1]) #"north/*" -> "north/"; "north" não corresponde
    return filtro == topic

def covered(filtros, topic):
    return any(matches(f, topic) for f in filtros)