

class ConfigError(ValueError):
    pass


def parse_config(path): #[(termo, {opções}),.....]}
    entries = {}
    with open(path, encoding="utf-8") as f:
        for linha, raw in enumerate(f, 1):
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            if "=" not in line:
                raise ConfigError(f"{path}:{linha}: falta '='")
            key, value = (part.strip() for part in line.split("=", 1))
            tokens = value.split()
            if not key or not tokens:
                raise ConfigError(f"{path}:{linha}: valor vazio")
            term, options = tokens[0], {}
            for tok in tokens[1:]:
                if "=" not in tok:
                    raise ConfigError(f"{path}:{linha}: opção sem '=': {tok}")
                nome, val = tok.split("=", 1)
                options[nome] = val
            entries.setdefault(key,[]).append((term,options))
    return entries


def uma(cfg, key):
    vals = cfg.get(key, [])
    if len(vals) != 1:
        raise ConfigError(f"a chave '{key}' tem de aparecer exatamente uma vez")
    return vals[0][0]


def muitas(cfg, key):
    return cfg.get(key, [])


def opt(opcoes, name):
    if name not in opcoes:
        raise ConfigError(f"falta a opção '{name}='")
    return opcoes[name]


def numero(text, n, minimo=0.0):
    try:
        v = float(text)
    except ValueError:
        raise ConfigError(f"{n}: não é um número: {text}")
    if v < minimo:
        raise ConfigError(f"{n}: tem de ser >= {minimo}")
    return v


def tipo_qos(opts):
    q = opt(opts, "qos")
    if q not in ("1", "2"):
        raise ConfigError("qos tem de ser 1 ou 2")
    return int(q)


def port(text, n):
    try:
        p = int(text)
    except ValueError:
        raise ConfigError(f"{n}: porta inválida: {text}")
    if not 1 <= p <= 65535:
        raise ConfigError(f"{n}: porta fora de 1..65535")
    return p


def parse_addr(s):
    if ":" not in s:
        raise ConfigError(f"endereço sem porta: {s}")
    host, p = s.rsplit(":", 1)
    if not host:
        raise ConfigError(f"endereço sem host: {s}")
    return host, port(p, s)