import threading
import time

class RunLog:
    def __init__(self, path, identidade):
        self.f = open(path, "w", encoding="utf-8")
        self.ident = identidade
        self.lock = threading.Lock()

    def write(self, topico, idmsg):
        tempo = time.time_ns() // 1000000
        linha = f"{tempo} {self.ident} {topico} {idmsg}\n"
        with self.lock:
            self.f.write(linha)
            self.f.flush()
    def close(self):
        with self.lock:
            self.f.close()