#Registo: timestamp id topico message_id, com flush em cada linha
import threading
import time

class RunLog:
    def __init__(self, path, identidade):
        self.f = open(path, "w", encoding="utf-8")
        self.ident = identidade
        self.lock = threading.Lock()

    def write(self, topic, msgid):
        ts = time.time_ns() // 1_000_000 #relógio do sistema, em ms
        line = f"{ts} {self.ident} {topic} {msgid}\n"
        with self.lock:
            self.f.write(line)
            self.f.flush()
    def close(self):
        with self.lock:
            self.f.close()