import random
import socket
import threading
import time

from config import ConfigError, muitas, numero, uma, opt, parse_addr, tipo_qos
from protocol import (EC_PUBLISH, ROLE_PUBLISHER, Ack, ProtocolError, SEQ_MOD, ec_decode, ec_encode, message_id, open_session)
from reliability import SendWindow
from runlog import RunLog
from topics import valid_topic

IO_TICK = 0.02 #período máximo entre verificações de temporizadores


class Publisher:
    def __init__(self, identidade, cfg):
        self.ident = identidade
        self.host, self.port = parse_addr(uma(cfg, "broker_control"))
        self.start_after = numero(uma(cfg, "start_after"), "start_after")
        self.drain = numero(uma(cfg, "drain"), "drain")

        self.flows = [] #(tópico, qos, count, rate)
        for topic, opts in muitas(cfg, "publish"):
            if not valid_topic(topic):
                raise ConfigError(f"tópico inválido: {topic}")
            try:
                count = int(opt(opts, "count"))
            except ValueError:
                raise ConfigError(f"count inválido: {topic}")
            rate = numero(opt(opts, "rate"), "rate")
            if not 0 <= count <= SEQ_MOD or rate <= 0:
                raise ConfigError(f"count/rate inválidos: {topic}")
            self.flows.append((topic, tipo_qos(opts), count, rate))
        if len(self.flows) > 0x10000:
            raise ConfigError("mais fluxos do que cabem no campo fluxo (uint16)")
        self.log = RunLog(uma(cfg, "log"), identidade)
        self.window = SendWindow()
        self.cond = threading.Condition() 
        self.stop = threading.Event()

        #Socket UDP aberto antes do HELLO: a porta vai no HELLO e é para lá que vêm os ACKs
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind(("", 0))
        self.udp_port = self.udp.getsockname()[1]

    def run(self):
        self.tcp, self.data_addr = open_session(self.host, self.port, ROLE_PUBLISHER, self.ident, self.udp_port)
        io = threading.Thread(target=self.loopIO, daemon=True)
        try:
            io.start()
            time.sleep(self.start_after)
            threads = [threading.Thread(target=self.flow, args=(i, *f), daemon=True) for i, f in enumerate(self.flows)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            
            deadline = time.monotonic() + self.drain
            with self.cond:
                while len(self.window) and time.monotonic() < deadline:
                    self.cond.wait(min(IO_TICK, max(0.0, deadline - time.monotonic())))
        finally:
            self.stop.set()
            if io.is_alive():
                io.join(timeout=1.0)
            self.tcp.close()
            self.log.close()

    def flow(self, idx, topic, qos, count, rate):
        intervalo = 1.0 / rate
        proximo = time.monotonic()
        for n in range(count):
            payload = f"{random.uniform(0, 100):.2f}".encode()
            with self.cond:
                while not self.window.has_room():
                    self.cond.wait(IO_TICK)
                package = self.window.add(
                    lambda hop: ec_encode(EC_PUBLISH, qos, hop, self.ident, idx, n, topic, payload),
                    time.monotonic())
            self.log.write(topic, message_id(self.ident, idx, n))
            self._send(package)
            proximo = max(proximo + intervalo, time.monotonic())
            time.sleep(max(0.0, proximo - time.monotonic()))

    def loopIO(self):
        self.udp.settimeout(IO_TICK)
        while not self.stop.is_set():
            try:
                data, addr = self.udp.recvfrom(65535)
            except socket.timeout:
                data = None
            except OSError:
                data = None
            if data is not None and addr == self.data_addr:
                try:
                    msg = ec_decode(data)
                except ProtocolError:
                    msg = None
                if isinstance(msg, Ack):
                    with self.cond:
                        if self.window.ack(msg.hop_seq):
                            self.cond.notify_all()
            with self.cond:
                falta = self.window.expirou(time.monotonic())
            for pkt in falta:
                self._send(pkt)

    def _send(self, pacote):
        try:
            self.udp.sendto(pacote, self.data_addr)
        except OSError:
            pass