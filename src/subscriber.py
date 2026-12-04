import select
import socket
import time

from config import ConfigError, muitas, numero, uma, parse_addr, tipo_qos
from protocol import (EC_DELIVER, ROLE_SUBSCRIBER, Data, ProtocolError, ec_ack, ec_decode, open_session, request, subc_subscribe, subc_unsubscribe)
from runlog import RunLog
from topics import covered, validarFiltro

LOOP_TICK = 0.05 
RCVBUF = 4 * 1024 * 1024


class Subscriber:
    def __init__(self, identidade, config):
        self.started = time.monotonic()
        self.ident = identidade
        self.host, self.port = parse_addr(uma(config, "broker_control"))
        self.duration = numero(uma(config, "duration"), "duration")

        #(segundos, "subscribe"|"unsubscribe", filtro, qos)
        self.actions = []
        for filt, opcoes in muitas(config, "subscribe"):
            self.actions.append((0.0, "sub", filt, tipo_qos(opcoes)))
        for t, opcoes in muitas(config, "at"):
            when = numero(t, "at")
            if "subscribe" in opcoes:
                self.actions.append((when, "sub", opcoes["subscribe"], tipo_qos(opcoes)))
            elif "unsubscribe" in opcoes:
                self.actions.append((when, "unsub", opcoes["unsubscribe"], None))
            else:
                raise ConfigError("ação 'at' sem subscribe= nem unsubscribe=")
        for _, _, filt, _ in self.actions:
            if not validarFiltro(filt):
                raise ConfigError(f"filtro inválido: {filt}")
        self.actions.sort(key=lambda a: a[0])
        self.log = RunLog(uma(config, "log"), identidade)

        self.active = {}
        self.seen = set()
        self.session_open = False

        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self.udp.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, RCVBUF)
        except OSError:
            pass
        self.udp.bind(("", 0))
        self.udp_port = self.udp.getsockname()[1]

    def run(self):
        self.tcp, self.data_addr = open_session(self.host, self.port, ROLE_SUBSCRIBER, self.ident, self.udp_port)
        self.session_open = True
        pending = list(self.actions)
        end = self.started + self.duration
        self.udp.setblocking(False)
        try:
            while True:
                now = time.monotonic()
                if now >= end:
                    break
                while self.session_open and pending and self.started + pending[0][0] <= now:
                    self._do_action(pending.pop(0))
                watch = [self.udp] + ([self.tcp] if self.session_open else [])
                timeout = min(LOOP_TICK, max(0.0, end - now))
                readable, _, _ = select.select(watch, [], [], timeout)
                #O TCP primeiro: se o broker nos expulsou o buffer UDP n é entregue — a sessão já fechou.
                if self.tcp in readable:
                    self._on_control_readable()
                if self.udp in readable:
                    self.drain_udp()
        finally:
            self.tcp.close()
            self.log.close()

    #controlo

    def _do_action(self, action):
        _, kind, filt, qos = action
        try:
            if kind == "sub":
                request(self.tcp, subc_subscribe(filt, qos))
                self.active[filt] = qos
            else:
                request(self.tcp, subc_unsubscribe(filt))
                self.active.pop(filt, None)
        except (OSError, ProtocolError):
            self._session_closed()

    def _on_control_readable(self):
        self._session_closed()

    def _session_closed(self):
        self.session_open = False
        self.active.clear()

    #plano de dados

    def drain_udp(self):
        while True:
            try:
                data, addr = self.udp.recvfrom(65535)
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                return
            if self.session_open and addr == self.data_addr:
                self.on_deliver(data)

    def on_deliver(self, data):
        try:
            msg = ec_decode(data)
        except ProtocolError:
            return
        if not isinstance(msg, Data) or msg.kind != EC_DELIVER:
            return
        try:
            self.udp.sendto(ec_ack(msg.hop_seq), self.data_addr)
        except OSError:
            pass 
        if not covered(self.active, msg.topic):
            return
        if msg.qos == 2:
            key = (msg.topic, msg.msg_id)
            if key in self.seen:
                return
            self.seen.add(key)
        self.log.write(msg.topic, msg.msg_id)