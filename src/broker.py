import socket
import threading
import time
from collections import deque

from config import muitas, numero, uma, parse_addr, port
from protocol import (
    EC_DELIVER, EC_PUBLISH, FILTER_LEN, ID_LEN, ROLE_BROKER, ROLE_PUBLISHER, ROLE_SUBSCRIBER, SC_ACK, SC_HELLO, SC_HELLO_ACK, SC_REPLY_TIMEOUT_S, SC_SUBSCRIBE, SC_UNSUBSCRIBE, Ack, Data, ProtocolError, Reader, decode_filter, decode_fixed, ec_ack, ec_decode, ec_encode, recieveFrame, subc_ack, subc_hello, subc_hello_ack, subc_subscribe, subc_unsubscribe, send_frame,
)
from reliability import SendWindow
from topics import covered, matches, validarFiltro

TIMER_TICK = 0.02
PEER_RETRY = 0.5


class Session:
    def __init__(self, sock, role, ident, udp_addr, now):
        self.sock = sock
        self.role = role
        self.ident = ident
        self.udp_addr = udp_addr
        self.alive = True
        self.filters = {}
        self.window = SendWindow()
        self.queue = deque()
        self.last_ack = now
        self.pending_since = None
        self.advertised = {}
        self.ctrl_out = deque()
        self.ctrl_wake = threading.Event()

    def receives_data(self):
        return self.role in (ROLE_SUBSCRIBER, ROLE_BROKER)

    def has_pending(self):
        return bool(self.queue) or len(self.window) > 0


def ip_key(ip):
    try:
        return socket.inet_aton(ip)
    except OSError:
        return ip.encode()


class Broker:
    def __init__(self, identificacao, configuracao):
        self.ident = identificacao
        self.bind = uma(configuracao, "bind")
        self.control_port = port(uma(configuracao, "control_port"), "control_port")
        self.data_port = port(uma(configuracao, "data_port"), "data_port")
        self.duracao = numero(uma(configuracao, "duration"), "duration")
        self.evict_after = numero(uma(configuracao, "evict_after"), "evict_after")
        self.vizinhos = [parse_addr(p) for p, _ in muitas(configuracao, "peer")]
        self.ips_vizinhos = {ip for ip, _ in self.vizinhos}
        self.lock = threading.Lock()
        self.sessions = {}  
        self.by_addr = {} 

        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind((self.bind, self.data_port))

        self.tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp.bind((self.bind, self.control_port))
        self.tcp.listen(64)

    def run(self):
        self.deadline = time.monotonic() + self.duracao
        threading.Thread(target=self._accept_loop, daemon=True).start()
        threading.Thread(target=self.timer_loop, daemon=True).start()
        for addr in self.vizinhos:
            if self._i_start_session_with(addr):
                threading.Thread(target=self.conectorAosVizinhos, args=(addr,), daemon=True).start()

        self.udp.settimeout(0.2)
        while time.monotonic() < self.deadline:
            try:
                data, addr = self.udp.recvfrom(65535)
            except OSError:
                continue
            self._on_datagram(data, addr)

    
     
    #CLIENTES
    
    def _accept_loop(self):
        while True:
            try:
                conexao, _ = self.tcp.accept()
            except OSError:
                time.sleep(0.05)
                continue
            threading.Thread(target=self._serve_client, args=(conexao,), daemon=True).start()

    def _serve_client(self, conex):
        sessao = None
        try:
            while True:
                r = Reader(recieveFrame(conex))
                mtype = r.u8()
                if mtype == SC_HELLO:
                    if sessao is not None:
                        raise ProtocolError("HELLO repetido")
                    role, udp_port, ident = r.u8(), r.u16(), decode_fixed(r.take(ID_LEN))
                    r.end()
                    if udp_port == 0 or not ident:
                        raise ProtocolError("HELLO inválido")
                    ip = conex.getpeername()[0]
                    if role == ROLE_BROKER:
                        self.aceitaVizinho(conex, ident, (ip, udp_port))
                        return                      # o _peer_loop já fechou a ligação
                    if role not in (ROLE_PUBLISHER, ROLE_SUBSCRIBER):
                        raise ProtocolError("role desconhecido")
                    sessao = Session(conex, role, ident, (ip, udp_port), time.monotonic())
                    with self.lock:
                        self.sessions[conex] = sessao
                        self.by_addr[sessao.udp_addr] = sessao
                    send_frame(conex, subc_hello_ack(self.data_port))
                    continue

                if sessao is None or sessao.role != ROLE_SUBSCRIBER:
                    raise ProtocolError("pedido fora de sessão ou de papel errado")

                if mtype == SC_SUBSCRIBE:
                    qos, filt = self._read_subscribe(r)
                    with self.lock:
                        sessao.filters[filt] = qos
                        self.sync_rotas()
                elif mtype == SC_UNSUBSCRIBE:
                    filt = self._read_unsubscribe(r)
                    with self.lock:
                        sessao.filters.pop(filt, None)
                        self._purge_uncovered(sessao)
                        self.sync_rotas()
                else:
                    raise ProtocolError("tipo inesperado vindo de um cliente")

                send_frame(conex, subc_ack())
        except (OSError, ProtocolError, ValueError):
            pass
        finally:
            with self.lock:
                self._forget(conex)
            conex.close()

    def _read_subscribe(self, r):
        qos, filt = r.u8(), decode_filter(r.take(FILTER_LEN))
        r.end()
        if qos not in (1, 2) or not validarFiltro(filt):
            raise ProtocolError("subscrição inválida")
        return qos, filt

    def _read_unsubscribe(self, r):
        filt = decode_filter(r.take(FILTER_LEN))
        r.end()
        return filt

    def _forget(self, conn):
        session = self.sessions.pop(conn, None)
        if session is None:
            return None
        session.alive = False
        session.ctrl_wake.set()
        if self.by_addr.get(session.udp_addr) is session:
            del self.by_addr[session.udp_addr]
        session.queue.clear()
        session.window.clear()
        if session.filters:
            self.sync_rotas()
        return session

    def _purge_uncovered(self, session):
        keep = lambda topic: covered(session.filters, topic)
        session.queue = deque(item for item in session.queue if keep(item[-2]))
        session.window.ignora(lambda topic: not keep(topic))
        if not session.has_pending():
            session.pending_since = None

    
    #brokers vizinhos -fase 4
    

    def _i_start_session_with(self, addr):
        mine = (ip_key(self.bind), self.control_port)
        theirs = (ip_key(addr[0]), addr[1])
        return mine < theirs

    def conectorAosVizinhos(self, addr):
        while time.monotonic() < self.deadline:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                sock.settimeout(SC_REPLY_TIMEOUT_S)
                sock.bind((self.bind, 0))
                sock.connect(addr)
                send_frame(sock, subc_hello(ROLE_BROKER, self.data_port, self.ident))
                r = Reader(recieveFrame(sock))
                if r.u8() != SC_HELLO_ACK:
                    raise ProtocolError("esperava HELLO_ACK")
                peer_data_port = r.u16()
                r.end()
                sock.settimeout(None)
            except (OSError, ProtocolError, ValueError):
                sock.close()
                time.sleep(PEER_RETRY)
                continue
            session = self.registaVizinho(sock, f"{addr[0]}:{addr[1]}", (addr[0], peer_data_port))
            self.startVizinho(session)
            self._peer_loop(sock, session) #só volta quando a sessão acabar
            time.sleep(PEER_RETRY)

    def aceitaVizinho(self, conn, ident, udp_addr):
        if udp_addr[0] not in self.ips_vizinhos:
            raise ProtocolError("broker que não é vizinho")
        session = self.registaVizinho(conn, ident, udp_addr)
        send_frame(conn, subc_hello_ack(self.data_port))   #primeiro HELLO_ACK, depois o resto
        self.startVizinho(session)
        self._peer_loop(conn, session)

    def registaVizinho(self, sock, ident, udp_addr):
        old = None
        with self.lock:
            for conn, s in list(self.sessions.items()):
                if s.role == ROLE_BROKER and s.udp_addr == udp_addr:
                    self._forget(conn)
                    old = conn
            session = Session(sock, ROLE_BROKER, ident, udp_addr, time.monotonic())
            self.sessions[sock] = session
            self.by_addr[udp_addr] = session
        if old is not None:
            try:
                old.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        return session

    def startVizinho(self, session):
        threading.Thread(target=self._peer_writer, args=(session,), daemon=True).start()
        with self.lock:
            self.sync_rotas()

    def _peer_loop(self, conn, session):
        #Lê o que o vizinho nos diz: anúncios de filtros (SUBSCRIBE/UNSUBSCRIBE) e ACKS aos nossos anúncios. 
        #Termina quando a ligação cai acabar
        try:
            while True:
                r = Reader(recieveFrame(conn))
                mtype = r.u8()
                if mtype == SC_ACK:
                    r.end()
                    continue
                if mtype == SC_SUBSCRIBE:
                    qos, filt = self._read_subscribe(r)
                    with self.lock:
                        session.filters[filt] = qos
                        self.sync_rotas()
                elif mtype == SC_UNSUBSCRIBE:
                    filt = self._read_unsubscribe(r)
                    with self.lock:
                        session.filters.pop(filt, None)
                        self._purge_uncovered(session)
                        self.sync_rotas()
                else:
                    raise ProtocolError("mensagem inesperada de um vizinho")
                self._send_ctrl(session, subc_ack())
        except (OSError, ProtocolError, ValueError):
            pass
        finally:
            with self.lock:
                self._forget(conn)
            conn.close()

    def _send_ctrl(self, session, frame):
        session.ctrl_out.append(frame)
        session.ctrl_wake.set()

    def _peer_writer(self, session):
        while session.alive:
            session.ctrl_wake.wait(0.5)
            session.ctrl_wake.clear()
            while session.ctrl_out and session.alive:
                frame = session.ctrl_out.popleft()
                try:
                    send_frame(session.sock, frame)
                except OSError:
                    return #a ligação caiu

    def sync_rotas(self):
        for p in self.sessions.values():
            if p.role != ROLE_BROKER or not p.alive:
                continue
            want = {}
            for s in self.sessions.values():
                if s is p or not s.receives_data():
                    continue
                for filt, qos in s.filters.items():
                    want[filt] = max(qos, want.get(filt, 0))
            for filt, qos in want.items():
                if p.advertised.get(filt) != qos:
                    p.advertised[filt] = qos
                    self._send_ctrl(p, subc_subscribe(filt, qos))
            for filt in [f for f in p.advertised if f not in want]:
                del p.advertised[filt]
                self._send_ctrl(p, subc_unsubscribe(filt))



    #UDP
    


    def _on_datagram(self, data, addr):
        try:
            msg = ec_decode(data)
        except ProtocolError:
            return
        out = []
        now = time.monotonic()
        with self.lock:
            session = self.by_addr.get(addr)
            if session is None:
                return
            if (isinstance(msg, Data) and msg.kind == EC_PUBLISH
                    and session.role in (ROLE_PUBLISHER, ROLE_BROKER)):
                #Confirma sempre, mesmo sem interessados: a publicação passa a ser nossa.
                # Em G1 não se deduplica, uma retransmissão é distribuída outra vez.
                out.append((ec_ack(msg.hop_seq), addr))
                self._route(msg, session, now, out)
            elif isinstance(msg, Ack) and session.receives_data():
                session.last_ack = now
                session.window.ack(msg.hop_seq)
                self.preencherJanela(session, now, out)
            self.send_all(out)

    def _route(self, msg, source, now, out):
        for s in self.sessions.values():
            if s is source:
                continue
            if s.role == ROLE_SUBSCRIBER:
                matching = [q for f, q in s.filters.items() if matches(f, msg.topic)]
                if not matching:
                    continue
                #Uma cópia por subscritor, mesmo com filtros sobrepostos.
                #Qos da entrega: o mais forte dos filtros, sem passar do qos do fluxo.
                qos = min(msg.qos, max(matching))
                self.enqueue(s, EC_DELIVER, qos, msg, now, out)
            elif s.role == ROLE_BROKER and covered(s.filters, msg.topic):
                self.enqueue(s, EC_PUBLISH, msg.qos, msg, now, out)

    def enqueue(self, s, kind, qos, msg, now, out):
        if not s.has_pending():
            s.pending_since = now
        s.queue.append((kind, qos, msg.idpublicacao, msg.fluxo, msg.seq, msg.topic, msg.payload))
        self.preencherJanela(s, now, out)

    def preencherJanela(self, s, now, out):
        while s.queue and s.window.has_room():
            kind, qos, pub_id, fluxo, seq, topic, payload = s.queue.popleft()
            pkt = s.window.add(
                lambda hop: ec_encode(kind, qos, hop, pub_id, fluxo, seq, topic, payload),
                now, tag=topic)
            out.append((pkt, s.udp_addr))
        if not s.has_pending():
            s.pending_since = None


    
    #retransmissão e expulsão



    def timer_loop(self):
        while True:
            time.sleep(TIMER_TICK)
            out, evicted = [], []
            now = time.monotonic()
            with self.lock:
                for conn, s in list(self.sessions.items()):
                    if not s.receives_data() or not s.has_pending():
                        continue
                    #evict_after conta desde o último ACK ou desde que passou a haver algo por entregar, o que for mais recente
                    silent_since = max(s.last_ack, s.pending_since)
                    if now - silent_since >= self.evict_after:
                        self._forget(conn) #descarta fila e pendentes: nada mais sai
                        evicted.append(conn)
                        continue
                    out.extend((pkt, s.udp_addr) for pkt in s.window.expirou(now))
                self.send_all(out)
            for conn in evicted:
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def send_all(self, out):
        for pkt, addr in out:
            try:
                self.udp.sendto(pkt, addr)
            except OSError:
                pass