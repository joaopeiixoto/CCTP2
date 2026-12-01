"""Broker: recebe publicações, entrega-as aos subscritores interessados e, na fase 4,
troca-as com os brokers vizinhos indicados nas chaves 'peer'.

Quem fala com o broker (todos pelo mesmo HELLO, distinguidos pelo campo role):
  * publicadores  (role 1) — enviam PUBLISH;
  * subscritores  (role 2) — enviam SUBSCRIBE/UNSUBSCRIBE e recebem DELIVER;
  * brokers       (role 3) — anunciam filtros com SUBSCRIBE/UNSUBSCRIBE e trocam PUBLISH.

Threads:
  * principal       — lê os datagramas UDP (PUBLISH e ACK);
  * accept          — aceita ligações TCP; cada ligação tem a sua thread (_serve_client);
  * timer           — de 20 em 20 ms retransmite o que expirou e expulsa quem não confirma;
  * _peer_connector — uma por vizinho a quem nos cabe ligar; volta a ligar se a sessão cair;
  * _peer_writer    — uma por vizinho; envia os anúncios pela ordem em que foram decididos.

Todo o estado partilhado está protegido por self.lock. Os envios UDP também são feitos com
o lock, para que depois de um cancelamento ou de uma expulsão nenhuma thread envie algo
que tenha preparado antes.
"""
import socket
import threading
import time
from collections import deque

from config import many, number, one, parse_addr, port
from protocol import (
    EC_DELIVER, EC_PUBLISH, FILTER_LEN, ID_LEN, ROLE_BROKER, ROLE_PUBLISHER, ROLE_SUBSCRIBER,
    SC_ACK, SC_HELLO, SC_HELLO_ACK, SC_REPLY_TIMEOUT_S, SC_SUBSCRIBE, SC_UNSUBSCRIBE,
    Ack, Data, ProtocolError, Reader, decode_filter, decode_fixed, ec_ack, ec_decode,
    ec_encode, recv_frame, sc_ack, sc_hello, sc_hello_ack, sc_subscribe, sc_unsubscribe,
    send_frame,
)
from reliability import SendWindow
from topics import covered, matches, valid_filter

TIMER_TICK = 0.02     # s — retransmissão e expulsão verificadas a cada 20 ms
PEER_RETRY = 0.5      # s — espera entre tentativas de ligar a um vizinho


class Session:
    """Uma ligação SubControl: um publicador, um subscritor ou um broker vizinho."""

    def __init__(self, sock, role, ident, udp_addr, now):
        self.sock = sock
        self.role = role
        self.ident = ident
        self.udp_addr = udp_addr      # para onde enviamos datagramas e de onde eles vêm
        self.alive = True

        # Interesse desta sessão: num subscritor são os seus filtros; num vizinho são
        # os filtros que ele nos anunciou (o que lhe interessa a ele e aos que estão
        # para lá dele). Em ambos os casos: filtro -> qos.
        self.filters = {}

        # Envio fiável (subscritores e vizinhos): janela, fila e estado para a expulsão.
        self.window = SendWindow()
        self.queue = deque()
        self.last_ack = now
        self.pending_since = None

        # Só vizinhos: o que já lhes anunciámos, e os quadros SubControl por enviar.
        self.advertised = {}
        self.ctrl_out = deque()
        self.ctrl_wake = threading.Event()

    def receives_data(self):
        """Subscritores e vizinhos recebem datagramas nossos; publicadores não."""
        return self.role in (ROLE_SUBSCRIBER, ROLE_BROKER)

    def has_pending(self):
        return bool(self.queue) or len(self.window) > 0


def ip_key(ip):
    """Chave para comparar endereços IPv4 numericamente (10.0.3.20 < 10.0.4.20)."""
    try:
        return socket.inet_aton(ip)
    except OSError:
        return ip.encode()


class Broker:
    def __init__(self, ident, cfg):
        self.ident = ident
        self.bind = one(cfg, "bind")
        self.control_port = port(one(cfg, "control_port"), "control_port")
        self.data_port = port(one(cfg, "data_port"), "data_port")
        self.duration = number(one(cfg, "duration"), "duration")
        self.evict_after = number(one(cfg, "evict_after"), "evict_after")
        self.peers = [parse_addr(p) for p, _ in many(cfg, "peer")]
        self.peer_ips = {ip for ip, _ in self.peers}

        self.lock = threading.Lock()
        self.sessions = {}            # socket TCP -> Session
        self.by_addr = {}             # endereço UDP -> Session

        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind((self.bind, self.data_port))

        self.tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp.bind((self.bind, self.control_port))
        self.tcp.listen(64)

    def run(self):
        self.deadline = time.monotonic() + self.duration
        threading.Thread(target=self._accept_loop, daemon=True).start()
        threading.Thread(target=self._timer_loop, daemon=True).start()
        for addr in self.peers:
            if self._i_start_session_with(addr):
                threading.Thread(target=self._peer_connector, args=(addr,), daemon=True).start()

        self.udp.settimeout(0.2)
        while time.monotonic() < self.deadline:
            try:
                data, addr = self.udp.recvfrom(65535)
            except OSError:          # inclui socket.timeout
                continue
            self._on_datagram(data, addr)

    # =====================================================================
    # Plano de controlo: clientes
    # =====================================================================

    def _accept_loop(self):
        while True:
            try:
                conn, _ = self.tcp.accept()
            except OSError:
                time.sleep(0.05)                    # ex.: descritores esgotados; não matar o accept
                continue
            threading.Thread(target=self._serve_client, args=(conn,), daemon=True).start()

    def _serve_client(self, conn):
        """Trata uma ligação aceite. Se o HELLO vier de um broker vizinho, passa a
        tratá-la como ligação entre brokers (_peer_loop)."""
        session = None
        try:
            while True:
                r = Reader(recv_frame(conn))
                mtype = r.u8()

                if mtype == SC_HELLO:
                    if session is not None:
                        raise ProtocolError("HELLO repetido")
                    role, udp_port, ident = r.u8(), r.u16(), decode_fixed(r.take(ID_LEN))
                    r.end()
                    if udp_port == 0 or not ident:
                        raise ProtocolError("HELLO inválido")
                    ip = conn.getpeername()[0]
                    if role == ROLE_BROKER:
                        self._accept_peer(conn, ident, (ip, udp_port))
                        return                      # o _peer_loop já fechou a ligação
                    if role not in (ROLE_PUBLISHER, ROLE_SUBSCRIBER):
                        raise ProtocolError("role desconhecido")
                    session = Session(conn, role, ident, (ip, udp_port), time.monotonic())
                    with self.lock:
                        self.sessions[conn] = session
                        self.by_addr[session.udp_addr] = session
                    # Responde antes de qualquer datagrama: só agora o cliente sabe a porta de dados.
                    send_frame(conn, sc_hello_ack(self.data_port))
                    continue

                if session is None or session.role != ROLE_SUBSCRIBER:
                    raise ProtocolError("pedido fora de sessão ou de papel errado")

                if mtype == SC_SUBSCRIBE:
                    qos, filt = self._read_subscribe(r)
                    with self.lock:
                        session.filters[filt] = qos
                        self._sync_routes()         # fase 4: os vizinhos ficam a saber
                elif mtype == SC_UNSUBSCRIBE:
                    filt = self._read_unsubscribe(r)
                    with self.lock:
                        session.filters.pop(filt, None)
                        self._purge_uncovered(session)
                        self._sync_routes()
                else:
                    raise ProtocolError("tipo inesperado vindo de um cliente")

                send_frame(conn, sc_ack())
        except (OSError, ProtocolError, ValueError):
            pass   # sessão terminada pelo cliente, expulsa, ou mensagem inválida: fecha
        finally:
            with self.lock:
                self._forget(conn)
            conn.close()

    def _read_subscribe(self, r):
        qos, filt = r.u8(), decode_filter(r.take(FILTER_LEN))
        r.end()
        if qos not in (1, 2) or not valid_filter(filt):
            raise ProtocolError("subscrição inválida")
        return qos, filt

    def _read_unsubscribe(self, r):
        filt = decode_filter(r.take(FILTER_LEN))
        r.end()
        return filt

    def _forget(self, conn):
        """Retira a sessão do estado e descarta o que tinha em fila. Idempotente; com lock."""
        session = self.sessions.pop(conn, None)
        if session is None:
            return None
        session.alive = False
        session.ctrl_wake.set()                     # acorda a thread de escrita, para sair
        if self.by_addr.get(session.udp_addr) is session:
            del self.by_addr[session.udp_addr]
        session.queue.clear()
        session.window.clear()
        if session.filters:                         # o interesse dela desaparece com ela
            self._sync_routes()
        return session

    def _purge_uncovered(self, session):
        """Após um cancelamento, nada do que já não corresponde a um filtro volta a sair:
        nem o que está em fila, nem retransmissões do que estava em trânsito."""
        keep = lambda topic: covered(session.filters, topic)
        session.queue = deque(item for item in session.queue if keep(item[-2]))
        session.window.discard(lambda topic: not keep(topic))
        if not session.has_pending():
            session.pending_since = None

    
    #brokers vizinhos -fase 4
    

    def _i_start_session_with(self, addr):
        """Se ambos nos temos como peer, só um liga: o de endereço de controlo menor.
        O outro espera pela ligação."""
        mine = (ip_key(self.bind), self.control_port)
        theirs = (ip_key(addr[0]), addr[1])
        return mine < theirs

    def _peer_connector(self, addr):
        """Liga a um vizinho e mantém a sessão. Se cair (ou for expulso), volta a ligar
        até ao fim da duration."""
        while time.monotonic() < self.deadline:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                sock.settimeout(SC_REPLY_TIMEOUT_S)
                sock.bind((self.bind, 0))            # o vizinho reconhece-nos pelo IP de origem
                sock.connect(addr)
                send_frame(sock, sc_hello(ROLE_BROKER, self.data_port, self.ident))
                r = Reader(recv_frame(sock))
                if r.u8() != SC_HELLO_ACK:
                    raise ProtocolError("esperava HELLO_ACK")
                peer_data_port = r.u16()
                r.end()
                sock.settimeout(None)
            except (OSError, ProtocolError, ValueError):
                sock.close()
                time.sleep(PEER_RETRY)
                continue
            session = self._register_peer(sock, f"{addr[0]}:{addr[1]}", (addr[0], peer_data_port))
            self._start_peer(session)
            self._peer_loop(sock, session)           # só volta quando a sessão acabar
            time.sleep(PEER_RETRY)

    def _accept_peer(self, conn, ident, udp_addr):
        """Um broker ligou-se a nós. Só aceitamos os que estão nas nossas chaves peer."""
        if udp_addr[0] not in self.peer_ips:
            raise ProtocolError("broker que não é vizinho")
        session = self._register_peer(conn, ident, udp_addr)
        send_frame(conn, sc_hello_ack(self.data_port))   # primeiro o HELLO_ACK, depois anúncios
        self._start_peer(session)
        self._peer_loop(conn, session)

    def _register_peer(self, sock, ident, udp_addr):
        """Cria a sessão de um vizinho. Se já havia uma com ele (ligação antiga), fecha-a."""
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

    def _start_peer(self, session):
        """Arranca a thread de escrita e anuncia ao vizinho tudo o que nos interessa."""
        threading.Thread(target=self._peer_writer, args=(session,), daemon=True).start()
        with self.lock:
            self._sync_routes()

    def _peer_loop(self, conn, session):
        """Lê o que o vizinho nos diz: anúncios de filtros (SUBSCRIBE/UNSUBSCRIBE) e
        ACKs aos nossos anúncios. Termina quando a ligação cai."""
        try:
            while True:
                r = Reader(recv_frame(conn))
                mtype = r.u8()
                if mtype == SC_ACK:
                    r.end()                         # resposta a um anúncio nosso: nada a fazer
                    continue
                if mtype == SC_SUBSCRIBE:
                    qos, filt = self._read_subscribe(r)
                    with self.lock:
                        session.filters[filt] = qos
                        self._sync_routes()
                elif mtype == SC_UNSUBSCRIBE:
                    filt = self._read_unsubscribe(r)
                    with self.lock:
                        session.filters.pop(filt, None)
                        self._purge_uncovered(session)
                        self._sync_routes()
                else:
                    raise ProtocolError("mensagem inesperada de um vizinho")
                self._send_ctrl(session, sc_ack())
        except (OSError, ProtocolError, ValueError):
            pass
        finally:
            with self.lock:
                self._forget(conn)
            conn.close()

    def _send_ctrl(self, session, frame):
        """Põe um quadro na fila da thread de escrita do vizinho (pode ser chamado com lock)."""
        session.ctrl_out.append(frame)
        session.ctrl_wake.set()

    def _peer_writer(self, session):
        """Envia os quadros SubControl a um vizinho pela ordem em que foram decididos."""
        while session.alive:
            session.ctrl_wake.wait(0.5)
            session.ctrl_wake.clear()
            while session.ctrl_out and session.alive:
                frame = session.ctrl_out.popleft()
                try:
                    send_frame(session.sock, frame)
                except OSError:
                    return                          # a ligação caiu; o _peer_loop trata do resto

    def _sync_routes(self):
        """Propagação de subscrições. Para cada vizinho V, o que lhe devemos anunciar é
        o interesse dos nossos subscritores mais o dos outros vizinhos — nunca o que veio
        do próprio V (split horizon). Envia só as diferenças. Chamar com lock."""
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
                    self._send_ctrl(p, sc_subscribe(filt, qos))
            for filt in [f for f in p.advertised if f not in want]:
                del p.advertised[filt]
                self._send_ctrl(p, sc_unsubscribe(filt))

    # =====================================================================
    # Plano de dados (UDP)
    # =====================================================================

    def _on_datagram(self, data, addr):
        try:
            msg = ec_decode(data)
        except ProtocolError:
            return                                  # inválido ou truncado: descarta
        out = []
        now = time.monotonic()
        with self.lock:
            session = self.by_addr.get(addr)
            if session is None:
                return                              # sem sessão SubControl: ignora
            if (isinstance(msg, Data) and msg.kind == EC_PUBLISH
                    and session.role in (ROLE_PUBLISHER, ROLE_BROKER)):
                # Confirma sempre, mesmo sem interessados: a publicação passa a ser nossa.
                # Em G1 não se deduplica: uma retransmissão é distribuída outra vez.
                out.append((ec_ack(msg.hop_seq), addr))
                self._route(msg, session, now, out)
            elif isinstance(msg, Ack) and session.receives_data():
                session.last_ack = now
                session.window.ack(msg.hop_seq)
                self._fill_window(session, now, out)
            self._send_all(out)

    def _route(self, msg, source, now, out):
        """Decide para onde vai uma publicação: os subscritores locais interessados e os
        vizinhos que anunciaram interesse — nunca de volta a quem a enviou."""
        for s in self.sessions.values():
            if s is source:
                continue
            if s.role == ROLE_SUBSCRIBER:
                matching = [q for f, q in s.filters.items() if matches(f, msg.topic)]
                if not matching:
                    continue
                # Uma cópia por subscritor, mesmo com filtros sobrepostos.
                # Qos da entrega: o mais forte dos filtros, sem passar do qos do fluxo.
                qos = min(msg.qos, max(matching))
                self._enqueue(s, EC_DELIVER, qos, msg, now, out)
            elif s.role == ROLE_BROKER and covered(s.filters, msg.topic):
                # Entre brokers segue o qos do fluxo: quem decide o da entrega é o
                # broker do subscritor.
                self._enqueue(s, EC_PUBLISH, msg.qos, msg, now, out)

    def _enqueue(self, s, kind, qos, msg, now, out):
        if not s.has_pending():
            s.pending_since = now
        s.queue.append((kind, qos, msg.pub_id, msg.fluxo, msg.seq, msg.topic, msg.payload))
        self._fill_window(s, now, out)

    def _fill_window(self, s, now, out):
        """Passa da fila para a janela enquanto houver lugar. Com lock."""
        while s.queue and s.window.has_room():
            kind, qos, pub_id, fluxo, seq, topic, payload = s.queue.popleft()
            pkt = s.window.add(
                lambda hop: ec_encode(kind, qos, hop, pub_id, fluxo, seq, topic, payload),
                now, tag=topic)
            out.append((pkt, s.udp_addr))
        if not s.has_pending():
            s.pending_since = None

    # =====================================================================
    # Temporizadores: retransmissão e expulsão
    # =====================================================================

    def _timer_loop(self):
        while True:
            time.sleep(TIMER_TICK)
            out, evicted = [], []
            now = time.monotonic()
            with self.lock:
                for conn, s in list(self.sessions.items()):
                    if not s.receives_data() or not s.has_pending():
                        continue
                    # evict_after conta desde o último ACK ou desde que passou a haver
                    # algo por entregar, o que for mais recente. Vale para subscritores
                    # e para vizinhos que deixem de confirmar.
                    silent_since = max(s.last_ack, s.pending_since)
                    if now - silent_since >= self.evict_after:
                        self._forget(conn)       # descarta fila e pendentes: nada mais sai
                        evicted.append(conn)
                        continue
                    out.extend((pkt, s.udp_addr) for pkt in s.window.expired(now))
                self._send_all(out)
            for conn in evicted:
                # Fecha a sessão TCP (FIN). A thread dessa ligação acorda do recv e fecha o socket.
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def _send_all(self, out):
        for pkt, addr in out:
            try:
                self.udp.sendto(pkt, addr)
            except OSError:
                pass        # destino inalcançável: conta como perda; o temporizador trata