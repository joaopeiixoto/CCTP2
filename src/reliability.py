
SEQ_MOD = 2 ** 32

RTO_INIT = 0.2      
RTO_MAX = 1.0       
WINDOW = 4096


class _Pending:
    __slots__ = ("pkt", "rto", "deadline", "tag")

    def __init__(self, pkt, now, tag):
        self.pkt = pkt
        self.rto = RTO_INIT
        self.deadline = now + RTO_INIT
        self.tag = tag


class SendWindow:
    def __init__(self, size=WINDOW):
        self.size = size
        self.next_seq = 0 #próximo hop_seq a atribuir
        # hop_seq -> _Pending ===> Os hop_seq são inseridos por ordem crescente e uma retransmissão não reinsere por isso a primeira chave é sempre a base
        self.pending = {}

    def __len__(self):
        return len(self.pending)

    @property
    def base(self):
        return next(iter(self.pending), self.next_seq)

    def has_room(self):
        return (self.next_seq - self.base) % SEQ_MOD < self.size

    def add(self, build, now, tag=None):
        #Atribui o próximo hop_seq, constrói o datagrama com build(hop_seq) e guarda-o como pendente e devolve o datagrama, pronto a enviar
        hop = self.next_seq
        self.next_seq = (hop + 1) % SEQ_MOD
        pkt = build(hop)
        self.pending[hop] = _Pending(pkt, now, tag)
        return pkt

    def ack(self, hop_seq):
        return self.pending.pop(hop_seq, None) is not None

    def expired(self, now):
        #Datagramas cujo temporizador expirou, já com o novo prazo -o backoff
        out = []
        for p in self.pending.values():
            if p.deadline <= now:
                p.rto = min(p.rto * 2, RTO_MAX)
                p.deadline = now + p.rto
                out.append(p.pkt)
        return out

    def discard(self, predicate):
        #Esquece os pendentes cuja tag satisfaz predicate, por exemplo subscrição cancelada
        for hop in [h for h, p in self.pending.items() if predicate(p.tag)]:
            del self.pending[hop]

    def clear(self):
        self.pending.clear()