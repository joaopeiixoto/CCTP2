SEQ_MOD = 2 ** 32

RTO_INIT = 0.2      
RTO_MAX = 1.0       
WINDOW = 4096


class _Pending:
    __slots__ = ("packet", "rto", "deadline", "tag")

    def __init__(self, pacote, now, tag):
        self.packet = pacote
        self.rto = RTO_INIT
        self.deadline = now + RTO_INIT
        self.tag = tag


class SendWindow:
    def __init__(self, size=WINDOW):
        self.size = size
        self.next_seq = 0
        self.pending = {}

    def __len__(self):
        return len(self.pending)

    @property
    def base(self):
        return next(iter(self.pending), self.next_seq)

    def has_room(self):
        return (self.next_seq - self.base) % SEQ_MOD < self.size

    def add(self, build, now, tag=None):
        hop = self.next_seq
        self.next_seq = (hop + 1) % SEQ_MOD
        paco = build(hop)
        self.pending[hop] = _Pending(paco, now, tag)
        return paco

    def ack(self, hop_seq):
        return self.pending.pop(hop_seq, None) is not None

    def expirou(self, now):
        out = []
        for p in self.pending.values():
            if p.deadline <= now:
                p.rto = min(p.rto * 2, RTO_MAX)
                p.deadline = now + p.rto
                out.append(p.packet)
        return out

    def ignora(self, predicate):
        for hop in [h for h, p in self.pending.items() if predicate(p.tag)]:
            del self.pending[hop]

    def clear(self):
        self.pending.clear()