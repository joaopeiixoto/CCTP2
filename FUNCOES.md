# O que faz cada função

Este ficheiro descreve todas as funções do projeto, ficheiro a ficheiro, pela ordem em que uma execução as usa. Em cada uma diz-se em que fase apareceu e, se mudou depois, o que mudou. A secção final resume tudo o que foi alterado para as fases 3 e 4.

**Os protocolos não mudaram.** Os cabeçalhos do SubControl e do EventCast têm os mesmos campos, os mesmos tamanhos e as mesmas posições desde o método B (78 bytes no PUBLISH/DELIVER, 5 no ACK, 20/3/50/49/1 bytes no SubControl). A fase 4 só usa um **valor novo num campo que já existia**: `role = 3` no HELLO, que é a forma de um broker se "anunciar como broker", como pede o enunciado (§3.5). Entre brokers usam-se as mensagens que já existiam (HELLO, HELLO_ACK, SUBSCRIBE, UNSUBSCRIBE, ACK, PUBLISH), com o mesmo formato.

---

## Visão geral: o caminho de uma publicação

```
publicador                      broker(s)                                subscritor
_flow ──PUBLISH──► _on_datagram ─► _route ─► _enqueue ─► _fill_window ──DELIVER──► _on_deliver ─► registo
      ◄───ACK─────               (e, na fase 4, PUBLISH para o vizinho que                ──ACK──►
                                  anunciou interesse, que faz o mesmo do lado dele)
```

Na fase 4, uma publicação feita no `broker1` para um subscritor do `broker3` faz este caminho três vezes, uma por ligação. Cada ligação tem o seu `hop_seq` e os seus ACKs, mas o `message_id` (`pub_id-fluxo-seq`) chega ao subscritor igual ao que o publicador registou.

---

## `main.py`: ponto de entrada

| Função | O que faz | Fase |
|---|---|---|
| `main(argv)` | Lê `role`, `--id` e `--config` da linha de comandos. Confirma que o `--id` tem 1 a 16 bytes e não tem espaços. Lê a configuração (`parse_config`), cria o `Broker`, o `Publisher` ou o `Subscriber` e chama `run()`. Devolve o código de saída: 0 normal, 2 configuração inválida, 1 erro de rede. | 1 (sem alterações) |

## `config.py`: leitura da configuração

| Função | O que faz | Fase |
|---|---|---|
| `ConfigError` | Exceção para qualquer erro de configuração; faz o processo terminar com código 2. | 1 |
| `parse_config(path)` | Lê o ficheiro linha a linha. Ignora o que vem depois de `#`, separa `chave = termo op=valor …` e devolve `{chave: [(termo, {opções})]}` pela ordem do ficheiro. | 1 |
| `one(cfg, chave)` | Devolve o valor de uma chave que tem de aparecer exatamente uma vez (`duration`, `log`, …). | 1 |
| `many(cfg, chave)` | Devolve a lista das chaves que podem aparecer zero ou mais vezes (`publish`, `subscribe`, `at`, `peer`). | 1 |
| `opt(opts, nome)` | Devolve uma opção obrigatória de uma linha (ex.: o `count=` de um `publish`). | 1 |
| `number(texto, o_quê)` | Converte para número e exige que não seja negativo. | 2 |
| `qos_of(opts)` | Lê `qos=` e exige 1 ou 2. | 1 |
| `port(texto, o_quê)` | Converte para porta e exige 1 a 65535. | 2 |
| `parse_addr(texto)` | Parte `ip:porta` em `(ip, porta)`. | 1 |

## `runlog.py`: o registo

| Função | O que faz | Fase |
|---|---|---|
| `RunLog.__init__(path, ident)` | Abre o ficheiro de registo indicado na chave `log`. | 1 |
| `RunLog.write(tópico, msg_id)` | Escreve `<timestamp_ms> <id> <tópico> <message_id>` com o relógio do sistema e faz `flush` logo a seguir, para a linha não se perder nem com SIGKILL. Tem um lock porque no publicador várias threads escrevem ao mesmo tempo. | 1 |
| `RunLog.close()` | Fecha o ficheiro. | 1 |

## `topics.py`: tópicos e filtros

| Função | O que faz | Fase |
|---|---|---|
| `_level_ok(nível)` | Um nível tem de ter 1 a 16 bytes e não pode ter `*`, espaços nem `0x00`. | 1 |
| `valid_topic(t)` | Um tópico tem exatamente 3 níveis válidos. | 1 |
| `valid_filter(f)` | Um filtro é um tópico completo ou um prefixo de 1 ou 2 níveis seguido de `/*`. | 1 |
| `matches(filtro, tópico)` | O filtro corresponde ao tópico? Por igualdade, ou por prefixo com a barra incluída (`north/*` apanha `north/…` mas não `northeast/…`). | 1 |
| `covered(filtros, tópico)` | Algum dos filtros corresponde ao tópico? Usada no cancelamento, no subscritor e, na fase 4, para decidir se uma publicação segue para um vizinho. | 2 (usada também na 4) |

## `protocol.py`: os dois protocolos, byte a byte

**Texto em campos de tamanho fixo**

| Função | O que faz | Fase |
|---|---|---|
| `encode_fixed(texto, n)` | Converte texto para UTF-8 e completa com `0x00` até `n` bytes. | 1 |
| `decode_fixed(raw)` | Tira os `0x00` do fim e converte para texto. Recusa um `0x00` no meio. | 1 |
| `_levels(raw)` | Parte 48 bytes nos três campos de 16 e descodifica cada um. | 1 |
| `encode_topic(t)` | `north/station7/temperature` → 48 bytes. As barras não viajam: separam os campos. | 1 |
| `decode_topic(raw)` | 48 bytes → `regiao/estacao/metrica`, com as barras repostas. Valida o tópico. | 1 |
| `encode_filter(f)` | Filtro → 48 bytes. Cada `*` passa a um campo vazio. | 1 |
| `decode_filter(raw)` | 48 bytes → filtro. Um campo vazio é `*`. Recusa um `*` no meio. | 1 |

**Leitura segura de campos**

| Função | O que faz | Fase |
|---|---|---|
| `Reader.take(n)` | Lê `n` bytes. Se não houver bytes suficientes, a mensagem está truncada e levanta `ProtocolError`. | 1 |
| `Reader.u8/u16/u32()` | Lê um inteiro de 1, 2 ou 4 bytes (big-endian). | 1 |
| `Reader.end()` | Garante que não sobraram bytes no fim da mensagem. | 2 |

**SubControl (TCP)**

| Função | O que faz | Fase |
|---|---|---|
| `recv_exact(sock, n)` | Repete o `recv` até ter exatamente `n` bytes. | 1 |
| `send_frame(sock, corpo)` | Envia 1 byte com o comprimento e depois o corpo. | 1 |
| `recv_frame(sock)` | Lê o comprimento e depois o corpo, e confirma que o tamanho coincide com o do tipo (`SC_SIZE`). | 1 |
| `sc_hello(role, udp_port, id)` | Constrói o HELLO (20 bytes de corpo). Na fase 4, os brokers usam-no com `role = 3`. | 1 (o valor `role=3` é da fase 4) |
| `sc_hello_ack(data_port)` | Constrói o HELLO_ACK com a porta de dados. | 1 |
| `sc_subscribe(filtro, qos)` / `sc_unsubscribe(filtro)` | Constroem os pedidos de subscrição e de cancelamento. Na fase 4, os brokers usam-nos para anunciar filtros uns aos outros. | 1 |
| `sc_ack()` | Constrói o ACK do SubControl. | 1 |
| `request(sock, corpo)` | Envia um pedido e espera o ACK, no máximo 5 s. | 1 (timeout na 2) |
| `connect_with_retry(host, porta)` | Tenta ligar durante 10 s, de 100 em 100 ms, porque o broker pode ainda não estar à escuta. | 1 |
| `open_session(...)` | Liga ao broker, envia o HELLO, espera o HELLO_ACK e devolve o socket e o endereço de dados do broker. | 1 |

**EventCast (UDP)**

| Função | O que faz | Fase |
|---|---|---|
| `message_id(pub_id, fluxo, seq)` | Constrói `pub1-0-42`, o identificador de ponta a ponta. | 1 |
| `Data` / `Data.msg_id` | Um PUBLISH ou DELIVER descodificado, com todos os campos. | 2 |
| `Ack` | Um ACK descodificado (só o `hop_seq`). | 2 |
| `ec_encode(kind, qos, hop_seq, pub_id, fluxo, seq, tópico, payload)` | Monta o PUBLISH/DELIVER: 78 bytes de cabeçalho mais o payload. | 1 (`hop_seq` na 2) |
| `ec_ack(hop_seq)` | Monta o ACK de 5 bytes. | 2 |
| `ec_decode(dados)` | Lê o `kind` e, conforme o tipo, lê o ACK (exatamente 5 bytes) ou o cabeçalho completo e o payload (exatamente `78 + tam_payload` bytes). Qualquer erro levanta `ProtocolError`. | 1 (alterada na 2) |

## `reliability.py`: janela deslizante (selective repeat)

| Função | O que faz | Fase |
|---|---|---|
| `SendWindow.__init__` | Cria uma janela de 4096 `hop_seq` para uma ligação. | 2 |
| `SendWindow.base` | O `hop_seq` mais antigo ainda por confirmar. | 2 |
| `SendWindow.has_room()` | O próximo `hop_seq` cabe na janela? (`next − base < 4096`, módulo 2³²) | 2 |
| `SendWindow.add(build, agora, tag)` | Dá o próximo `hop_seq`, constrói o datagrama e guarda-o como pendente com RTO de 200 ms. | 2 |
| `SendWindow.ack(hop_seq)` | Retira o pendente confirmado; a janela desliza se era a base. | 2 |
| `SendWindow.expired(agora)` | Devolve só os pendentes cujo prazo passou e duplica o RTO de cada um, até 1 s. | 2 |
| `SendWindow.discard(pred)` | Esquece os pendentes de um tópico que já ninguém quer (cancelamento). | 2 |
| `SendWindow.clear()` | Esquece tudo (expulsão ou fim de sessão). | 2 |

Na fase 4, esta janela é usada também em cada ligação entre brokers, sem alterações.

## `publisher.py`: o publicador

| Função | O que faz | Fase |
|---|---|---|
| `__init__` | Lê os fluxos `publish`, abre o socket UDP (a porta vai no HELLO) e o registo. | 1 (alterada na 2) |
| `run()` | Abre a sessão, arranca a `_io_loop`, espera `start_after`, lança uma thread `_flow` por fluxo e, no fim, espera até tudo estar confirmado ou até passar o `drain`. | 1 (`drain` na 2) |
| `_flow(...)` | Publica um fluxo: espera por lugar na janela, cria o PUBLISH, escreve a linha no registo e envia; repete ao ritmo `rate`. | 1 (janela na 2) |
| `_io_loop()` | Recebe ACKs, retira os pendentes e retransmite os que expiraram. | 2 |
| `_send(pkt)` | Envia um datagrama ao broker. | 2 |

**Sem alterações nas fases 3 e 4:** o publicador não sabe quantos brokers existem.

## `subscriber.py`: o subscritor

| Função | O que faz | Fase |
|---|---|---|
| `__init__` | Lê as subscrições e as ações `at`, ordena-as pelo instante e abre o socket UDP e o registo. | 1 |
| `run()` | Abre a sessão e, até ao fim da `duration`, executa as ações no seu instante e espera por dados (UDP) ou pelo fecho da sessão (TCP). | 1 (TCP vigiado na 2) |
| `_do_action(ação)` | Envia SUBSCRIBE ou UNSUBSCRIBE e atualiza os filtros ativos quando chega o ACK. | 1 |
| `_on_control_readable()` | O TCP ficou legível fora de um pedido: o broker fechou a sessão (expulsão). | 2 |
| `_session_closed()` | Deixa de confirmar e de registar; o processo continua até à `duration`. | 2 |
| `_drain_udp()` | Lê todos os datagramas que estão no buffer. | 2 |
| `_on_deliver(dados)` | Confirma sempre com ACK; não regista se o filtro já foi cancelado; **se o qos for 2, consulta a tabela de duplicados**; regista. | 1 (ACK na 2; a linha do G2 cumpre a 3) |

**Sem alterações nas fases 3 e 4:** o subscritor não distingue um broker de outro. A eliminação de duplicados do G2 (fase 3) já estava em `_on_deliver`.

## `broker.py`: o broker

**Estado de cada ligação**

| Função | O que faz | Fase |
|---|---|---|
| `Session` | Estado de uma ligação: papel, endereço UDP, filtros, janela, fila, último ACK, desde quando há pendentes. Na fase 4 passou a ter também `advertised` (o que já anunciámos a um vizinho) e `ctrl_out`/`ctrl_wake` (fila de mensagens SubControl para o vizinho). | 1 (alterada na 2 e na 4) |
| `Session.receives_data()` | Subscritores e vizinhos recebem datagramas nossos; publicadores não. | **4 (nova)** |
| `Session.has_pending()` | Há alguma coisa na fila ou por confirmar? | 2 |
| `ip_key(ip)` | Transforma um IPv4 numa chave que se pode comparar (para decidir quem liga a quem). | **4 (nova)** |

**Arranque**

| Função | O que faz | Fase |
|---|---|---|
| `Broker.__init__` | Lê a configuração (incluindo os `peer`), abre o socket UDP de dados e o TCP de controlo. | 1 (alterada na 4: guarda o `--id`, o `bind` e os IPs dos vizinhos) |
| `run()` | Arranca as threads de accept e de temporizadores, uma `_peer_connector` por cada vizinho a quem lhe cabe ligar, e lê datagramas até ao fim da `duration`. | 1 (alterada na 4) |

**Plano de controlo: clientes**

| Função | O que faz | Fase |
|---|---|---|
| `_accept_loop()` | Aceita ligações TCP e lança uma thread `_serve_client` por cada uma. | 1 |
| `_serve_client(conn)` | Trata uma ligação. Ao HELLO de um publicador ou subscritor cria a sessão e responde HELLO_ACK; aos SUBSCRIBE/UNSUBSCRIBE atualiza os filtros e responde ACK. **Fase 4:** se o HELLO tiver `role = 3`, passa a ligação a `_accept_peer`; depois de cada SUBSCRIBE/UNSUBSCRIBE chama `_sync_routes` para os vizinhos saberem. | 1 (alterada na 4) |
| `_read_subscribe(r)` / `_read_unsubscribe(r)` | Leem e validam o filtro e o qos de um pedido. Usadas por clientes e por vizinhos. | **4 (extraídas do `_serve_client`)** |
| `_forget(conn)` | Retira uma sessão: apaga-a, descarta fila e pendentes. **Fase 4:** acorda a thread de escrita do vizinho para ela terminar e, se a sessão tinha filtros, chama `_sync_routes` para retirar esse interesse aos vizinhos. | 2 (alterada na 4) |
| `_purge_uncovered(sessão)` | Depois de um cancelamento, retira da fila e dos pendentes o que já não corresponde a nenhum filtro. Serve para subscritores e, na fase 4, para vizinhos. | 2 (deixou de receber `now`, que não usava) |

**Plano de controlo: vizinhos (fase 4, todas novas)**

| Função | O que faz |
|---|---|
| `_i_start_session_with(endereço)` | Decide quem liga: se ambos se têm como `peer`, liga o de endereço de controlo menor e o outro espera. Assim há uma só sessão por par. |
| `_peer_connector(endereço)` | Liga a um vizinho. O socket sai do IP do `bind`, para o vizinho nos reconhecer. Envia HELLO com `role = 3` e a nossa porta de dados, e recebe a dele no HELLO_ACK. Se a sessão cair (ou formos expulsos), volta a tentar de 0,5 em 0,5 s até ao fim da `duration`. |
| `_accept_peer(conn, id, endereço)` | Um broker ligou-se a nós. Só é aceite se o IP de origem estiver nas nossas chaves `peer`; se não estiver, a ligação é fechada sem HELLO_ACK. Primeiro envia o HELLO_ACK, depois começa a anunciar filtros. |
| `_register_peer(sock, id, endereço)` | Cria a sessão do vizinho. Se já existia uma com o mesmo vizinho (ligação antiga), fecha-a. |
| `_start_peer(sessão)` | Arranca a thread de escrita e anuncia ao vizinho tudo o que nos interessa (`_sync_routes`). É isto que faz uma sessão nova, ou refeita, ficar logo a par. |
| `_peer_loop(conn, sessão)` | Lê o que o vizinho envia: SUBSCRIBE/UNSUBSCRIBE (os filtros que lhe interessam) e ACKs aos nossos anúncios. Responde ACK a cada anúncio. Quando a ligação cai, apaga a sessão. |
| `_send_ctrl(sessão, quadro)` | Põe uma mensagem SubControl na fila do vizinho. |
| `_peer_writer(sessão)` | Envia as mensagens dessa fila pela ordem em que foram decididas. Sendo uma só thread a escrever, um SUBSCRIBE e o UNSUBSCRIBE seguinte nunca trocam de ordem. |
| `_sync_routes()` | **A propagação de subscrições.** Para cada vizinho V, calcula o que lhe devia ter anunciado: os filtros dos nossos subscritores mais os filtros anunciados pelos **outros** vizinhos (nunca o que veio do próprio V: split horizon). Compara com o que já lhe anunciou e envia só a diferença, em SUBSCRIBE e UNSUBSCRIBE. É chamada sempre que o interesse muda: subscrição, cancelamento, anúncio de um vizinho, sessão nova, sessão perdida. |

**Plano de dados**

| Função | O que faz | Fase |
|---|---|---|
| `_on_datagram(dados, endereço)` | Descodifica o datagrama e procura a sessão pelo endereço de origem. Um PUBLISH de um publicador **ou de um vizinho** é confirmado com ACK e passado a `_route`. Um ACK de um subscritor **ou de um vizinho** retira o pendente e enche a janela. O resto é ignorado. | 1 (alterada na 2 e na 4) |
| `_route(msg, origem, ...)` | **Decide para onde vai uma publicação.** Para cada subscritor local com filtros que correspondem: **uma** entrega, com `qos = min(qos do fluxo, maior qos dos filtros)` (fase 3). Para cada vizinho que anunciou um filtro que corresponde: um PUBLISH com o qos do fluxo (fase 4). **Nunca de volta para a origem** (split horizon). | 1 como `_fan_out` (alterada na 3 e na 4; mudou de nome) |
| `_enqueue(s, kind, qos, msg, ...)` | Põe uma entrega (DELIVER) ou um reencaminhamento (PUBLISH) na fila da sessão e enche a janela. | **4 (extraída do `_fan_out`)** |
| `_fill_window(s, ...)` | Passa da fila para a janela enquanto houver lugar, dando a cada datagrama o próximo `hop_seq` daquela ligação. | 2 (alterada na 4: o item da fila diz se é DELIVER ou PUBLISH) |

**Temporizadores**

| Função | O que faz | Fase |
|---|---|---|
| `_timer_loop()` | De 20 em 20 ms, para cada subscritor **e cada vizinho** com algo por entregar: expulsa-o se está calado há `evict_after` (fecha o TCP e descarta tudo); senão, retransmite o que expirou. | 2 (alterada na 4: vale também para vizinhos) |
| `_send_all(out)` | Envia uma lista de datagramas. | 2 |

## `tests/`: ferramentas de teste (não fazem parte do sistema)

| Ficheiro / função | O que faz |
|---|---|
| `netsim.py` | Corre o `main.py` com perda UDP simulada e regista cada envio (instante, destino, tipo, `hop_seq`, tópico, `message_id`, **qos**). A coluna do qos foi acrescentada na fase 3, para verificar a garantia de cada entrega. |
| `test_phase2.py` → `run_scenario` | Lança um broker, publicadores e subscritores ao mesmo tempo, cada um no seu grupo de processos, a partir de `/`. Agora é um atalho para `run_system`. |
| `test_phase2.py` → `run_system` | **Nova (fase 4):** o mesmo, com vários brokers. Cada `("peer", "broker2")` é trocado pelo endereço de controlo desse broker. |
| `test_phase2.py` → restantes | Os 12 cenários das fases 1 e 2 (sem alterações). |
| `test_fases34.py` | **Novo:** os 4 cenários das fases 3 e 4 (ver `TESTES.md`). |
| `check_logs.py` | Compara os registos dos publicadores com os dos subscritores: entregues, em falta, duplicados. |

---

## Resumo: o que foi alterado para as fases 3 e 4

**Fase 3.** Quase tudo já existia, construído na fase 2:
- o fan-out (`_route`, antigo `_fan_out`);
- a cópia única e o qos de cada entrega (`_route`);
- a independência dos subscritores (uma `SendWindow` e uma fila por sessão);
- a eliminação de duplicados em G2 (`subscriber._on_deliver`).

Não foi preciso mudar código; foram acrescentados os testes que o mostram (`t_fase3_seletividade`, `t_fase3_perda`).

**Fase 4.** As alterações estão todas no `broker.py`, mais uma constante no `protocol.py`:

| Ficheiro | Alteração |
|---|---|
| `protocol.py` | Nova constante `ROLE_BROKER = 3`. **Nenhum campo, tamanho ou mensagem mudou.** |
| `broker.py` → `Session` | Campos novos `advertised`, `ctrl_out`, `ctrl_wake`; método novo `receives_data()`. Os `filters` de um vizinho guardam o que ele nos anunciou. |
| `broker.py` → `__init__` | Guarda o `--id` (vai no HELLO aos vizinhos), o `bind` (IP de origem das ligações aos vizinhos) e os IPs dos `peer` (para aceitar só esses). |
| `broker.py` → `run` | Arranca uma `_peer_connector` por cada vizinho a quem lhe cabe ligar. |
| `broker.py` → `_serve_client` | Aceita HELLO com `role = 3` (passa a `_accept_peer`); chama `_sync_routes` depois de cada SUBSCRIBE/UNSUBSCRIBE de um subscritor. A leitura dos pedidos passou para `_read_subscribe`/`_read_unsubscribe`. |
| `broker.py` → `_forget` | Acorda a thread de escrita do vizinho e retira aos outros vizinhos o interesse da sessão que desapareceu. |
| `broker.py` → `_purge_uncovered` | Deixou de receber o argumento `now`, que não usava. |
| `broker.py` → `_on_datagram` | Aceita PUBLISH vindo de vizinhos e ACK vindo de vizinhos. |
| `broker.py` → `_fan_out` → `_route` | Mudou de nome e passou também a reencaminhar para os vizinhos interessados, nunca para a origem. A parte que põe na fila passou para `_enqueue`. |
| `broker.py` → `_fill_window` | O item da fila leva o `kind` (DELIVER para subscritores, PUBLISH para vizinhos). |
| `broker.py` → `_timer_loop` | A expulsão e a retransmissão valem também para vizinhos. |
| `broker.py` → novas | `ip_key`, `_i_start_session_with`, `_peer_connector`, `_accept_peer`, `_register_peer`, `_start_peer`, `_peer_loop`, `_send_ctrl`, `_peer_writer`, `_sync_routes`, `_enqueue`, `_read_subscribe`, `_read_unsubscribe`. |
| `publisher.py`, `subscriber.py`, `reliability.py`, `topics.py`, `config.py`, `main.py`, `runlog.py` | **Sem alterações.** |
