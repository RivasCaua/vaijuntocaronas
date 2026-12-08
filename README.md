# VaiJunto - Consórcio de Caronas Compartilhadas

> **TEC502 - Concorrência e Conectividade (Problema 1)**
> Consórcio de empresas de transporte intermunicipal independentes, cada uma operando seu próprio
> servidor com controle estrito de concorrência, comunicação TCP pura com clientes, replicação via
> Write-Ahead Log e coordenação distribuída (Scatter-Gather, Two-Phase Commit, heartbeat) via REST
> entre empresas.

---

## Visão Geral do Projeto

O **VaiJunto** nasceu como um servidor centralizado em **Go (Golang)** para gestão de caronas
intermunicipais entre Salvador, Feira de Santana e região (Portal do Sertão, Recôncavo e RMS), e
evoluiu para um **consórcio multi-empresa**: cada empresa de transporte roda sua própria instância
independente do mesmo binário (`cmd/servidor`), com seu próprio estado em memória e seu próprio
Write-Ahead Log em disco, cooperando com as demais via uma API REST inter-servidores
(`pkg/consorcio`) para federar buscas de itinerários e coordenar reservas que atravessam mais de uma
empresa, sem jamais permitir overbooking - nem dentro de uma empresa, nem entre elas.

O sistema lida com múltiplos usuários (motoristas e passageiros) realizando acessos simultâneos -
cadastrando-se, publicando caronas, consultando itinerários e efetuando reservas concorrentes - e
com a possibilidade real de uma dessas empresas cair e se recuperar sem perder dados nem corromper o
estado das demais.

Para a especificação completa da API REST do consórcio (endpoints, DTOs, diagramas de sequência dos
fluxos distribuídos) veja **[`docs/api_consorcio.md`](docs/api_consorcio.md)**.

---

## Visão Detalhada da Arquitetura do Sistema

Cada empresa do consórcio expõe **dois listeners simultâneos**: um TCP puro para seus próprios
motoristas/passageiros, e um REST para conversar com as empresas parceiras.

### Diagrama da Arquitetura do Consórcio

```text
 ┌──────────────────────┐         ┌──────────────────────┐
 │  Cliente Motorista   │         │  Cliente Passageiro  │
 │   (cmd/motorista)    │         │   (cmd/passageiro)   │
 └──────────┬───────────┘         └──────────┬───────────┘
            │ TCP + JSON ('\n')              │ TCP + JSON ('\n')
            ▼                                ▼
 ┌───────────────────────────────────────────────────────┐
 │        nodo-salvador (empresa RMS) - cmd/servidor      │
 │  ┌─────────────┐  ┌─────────────┐  ┌────────────────┐ │
 │  │ Listener TCP│  │Listener REST│  │ CoordenadorDist.│ │
 │  │   :8080     │  │   :9090     │  │ (2PC/Scatter/HB)│ │
 │  └──────┬──────┘  └──────┬──────┘  └────────┬───────┘ │
 │         └────────────────┴──────────────────┘         │
 │                          ▼                             │
 │         GerenciadorEstado (sync.RWMutex)                │
 │         usuários · caronas · reservas · holds           │
 │                          │                              │
 │                          ▼                              │
 │              WAL (append-only + fsync + CRC32)          │
 └───────────────────────────┬───────────────────────────┘
                             │ REST: heartbeat, scatter-gather,
                             │ 2PC (prepare/commit/abort), sync WAL
             ┌───────────────┼────────────────┐
             ▼                                ▼
 ┌─────────────────────┐          ┌─────────────────────┐
 │ nodo-feira (Portal   │◄────────►│ nodo-reconcavo       │
 │ do Sertão)           │  REST    │ (Recôncavo)          │
 │ mesma estrutura ↑    │          │ mesma estrutura ↑    │
 └─────────────────────┘          └─────────────────────┘
```

Dentro de cada nó, o modelo de concorrência do servidor original permanece intacto:

```text
 ┌───────────────────────────────────────────────────────┐
 │         Gerenciador de Estado (pkg/estado)            │
 │  ┌─────────────────────────────────────────────────┐  │
 │  │     Exclusão Mútua: sync.RWMutex (Lock/RLock)   │  │
 │  └────────────────────────┬────────────────────────┘  │
 │        ┌──────────────────┼──────────────────┐        │
 │        ▼                  ▼                  ▼        │
 │  ┌───────────┐      ┌───────────┐      ┌───────────┐  │
 │  │  Usuários │      │  Caronas  │      │  Reservas │  │
 │  │  (map)    │      │  (map)    │      │  (map)    │  │
 │  └───────────┘      └───────────┘      └───────────┘  │
 └───────────────────────────────────────────────────────┘
```

---

## Decisões de Arquitetura de Software & Engenharia

### 1. Camada de Rede com Clientes: Sockets TCP Nativo vs HTTP/REST
* **Escolha:** Sockets **TCP puros** (`net.Conn`) para motoristas/passageiros, reservando HTTP/REST
  apenas para a comunicação **entre empresas** do consórcio (onde o overhead de um protocolo
  padronizado e auto-descritivo compensa, por ser tráfego inter-serviço, não de alta frequência por
  cliente final).
* **Framing TCP:** `pkg/protocolo/io.go` delimita mensagens por **Line-Feed (`\n`)**, lidas com
  `bufio.Scanner` (buffer de 64KB a 1MB).

### 2. Camada de Concorrência Local: Goroutines + `sync.RWMutex`
* **Thread-per-Connection:** cada cliente aceito dispara uma `goroutine` independente.
* **Leitor-Escritor:** `RLock` em `BuscarItinerarios`/`ValidarToken`; `Lock` em `ReservarItinerario`,
  `PublicarCarona`, `CadastrarUsuario`, `CancelarReserva` e nas operações de `Hold` (Fase 1/2 do 2PC).

### 3. Algoritmo de Reserva Atômica: Two-Phase Commit com Leases (Holds)
Toda reserva - local ou entre empresas - passa pelo mesmo protocolo de duas fases
(`CoordenadorDistribuido.ExecutarReserva2PC`):
* **Fase 1 (Prepare):** para cada sub-trecho, sob `Lock()`, verifica disponibilidade e, se livre,
  debita provisoriamente a vaga criando um `Hold` com TTL (lease). Se dois passageiros disputam a
  última vaga ao mesmo tempo, o desempate é feito pelo **relógio de Lamport** (menor timestamp lógico
  vence; empate quebrado pelo ID do nó).
* **Fase 2 (Commit/Abort):** só confirmada se **todos** os participantes (locais e remotos)
  votarem SIM; qualquer recusa ou falha de rede aborta a transação inteira e **compensa**
  automaticamente devolvendo as vagas já debitadas nos participantes que haviam votado SIM - sem
  vazamento de hold, mesmo com um nó caindo no meio da transação (validado em `cmd/teste_falhas`).
* Participantes inteiramente locais resolvem as duas fases em memória, sem round-trip de rede; apenas
  trechos de uma empresa parceira acionam o REST (`/api/v1/2pc/{prepare,commit,abort}`).

### 4. Durabilidade: Write-Ahead Log com `fsync` e CRC32
* Toda mutação de domínio confirmada ao cliente só é confirmada **depois** de persistida com
  `fsync` no WAL local (`pkg/consorcio/wal.go`) - nenhuma resposta de sucesso sai sem durabilidade
  garantida contra queda do processo.
* Cada linha do log carrega um checksum CRC32; corrupção de disco é detectada explicitamente no boot.
* **Recuperação pós-queda:** ao reiniciar, o servidor relê o WAL do início, reaplica cada operação
  (idempotente) na ordem exata do log antes de abrir qualquer porta a clientes, e retoma o relógio de
  Lamport do maior timestamp já observado - nunca "volta no tempo" lógico após um crash.
* Fases transitórias do 2PC (`2PC_PREPARE`, `2PC_ABORT`) são deliberadamente descartadas no replay:
  um prepare sem commit correspondente vira aborto implícito (política de segurança contra reservas
  "fantasma").

### 5. Coordenação Distribuída entre Empresas (`pkg/consorcio`)
* **Relógio de Lamport:** cada nó mantém um relógio lógico (`Tick`/`Atualizar`) usado para ordenar
  eventos e desempatar concorrência entre empresas distintas.
* **Busca combinada entre empresas:** o inventário bruto de sub-trechos do estado local e de todos os
  parceiros é coletado em paralelo (Scatter) e montado em um grafo de cidades, sobre o qual uma busca
  em profundidade encontra itinerários que **combinam caronas de empresas diferentes** (ex.: Salvador
  → Feira numa empresa, Feira → Vitória da Conquista noutra, Vitória da Conquista → Montes Claros numa
  terceira) - tolerando falha parcial de qualquer nó indisponível.
* **Heartbeat automático:** cada nó envia heartbeats periódicos a seus parceiros (`-heartbeat-
  intervalo` em `cmd/servidor`, padrão 2s) e marca o status de cada um como `ONLINE`, `SUSPEITO`
  (1 falha) ou `OFFLINE` (3 falhas), refletido em `/api/v1/cluster/info`.
* Ver **[`docs/api_consorcio.md`](docs/api_consorcio.md)** para a especificação completa dos
  endpoints REST e diagramas de sequência de cada fluxo.

### 6. Camada de Domínio: Desmembramento de Rotas e Grafo Regional
* **Sub-Trechos Dinâmicos:** a estrutura [Carona](pkg/estado/carona.go) mapeia ocupação por
  `VagasPorTrecho map[string]int`, permitindo que o mesmo assento físico seja reaproveitado por
  passageiros diferentes em segmentos distintos da mesma rota.
* **Catálogo de Cidades Regionais:** 12 cidades oficiais do Portal do Sertão, Recôncavo e RMS.

---

## Pacotes da Solução (`pkg/` e `cmd/`)

### 1. Pacotes da Aplicação Executável (`cmd/`)
* `cmd/servidor`: Ponto de entrada de uma instância/empresa do consórcio. Abre o listener TCP de
  clientes, o listener REST inter-empresas, a rotina automática de heartbeat e executa a recuperação
  via WAL no boot.
* `cmd/motorista`: Cliente CLI interativo para motoristas.
* `cmd/passageiro`: Cliente CLI interativo para passageiros.
* `cmd/teste_carga`: Robô de auditoria de condição de corrida - dispara N clientes contra UMA única
  carona com poucas vagas e confirma zero overbooking.
* `cmd/simulador`: Simulador autônomo (headless) de carga sustentada - dezenas de passageiros
  virtuais buscando/reservando/cancelando continuamente, com relatório de throughput e latência
  (p50/p95/p99) por operação.
* `cmd/teste_falhas`: Robô de caos - sobe 3 processos reais do consórcio, mata um abruptamente
  (`SIGKILL`) em pleno funcionamento e audita detecção de falha, isolamento dos sobreviventes,
  compensação do 2PC e recuperação via WAL.
* `cmd/teste_ledger`: Robô de validação do **ledger distribuído** (Problema 3) - sobe 3 processos
  reais, cadastra usuários com identidade criptográfica própria, executa um pagamento de itinerário
  entre empresas diferentes, tenta um **gasto duplo** real sob concorrência, derruba um nó durante o
  consenso e **adultera o histórico** de um nó parado para provar que a rede detecta e se autocura.
  Ver seção "Problema 3" abaixo.

### 2. Pacotes de Biblioteca e Domínio (`pkg/`)
* `pkg/estado`: Gerenciador de estado em memória thread-safe. Usuários, caronas, reservas, holds
  (leases do 2PC), algoritmo de reserva atômica, persistência/recuperação de domínio.
* `pkg/protocolo`: Mensagens JSON da camada de aplicação TCP (`Requisicao`, `Resposta`, DTOs),
  relógio de Lamport e utilitários de I/O em sockets.
* `pkg/consorcio`: Camada de coordenação distribuída entre empresas - `CoordenadorDistribuido`
  (Scatter-Gather, 2PC, heartbeat), `ServidorREST` (API HTTP inter-nós), `ClienteREST`, `WAL`,
  `CoordenadorLedger` (consenso do ledger distribuído) e os DTOs de rede do consórcio. Ver
  `docs/api_consorcio.md` para a especificação completa.
* `pkg/ledger`: **Ledger distribuído do consórcio** (Problema 3) - identidade criptográfica
  (Ed25519), transações de valor e de reputação, blocos encadeados por hash, e o consenso por quorum
  que os replica entre os 3 nós. Ver seção "Problema 3" abaixo.

---

## Estrutura do Projeto

```text
.
├── Dockerfile                  # Containerização multi-stage de todos os binarios
├── docker-compose.yml          # Topologia de 3 empresas do consorcio + clientes + testes
├── go.mod                      # Módulo Go do projeto
├── docs/
│   └── api_consorcio.md        # Especificação da API REST, DTOs e diagramas de sequência
├── cmd/
│   ├── servidor/                # Servidor de uma empresa (TCP + REST + WAL + coordenador)
│   ├── motorista/                # Cliente CLI para Motoristas
│   ├── passageiro/               # Cliente CLI para Passageiros
│   ├── teste_carga/              # Auditor de condição de corrida (overbooking)
│   ├── simulador/                 # Simulador autônomo de carga sustentada
│   └── teste_falhas/              # Robô de caos / queda de nós
└── pkg/
    ├── estado/                 # Regras de negócio e gerenciador de estado thread-safe
    │   ├── carona.go           # Structs de Carona e Reserva
    │   ├── cidades.go          # Validação e catálogo regional de 12 cidades
    │   ├── gerenciador.go      # Gerenciador de estado com Mutex (Lock/RLock)
    │   ├── hold.go             # Leases/Holds do Two-Phase Commit
    │   ├── persistencia.go     # Snapshot JSON de estado (uso auxiliar/depuração)
    │   ├── recuperacao.go      # Replay idempotente de registros do WAL
    │   └── usuario.go          # Structs de Usuário e Sessão
    ├── protocolo/              # DTOs, constantes e comunicação TCP/JSON
    │   ├── io.go               # Escrita/Leitura de sockets TCP delimitados por \n
    │   ├── lamport.go          # Timestamp e comparação de relógio lógico
    │   └── mensagens.go        # Structs Requisicao e Resposta JSON
    ├── consorcio/              # Coordenação distribuída entre empresas
    │   ├── modelo.go               # DTOs de rede do consórcio (NodoDTO, HeartbeatDTO, 2PC, ...)
    │   ├── modelo_ledger.go         # DTOs do consenso do ledger (voto, finalizar, saldo, auditoria)
    │   ├── lamport.go               # Relógio lógico por nó (RelogioLamport)
    │   ├── wal.go                   # Write-Ahead Log (append-only, fsync, CRC32)
    │   ├── cliente_rest.go          # Cliente HTTP resiliente para chamadas inter-nós
    │   ├── cliente_rest_ledger.go   # Cliente HTTP do consenso/auditoria do ledger
    │   ├── servidor_rest.go         # Servidor HTTP inter-nós (handlers de todos os endpoints)
    │   ├── servidor_rest_ledger.go  # Endpoints REST do ledger (votar/finalizar/saldo/cadeia/integridade)
    │   ├── coordenador.go           # Scatter-Gather, Two-Phase Commit, heartbeat automático
    │   └── coordenador_ledger.go    # Consenso por quorum do ledger distribuído (Problema 3)
    └── ledger/                 # Ledger distribuído do consórcio (Problema 3)
        ├── identidade.go       # Pares de chaves Ed25519, assinatura/verificação
        ├── transacao.go        # Tipos de transação (moeda e reputação), hash canônico, assinatura
        ├── bloco.go            # Bloco encadeado por hash (imutabilidade/adulteração)
        ├── razao.go            # Ledger: cadeia, estado derivado (saldos/comprometimentos), persistência
        └── consenso.go         # Validação de regras de negócio, consenso por quorum (propor/votar/finalizar)
```

---

## Problema 3 — Ledger Distribuído (Moeda Digital, Pagamento, Reputação e Identidade)

> **TEC502 - Concorrência e Conectividade (Problema 3 - VaiJunto com Blockchain)**

O consórcio evoluiu mais uma vez: o registro do dinheiro (créditos dos passageiros, pagamento dos
motoristas) e da conduta dos usuários (avaliações, denúncias, ausências, cancelamentos tardios) deixou
de pertencer a qualquer empresa em particular. Essa seção documenta o **ledger distribuído** que
substitui a reconciliação financeira mensal entre empresas (hoje sujeita a divergência e desconfiança)
por um registro único, replicado, assinado e à prova de adulteração - sem nenhum servidor central e
sem nenhuma empresa conseguindo decidir sozinha o que fica gravado.

### 1. Arquitetura e Plataforma

**Implementação própria em Go**, não um framework de blockchain/ledger de terceiros (Hyperledger
Fabric, Tendermint, etc.) - decisão justificada pelo prazo do bloco e pelo fato de o consórcio já ter
exatamente a infraestrutura que esse tipo de framework pediria: 3 nós com identidade fixa e conhecida,
comunicação REST já estabelecida, relógio de Lamport e um protocolo de confirmação em duas fases (2PC)
já comprovado. Reimplementar essas peças (hash chain, assinatura, quorum) sob medida foi mais rápido e
mais fácil de defender linha a linha do que integrar e aprender um framework de terceiros em poucas
horas.

**Rede permissionada**, não pública: os validadores são exatamente os 3 nós-empresa que já existiam
(`nodo-salvador`, `nodo-feira`, `nodo-reconcavo`) - não há (nem faria sentido haver) um validador
anônimo ou externo ao consórcio. Cada nó roda, no mesmo processo `cmd/servidor`, tanto a lógica de
caronas do Problema 2 quanto o seu próprio nó validador do ledger, reaproveitando a mesma porta REST
(nenhum serviço novo no Docker Compose) e o mesmo relógio de Lamport.

**Quem opera os nós:** cada empresa opera o seu próprio nó validador - a chave privada do nó
(`-chave-nodo`, gerada automaticamente no primeiro boot em `dados/<empresa-id>.nodekey`) nunca sai da
máquina daquela empresa. Os usuários finais (motoristas/passageiros) têm, por sua vez, a **própria**
identidade criptográfica (seção 8), gerada e guardada no computador do cliente, nunca no servidor.

**Arquivos:** `pkg/ledger/razao.go` · `pkg/consorcio/coordenador_ledger.go` · `cmd/servidor/ledger_bootstrap.go`

---

### 2. Consenso e Disponibilidade

Cada transação vira um **bloco próprio** (não lotes de transações - simplificação deliberada, ver
seção 3) que precisa de **quorum de maioria simples** (`N/2 + 1`; com os 3 nós de hoje, quorum = 2) de
assinaturas de validadores distintos para ser considerado finalizado:

1. **Propor:** o nó que recebeu a transação do cliente monta o bloco candidato (próxima altura da
   cadeia, `hash_anterior` = topo atual) e o assina como seu primeiro voto.
2. **Votar:** transmite o bloco, em paralelo, a todos os parceiros `ONLINE`/`SUSPEITO`. Cada validador
   revalida a transação (assinatura, saldo, regra de negócio) **contra o seu próprio estado**
   derivado - nenhum nó confia cegamente no proponente - e, se concordar, devolve sua assinatura sobre
   o hash do bloco.
3. **Finalizar:** reunido o quorum, o proponente aplica o bloco localmente e o retransmite a **todos**
   os nós (inclusive os que não chegaram a votar a tempo), para que todos convirjam ao mesmo estado.

Isso é, propositalmente, o **mesmo desenho** do 2PC de reservas do Problema 2 (Prepare/Hold com TTL +
Commit), só que a decisão final exige maioria de validadores em vez de unanimidade dos participantes
donos de cada trecho - adequado porque aqui não há "dono" de uma transação de valor, e sim um fato que
precisa de testemunhas.

**Tolerância a falhas:** com quorum = 2 de 3, **1 nó pode cair** sem interromper a rede - novas
transações continuam sendo propostas e finalizadas pelos 2 sobreviventes normalmente (validado em
`cmd/teste_ledger`, Fase 5). **Quando o nó derrubado volta a operar**, ele detecta estar defasado (seu
próprio topo de cadeia não bate mais com o dos parceiros) e resincroniza puxando os blocos que faltam
via `GET /api/v1/ledger/cadeia` - o mesmo mecanismo usado para autocura após adulteração (seção 3).

**Limitação reconhecida:** como cada bloco contém uma única transação e a disputa pela próxima altura é
resolvida por precedência de Lamport (seção abaixo), duas transações concorrentes **não relacionadas**
(ex: uma avaliação e um pagamento, de contas diferentes) ainda competem pela mesma altura da cadeia -
uma delas é recusada e precisa ser retentada pelo cliente, mesmo sem conflito real de saldo. O custo
assumido é taxa de retentativa sob concorrência, em troca de um protocolo muito mais simples de
implementar e auditar no prazo disponível - o mesmo trade-off "no-wait" já aceito no 2PC de reservas.

**Arquivos:** `pkg/ledger/consenso.go` (`PropporBlocoLocal`/`VotarEmBloco`/`FinalizarBloco`) ·
`pkg/consorcio/coordenador_ledger.go` (`ProporTransacao`)

---

### 3. Imutabilidade e Adulteração

Cada bloco carrega o **hash do bloco anterior** (`hash_anterior`) e o seu próprio hash SHA-256
(calculado sobre índice + hash anterior + hash da transação + proponente), além das **assinaturas de
quorum** dos validadores que o aprovaram. A diferença para o WAL do Problema 2 (que só detecta
corrupção *acidental* com um checksum CRC32 por linha, isolado) é estrutural: aqui, um nó que
adultera um bloco antigo **no seu próprio arquivo** consegue recalcular o hash daquele bloco sozinho,
mas **não** consegue produzir assinaturas válidas dos outros validadores para os blocos seguintes (que
dependem do hash que acabou de mudar) sem a cooperação deles - tornando a adulteração detectável e,
sem conluio da maioria da rede, irreversível.

**O que acontece na prática** (demonstrado ao vivo em `cmd/teste_ledger`, Fase 6):
1. Um nó é derrubado, seu arquivo `.ledger` é editado manualmente (valor de uma transação trocado,
   sem recalcular nenhum hash - exatamente o que o tutor pode pedir na arguição) e o nó é reiniciado.
2. No boot, `NovoLedger` percorre a cadeia local bloco a bloco, recalculando cada hash e contando as
   assinaturas de quorum - a primeira divergência faz o nó se marcar como **não-íntegro** e truncar sua
   cadeia em memória exatamente antes do bloco suspeito (`pkg/ledger/razao.go:carregarCadeiaValidandoIntegridade`).
3. Automaticamente, sem intervenção manual, o nó busca a cadeia completa de um parceiro saudável
   (`GET /api/v1/ledger/cadeia`), revalida-a do zero (mesma verificação de hash/quorum) e, se ela passar,
   **sobrescreve** seu próprio arquivo com a versão correta (`Resincronizar`).
4. Uma consulta de auditoria (`GET /api/v1/ledger/integridade` em cada um dos 3 nós) confirma o topo de
   hash convergindo novamente entre todos.

**Arquivos:** `pkg/ledger/bloco.go` (`VerificarHash`) · `pkg/ledger/razao.go`
(`verificarBlocoIndependente`, `contarAssinaturasValidas`, `Resincronizar`) · `cmd/servidor/ledger_bootstrap.go`

---

### 4. Moeda Digital e Gasto Duplo

**Modelo de saldo por conta** (não UTXO) - mais simples de implementar, auditar e explicar: cada conta
(identificada pela chave pública do usuário, não pelo login) tem um saldo corrente, **derivado** por
replay de toda a cadeia (nunca armazenado "à parte" sem poder ser reconstruído do zero a partir do
arquivo). Toda transação de valor (`TRANSFERENCIA`, `COMPROMETIMENTO`, `LIBERACAO`, `DEVOLUCAO`) debita
a origem e credita o(s) destino(s) atomicamente dentro do mesmo bloco.

**Emissão:** cada novo usuário recebe, no cadastro, um crédito de boas-vindas (padrão 500 VJC,
configurável via `-emissao-inicial`) - uma transação `EMISSAO` como qualquer outra, **sujeita ao mesmo
quorum** de validadores (nenhuma empresa consegue emitir moeda sozinha: o bloco só finaliza com maioria
de assinaturas de nós distintos).

**Gasto duplo** é impedido pela combinação de três mecanismos, não um só:
1. Toda transação é **validada contra o estado atual** (saldo corrente derivado da cadeia) por **cada**
   validador antes de votar - não só pelo proponente.
2. Duas transações que disputam a **mesma altura** da cadeia (a corrida real de concorrência) são
   resolvidas por **precedência de Lamport** - o mesmo critério já usado para desempate de reservas de
   vaga no Problema 2 - e só uma consegue quorum.
3. Se as duas transações miram alturas diferentes (uma commitou antes da outra sequer ser proposta), o
   saldo já debitado pela primeira faz a segunda falhar na validação de saldo insuficiente.

Validado contra 3 processos reais em `cmd/teste_ledger` (Fase 4): duas transferências concorrentes de
R$ 300 cada, disputando os mesmos R$ 450 de saldo - exatamente uma vence, a outra é recusada e sua
reserva de vaga associada é desfeita automaticamente (compensação simétrica, seção 5).

**Arquivos:** `pkg/ledger/transacao.go` · `pkg/ledger/consenso.go` (`validarTransacaoContraEstadoTravado`) ·
`pkg/ledger/razao.go` (`ObterSaldo`, `aplicarEfeitoBloco`)

---

### 5. Pagamento do Itinerário

A reserva continua **atômica** (2PC do Problema 2, inalterado), mas agora em duas camadas que se
compensam mutuamente:

1. **Reserva de vaga** (já existente): `ExecutarReserva2PC` confirma o assento em cada empresa
   envolvida, local ou remota.
2. **Comprometimento de crédito** (novo): só depois de ter o `ReservaID` real em mãos, o passageiro
   assina uma transação `COMPROMETIMENTO` que retém o valor total numa conta-escrow pública
   (`retido:<reserva_id>`). Se o ledger recusar (saldo insuficiente, ou a transação perder uma disputa
   de consenso concorrente), a reserva de vaga é **desfeita automaticamente** - a viagem só é
   considerada reservada de ponta a ponta quando as duas partes confirmam.

Ao final da viagem, o próprio passageiro confirma a conclusão (assinando apenas o `ReservaID` - ver
nota de assinatura na seção 8) e o servidor monta uma transação `LIBERACAO` que distribui o valor
retido entre os motoristas de **cada trecho**, resolvendo o motorista e sua chave pública mesmo quando
o trecho pertence a uma empresa parceira (`GET /api/v1/caronas/motorista-chave`, chamado ao nó dono do
trecho). Isso é exatamente o ponto de atrito que motivou o ledger: o pagamento sai do passageiro e
chega ao motorista **sem passar pelo caixa de nenhuma empresa**, eliminando a necessidade de reconciliação
mensal entre bases de dados divergentes.

Validado com processos reais (`cmd/teste_ledger`, Fase 3): itinerário de 2 trechos em **2 empresas
diferentes** (R$20 + R$30); após a conclusão, o motorista da empresa parceira recebeu exatamente os
R$30 do seu trecho, creditados diretamente pelo ledger - nenhuma das duas empresas intermediou o valor.

**Arquivos:** `cmd/servidor/ledger_acoes.go` (`acaoComprometerCreditos`, `acaoConcluirViagem`) ·
`pkg/consorcio/coordenador_ledger.go` (`MontarRateioLiberacao`) · `cmd/servidor/cache_reservas.go`

---

### 6. Regras de Cancelamento

A regra - devolução integral se cancelado **antes** do dia da viagem, retenção de 20% (destinada a uma
conta-sorvedouro pública e auditável, `taxa:cancelamento-tardio`, nunca ao caixa de uma empresa) se
cancelado no dia da viagem ou depois - é aplicada **pela própria transação do ledger** (`DEVOLUCAO`),
sujeita ao mesmo quorum de todos os outros fatos: não é o servidor que recebeu o pedido de cancelamento
quem decide o desfecho, é a rede. Um cancelamento tardio também gera, automaticamente, um registro de
reputação (`CANCELAMENTO_TARDIO`) vinculado ao passageiro.

**Arquivos:** `cmd/servidor/ledger_acoes.go` (`proporDevolucaoCancelamento`)

---

### 7. Reputação

Avaliações (`AVALIACAO`, nota 1-5), denúncias (`DENUNCIA`), ausências no embarque (`AUSENCIA_EMBARQUE`)
e cancelamentos tardios (`CANCELAMENTO_TARDIO`) são transações do ledger como qualquer transferência de
valor - **vinculadas à chave pública do usuário avaliado** (`ContaAlvo`), não ao login dentro do banco
de uma empresa específica. Isso resolve, por construção, os dois problemas do enunciado:
* **Nenhuma empresa consegue apagar, editar ou ocultar** um registro referente aos seus próprios
  motoristas/passageiros - o registro está na cadeia replicada, não no banco daquela empresa.
* **Trocar de empresa não apaga o histórico:** a identidade (chave pública) é do usuário, não da
  empresa que o cadastrou - `pkg/ledger/razao.go:ObterHistoricoConta` reconstrói o histórico completo
  de reputação de uma conta buscando na cadeia inteira, independente de qual empresa a registrou
  originalmente.

**Arquivos:** `pkg/ledger/transacao.go` (tipos `TxAvaliacao`/`TxDenuncia`/`TxAusencia`/`TxCancelamentoTardio`)

---

### 8. Identidade e Assinatura

Cada motorista/passageiro gera, **no próprio cliente CLI** (`cmd/motorista`, `cmd/passageiro`), um par
de chaves Ed25519 no primeiro cadastro/login - persistido em `dados_cliente/<papel>_<login>.key`
(permissão 0600), **nunca enviado ao servidor**. O registro de identidade no ledger
(`REGISTRO_IDENTIDADE`) é **auto-assinado**: prova que quem está se cadastrando possui mesmo a chave
privada correspondente, sem exigir que o servidor confie em mais nada além dessa prova criptográfica.

Toda transação de valor ou de reputação exige a assinatura do remetente (`De`) sobre o hash canônico da
própria transação, verificada por todo validador antes de aceitá-la (`ValidarAssinatura`) - isso é o
que impede, por construção, que um participante gaste créditos alheios, reserve em nome de outro ou
avalie se passando por um passageiro que não viajou: o servidor da empresa **nunca tem acesso** à
chave privada de ninguém, só repassa transações já assinadas.

**Duas exceções conscientes e documentadas:**
* `EMISSAO` não exige assinatura individual - sua legitimidade vem do quorum de validadores, não de uma
  chave (nenhuma empresa consegue emitir moeda sozinha mesmo sem essa checagem).
* `LIBERACAO` (conclusão de viagem) tem o signatário assinando **apenas o `ReservaID`**, não o hash
  completo da transação - porque o rateio exato entre motoristas de trechos diferentes só é conhecido
  pelo servidor *depois* de consultar quem dirigiu cada trecho (possivelmente em empresas parceiras);
  exigir que o cliente pré-calculasse esse valor para assinar obrigaria uma negociação de 3
  idas-e-vindas em vez de 1. Assinar o `ReservaID` já prova "eu autorizo liberar o pagamento desta
  reserva específica" sem exigir conhecimento prévio do resultado do rateio.

**Arquivos:** `pkg/ledger/identidade.go` · `pkg/ledger/transacao.go` (`Assinar`, `AssinarLiberacao`, `ValidarAssinatura`)

---

### 9. Auditoria

Qualquer participante do consórcio pode consultar, em **qualquer um dos 3 nós** (não só no da empresa
envolvida), o histórico completo de uma conta, de uma reserva, ou a cadeia inteira - a resposta vem
diretamente do ledger replicado local daquele nó, sem repassar a pergunta para o servidor de nenhuma
outra empresa:

| Endpoint | Propósito |
|---|---|
| `GET /api/v1/ledger/saldo?conta=<chave_hex>` | Saldo corrente de uma conta |
| `GET /api/v1/ledger/historico?conta=<chave_hex>` ou `?reserva_id=<id>` | Histórico completo (valor + reputação) |
| `GET /api/v1/ledger/cadeia?desde=<indice>` | Blocos confirmados a partir de um índice (sincronização/auditoria) |
| `GET /api/v1/ledger/integridade` | Topo de hash + status de integridade local |

Do lado do cliente, `CONSULTAR_SALDO` e `CONSULTAR_EXTRATO` (menus "Ver saldo"/"Ver extrato" dos CLIs)
expõem a mesma informação à própria conta do usuário autenticado.

**Arquivos:** `pkg/consorcio/servidor_rest_ledger.go` · `pkg/ledger/razao.go`
(`ObterHistoricoConta`, `ObterHistoricoReserva`, `ObterCadeiaDesde`)

---

### 10. Testes

Dois níveis, como no Problema 2:

**Unitários** (`pkg/ledger/ledger_test.go`, `go test ./pkg/ledger/...`): simulam 3 validadores em
memória (sem HTTP) dirigindo manualmente o protocolo Propor→Votar→Finalizar -
`TestConsenso_TransferenciaComQuorumAplicaEmTodosOsNos`,
`TestConsenso_GastoDuploSoUmaTransacaoVence`, `TestComprometimentoELiberacao_PagaMotoristasExato`,
`TestImutabilidade_BlocoAdulteradoReprovaIntegridadeNoBoot`.

**Contra processos reais** (`cmd/teste_ledger`, sem mocks - compila e sobe 3 binários reais de
`cmd/servidor`): cobre explicitamente os quatro focos pedidos pelo barema deste bloco:

```bash
go run ./cmd/teste_ledger
```

| Fase | O que valida |
|---|---|
| 2-3 | Emissão de boas-vindas + pagamento de itinerário **entre 2 empresas diferentes** |
| 4 | **Gasto duplo**: 2 tentativas concorrentes de gastar o mesmo saldo - exatamente 1 vence |
| 5 | **Falha de nó**: derruba 1 de 3 validadores (`SIGKILL`) e confirma que o quorum 2/3 continua |
| 6 | **Adulteração**: edita o arquivo `.ledger` de um nó parado e confirma detecção + auto-resincronização |

Resultado real obtido (2026-12-07), todos os 10 cenários auditados com veredito ✅ PASS:
```
[PASS] emissao inicial de boas-vindas creditada ao passageiro (esperado 500, obtido 500.00)
[PASS] reserva atomica cross-empresa confirmada
[PASS] creditos comprometidos (retidos) para a reserva
[PASS] saldo do passageiro apos comprometimento (esperado 450, obtido 450.00)
[PASS] viagem concluida - pagamento liberado
[PASS] motorista da empresa nodo-salvador recebeu o valor exato do seu trecho (500+20=520)
[PASS] motorista de EMPRESA PARCEIRA (nodo-feira) recebeu o valor exato do seu trecho (500+30=530)
[PASS] exatamente 1 das 2 tentativas concorrentes de gastar o mesmo saldo venceu
[PASS] saldo final do passageiro apos o gasto duplo resolvido (esperado 150, obtido 150.00)
[PASS] nova transacao aceita pela rede mesmo com 1 de 3 validadores fora do ar (quorum 2/3 mantido)
[PASS] nodo-salvador se autocurou apos a adulteracao sem intervencao manual
VEREDITO GERAL: ✅ TODOS OS CENARIOS DO BAREMA (item 10) PASSARAM
```

---

### 11. Emulação

Mesma infraestrutura Docker Compose do Problema 2, **sem nenhum serviço novo**: o consenso do ledger
reaproveita o mesmo listener REST inter-empresas que já existia, e os arquivos novos (`<empresa-id>.nodekey`,
`<empresa-id>.ledger`) caem no mesmo volume já montado em `/app/dados` para o WAL. Para a arguição:

* **Derrubar um nó durante o consenso:** `docker kill -s SIGKILL vaijunto_nodo_feira` a qualquer
  momento, inclusive em pleno `votar`/`finalizar` de uma transação - a rede segue operando com os 2
  sobreviventes (quorum 2/3).
* **Adulterar o histórico de um nó:** parar o container, editar o arquivo `.ledger` no volume Docker
  correspondente (`docker volume inspect wal_nodo_feira`), reiniciar - o log mostra
  `[LEDGER][CRITICO] integridade comprometida` seguido da resincronização automática.
* Consultar `GET /api/v1/ledger/integridade` em cada um dos 3 nós (`curl localhost:909{1,2,3}/api/v1/ledger/integridade`)
  para mostrar a convergência (ou divergência, durante a janela de adulteração) ao vivo.

---

## Como Usar (Guia dos Clientes)

### Para Motoristas (`cmd/motorista`):
1. **Cadastrar/Login:** Cadastre-se escolhendo o papel de motorista e efetue o login para receber um token de sessão.
2. **Publicar Carona (Estilo Uber):**
   * Selecione a cidade de **Origem** (ex: *Salvador*).
   * Selecione o **Destino Final** (ex: *Feira de Santana*).
   * Adicione paradas intermediárias (ex: *Simões Filho*, *Amélia Rodrigues*).
   * Informe a data (AAAA-MM-DD), horários, assentos livres e preço por trecho.
3. **Listar e Cancelar:** Consulte suas caronas ativas e o status de ocupação de cada sub-trecho ou cancele uma carona se necessário.
4. **Ver saldo/extrato (ledger):** Consulte os créditos (VJC) recebidos como pagamento, direto do ledger replicado do consórcio.
5. **Avaliar/Denunciar passageiro:** Registra uma avaliação ou denúncia assinada, vinculada à chave pública do passageiro - pública e permanente, nenhuma empresa consegue apagar.

### Para Passageiros (`cmd/passageiro`):
1. **Cadastrar/Login:** Cadastre-se escolhendo o papel de passageiro e efetue o login - no primeiro cadastro, o cliente gera sua própria identidade criptográfica (Ed25519) e recebe 500 VJC de boas-vindas.
2. **Buscar Itinerários:** Informe a cidade de partida, destino e data. O sistema trará todas as opções de itinerários diretos ou combinados ordenados por menor preço e horário.
3. **Reservar:** Selecione o itinerário desejado para efetuar a reserva atômica - a vaga é confirmada via 2PC e, em seguida, o cliente assina automaticamente o comprometimento dos créditos equivalentes no ledger.
4. **Listar e Cancelar Reservas:** Consulte seu histórico de reservas ou cancele uma reserva devolvendo as vagas ao inventário (devolução/retenção de créditos conforme o prazo - ver seção "Problema 3", item 6).
5. **Concluir viagem:** Confirma que a viagem terminou, liberando o pagamento retido diretamente aos motoristas de cada trecho (mesmo de empresas parceiras).
6. **Ver saldo/extrato (ledger) e Avaliar/Denunciar motorista:** mesma lógica do cliente motorista, espelhada.

> O passageiro conecta-se a uma única empresa, mas a busca atravessa o consórcio inteiro: itinerários
> podem combinar trechos de caronas publicadas em empresas diferentes (`CoordenadorDistribuido.
> BuscarItinerariosCombinados`), reservados atomicamente via 2PC - o cenário central do consórcio.
> Listar/cancelar uma reserva que envolve mais de uma empresa é a única limitação conhecida nesse
> fluxo; ver seção 10 de `docs/api_consorcio.md`.

---

## Como Executar

### Pré-requisitos
* **Go 1.22+** instalado OU **Docker / Docker Compose**.

### Opção A: Executando Localmente (Go) - uma única empresa

```bash
go run ./cmd/servidor -empresa-id=nodo-salvador -porta 8080 -porta-rest 9090
go run ./cmd/motorista -servidor localhost:8080
go run ./cmd/passageiro -servidor localhost:8080
```

### Opção B: Executando Localmente (Go) - consórcio completo de 3 empresas

Em três terminais separados (cada empresa conhece as outras duas via `-membros`):

```bash
go run ./cmd/servidor -empresa-id=nodo-salvador -regiao=RMS \
  -porta=8081 -porta-rest=9091 -wal=dados/nodo-salvador.wal \
  -membros=nodo-feira@localhost:9092,nodo-reconcavo@localhost:9093

go run ./cmd/servidor -empresa-id=nodo-feira -regiao="Portal do Sertão" \
  -porta=8082 -porta-rest=9092 -wal=dados/nodo-feira.wal \
  -membros=nodo-salvador@localhost:9091,nodo-reconcavo@localhost:9093

go run ./cmd/servidor -empresa-id=nodo-reconcavo -regiao="Recôncavo" \
  -porta=8083 -porta-rest=9093 -wal=dados/nodo-reconcavo.wal \
  -membros=nodo-salvador@localhost:9091,nodo-feira@localhost:9092
```

Confirme que o consórcio está de pé consultando a topologia vista por qualquer um dos nós:

```bash
curl http://localhost:9091/api/v1/cluster/info
```

### Opção C: Validações automatizadas

```bash
# Auditoria de overbooking (uma carona, muitos clientes disputando poucas vagas)
go run ./cmd/teste_carga -servidor localhost:8081 -clientes 30 -vagas 5

# Simulador de carga sustentada (vários passageiros autônomos por um período)
go run ./cmd/simulador -servidores=localhost:8081,localhost:8082,localhost:8083 \
  -passageiros=80 -motoristas=10 -duracao=30s

# Robô de caos (sobe 3 nós sozinho, mata um com SIGKILL, audita recuperação)
go run ./cmd/teste_falhas -no-alvo=nodo-feira -tempo-queda=5s

# Robô do ledger distribuído (Problema 3): gasto duplo, pagamento cross-empresa,
# adulteracao de historico e falha de no durante o consenso - sobe 3 nos sozinho.
go run ./cmd/teste_ledger
```

Os resultados reais dessas três primeiras ferramentas, incluindo a auditoria de compensação do 2PC sob
falha de um nó e a verificação de integridade pós-recuperação via WAL, estão documentados com números
em **[`docs/api_consorcio.md`](docs/api_consorcio.md#7-ferramentas-de-validação-bloco-5)**; os
resultados do `cmd/teste_ledger` estão na seção "Problema 3" (item 10) acima.

---

### Opção D: Executando via Docker Compose (consórcio completo containerizado)

```bash
# Sobe as 3 empresas do consórcio
docker-compose up --build nodo-salvador nodo-feira nodo-reconcavo

# Clientes interativos
docker-compose run --rm motorista
docker-compose run --rm passageiro

# Teste de carga
docker-compose --profile teste up --build
```

---

## Dockerfile e Configuração de Ambiente

O projeto utiliza **Multi-Stage Build** no `Dockerfile`:
1. **Estágio 1 (Builder):** imagem oficial `golang:1.22-alpine`, compila estaticamente todos os
   executáveis Go (`servidor`, `motorista`, `passageiro`, `teste_carga`, `simulador`,
   `teste_falhas`) sem dependências externas (`CGO_ENABLED=0 GOOS=linux`).
2. **Estágio 2 (Runtime):** imagem minimalista `alpine:latest`, expõe as portas TCP e REST do
   servidor e executa o binário solicitado via `docker-compose.yml`.

---

## Testes Automatizados

Além dos três robôs de validação de ponta a ponta descritos acima, o núcleo de domínio e a camada
de consórcio têm suíte de testes unitários e de integração local:

```bash
go test ./...          # suíte completa
go test -race ./...    # com detector de condições de corrida
```

Cobertura inclui: cadastro/autenticação, reserva atômica e cancelamento, expiração de holds,
persistência e recuperação via WAL, relógio de Lamport, Scatter-Gather com tolerância a falha
parcial, Two-Phase Commit (commit multi-nó, abort com compensação), a rotina automática de
heartbeat detectando a queda de um membro em tempo real, e (`pkg/ledger`) consenso por quorum,
gasto duplo, pagamento/liberação de comprometimento e detecção de adulteração de histórico.

---

## Guia de Apresentação (Roteiro de Fala para Avaliação)

1. **Abertura & Contexto:** Apresente o **VaiJunto** como um consórcio de empresas de transporte,
   cada uma rodando seu próprio servidor Go, atendendo clientes via TCP puro e conversando entre si
   via REST.
2. **Decisão de Negócio (Modelo de Sub-Trechos):** Mostre que rotas são fragmentadas (ex:
   `Salvador -> Amélia Rodrigues -> Feira de Santana`), alocando vagas por segmento.
3. **Arquitetura de Concorrência Local (`Goroutines` + `sync.RWMutex`):** Thread-per-connection e a
   divisão entre leitura concorrente e escrita exclusiva.
4. **Two-Phase Commit com Compensação:** Explique as duas fases (Prepare com Hold/Lease, Commit ou
   Abort com devolução automática de vagas), e como o desempate de concorrência usa o relógio de
   Lamport em vez de tempo físico.
5. **Durabilidade e Recuperação:** Mostre o WAL com `fsync` e CRC32, e como um nó reconstrói seu
   estado inteiro ao reiniciar após uma queda.
6. **Demonstração ao vivo - carga:**
   ```bash
   go run ./cmd/teste_carga -servidor localhost:8081 -clientes 30 -vagas 5
   ```
7. **Demonstração ao vivo - caos:**
   ```bash
   go run ./cmd/teste_falhas -no-alvo=nodo-feira -tempo-queda=5s
   ```
   Mostre o veredito final: zero perda de dados, zero overbooking, isolamento de falha confirmado.
8. **Ledger distribuído (Problema 3):** explique o consenso por quorum (seção "Problema 3", item 2) e
   o encadeamento por hash (item 3), então demonstre ao vivo:
   ```bash
   go run ./cmd/teste_ledger
   ```
   Narre cada fase: pagamento de itinerário entre 2 empresas sem intermediação de caixa (item 5),
   gasto duplo resolvido por consenso (item 4), queda de 1 de 3 validadores sem parar a rede (item 2),
   e a adulteração de um nó parado sendo detectada e autocurada sem intervenção manual (item 3). Se o
   tutor pedir para interromper um nó ou adulterar o histórico na hora, use
   `docker kill -s SIGKILL <container>` e edite o arquivo `.ledger` no volume correspondente (seção
   "Problema 3", item 11) - o comportamento é idêntico ao do robô.
