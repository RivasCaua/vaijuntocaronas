package consorcio

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"vaijunto/pkg/estado"
	"vaijunto/pkg/ledger"
	"vaijunto/pkg/protocolo"
)

// CoordenadorLedger orquestra o consenso distribuido do ledger do consorcio: propor uma transacao,
// coletar votos (assinaturas) dos demais validadores e finalizar o bloco com quorum - o mesmo papel
// que CoordenadorDistribuido desempenha para o 2PC de reservas, agora aplicado a moeda digital e
// reputacao. Reaproveita deliberadamente a MESMA topologia (CoordenadorDistribuido.ObterMembros) e o
// MESMO ClienteREST/relogio de Lamport do consorcio de caronas - os validadores do ledger sao
// exatamente os 3 nodos-empresa ja existentes, nao uma rede separada.
type CoordenadorLedger struct {
	mu          sync.RWMutex
	nodoLocalID string
	identidade  *ledger.Identidade
	ledger      *ledger.Ledger
	topologia   *CoordenadorDistribuido
	gerenciador *estado.GerenciadorEstado
	relogio     *RelogioLamport
	clienteREST *ClienteREST
	quorum      int
	ttlSlot     time.Duration
}

// ConfigCoordenadorLedger parametros para instanciacao do coordenador de consenso do ledger.
type ConfigCoordenadorLedger struct {
	NodoLocalID string
	Identidade  *ledger.Identidade
	Ledger      *ledger.Ledger
	Topologia   *CoordenadorDistribuido
	Gerenciador *estado.GerenciadorEstado
	Relogio     *RelogioLamport
	ClienteREST *ClienteREST
	Quorum      int
	TTLSlot     time.Duration
}

// NovoCoordenadorLedger instancia o coordenador associando suas dependencias.
func NovoCoordenadorLedger(cfg ConfigCoordenadorLedger) *CoordenadorLedger {
	ttl := cfg.TTLSlot
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	cliente := cfg.ClienteREST
	if cliente == nil {
		cliente = NovoClienteREST(ConfigClienteREST{NodoLocalID: cfg.NodoLocalID, TimeoutPadrao: 3 * time.Second})
	}
	return &CoordenadorLedger{
		nodoLocalID: cfg.NodoLocalID,
		identidade:  cfg.Identidade,
		ledger:      cfg.Ledger,
		topologia:   cfg.Topologia,
		gerenciador: cfg.Gerenciador,
		relogio:     cfg.Relogio,
		clienteREST: cliente,
		quorum:      cfg.Quorum,
		ttlSlot:     ttl,
	}
}

// MontarRateioLiberacao resolve, para cada trecho de uma reserva (possivelmente de empresas
// diferentes), quem foi o motorista e qual a chave publica dele registrada no ledger, agrupando por
// conta (um mesmo motorista pode ter dirigido mais de um trecho) - monta exatamente o campo "Para" que
// uma transacao de LIBERACAO exige. Trechos locais sao resolvidos direto no GerenciadorEstado deste
// nodo; trechos de parceiros sao resolvidos perguntando ao nodo dono via REST.
func (c *CoordenadorLedger) MontarRateioLiberacao(ctx context.Context, trechos []protocolo.ItemTrecho) ([]ledger.Destino, error) {
	acumulado := make(map[string]float64)

	for _, trecho := range trechos {
		_, enderecoBase, ehLocal, err := c.topologia.DeterminarParticipante(trecho)
		if err != nil {
			return nil, fmt.Errorf("falha ao determinar dono do trecho %s->%s: %w", trecho.Origem, trecho.Destino, err)
		}

		var login string
		var chavePublica string

		if ehLocal {
			login, err = c.gerenciador.ObterMotoristaCarona(trecho.CaronaID)
			if err != nil {
				return nil, fmt.Errorf("falha ao resolver motorista local do trecho %s->%s: %w", trecho.Origem, trecho.Destino, err)
			}
			pub, _, ok := c.ledger.BuscarIdentidadePorLoginGlobal(login)
			if !ok {
				return nil, fmt.Errorf("motorista '%s' nao possui identidade registrada no ledger", login)
			}
			chavePublica = pub
		} else {
			resp, err := c.clienteREST.ObterMotoristaCaronaChave(ctx, enderecoBase, trecho.CaronaID)
			if err != nil {
				return nil, fmt.Errorf("falha ao consultar motorista remoto do trecho %s->%s: %w", trecho.Origem, trecho.Destino, err)
			}
			if resp.ChavePublica == "" {
				return nil, fmt.Errorf("motorista '%s' (empresa parceira) nao possui identidade registrada no ledger", resp.Login)
			}
			login = resp.Login
			chavePublica = resp.ChavePublica
		}

		acumulado[chavePublica] += trecho.Preco
		_ = login
	}

	destinos := make([]ledger.Destino, 0, len(acumulado))
	for conta, valor := range acumulado {
		destinos = append(destinos, ledger.Destino{Conta: conta, Valor: valor})
	}
	return destinos, nil
}

// Ledger devolve a instancia do ledger local gerenciada por este coordenador - usado pelos handlers
// REST de consulta (saldo, historico, cadeia, integridade).
func (c *CoordenadorLedger) Ledger() *ledger.Ledger {
	return c.ledger
}

// Identidade devolve a identidade (par de chaves) deste nodo validador.
func (c *CoordenadorLedger) Identidade() *ledger.Identidade {
	return c.identidade
}

// votoRemoto agrega o resultado da votacao de um validador remoto.
type votoRemoto struct {
	NodoID        string
	Voto          bool
	AssinaturaHex string
	Motivo        string
}

// ProporTransacao executa o ciclo completo de consenso para uma unica transacao: monta o bloco
// candidato localmente (reservando a proxima altura da cadeia), transmite a proposta em paralelo a
// todos os validadores parceiros ONLINE/SUSPEITOS, e - se reunir ao menos "quorum" assinaturas
// validas (incluindo a propria) - finaliza o bloco localmente e o transmite para toda a rede (inclusive
// quem nao chegou a votar a tempo, para que resincronizem). Se o quorum nao for atingido (por exemplo,
// uma tentativa de gasto duplo que outro validador recusou, ou saldo insuficiente), nenhum efeito e
// aplicado em lugar nenhum - a transacao inteira e abortada e o erro explica o motivo.
func (c *CoordenadorLedger) ProporTransacao(ctx context.Context, tx ledger.Transacao) (*ledger.Bloco, error) {
	ts := c.relogio.Tick()
	tsLedger := ledger.Timestamp{Tempo: ts.Tempo, NodoID: ts.NodoID}

	bloco, err := c.ledger.PropporBlocoLocal(tx, tsLedger, c.identidade, c.ttlSlot)
	if err != nil {
		return nil, fmt.Errorf("proposta recusada localmente: %w", err)
	}

	membros := c.topologia.ObterMembros()
	votosValidos := 1 // o proponente conta como seu proprio voto (ja assinado em PropporBlocoLocal)
	var motivosRecusa []string

	type resultadoVoto struct {
		voto votoRemoto
	}
	canal := make(chan resultadoVoto, len(membros))
	var wg sync.WaitGroup

	for _, m := range membros {
		membro := m
		wg.Add(1)
		go func() {
			defer wg.Done()
			if membro.Status == StatusNodoOffline {
				canal <- resultadoVoto{votoRemoto{NodoID: membro.ID, Voto: false, Motivo: "nodo offline, nao consultado"}}
				return
			}
			enderecoBase, err := c.topologia.ObterEnderecoBaseMembro(membro.ID)
			if err != nil {
				canal <- resultadoVoto{votoRemoto{NodoID: membro.ID, Voto: false, Motivo: err.Error()}}
				return
			}
			resp, err := c.clienteREST.VotarLedger(ctx, enderecoBase, VotoLedgerReqDTO{Bloco: *bloco, TimestampLamport: ts})
			if err != nil {
				canal <- resultadoVoto{votoRemoto{NodoID: membro.ID, Voto: false, Motivo: fmt.Sprintf("falha de comunicacao: %v", err)}}
				return
			}
			if resp.TimestampLamport.Tempo > 0 {
				c.relogio.Atualizar(resp.TimestampLamport.Tempo)
			}
			canal <- resultadoVoto{votoRemoto{NodoID: resp.ParticipanteID, Voto: resp.Voto, AssinaturaHex: resp.AssinaturaHex, Motivo: resp.Motivo}}
		}()
	}
	wg.Wait()
	close(canal)

	for r := range canal {
		if r.voto.Voto {
			bloco.Assinaturas[r.voto.NodoID] = r.voto.AssinaturaHex
			votosValidos++
		} else {
			motivosRecusa = append(motivosRecusa, fmt.Sprintf("%s: %s", r.voto.NodoID, r.voto.Motivo))
		}
	}

	if votosValidos < c.quorum {
		return nil, fmt.Errorf("quorum nao atingido (%d de %d necessarios): %s", votosValidos, c.quorum, strings.Join(motivosRecusa, "; "))
	}

	if err := c.ledger.FinalizarBloco(bloco); err != nil {
		return nil, fmt.Errorf("falha ao finalizar bloco localmente apos quorum: %w", err)
	}

	tsFinal := c.relogio.Tick()
	var wgFinal sync.WaitGroup
	for _, m := range membros {
		membro := m
		if membro.Status == StatusNodoOffline {
			continue
		}
		wgFinal.Add(1)
		go func() {
			defer wgFinal.Done()
			enderecoBase, err := c.topologia.ObterEnderecoBaseMembro(membro.ID)
			if err != nil {
				return
			}
			_, _ = c.clienteREST.FinalizarLedger(context.Background(), enderecoBase, FinalizarLedgerReqDTO{Bloco: *bloco, TimestampLamport: tsFinal})
		}()
	}
	wgFinal.Wait()

	return bloco, nil
}

// VotarLocal e o caminho de entrada usado pelo handler REST /api/v1/ledger/votar quando ESTE nodo e
// o validador consultado - delega integralmente para ledger.VotarEmBloco.
func (c *CoordenadorLedger) VotarLocal(bloco *ledger.Bloco) (assinaturaHex string, err error) {
	return c.ledger.VotarEmBloco(bloco, c.identidade, c.ttlSlot)
}

// FinalizarLocal e o caminho de entrada usado pelo handler REST /api/v1/ledger/finalizar.
func (c *CoordenadorLedger) FinalizarLocal(bloco *ledger.Bloco) error {
	return c.ledger.FinalizarBloco(bloco)
}
