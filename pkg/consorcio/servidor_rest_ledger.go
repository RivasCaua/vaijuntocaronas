package consorcio

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"vaijunto/pkg/ledger"
)

// registrarRotasLedger adiciona os endpoints do ledger distribuido ao mesmo listener REST inter-
// empresas ja existente - nao abre porta nova, nao exige infraestrutura adicional no Docker Compose.
func (s *ServidorREST) registrarRotasLedger(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/ledger/votar", s.handleVotarLedger)
	mux.HandleFunc("/api/v1/ledger/finalizar", s.handleFinalizarLedger)
	mux.HandleFunc("/api/v1/ledger/saldo", s.handleSaldoLedger)
	mux.HandleFunc("/api/v1/ledger/historico", s.handleHistoricoLedger)
	mux.HandleFunc("/api/v1/ledger/cadeia", s.handleCadeiaLedger)
	mux.HandleFunc("/api/v1/ledger/integridade", s.handleIntegridadeLedger)
	mux.HandleFunc("/api/v1/caronas/motorista-chave", s.handleMotoristaChaveCarona)
	mux.HandleFunc("/api/v1/ledger/chave-nodo", s.handleChaveNodo)
}

// handleChaveNodo devolve a chave publica deste nodo validador - e o endpoint de bootstrap que
// permite a cada empresa do consorcio descobrir a chave dos parceiros antes mesmo do consenso do
// ledger estar totalmente ligado (ver cmd/servidor: a descoberta de chaves acontece ANTES da criacao
// do CoordenadorLedger, que so entao e anexado via DefinirCoordenadorLedger).
func (s *ServidorREST) handleChaveNodo(w http.ResponseWriter, r *http.Request) {
	if s.identidadeNodo == nil {
		s.responderErro(w, http.StatusNotImplemented, "identidade de nodo nao configurada")
		return
	}
	s.responderJSON(w, http.StatusOK, map[string]string{
		"nodo_id":       s.nodoLocal.ID,
		"chave_publica": s.identidadeNodo.ChavePublicaHex(),
	})
}

// handleMotoristaChaveCarona resolve, para uma carona DESTE nodo, o login do motorista e sua chave
// publica ja registrada no ledger - chamado por um parceiro remoto que esta montando o rateio de
// pagamento (LIBERACAO) de uma reserva cujos trechos atravessam mais de uma empresa.
func (s *ServidorREST) handleMotoristaChaveCarona(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.responderErro(w, http.StatusMethodNotAllowed, "metodo HTTP nao permitido")
		return
	}

	caronaID := r.URL.Query().Get("carona_id")
	if caronaID == "" {
		s.responderErro(w, http.StatusBadRequest, "parametro 'carona_id' obrigatorio")
		return
	}

	login, err := s.gerenciador.ObterMotoristaCarona(caronaID)
	if err != nil {
		s.responderErro(w, http.StatusNotFound, err.Error())
		return
	}

	resp := MotoristaCaronaRespDTO{CaronaID: caronaID, Login: login}
	if s.obterCoordenadorLedger() != nil {
		if pub, _, ok := s.obterCoordenadorLedger().Ledger().BuscarIdentidadePorLoginGlobal(login); ok {
			resp.ChavePublica = pub
		}
	}

	s.responderJSON(w, http.StatusOK, resp)
}

// handleVotarLedger processa a Fase de Votacao: recebe um bloco candidato de um proponente e devolve
// SIM (com a assinatura deste validador) ou NAO (com o motivo), segundo as mesmas regras de negocio e
// de precedencia de Lamport usadas pelo proprio proponente.
func (s *ServidorREST) handleVotarLedger(w http.ResponseWriter, r *http.Request) {
	if s.obterCoordenadorLedger() == nil {
		s.responderErro(w, http.StatusNotImplemented, "ledger nao configurado neste nodo")
		return
	}
	if r.Method != http.MethodPost {
		s.responderErro(w, http.StatusMethodNotAllowed, "metodo HTTP nao permitido")
		return
	}

	var req VotoLedgerReqDTO
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		s.responderErro(w, http.StatusBadRequest, fmt.Sprintf("corpo de requisicao de voto invalido: %v", err))
		return
	}

	if req.TimestampLamport.Tempo > 0 {
		s.relogio.Atualizar(req.TimestampLamport.Tempo)
	}

	assinaturaHex, err := s.obterCoordenadorLedger().VotarLocal(&req.Bloco)
	tsResp := s.relogio.Tick()

	if err != nil {
		s.responderJSON(w, http.StatusOK, VotoLedgerRespDTO{
			ParticipanteID:   s.nodoLocal.ID,
			Voto:             false,
			Motivo:           err.Error(),
			TimestampLamport: tsResp,
		})
		return
	}

	s.responderJSON(w, http.StatusOK, VotoLedgerRespDTO{
		ParticipanteID:   s.nodoLocal.ID,
		Voto:             true,
		AssinaturaHex:    assinaturaHex,
		TimestampLamport: tsResp,
	})
}

// handleFinalizarLedger processa a Fase de Finalizacao: aplica em definitivo um bloco que o
// proponente alega ter reunido quorum - a propria chamada ledger.FinalizarBloco reconfirma hash,
// encadeamento e contagem de assinaturas validas antes de mutar qualquer estado.
func (s *ServidorREST) handleFinalizarLedger(w http.ResponseWriter, r *http.Request) {
	if s.obterCoordenadorLedger() == nil {
		s.responderErro(w, http.StatusNotImplemented, "ledger nao configurado neste nodo")
		return
	}
	if r.Method != http.MethodPost {
		s.responderErro(w, http.StatusMethodNotAllowed, "metodo HTTP nao permitido")
		return
	}

	var req FinalizarLedgerReqDTO
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		s.responderErro(w, http.StatusBadRequest, fmt.Sprintf("corpo de requisicao de finalizacao invalido: %v", err))
		return
	}

	if req.TimestampLamport.Tempo > 0 {
		s.relogio.Atualizar(req.TimestampLamport.Tempo)
	}

	err := s.obterCoordenadorLedger().FinalizarLocal(&req.Bloco)
	tsResp := s.relogio.Tick()

	if err != nil {
		s.responderJSON(w, http.StatusOK, FinalizarLedgerRespDTO{
			ParticipanteID:   s.nodoLocal.ID,
			Sucesso:          false,
			Mensagem:         err.Error(),
			TimestampLamport: tsResp,
		})
		return
	}

	s.responderJSON(w, http.StatusOK, FinalizarLedgerRespDTO{
		ParticipanteID:   s.nodoLocal.ID,
		Sucesso:          true,
		Mensagem:         "bloco finalizado com sucesso",
		TimestampLamport: tsResp,
	})
}

// handleSaldoLedger responde a consulta publica de saldo de uma conta (item 9 - Auditoria): qualquer
// participante do consorcio pode perguntar a QUALQUER nodo (nao so ao da sua propria empresa) o saldo
// de qualquer conta, porque o estado e derivado da mesma cadeia replicada em todos eles.
func (s *ServidorREST) handleSaldoLedger(w http.ResponseWriter, r *http.Request) {
	if s.obterCoordenadorLedger() == nil {
		s.responderErro(w, http.StatusNotImplemented, "ledger nao configurado neste nodo")
		return
	}
	conta := r.URL.Query().Get("conta")
	if conta == "" {
		s.responderErro(w, http.StatusBadRequest, "parametro 'conta' obrigatorio")
		return
	}
	saldo := s.obterCoordenadorLedger().Ledger().ObterSaldo(conta)
	ts := s.relogio.Tick()
	s.responderJSON(w, http.StatusOK, SaldoLedgerRespDTO{Conta: conta, Saldo: saldo, TimestampLamport: ts})
}

// handleHistoricoLedger responde a consulta publica do historico completo de uma conta OU de uma
// reserva (item 9 - Auditoria) - aceita "conta" ou "reserva_id" como parametro de busca.
func (s *ServidorREST) handleHistoricoLedger(w http.ResponseWriter, r *http.Request) {
	if s.obterCoordenadorLedger() == nil {
		s.responderErro(w, http.StatusNotImplemented, "ledger nao configurado neste nodo")
		return
	}

	conta := r.URL.Query().Get("conta")
	reservaID := r.URL.Query().Get("reserva_id")
	if conta == "" && reservaID == "" {
		s.responderErro(w, http.StatusBadRequest, "informe 'conta' ou 'reserva_id'")
		return
	}

	var blocos []*ledger.Bloco
	if reservaID != "" {
		blocos = s.obterCoordenadorLedger().Ledger().ObterHistoricoReserva(reservaID)
	} else {
		blocos = s.obterCoordenadorLedger().Ledger().ObterHistoricoConta(conta)
	}

	ts := s.relogio.Tick()
	s.responderJSON(w, http.StatusOK, HistoricoLedgerRespDTO{Conta: conta, ReservaID: reservaID, Blocos: blocos, TimestampLamport: ts})
}

// handleCadeiaLedger devolve os blocos com indice maior que "desde" - usado tanto para sincronizar um
// nodo defasado/recem-recuperado quanto pela ferramenta de auditoria/adulteracao para comparar cadeias
// completas entre nodos.
func (s *ServidorREST) handleCadeiaLedger(w http.ResponseWriter, r *http.Request) {
	if s.obterCoordenadorLedger() == nil {
		s.responderErro(w, http.StatusNotImplemented, "ledger nao configurado neste nodo")
		return
	}

	var desde uint64
	if v := r.URL.Query().Get("desde"); v != "" {
		parsed, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			s.responderErro(w, http.StatusBadRequest, "parametro 'desde' invalido")
			return
		}
		desde = parsed
	}

	l := s.obterCoordenadorLedger().Ledger()
	blocos := l.ObterCadeiaDesde(desde)
	ts := s.relogio.Tick()
	s.responderJSON(w, http.StatusOK, CadeiaLedgerRespDTO{
		RemetenteID:      s.nodoLocal.ID,
		Blocos:           blocos,
		TopoIndice:       l.TopoIndice(),
		TopoHash:         l.TopoHash(),
		TimestampLamport: ts,
	})
}

// handleIntegridadeLedger devolve o topo (indice+hash) e o status de integridade da cadeia local -
// base da ferramenta de auditoria cruzada entre os 3 nodos que detecta adulteracao (item 3): um nodo
// cujo TopoHash diverge dos demais (quando os demais concordam entre si) adulterou seu proprio
// historico local.
func (s *ServidorREST) handleIntegridadeLedger(w http.ResponseWriter, r *http.Request) {
	if s.obterCoordenadorLedger() == nil {
		s.responderErro(w, http.StatusNotImplemented, "ledger nao configurado neste nodo")
		return
	}

	l := s.obterCoordenadorLedger().Ledger()
	ts := s.relogio.Tick()
	s.responderJSON(w, http.StatusOK, IntegridadeLedgerRespDTO{
		NodoID:           s.nodoLocal.ID,
		Integro:          l.EstaIntegro(),
		TopoIndice:       l.TopoIndice(),
		TopoHash:         l.TopoHash(),
		TimestampLamport: ts,
	})
}
