package consorcio

import "vaijunto/pkg/ledger"

// VotoLedgerReqDTO transporta um bloco candidato do proponente para um validador votar (Fase de
// Votacao do consenso do ledger - ver docs/ledger_consorcio.md).
type VotoLedgerReqDTO struct {
	Bloco            ledger.Bloco `json:"bloco"`
	TimestampLamport Timestamp    `json:"timestamp_lamport"`
}

// VotoLedgerRespDTO e a resposta de um validador a um VotoLedgerReqDTO: SIM com a assinatura do
// validador sobre o hash do bloco, ou NAO com o motivo (assinatura invalida, saldo insuficiente,
// altura ja disputada por proposta concorrente com precedencia, etc).
type VotoLedgerRespDTO struct {
	ParticipanteID   string    `json:"participante_id"`
	Voto             bool      `json:"voto"`
	AssinaturaHex    string    `json:"assinatura_hex,omitempty"`
	Motivo           string    `json:"motivo,omitempty"`
	TimestampLamport Timestamp `json:"timestamp_lamport"`
}

// FinalizarLedgerReqDTO transporta um bloco ja com assinaturas de quorum coletadas para que cada
// validador o aplique em definitivo (Fase de Finalizacao do consenso do ledger).
type FinalizarLedgerReqDTO struct {
	Bloco            ledger.Bloco `json:"bloco"`
	TimestampLamport Timestamp    `json:"timestamp_lamport"`
}

// FinalizarLedgerRespDTO confirma (ou recusa, com motivo) a aplicacao definitiva de um bloco.
type FinalizarLedgerRespDTO struct {
	ParticipanteID   string    `json:"participante_id"`
	Sucesso          bool      `json:"sucesso"`
	Mensagem         string    `json:"mensagem,omitempty"`
	TimestampLamport Timestamp `json:"timestamp_lamport"`
}

// SaldoLedgerRespDTO responde a consulta publica de saldo de uma conta (item 9 - Auditoria).
type SaldoLedgerRespDTO struct {
	Conta            string    `json:"conta"`
	Saldo            float64   `json:"saldo"`
	TimestampLamport Timestamp `json:"timestamp_lamport"`
}

// HistoricoLedgerRespDTO responde a consulta publica do historico completo de uma conta ou reserva no
// ledger (item 9 - Auditoria): qualquer participante do consorcio reconstroi isso direto da cadeia
// replicada, sem depender do servidor de nenhuma empresa envolvida.
type HistoricoLedgerRespDTO struct {
	Conta            string          `json:"conta,omitempty"`
	ReservaID        string          `json:"reserva_id,omitempty"`
	Blocos           []*ledger.Bloco `json:"blocos"`
	TimestampLamport Timestamp       `json:"timestamp_lamport"`
}

// CadeiaLedgerRespDTO devolve um trecho da cadeia (blocos com indice > "desde") - usado tanto para
// sincronizar um nodo defasado/recem-recuperado quanto para a ferramenta de auditoria comparar o topo
// de hash entre os 3 nodos e detectar adulteracao local (item 3).
type CadeiaLedgerRespDTO struct {
	RemetenteID      string          `json:"remetente_id"`
	Blocos           []*ledger.Bloco `json:"blocos"`
	TopoIndice       uint64          `json:"topo_indice"`
	TopoHash         string          `json:"topo_hash"`
	TimestampLamport Timestamp       `json:"timestamp_lamport"`
}

// MotoristaCaronaRespDTO resolve, para uma carona LOCAL a este nodo, o login do motorista e sua
// chave publica registrada no ledger - usado para montar o rateio de pagamento (LIBERACAO) de uma
// viagem cujos trechos atravessam empresas diferentes (quem monta a transacao precisa perguntar a
// CADA empresa dona de um trecho quem e o motorista e qual a chave dele).
type MotoristaCaronaRespDTO struct {
	CaronaID     string `json:"carona_id"`
	Login        string `json:"login"`
	ChavePublica string `json:"chave_publica,omitempty"`
}

// IntegridadeLedgerRespDTO resume o estado de integridade da cadeia local - a ferramenta de auditoria
// cruzada consulta este endpoint em todos os nodos do consorcio e compara TopoHash/TopoIndice entre
// eles: qualquer nodo cujo hash diverja do restante (quando os demais concordam entre si) adulterou
// seu proprio historico.
type IntegridadeLedgerRespDTO struct {
	NodoID           string    `json:"nodo_id"`
	Integro          bool      `json:"integro"`
	TopoIndice       uint64    `json:"topo_indice"`
	TopoHash         string    `json:"topo_hash"`
	TimestampLamport Timestamp `json:"timestamp_lamport"`
}
