package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Tipos de transacao suportados pelo ledger distribuido do consorcio. Cada uma vira um Bloco proprio
// (ver bloco.go) encadeado por hash e replicado por quorum de validadores (ver razao.go/consenso.go).
const (
	TxEmissao            = "EMISSAO"             // mint de creditos de boas-vindas; sujeito a quorum, nunca unilateral
	TxTransferencia      = "TRANSFERENCIA"        // transferencia direta entre contas (uso geral/auditoria)
	TxComprometimento    = "COMPROMETIMENTO"      // credito do passageiro retido na confirmacao da reserva (item 5)
	TxLiberacao          = "LIBERACAO"            // libera o comprometimento aos motoristas ao concluir a viagem (item 5)
	TxDevolucao          = "DEVOLUCAO"            // devolve o comprometimento (total/parcial) ao cancelar (item 6)
	TxRegistroIdentidade = "REGISTRO_IDENTIDADE"  // vincula uma chave publica a um login e empresa de cadastro (item 8)
	TxAvaliacao          = "AVALIACAO"            // nota de 1 a 5 vinculada ao usuario avaliado (item 7)
	TxDenuncia           = "DENUNCIA"             // denuncia vinculada ao usuario denunciado (item 7)
	TxAusencia           = "AUSENCIA_EMBARQUE"    // registro de ausencia no embarque (item 7)
	TxCancelamentoTardio = "CANCELAMENTO_TARDIO"  // registro automatico de cancelamento fora do prazo (item 6/7)
)

// ContaSistema identifica a origem das transacoes de EMISSAO - nao e a chave de um usuario, e sim um
// rotulo fixo e publico. A legitimidade de uma emissao nao vem de uma assinatura individual, e sim do
// QUORUM de validadores que aceita o bloco (nenhuma empresa pode emitir moeda sozinha).
const ContaSistema = "sistema"

// ContaRetida calcula o identificador da conta-escrow onde os creditos de uma reserva ficam
// comprometidos entre a confirmacao da reserva e a liberacao/devolucao (conclusao da viagem ou
// cancelamento).
func ContaRetida(reservaID string) string {
	return "retido:" + reservaID
}

// Destino representa um credito endereçado a uma conta especifica dentro de uma transacao - permite
// dividir o pagamento de um itinerario entre varios motoristas de trechos (e empresas) diferentes em
// uma unica transacao atomica de LIBERACAO.
type Destino struct {
	Conta string  `json:"conta"`
	Valor float64 `json:"valor"`
}

// Transacao e a unidade atomica de mutacao do ledger - de valor (moeda) ou de reputacao.
type Transacao struct {
	Tipo            string    `json:"tipo"`
	De              string    `json:"de,omitempty"`              // chave publica hex de quem origina (vazio apenas para EMISSAO)
	Para            []Destino `json:"para,omitempty"`             // um ou mais destinos de credito
	ReservaID       string    `json:"reserva_id,omitempty"`       // vincula a transacao a uma reserva de viagem
	ContaAlvo       string    `json:"conta_alvo,omitempty"`       // alvo de avaliacao/denuncia/ausencia
	Nota            int       `json:"nota,omitempty"`             // 1-5, somente para AVALIACAO
	Motivo          string    `json:"motivo,omitempty"`           // texto livre para DENUNCIA/CANCELAMENTO_TARDIO
	LoginCadastro   string    `json:"login_cadastro,omitempty"`   // somente para REGISTRO_IDENTIDADE
	EmpresaCadastro string    `json:"empresa_cadastro,omitempty"` // empresa que cadastrou o usuario (REGISTRO_IDENTIDADE/EMISSAO)
	LamportTempo    uint64    `json:"lamport_tempo"`
	LamportNodoID   string    `json:"lamport_nodo_id"`
	CriadoEm        int64     `json:"criado_em"`                // unix millis, apenas informativo - precedencia usa Lamport
	AssinaturaHex   string    `json:"assinatura_hex,omitempty"` // assinatura do remetente (De) sobre o hash canonico
}

// hashCanonico calcula um hash SHA-256 deterministico sobre os campos de NEGOCIO da transacao,
// EXCLUINDO a propria assinatura e os metadados preenchidos pelo NODO depois que o cliente ja assinou
// (LamportTempo/LamportNodoID/CriadoEm/EmpresaCadastro) - inclui-los no hash assinado quebraria toda
// assinatura assim que o servidor completasse esses campos (ex: EmpresaCadastro so e conhecido pelo
// nodo que recebeu o cadastro, nao pelo cliente que monta e assina a transacao antes de envia-la).
// Esse e o hash assinado pelo remetente e verificado por todo validador antes de aceitar a transacao
// (ver ValidarAssinatura).
func (t Transacao) hashCanonico() ([32]byte, error) {
	copiaSemAssinatura := t
	copiaSemAssinatura.AssinaturaHex = ""
	copiaSemAssinatura.LamportTempo = 0
	copiaSemAssinatura.LamportNodoID = ""
	copiaSemAssinatura.CriadoEm = 0
	copiaSemAssinatura.EmpresaCadastro = ""

	// Ordena "Para" deterministicamente para que o hash nao dependa da ordem de insercao escolhida
	// por quem montou a transacao.
	destinos := append([]Destino(nil), copiaSemAssinatura.Para...)
	sort.Slice(destinos, func(i, j int) bool {
		if destinos[i].Conta != destinos[j].Conta {
			return destinos[i].Conta < destinos[j].Conta
		}
		return destinos[i].Valor < destinos[j].Valor
	})
	copiaSemAssinatura.Para = destinos

	bruto, err := json.Marshal(copiaSemAssinatura)
	if err != nil {
		return [32]byte{}, fmt.Errorf("falha ao serializar transacao para hash: %w", err)
	}
	return sha256.Sum256(bruto), nil
}

// HashHex devolve o hash canonico da transacao em hexadecimal - usado tanto como material assinado
// quanto como parte do hash do Bloco que a encadeia (ver bloco.go).
func (t Transacao) HashHex() (string, error) {
	h, err := t.hashCanonico()
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(h[:]), nil
}

// Assinar calcula e preenche AssinaturaHex usando a identidade do remetente - falha se a chave publica
// da identidade nao bater com o campo "De" ja preenchido na transacao.
func (t *Transacao) Assinar(id *Identidade) error {
	if t.De != id.ChavePublicaHex() {
		return ErrIdentidadeNaoCorresponde
	}
	h, err := t.hashCanonico()
	if err != nil {
		return err
	}
	t.AssinaturaHex = hex.EncodeToString(id.Assinar(h[:]))
	return nil
}

// ValidarAssinatura confere a assinatura da transacao contra o campo "De". Tres tipos tem regra
// especial:
//   - EMISSAO: isenta de assinatura individual - sua legitimidade vem do QUORUM de validadores que
//     aprova o bloco (nenhuma empresa consegue emitir moeda sozinha mesmo sem esta checagem, porque o
//     bloco so finaliza com maioria de assinaturas de nodos distintos - ver razao.go).
//   - DEVOLUCAO: isenta de assinatura cripto adicional - o cancelamento que a origina ja passa pelo
//     mesmo controle de posse por token de sessao usado no resto do protocolo TCP (AcaoCancelarReserva
//     ja exige que o token pertenca ao dono da reserva); exigir uma segunda assinatura aqui seria
//     redundante com uma garantia que o protocolo ja oferece.
//   - LIBERACAO: o signatario (motorista ou passageiro que confirma a conclusao da viagem) assina
//     apenas o ReservaID, NAO o hash completo da transacao - porque a divisao exata do pagamento entre
//     os motoristas de cada trecho (campo Para) so e conhecida pelo servidor DEPOIS de resolver quem
//     dirigiu cada trecho (possivelmente em empresas parceiras), e exigir que o cliente pre-calculasse
//     esse valor para poder assinar o hash inteiro obrigaria uma negociacao de 3 idas-e-vindas em vez
//     de 1. Assinar o ReservaID basta para provar "eu autorizo liberar o pagamento desta reserva
//     especifica" sem exigir que o signatario conheca o resultado do rateio de antemao.
func (t Transacao) ValidarAssinatura() error {
	switch t.Tipo {
	case TxEmissao, TxDevolucao:
		return nil
	case TxLiberacao:
		if strings.TrimSpace(t.De) == "" {
			return errors.New("liberacao exige remetente (De) identificado")
		}
		if !VerificarAssinatura(t.De, []byte(t.ReservaID), t.AssinaturaHex) {
			return errors.New("assinatura de liberacao invalida para esta reserva")
		}
		return nil
	}

	if strings.TrimSpace(t.De) == "" {
		return fmt.Errorf("transacao do tipo '%s' exige remetente (De) identificado", t.Tipo)
	}
	h, err := t.hashCanonico()
	if err != nil {
		return err
	}
	if !VerificarAssinatura(t.De, h[:], t.AssinaturaHex) {
		return errors.New("assinatura invalida: a transacao nao foi originada por quem alega ser (campo De)")
	}
	return nil
}

// AssinarLiberacao assina apenas o ReservaID (nao o hash completo da transacao) - ver o comentario de
// ValidarAssinatura sobre o motivo desta regra especial para LIBERACAO.
func (t *Transacao) AssinarLiberacao(id *Identidade) error {
	if t.Tipo != TxLiberacao {
		return fmt.Errorf("AssinarLiberacao so se aplica a transacoes do tipo %s", TxLiberacao)
	}
	if t.De != id.ChavePublicaHex() {
		return ErrIdentidadeNaoCorresponde
	}
	t.AssinaturaHex = hex.EncodeToString(id.Assinar([]byte(t.ReservaID)))
	return nil
}

// ValorTotal soma os creditos de todos os destinos da transacao.
func (t Transacao) ValorTotal() float64 {
	total := 0.0
	for _, d := range t.Para {
		total += d.Valor
	}
	return total
}
