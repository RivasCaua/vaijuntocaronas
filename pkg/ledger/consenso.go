package ledger

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"
)

// epsilon tolera erro de ponto flutuante ao comparar valores monetarios (ex: soma de Destino vs valor
// comprometido) sem exigir igualdade bit-a-bit.
const epsilon = 0.005

// ValidarTransacaoContraEstado confere a assinatura e as regras de negocio de uma transacao contra o
// estado ATUAL derivado da cadeia (saldos, comprometimentos, identidades ja registradas) - SEM mutar
// nada. E chamado tanto pelo proponente (antes de propor) quanto por cada validador remoto (antes de
// votar) e de novo no momento de finalizar (defesa em profundidade) - a mesma transacao e julgada pela
// mesma regra em todo nodo, o que e o que torna o quorum significativo.
func (l *Ledger) ValidarTransacaoContraEstado(t Transacao) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.validarTransacaoContraEstadoTravado(t)
}

func (l *Ledger) validarTransacaoContraEstadoTravado(t Transacao) error {
	if err := t.ValidarAssinatura(); err != nil {
		return err
	}

	switch t.Tipo {
	case TxEmissao:
		if len(t.Para) != 1 || t.Para[0].Valor <= 0 {
			return errors.New("emissao exige exatamente um destino com valor positivo")
		}
		if t.EmpresaCadastro == "" {
			return errors.New("emissao exige empresa de cadastro responsavel")
		}
		if l.emissaoRealizada[t.Para[0].Conta] {
			return fmt.Errorf("conta '%s' ja recebeu a emissao inicial de boas-vindas", t.Para[0].Conta)
		}

	case TxRegistroIdentidade:
		if t.LoginCadastro == "" || t.EmpresaCadastro == "" {
			return errors.New("registro de identidade exige login e empresa de cadastro")
		}
		chave := t.EmpresaCadastro + "/" + t.LoginCadastro
		if existente, ok := l.identidadePorLogin[chave]; ok && existente != t.De {
			return fmt.Errorf("login '%s' da empresa '%s' ja esta vinculado a outra chave publica", t.LoginCadastro, t.EmpresaCadastro)
		}
		if loginExistente, ok := l.loginPorIdentidade[t.De]; ok && loginExistente != chave {
			return fmt.Errorf("chave publica ja vinculada ao usuario '%s' - nao pode se registrar novamente como outro", loginExistente)
		}

	case TxTransferencia:
		valor := t.ValorTotal()
		if len(t.Para) == 0 || valor <= 0 {
			return errors.New("transferencia exige ao menos um destino com valor positivo")
		}
		if l.saldos[t.De] < valor-epsilon {
			return fmt.Errorf("saldo insuficiente: conta possui %.2f, transferencia exige %.2f", l.saldos[t.De], valor)
		}

	case TxComprometimento:
		valor := t.ValorTotal()
		if t.ReservaID == "" {
			return errors.New("comprometimento exige reserva_id")
		}
		if len(t.Para) != 1 || t.Para[0].Conta != ContaRetida(t.ReservaID) {
			return errors.New("comprometimento deve creditar exclusivamente a conta-escrow da propria reserva")
		}
		if valor <= 0 {
			return errors.New("comprometimento exige valor positivo")
		}
		if l.saldos[t.De] < valor-epsilon {
			return fmt.Errorf("saldo insuficiente para comprometer %.2f (saldo atual: %.2f)", valor, l.saldos[t.De])
		}
		if c, existe := l.comprometimentos[t.ReservaID]; existe && !c.Liberado {
			return fmt.Errorf("reserva '%s' ja possui comprometimento ativo", t.ReservaID)
		}

	case TxLiberacao, TxDevolucao:
		if t.ReservaID == "" {
			return errors.New("liberacao/devolucao exige reserva_id")
		}
		c, existe := l.comprometimentos[t.ReservaID]
		if !existe || c.Liberado {
			return fmt.Errorf("nenhum comprometimento ativo para a reserva '%s' (ja liberado ou nunca comprometido)", t.ReservaID)
		}
		if len(t.Para) == 0 {
			return errors.New("liberacao/devolucao exige ao menos um destino")
		}
		valor := t.ValorTotal()
		if math.Abs(valor-c.Valor) > epsilon {
			return fmt.Errorf("valor da liberacao/devolucao (%.2f) nao bate com o comprometido (%.2f)", valor, c.Valor)
		}

	case TxAvaliacao:
		if t.ContaAlvo == "" || t.ContaAlvo == t.De {
			return errors.New("avaliacao exige um alvo distinto do avaliador")
		}
		if t.Nota < 1 || t.Nota > 5 {
			return errors.New("nota de avaliacao deve estar entre 1 e 5")
		}

	case TxDenuncia, TxAusencia, TxCancelamentoTardio:
		if t.ContaAlvo == "" {
			return fmt.Errorf("%s exige conta_alvo", t.Tipo)
		}

	default:
		return fmt.Errorf("tipo de transacao desconhecido: '%s'", t.Tipo)
	}

	return nil
}

// expirarSlotsTravado libera, de volta para disputa, qualquer altura cujo slot pendente nao foi
// finalizado dentro do TTL - equivalente a expirarHoldsOrfaosTravado em pkg/estado/hold.go: cobre o
// caso do proponente cair entre coletar os votos e enviar o Finalizar, sem travar aquela altura para
// sempre.
func (l *Ledger) expirarSlotsTravado() {
	agora := time.Now()
	for indice, slot := range l.slotsPendentes {
		if !slot.Finalizado && agora.After(slot.ExpiraEm) {
			delete(l.slotsPendentes, indice)
		}
	}
}

// ocuparSlotTravado implementa a mesma logica de precedencia por Lamport ja usada para disputas de
// assento (pkg/estado/hold.go:encontrarHoldPreparadoConcorrenteTravado): a proxima altura da cadeia e
// o recurso disputado; a proposta com MENOR timestamp logico vence uma disputa concorrente pela mesma
// altura, e a perdedora e recusada (nunca travada esperando) - no-wait por construcao, mesma garantia
// de ausencia de deadlock distribuido ja adotada no 2PC de reservas.
func (l *Ledger) ocuparSlotTravado(indice uint64, hashBloco string, ts Timestamp, proponenteID string, ttl time.Duration) error {
	l.expirarSlotsTravado()

	existente, ok := l.slotsPendentes[indice]
	if ok {
		if existente.Finalizado {
			return fmt.Errorf("altura %d ja foi finalizada por outra transacao", indice)
		}
		if existente.HashBloco == hashBloco {
			// Mesma proposta re-anunciada (retentativa de rede) - idempotente.
			return nil
		}
		if !ts.MenorQue(existente.TimestampLamport) {
			return fmt.Errorf("altura %d ja reservada por proposta concorrente com precedencia (nodo %s, lamport %d)", indice, existente.ProponenteID, existente.TimestampLamport.Tempo)
		}
		// A nova proposta precede a que ja estava reservada - toma o slot.
	}

	l.slotsPendentes[indice] = &slotAltura{
		HashBloco:        hashBloco,
		TimestampLamport: ts,
		ProponenteID:     proponenteID,
		ExpiraEm:         time.Now().Add(ttl),
	}
	return nil
}

// PropporBlocoLocal monta o bloco candidato para a proxima altura da cadeia local, reserva o slot
// correspondente e o assina com a identidade do proprio nodo (o proponente conta como seu primeiro
// voto) - devolve o bloco pronto para ser transmitido aos demais validadores via
// CoordenadorLedger.ProporTransacao (pkg/consorcio).
func (l *Ledger) PropporBlocoLocal(tx Transacao, ts Timestamp, identidadeNodo *Identidade, ttl time.Duration) (*Bloco, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if err := l.validarTransacaoContraEstadoTravado(tx); err != nil {
		return nil, err
	}

	tx.LamportTempo = ts.Tempo
	tx.LamportNodoID = ts.NodoID

	bloco := &Bloco{
		Indice:       l.topoIndiceTravado() + 1,
		HashAnterior: l.topoHashTravado(),
		Transacao:    tx,
		ProponenteID: l.nodoLocalID,
		Assinaturas:  make(map[string]string),
	}

	hash, err := bloco.calcularHash()
	if err != nil {
		return nil, err
	}
	bloco.Hash = hash

	if err := l.ocuparSlotTravado(bloco.Indice, bloco.Hash, ts, l.nodoLocalID, ttl); err != nil {
		return nil, err
	}

	assinatura := identidadeNodo.Assinar([]byte(bloco.Hash))
	bloco.Assinaturas[l.nodoLocalID] = hex.EncodeToString(assinatura)

	return bloco.clonar(), nil
}

// VotarEmBloco e o lado validador do consenso: confere que o bloco proposto encadeia corretamente a
// partir do topo local, que seu hash e consistente com o conteudo, que a transacao tem assinatura
// valida e respeita as regras de negocio contra o estado DESTE nodo, resolve a disputa de altura por
// precedencia de Lamport (ocuparSlotTravado) e, se tudo passar, devolve a assinatura deste validador
// sobre o hash do bloco.
func (l *Ledger) VotarEmBloco(bloco *Bloco, identidadeNodo *Identidade, ttl time.Duration) (assinaturaHex string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if bloco.Indice != l.topoIndiceTravado()+1 {
		return "", fmt.Errorf("altura %d nao e a proxima esperada (topo local = %d) - resincronize antes de votar", bloco.Indice, l.topoIndiceTravado())
	}
	if bloco.HashAnterior != l.topoHashTravado() {
		return "", errors.New("hash_anterior do bloco proposto nao bate com o topo local - resincronize")
	}
	hashCalc, err := bloco.calcularHash()
	if err != nil {
		return "", err
	}
	if hashCalc != bloco.Hash {
		return "", errors.New("hash do bloco proposto nao bate com seu proprio conteudo")
	}
	if err := l.validarTransacaoContraEstadoTravado(bloco.Transacao); err != nil {
		return "", err
	}

	ts := Timestamp{Tempo: bloco.Transacao.LamportTempo, NodoID: bloco.Transacao.LamportNodoID}
	if err := l.ocuparSlotTravado(bloco.Indice, bloco.Hash, ts, bloco.ProponenteID, ttl); err != nil {
		return "", err
	}

	assinatura := identidadeNodo.Assinar([]byte(bloco.Hash))
	return hex.EncodeToString(assinatura), nil
}

// FinalizarBloco aplica em definitivo um bloco que o proponente alega ter reunido quorum: reconfirma
// hash, encadeamento, assinaturas de quorum validas e regras de negocio contra o estado atual (defesa
// em profundidade - mesmo que algo tenha mudado entre o voto e a finalizacao), muta o estado derivado,
// grava no arquivo local com fsync e avanca o topo da cadeia. E chamado tanto no nodo proponente
// quanto em cada validador (inclusive os que nao chegaram a votar a tempo), e e idempotente: um bloco
// cujo indice ja foi aplicado antes e um no-op silencioso (cobre retransmissao de rede).
func (l *Ledger) FinalizarBloco(bloco *Bloco) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	topo := l.topoIndiceTravado()
	if bloco.Indice <= topo {
		return nil // ja aplicado (idempotente sob retentativa)
	}
	if bloco.Indice != topo+1 {
		return fmt.Errorf("bloco %d fora de ordem (topo local = %d) - resincronize antes de finalizar", bloco.Indice, topo)
	}
	if bloco.HashAnterior != l.topoHashTravado() {
		return errors.New("hash_anterior do bloco a finalizar nao bate com o topo local - resincronize")
	}
	hashCalc, err := bloco.calcularHash()
	if err != nil {
		return err
	}
	if hashCalc != bloco.Hash {
		return errors.New("hash do bloco a finalizar nao bate com seu proprio conteudo")
	}
	if err := l.contarAssinaturasValidas(bloco); err != nil {
		return err
	}
	if err := l.validarTransacaoContraEstadoTravado(bloco.Transacao); err != nil {
		return fmt.Errorf("bloco com quorum de assinaturas mas regra de negocio violada no estado atual (tentativa de gasto duplo ou de corrida vencida por outra transacao): %w", err)
	}

	copiaBloco := bloco.clonar()
	l.aplicarEfeitoBloco(copiaBloco)
	l.cadeia = append(l.cadeia, copiaBloco)
	if slot, ok := l.slotsPendentes[bloco.Indice]; ok {
		slot.Finalizado = true
	}

	return l.persistirBlocoTravado(copiaBloco)
}

// persistirBlocoTravado serializa e grava o bloco no arquivo local com fsync estrito antes de
// retornar - mesma disciplina de durabilidade do WAL do consorcio (pkg/consorcio/wal.go): nenhum
// bloco e considerado finalizado para quem chamou antes de estar fisicamente no disco.
func (l *Ledger) persistirBlocoTravado(b *Bloco) error {
	linha, err := b.paraJSON()
	if err != nil {
		return fmt.Errorf("falha ao serializar bloco para persistencia: %w", err)
	}
	linha = append(linha, '\n')

	if _, err := l.arquivo.Write(linha); err != nil {
		return fmt.Errorf("erro de I/O ao gravar bloco no ledger: %w", err)
	}
	if err := l.arquivo.Sync(); err != nil {
		return fmt.Errorf("erro no fsync do ledger: %w", err)
	}
	return nil
}

// Resincronizar substitui a cadeia local inteira por "blocosRemotos" vinda de um parceiro saudavel -
// usado quando EstaIntegro() reporta false (adulteracao detectada no boot) ou quando este nodo esta
// irremediavelmente defasado. So aceita a substituicao se a cadeia remota passar, do zero, pela MESMA
// verificacao de hash/encadeamento/quorum usada no boot (nunca confia cegamente no que um unico
// parceiro envia - a cadeia recebida precisa trazer consigo as assinaturas de quorum que a legitimam).
func (l *Ledger) Resincronizar(blocosRemotos []*Bloco) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	hashAnterior := HashGenese
	for i, b := range blocosRemotos {
		if err := l.verificarBlocoIndependente(b, uint64(i+1), hashAnterior); err != nil {
			return fmt.Errorf("cadeia remota tambem reprovou a verificacao de integridade no bloco %d: %w", b.Indice, err)
		}
		hashAnterior = b.Hash
	}

	// Reseta e reconstroi o estado derivado do zero a partir da cadeia validada.
	l.cadeia = nil
	l.saldos = make(map[string]float64)
	l.comprometimentos = make(map[string]*comprometimento)
	l.identidadePorLogin = make(map[string]string)
	l.loginPorIdentidade = make(map[string]string)
	l.emissaoRealizada = make(map[string]bool)
	l.slotsPendentes = make(map[uint64]*slotAltura)

	for _, b := range blocosRemotos {
		l.aplicarEfeitoBloco(b)
		l.cadeia = append(l.cadeia, b)
	}

	if err := l.arquivo.Truncate(0); err != nil {
		return fmt.Errorf("falha ao truncar arquivo local do ledger para resincronizacao: %w", err)
	}
	if _, err := l.arquivo.Seek(0, 0); err != nil {
		return fmt.Errorf("falha ao reposicionar arquivo local do ledger: %w", err)
	}
	for _, b := range l.cadeia {
		if err := l.persistirBlocoTravado(b); err != nil {
			return fmt.Errorf("falha ao regravar cadeia resincronizada em disco: %w", err)
		}
	}

	l.integro = true
	return nil
}
