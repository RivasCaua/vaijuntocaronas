package ledger

import (
	"crypto/ed25519"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// cenarioTresNos monta 3 Ledgers independentes (um por "empresa"), cada um com sua propria identidade
// de validador e seu proprio arquivo em disco, todos conhecendo as mesmas 3 chaves publicas - espelha
// exatamente a topologia real do consorcio (nodo-salvador, nodo-feira, nodo-reconcavo), so que sem
// HTTP: os testes aqui dirigem manualmente o ciclo Propor -> Votar -> Finalizar, exercitando a MESMA
// logica de pkg/consorcio.CoordenadorLedger.ProporTransacao em memoria.
type cenarioTresNos struct {
	nos    []string
	ids    map[string]*Identidade
	ledger map[string]*Ledger
	quorum int
}

func novoCenarioTresNos(t *testing.T) *cenarioTresNos {
	t.Helper()
	dir := t.TempDir()

	nos := []string{"nodo-a", "nodo-b", "nodo-c"}
	ids := make(map[string]*Identidade)
	validadores := make(map[string]ed25519.PublicKey)

	for _, nodo := range nos {
		id, err := GerarIdentidade()
		if err != nil {
			t.Fatalf("falha ao gerar identidade de %s: %v", nodo, err)
		}
		ids[nodo] = id
		validadores[nodo] = id.ChavePublica
	}

	ledgers := make(map[string]*Ledger)
	for _, nodo := range nos {
		l, err := NovoLedger(ConfigLedger{
			NodoLocalID:    nodo,
			CaminhoArquivo: filepath.Join(dir, nodo+".ledger"),
			Validadores:    validadores,
			Quorum:         2,
		})
		if err != nil {
			t.Fatalf("falha ao abrir ledger de %s: %v", nodo, err)
		}
		ledgers[nodo] = l
	}

	return &cenarioTresNos{nos: nos, ids: ids, ledger: ledgers, quorum: 2}
}

// proporEFinalizar dirige manualmente o protocolo completo (Propor -> Votar em todos -> Finalizar em
// todos) para uma transacao, a partir do nodo "proponente" - devolve o erro da fase que falhar, que
// pode ser do proprio proponente (regra de negocio violada) ou "quorum nao atingido".
func (c *cenarioTresNos) proporEFinalizar(t *testing.T, proponente string, tx Transacao, nosQueVotam []string) (*Bloco, error) {
	t.Helper()
	ts := Timestamp{Tempo: uint64(len(c.ledger[proponente].cadeia)) + 1, NodoID: proponente}

	bloco, err := c.ledger[proponente].PropporBlocoLocal(tx, ts, c.ids[proponente], 0)
	if err != nil {
		return nil, err
	}

	votos := 1
	var motivos []string
	for _, nodo := range nosQueVotam {
		if nodo == proponente {
			continue
		}
		assinatura, err := c.ledger[nodo].VotarEmBloco(bloco, c.ids[nodo], 10e9)
		if err != nil {
			motivos = append(motivos, nodo+": "+err.Error())
			continue
		}
		bloco.Assinaturas[nodo] = assinatura
		votos++
	}

	if votos < c.quorum {
		return nil, fmt.Errorf("quorum nao atingido (%d/%d): %v", votos, c.quorum, motivos)
	}

	for _, nodo := range c.nos {
		_ = c.ledger[nodo].FinalizarBloco(bloco)
	}

	return bloco, nil
}

func TestConsenso_TransferenciaComQuorumAplicaEmTodosOsNos(t *testing.T) {
	c := novoCenarioTresNos(t)

	passageiro, _ := GerarIdentidade()
	motorista, _ := GerarIdentidade()

	txEmissao := Transacao{Tipo: TxEmissao, Para: []Destino{{Conta: passageiro.ChavePublicaHex(), Valor: 100}}, EmpresaCadastro: "nodo-a"}
	if _, err := c.proporEFinalizar(t, "nodo-a", txEmissao, c.nos); err != nil {
		t.Fatalf("emissao deveria ter sucesso: %v", err)
	}

	txTransfer := Transacao{Tipo: TxTransferencia, De: passageiro.ChavePublicaHex(), Para: []Destino{{Conta: motorista.ChavePublicaHex(), Valor: 40}}}
	if err := txTransfer.Assinar(passageiro); err != nil {
		t.Fatalf("falha ao assinar: %v", err)
	}
	if _, err := c.proporEFinalizar(t, "nodo-b", txTransfer, c.nos); err != nil {
		t.Fatalf("transferencia deveria ter sucesso: %v", err)
	}

	for _, nodo := range c.nos {
		saldoPassageiro := c.ledger[nodo].ObterSaldo(passageiro.ChavePublicaHex())
		saldoMotorista := c.ledger[nodo].ObterSaldo(motorista.ChavePublicaHex())
		if saldoPassageiro != 60 {
			t.Errorf("nodo %s: saldo do passageiro esperado 60, obtido %.2f", nodo, saldoPassageiro)
		}
		if saldoMotorista != 40 {
			t.Errorf("nodo %s: saldo do motorista esperado 40, obtido %.2f", nodo, saldoMotorista)
		}
		if c.ledger[nodo].TopoIndice() != 2 {
			t.Errorf("nodo %s: topo esperado 2, obtido %d", nodo, c.ledger[nodo].TopoIndice())
		}
	}
}

// TestConsenso_GastoDuploSoUmaTransacaoVence reproduz o cenario central do item 4 do barema: o mesmo
// saldo e gasto por duas transferencias CONCORRENTES que disputam a mesma altura da cadeia - a
// precedencia de Lamport (ocuparSlotTravado) decide uma vencedora, e a segunda e recusada pelos
// validadores (prevHash/slot ja ocupado) MESMO que, isoladamente, ela tivesse saldo suficiente.
func TestConsenso_GastoDuploSoUmaTransacaoVence(t *testing.T) {
	c := novoCenarioTresNos(t)

	passageiro, _ := GerarIdentidade()
	destinoA, _ := GerarIdentidade()
	destinoB, _ := GerarIdentidade()

	txEmissao := Transacao{Tipo: TxEmissao, Para: []Destino{{Conta: passageiro.ChavePublicaHex(), Valor: 100}}, EmpresaCadastro: "nodo-a"}
	if _, err := c.proporEFinalizar(t, "nodo-a", txEmissao, c.nos); err != nil {
		t.Fatalf("emissao deveria ter sucesso: %v", err)
	}

	// Duas transferencias do MESMO saldo (100), cada uma sozinha caberia, mas as duas juntas nao.
	txA := Transacao{Tipo: TxTransferencia, De: passageiro.ChavePublicaHex(), Para: []Destino{{Conta: destinoA.ChavePublicaHex(), Valor: 90}}}
	_ = txA.Assinar(passageiro)
	txB := Transacao{Tipo: TxTransferencia, De: passageiro.ChavePublicaHex(), Para: []Destino{{Conta: destinoB.ChavePublicaHex(), Valor: 90}}}
	_ = txB.Assinar(passageiro)

	// nodo-a propoe txA e nodo-b propoe txB "ao mesmo tempo" (mesma altura == topo+1 em ambos, antes
	// de qualquer uma finalizar) - simula a corrida de rede real entre dois coordenadores distintos.
	tsA := Timestamp{Tempo: 10, NodoID: "nodo-a"}
	tsB := Timestamp{Tempo: 11, NodoID: "nodo-b"} // Lamport maior => perde em caso de disputa

	blocoA, err := c.ledger["nodo-a"].PropporBlocoLocal(txA, tsA, c.ids["nodo-a"], 0)
	if err != nil {
		t.Fatalf("proposta A deveria montar localmente: %v", err)
	}
	blocoB, errB := c.ledger["nodo-b"].PropporBlocoLocal(txB, tsB, c.ids["nodo-b"], 0)
	if errB != nil {
		t.Fatalf("proposta B deveria montar localmente: %v", errB)
	}

	// nodo-c vota em AMBAS (recebe as duas propostas concorrentes, como aconteceria via REST) - so a
	// de menor Lamport (txA) deveria vencer a disputa pelo slot da altura 2.
	assinaturaA, errVotoA := c.ledger["nodo-c"].VotarEmBloco(blocoA, c.ids["nodo-c"], 10e9)
	assinaturaB, errVotoB := c.ledger["nodo-c"].VotarEmBloco(blocoB, c.ids["nodo-c"], 10e9)

	if errVotoA != nil {
		t.Fatalf("voto em A (menor Lamport) deveria ter sido aceito: %v", errVotoA)
	}
	if errVotoB == nil {
		t.Fatalf("voto em B (maior Lamport, mesma altura) deveria ter sido RECUSADO - gasto duplo nao detectado")
	}
	_ = assinaturaB

	blocoA.Assinaturas["nodo-c"] = assinaturaA

	if err := c.ledger["nodo-a"].FinalizarBloco(blocoA); err != nil {
		t.Fatalf("finalizar A deveria ter sucesso (quorum 2/3): %v", err)
	}
	if err := c.ledger["nodo-c"].FinalizarBloco(blocoA); err != nil {
		t.Fatalf("finalizar A em nodo-c deveria ter sucesso: %v", err)
	}

	// Tentar finalizar B agora deve falhar (altura ja ocupada por A, prevHash nao bate mais).
	if err := c.ledger["nodo-b"].FinalizarBloco(blocoB); err == nil {
		t.Fatalf("finalizar B deveria falhar - a altura ja foi consumida pela transacao concorrente A")
	}

	saldoFinal := c.ledger["nodo-a"].ObterSaldo(passageiro.ChavePublicaHex())
	if saldoFinal != 10 {
		t.Fatalf("saldo final esperado 10 (100 - 90 da unica transferencia vencedora), obtido %.2f", saldoFinal)
	}
	if c.ledger["nodo-a"].ObterSaldo(destinoB.ChavePublicaHex()) != 0 {
		t.Fatalf("destino B nao deveria ter recebido nada - gasto duplo teria ocorrido")
	}
}

func TestComprometimentoELiberacao_PagaMotoristasExato(t *testing.T) {
	c := novoCenarioTresNos(t)

	passageiro, _ := GerarIdentidade()
	motoristaA, _ := GerarIdentidade()
	motoristaB, _ := GerarIdentidade()

	txEmissao := Transacao{Tipo: TxEmissao, Para: []Destino{{Conta: passageiro.ChavePublicaHex(), Valor: 200}}, EmpresaCadastro: "nodo-a"}
	if _, err := c.proporEFinalizar(t, "nodo-a", txEmissao, c.nos); err != nil {
		t.Fatalf("emissao: %v", err)
	}

	reservaID := "r-teste-1"
	txComprometimento := Transacao{
		Tipo:      TxComprometimento,
		De:        passageiro.ChavePublicaHex(),
		Para:      []Destino{{Conta: ContaRetida(reservaID), Valor: 170}},
		ReservaID: reservaID,
	}
	_ = txComprometimento.Assinar(passageiro)
	if _, err := c.proporEFinalizar(t, "nodo-a", txComprometimento, c.nos); err != nil {
		t.Fatalf("comprometimento: %v", err)
	}

	if saldo := c.ledger["nodo-b"].ObterSaldo(passageiro.ChavePublicaHex()); saldo != 30 {
		t.Fatalf("saldo do passageiro apos comprometimento esperado 30, obtido %.2f", saldo)
	}
	valorRetido, ativo := c.ledger["nodo-b"].ComprometimentoAtivo(reservaID)
	if !ativo || valorRetido != 170 {
		t.Fatalf("comprometimento deveria estar ativo com valor 170, obtido ativo=%v valor=%.2f", ativo, valorRetido)
	}

	txLiberacao := Transacao{
		Tipo:      TxLiberacao,
		De:        passageiro.ChavePublicaHex(),
		Para:      []Destino{{Conta: motoristaA.ChavePublicaHex(), Valor: 20}, {Conta: motoristaB.ChavePublicaHex(), Valor: 150}},
		ReservaID: reservaID,
	}
	if err := txLiberacao.AssinarLiberacao(passageiro); err != nil {
		t.Fatalf("falha ao assinar liberacao: %v", err)
	}
	if _, err := c.proporEFinalizar(t, "nodo-a", txLiberacao, c.nos); err != nil {
		t.Fatalf("liberacao: %v", err)
	}

	for _, nodo := range c.nos {
		if saldo := c.ledger[nodo].ObterSaldo(motoristaA.ChavePublicaHex()); saldo != 20 {
			t.Errorf("nodo %s: motorista A deveria ter recebido 20, obtido %.2f", nodo, saldo)
		}
		if saldo := c.ledger[nodo].ObterSaldo(motoristaB.ChavePublicaHex()); saldo != 150 {
			t.Errorf("nodo %s: motorista B deveria ter recebido 150, obtido %.2f", nodo, saldo)
		}
		if _, ativo := c.ledger[nodo].ComprometimentoAtivo(reservaID); ativo {
			t.Errorf("nodo %s: comprometimento deveria estar liberado (inativo)", nodo)
		}
	}

	// Tentar liberar de novo a mesma reserva deve ser recusado (ja liberada).
	if _, err := c.proporEFinalizar(t, "nodo-b", txLiberacao, c.nos); err == nil {
		t.Fatalf("liberar a mesma reserva duas vezes deveria ser recusado")
	}
}

// TestImutabilidade_BlocoAdulteradoReprovaIntegridadeNoBoot cobre o item 3 do barema: um bloco
// confirmado tem seu VALOR adulterado diretamente no arquivo em disco (sem recalcular o hash
// correspondente, como faria um atacante apressado) - reabrir o ledger a partir desse arquivo deve
// detectar a divergencia e marcar a cadeia como NAO-INTEGRA a partir daquele ponto.
func TestImutabilidade_BlocoAdulteradoReprovaIntegridadeNoBoot(t *testing.T) {
	dir := t.TempDir()
	caminho := filepath.Join(dir, "nodo-x.ledger")

	idNodo, _ := GerarIdentidade()
	validadores := map[string]ed25519.PublicKey{"nodo-x": idNodo.ChavePublica}

	l, err := NovoLedger(ConfigLedger{NodoLocalID: "nodo-x", CaminhoArquivo: caminho, Validadores: validadores, Quorum: 1})
	if err != nil {
		t.Fatalf("falha ao abrir ledger: %v", err)
	}

	conta, _ := GerarIdentidade()
	tx := Transacao{Tipo: TxEmissao, Para: []Destino{{Conta: conta.ChavePublicaHex(), Valor: 500}}, EmpresaCadastro: "nodo-x"}
	ts := Timestamp{Tempo: 1, NodoID: "nodo-x"}
	bloco, err := l.PropporBlocoLocal(tx, ts, idNodo, 0)
	if err != nil {
		t.Fatalf("proposta: %v", err)
	}
	if err := l.FinalizarBloco(bloco); err != nil {
		t.Fatalf("finalizar: %v", err)
	}
	if err := l.Fechar(); err != nil {
		t.Fatalf("fechar: %v", err)
	}

	// Adulteracao: reescreve o arquivo trocando o valor emitido de 500 para 5000, SEM recalcular
	// nenhum hash - exatamente o que o tutor pode pedir ao vivo na arguicao.
	conteudo, err := os.ReadFile(caminho)
	if err != nil {
		t.Fatalf("falha ao ler arquivo para adulterar: %v", err)
	}
	adulterado := []byte(replaceOnce(string(conteudo), `"valor":500`, `"valor":5000`))
	if string(adulterado) == string(conteudo) {
		t.Fatalf("adulteracao nao surtiu efeito - formato do arquivo mudou? verificar o teste")
	}
	if err := os.WriteFile(caminho, adulterado, 0644); err != nil {
		t.Fatalf("falha ao regravar arquivo adulterado: %v", err)
	}

	l2, err := NovoLedger(ConfigLedger{NodoLocalID: "nodo-x", CaminhoArquivo: caminho, Validadores: validadores, Quorum: 1})
	if err != nil {
		t.Fatalf("reabrir o ledger NAO deveria falhar com erro fatal (deveria apenas marcar nao-integro): %v", err)
	}
	if l2.EstaIntegro() {
		t.Fatalf("ledger deveria ter detectado a adulteracao e marcado EstaIntegro()=false")
	}
	if l2.TopoIndice() != 0 {
		t.Fatalf("cadeia deveria ter sido truncada ANTES do bloco adulterado (topo 0), obtido %d", l2.TopoIndice())
	}
}

func replaceOnce(s, old, new string) string {
	idx := indexOf(s, old)
	if idx < 0 {
		return s
	}
	return s[:idx] + new + s[idx+len(old):]
}

func indexOf(s, substr string) int {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return i
		}
	}
	return -1
}
