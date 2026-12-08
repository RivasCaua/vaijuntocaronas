package main

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"fmt"
	"time"

	"vaijunto/pkg/consorcio"
	"vaijunto/pkg/estado"
	"vaijunto/pkg/ledger"
)

// iniciarLedger executa o bootstrap do consenso do ledger distribuido: descobre a chave publica de
// cada parceiro conhecido (retentando por alguns segundos - os 3 containers do consorcio nem sempre
// sobem exatamente no mesmo instante), monta o conjunto de validadores e o quorum (maioria simples),
// abre o arquivo local do ledger validando sua integridade, e - se a verificacao detectar adulteracao
// (EstaIntegro() == false) - tenta se autocurar puxando a cadeia completa de um parceiro saudavel
// antes de seguir em frente (item 3 do barema: a rede detecta E REJEITA historico adulterado sem
// depender de intervencao manual).
func iniciarLedger(nodoID, caminhoLedger string, identidadeNodo *ledger.Identidade, coordenador *consorcio.CoordenadorDistribuido, gerenciador *estado.GerenciadorEstado, relogio *consorcio.RelogioLamport) *consorcio.CoordenadorLedger {
	clienteBootstrap := consorcio.NovoClienteREST(consorcio.ConfigClienteREST{NodoLocalID: nodoID, TimeoutPadrao: 2 * time.Second})

	validadores := map[string]ed25519.PublicKey{nodoID: identidadeNodo.ChavePublica}

	for _, membro := range coordenador.ObterMembros() {
		enderecoBase, err := coordenador.ObterEnderecoBaseMembro(membro.ID)
		if err != nil {
			fmt.Printf("[LEDGER][AVISO] nao foi possivel resolver endereco do parceiro '%s': %v\n", membro.ID, err)
			continue
		}

		var chaveHex string
		const tentativasMax = 20
		for tentativa := 1; tentativa <= tentativasMax; tentativa++ {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			chaveHex, err = clienteBootstrap.ObterChaveNodo(ctx, enderecoBase)
			cancel()
			if err == nil && chaveHex != "" {
				break
			}
			time.Sleep(500 * time.Millisecond)
		}

		if chaveHex == "" {
			fmt.Printf("[LEDGER][AVISO] parceiro '%s' nao respondeu ao bootstrap de chaves apos %d tentativas - seguindo sem ele no conjunto de validadores (quorum fica menor ate ele voltar e este nodo reiniciar)\n", membro.ID, tentativasMax)
			continue
		}

		chaveBytes, err := hex.DecodeString(chaveHex)
		if err != nil || len(chaveBytes) != ed25519.PublicKeySize {
			fmt.Printf("[LEDGER][AVISO] chave publica invalida recebida de '%s' - ignorada\n", membro.ID)
			continue
		}
		validadores[membro.ID] = ed25519.PublicKey(chaveBytes)
		fmt.Printf("[LEDGER] chave publica de '%s' descoberta com sucesso\n", membro.ID)
	}

	quorum := len(validadores)/2 + 1
	fmt.Printf("[LEDGER] conjunto de validadores: %d nodo(s) conhecido(s), quorum = %d\n", len(validadores), quorum)

	l, err := ledger.NovoLedger(ledger.ConfigLedger{
		NodoLocalID:    nodoID,
		CaminhoArquivo: caminhoLedger,
		Validadores:    validadores,
		Quorum:         quorum,
	})
	if err != nil {
		fmt.Printf("[LEDGER][CRITICO] falha ao abrir ledger local - ledger desativado neste nodo: %v\n", err)
		return nil
	}

	if !l.EstaIntegro() {
		fmt.Println("[LEDGER][CRITICO] cadeia local reprovou a verificacao de integridade no boot (indicio de adulteracao) - tentando resincronizar com um parceiro saudavel...")
		resincronizado := false
		for _, membro := range coordenador.ObterMembros() {
			enderecoBase, err := coordenador.ObterEnderecoBaseMembro(membro.ID)
			if err != nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			resp, err := clienteBootstrap.ConsultarCadeiaLedger(ctx, enderecoBase, 0)
			cancel()
			if err != nil {
				continue
			}
			if err := l.Resincronizar(resp.Blocos); err != nil {
				fmt.Printf("[LEDGER][AVISO] resincronizacao com '%s' tambem reprovou a verificacao de integridade: %v\n", membro.ID, err)
				continue
			}
			fmt.Printf("[LEDGER] resincronizado com sucesso a partir de '%s' - %d bloco(s) restaurados\n", membro.ID, len(resp.Blocos))
			resincronizado = true
			break
		}
		if !resincronizado {
			fmt.Println("[LEDGER][CRITICO] nenhum parceiro saudavel disponivel para resincronizar ainda - este nodo seguira tentando a partir do ultimo bloco local confiavel; novas propostas de altura ja confiavel continuam funcionando normalmente")
		}
	}

	return consorcio.NovoCoordenadorLedger(consorcio.ConfigCoordenadorLedger{
		NodoLocalID: nodoID,
		Identidade:  identidadeNodo,
		Ledger:      l,
		Topologia:   coordenador,
		Gerenciador: gerenciador,
		Relogio:     relogio,
		ClienteREST: clienteBootstrap,
		Quorum:      quorum,
		TTLSlot:     10 * time.Second,
	})
}
