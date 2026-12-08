package main

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"vaijunto/pkg/consorcio"
	"vaijunto/pkg/ledger"
	"vaijunto/pkg/protocolo"
)

// percentualRetencaoCancelamentoTardio e o percentual retido quando um passageiro cancela DEPOIS do
// prazo (aqui, a partir do proprio dia da viagem) - a regra e aplicada identicamente pela rede em
// qualquer um dos 3 nodos, nunca pelo criterio do servidor que recebeu o pedido de cancelamento
// (item 6 do barema). O valor retido vai para uma conta-sorvedouro publica e auditavel
// ("taxa:cancelamento-tardio"), nunca para o caixa de uma empresa especifica.
const percentualRetencaoCancelamentoTardio = 0.20

const contaTaxaCancelamentoTardio = "taxa:cancelamento-tardio"

// registrarIdentidadeEEmissaoInicial propoe ao ledger o registro de identidade (assinado pelo proprio
// cliente) e, se aceito, a emissao de boas-vindas (quorum-legitimada, nao assinada individualmente) -
// chamado apos um cadastro TCP bem sucedido que veio acompanhado de uma transacao de identidade
// pre-assinada pelo cliente. Falhas aqui NAO desfazem o cadastro TCP ja confirmado (o usuario existe
// de qualquer forma no GerenciadorEstado local) - sao registradas em log de forma bem visivel, e o
// cliente pode tentar novamente mais tarde (ex: reenviando so a parte do ledger) caso necessario.
func registrarIdentidadeEEmissaoInicial(ctx *ServidorContexto, login string, tx *ledger.Transacao, valorEmissaoInicial float64) {
	if ctx.CoordenadorLedger == nil || tx == nil {
		return
	}
	if tx.Tipo != ledger.TxRegistroIdentidade || tx.LoginCadastro != login {
		fmt.Printf("[LEDGER][AVISO] transacao de identidade ignorada para '%s': tipo ou login nao correspondem\n", login)
		return
	}
	tx.EmpresaCadastro = ctx.NodoLocal.ID

	ctxProp, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err := ctx.CoordenadorLedger.ProporTransacao(ctxProp, *tx)
	cancel()
	if err != nil {
		fmt.Printf("[LEDGER][CRITICO] falha ao registrar identidade de '%s' no ledger (usuario cadastrado normalmente, mas sem conta no ledger ainda): %v\n", login, err)
		return
	}

	fmt.Printf("[LEDGER] identidade de '%s' registrada com sucesso (chave %s...)\n", login, tx.De[:12])

	txEmissao := ledger.Transacao{
		Tipo:            ledger.TxEmissao,
		Para:            []ledger.Destino{{Conta: tx.De, Valor: valorEmissaoInicial}},
		EmpresaCadastro: ctx.NodoLocal.ID,
	}
	ctxEmissao, cancelEmissao := context.WithTimeout(context.Background(), 5*time.Second)
	_, err = ctx.CoordenadorLedger.ProporTransacao(ctxEmissao, txEmissao)
	cancelEmissao()
	if err != nil {
		fmt.Printf("[LEDGER][AVISO] falha ao emitir creditos de boas-vindas para '%s': %v\n", login, err)
		return
	}
	fmt.Printf("[LEDGER] emissao de %.2f creditos confirmada para '%s'\n", valorEmissaoInicial, login)
}

// acaoConsultarChavePublica resolve a chave publica ja registrada no ledger para um login - usado
// pelo cliente antes de montar uma transacao de avaliacao/denuncia (precisa saber a ContaAlvo).
func acaoConsultarChavePublica(req protocolo.Requisicao, ctx *ServidorContexto) protocolo.Resposta {
	if ctx.CoordenadorLedger == nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "ledger nao configurado neste nodo"}
	}
	login := strings.TrimSpace(req.Usuario)
	pub, _, ok := ctx.CoordenadorLedger.Ledger().BuscarIdentidadePorLoginGlobal(login)
	if !ok {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: fmt.Sprintf("usuario '%s' nao possui identidade registrada no ledger", login)}
	}
	return protocolo.Resposta{Status: protocolo.StatusOK, ChavePublica: pub}
}

// acaoComprometerCreditos propoe ao ledger o comprometimento (retencao) dos creditos do passageiro
// referentes a uma reserva ja confirmada (vagas) - segundo passo da reserva atomica, separado do
// primeiro (RESERVAR) porque o ReservaID so existe depois que a reserva de vagas confirma, e a
// transacao de comprometimento precisa referenciar esse ID para ser assinada corretamente pelo
// cliente. Se o ledger recusar (saldo insuficiente, ou perdeu uma disputa de consenso concorrente), a
// reserva de VAGA e desfeita automaticamente - a reserva so e considerada atomica de ponta a ponta
// quando ambas as partes (vaga + credito) se confirmam.
func acaoComprometerCreditos(req protocolo.Requisicao, ctx *ServidorContexto, idCliente int64) protocolo.Resposta {
	usuario, err := ctx.Gerenciador.ValidarToken(req.Token)
	if err != nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: err.Error()}
	}
	if ctx.CoordenadorLedger == nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "ledger nao configurado neste nodo"}
	}
	if req.TransacaoLedger == nil || req.TransacaoLedger.Tipo != ledger.TxComprometimento {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "transacao_ledger de comprometimento obrigatoria"}
	}
	if req.TransacaoLedger.ReservaID != req.ReservaID {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "reserva_id da transacao nao bate com o informado"}
	}

	reserva, ok := ctx.ReservasPendentes.obter(req.ReservaID)
	if !ok {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: fmt.Sprintf("reserva '%s' nao encontrada neste nodo", req.ReservaID)}
	}
	if reserva.Passageiro != usuario.Login {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "voce nao tem permissao sobre esta reserva"}
	}
	if math.Abs(req.TransacaoLedger.ValorTotal()-reserva.PrecoTotal) > 0.01 {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "valor comprometido nao bate com o preco total da reserva"}
	}

	ctxLedger, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	_, err = ctx.CoordenadorLedger.ProporTransacao(ctxLedger, *req.TransacaoLedger)
	cancel()

	if err != nil {
		fmt.Printf("[RESERVA][COMPENSACAO] Cliente #%d | comprometimento de creditos falhou para reserva %s, desfazendo reserva de vaga: %v\n", idCliente, req.ReservaID, err)
		_ = ctx.Gerenciador.CancelarReservaComPersistencia(req.Token, req.ReservaID, func() error {
			return registrarOperacao(ctx, consorcio.OpCancelarReserva, consorcio.PayloadCancelarReservaDTO{
				ReservaID:       req.ReservaID,
				PassageiroLogin: usuario.Login,
			})
		})
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: fmt.Sprintf("creditos insuficientes ou recusados pela rede - reserva de vaga desfeita: %v", err)}
	}

	return protocolo.Resposta{Status: protocolo.StatusOK, Mensagem: "creditos comprometidos com sucesso", ReservaID: req.ReservaID}
}

// acaoConcluirViagem libera o comprometimento de uma reserva, pagando os motoristas de cada trecho
// (possivelmente de empresas diferentes) - confirmado pelo proprio passageiro (cuja assinatura sobre
// o ReservaID autoriza a liberacao), que e quem tem o incentivo de nao confirmar uma viagem que nao
// aconteceu.
func acaoConcluirViagem(req protocolo.Requisicao, ctx *ServidorContexto) protocolo.Resposta {
	usuario, err := ctx.Gerenciador.ValidarToken(req.Token)
	if err != nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: err.Error()}
	}
	if ctx.CoordenadorLedger == nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "ledger nao configurado neste nodo"}
	}

	reserva, okReserva := ctx.ReservasPendentes.obter(req.ReservaID)
	if !okReserva {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: fmt.Sprintf("reserva '%s' nao encontrada neste nodo", req.ReservaID)}
	}
	if reserva.Passageiro != usuario.Login {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "apenas o proprio passageiro pode confirmar a conclusao desta viagem"}
	}

	valorRetido, ativo := ctx.CoordenadorLedger.Ledger().ComprometimentoAtivo(req.ReservaID)
	if !ativo {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "nenhum comprometimento ativo para esta reserva (ja liberado ou nunca comprometido)"}
	}

	pubPassageiro, _, ok := ctx.CoordenadorLedger.Ledger().BuscarIdentidadePorLoginGlobal(usuario.Login)
	if !ok {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "identidade do passageiro nao encontrada no ledger"}
	}

	ctxRateio, cancelRateio := context.WithTimeout(context.Background(), 5*time.Second)
	destinos, err := ctx.CoordenadorLedger.MontarRateioLiberacao(ctxRateio, reserva.Trechos)
	cancelRateio()
	if err != nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: fmt.Sprintf("falha ao montar rateio de pagamento: %v", err)}
	}

	somaDestinos := 0.0
	for _, d := range destinos {
		somaDestinos += d.Valor
	}
	if math.Abs(somaDestinos-valorRetido) > 0.01 {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "rateio calculado nao bate com o valor retido - abortando por seguranca"}
	}

	tx := ledger.Transacao{
		Tipo:          ledger.TxLiberacao,
		De:            pubPassageiro,
		Para:          destinos,
		ReservaID:     req.ReservaID,
		AssinaturaHex: req.AssinaturaConclusao,
	}

	ctxProp, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	_, err = ctx.CoordenadorLedger.ProporTransacao(ctxProp, tx)
	cancel()
	if err != nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: fmt.Sprintf("falha ao liberar pagamento: %v", err)}
	}

	return protocolo.Resposta{Status: protocolo.StatusOK, Mensagem: "viagem concluida - pagamento liberado aos motoristas de cada trecho"}
}

// acaoAvaliarOuDenunciar processa AVALIAR/DENUNCIAR: a transacao ja vem assinada pelo cliente (a
// chave privada nunca trafega) - o servidor so confere que a chave usada corresponde mesmo ao usuario
// autenticado nesta sessao antes de propo-la ao consenso do ledger (impede que a sessao de um seja
// usada para avaliar/denunciar em nome de outro usuario).
func acaoAvaliarOuDenunciar(req protocolo.Requisicao, ctx *ServidorContexto, tipoEsperado string) protocolo.Resposta {
	usuario, err := ctx.Gerenciador.ValidarToken(req.Token)
	if err != nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: err.Error()}
	}
	if ctx.CoordenadorLedger == nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "ledger nao configurado neste nodo"}
	}
	if req.TransacaoLedger == nil || req.TransacaoLedger.Tipo != tipoEsperado {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: fmt.Sprintf("transacao_ledger do tipo '%s' obrigatoria", tipoEsperado)}
	}

	pubUsuario, _, ok := ctx.CoordenadorLedger.Ledger().BuscarIdentidadePorLoginGlobal(usuario.Login)
	if !ok || req.TransacaoLedger.De != pubUsuario {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "a chave da transacao nao corresponde ao usuario autenticado nesta sessao"}
	}

	ctxProp, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	_, err = ctx.CoordenadorLedger.ProporTransacao(ctxProp, *req.TransacaoLedger)
	cancel()
	if err != nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: err.Error()}
	}
	return protocolo.Resposta{Status: protocolo.StatusOK, Mensagem: "registrado com sucesso no ledger do consorcio"}
}

// acaoConsultarSaldo devolve o saldo corrente (derivado do ledger replicado) da propria conta.
func acaoConsultarSaldo(req protocolo.Requisicao, ctx *ServidorContexto) protocolo.Resposta {
	usuario, err := ctx.Gerenciador.ValidarToken(req.Token)
	if err != nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: err.Error()}
	}
	if ctx.CoordenadorLedger == nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "ledger nao configurado neste nodo"}
	}
	pub, _, ok := ctx.CoordenadorLedger.Ledger().BuscarIdentidadePorLoginGlobal(usuario.Login)
	if !ok {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "identidade nao encontrada no ledger"}
	}
	saldo := ctx.CoordenadorLedger.Ledger().ObterSaldo(pub)
	return protocolo.Resposta{Status: protocolo.StatusOK, Saldo: saldo, ChavePublica: pub}
}

// acaoConsultarExtrato devolve o historico completo (valor + reputacao) da propria conta direto do
// ledger replicado - qualquer participante do consorcio poderia obter o mesmo resultado consultando
// QUALQUER nodo (item 9 - Auditoria), nao so o da propria empresa.
func acaoConsultarExtrato(req protocolo.Requisicao, ctx *ServidorContexto) protocolo.Resposta {
	usuario, err := ctx.Gerenciador.ValidarToken(req.Token)
	if err != nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: err.Error()}
	}
	if ctx.CoordenadorLedger == nil {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "ledger nao configurado neste nodo"}
	}
	pub, _, ok := ctx.CoordenadorLedger.Ledger().BuscarIdentidadePorLoginGlobal(usuario.Login)
	if !ok {
		return protocolo.Resposta{Status: protocolo.StatusErro, Erro: "identidade nao encontrada no ledger"}
	}
	blocos := ctx.CoordenadorLedger.Ledger().ObterHistoricoConta(pub)
	return protocolo.Resposta{Status: protocolo.StatusOK, ChavePublica: pub, Extrato: blocos}
}

// proporDevolucaoCancelamento aplica a regra de cancelamento do consorcio (item 6 do barema): se o
// comprometimento ainda esta ativo quando a reserva de vaga e cancelada, devolve os creditos ao
// passageiro - integralmente se cancelado ANTES do dia da viagem, ou retendo um percentual fixo (que
// vai para uma conta-sorvedouro publica, nunca para o caixa de uma empresa) se cancelado no dia da
// viagem ou depois. A MESMA regra roda em qualquer um dos 3 nodos do consorcio, porque e aplicada pela
// transacao do ledger (sujeita a quorum), nao pelo servidor que recebeu o pedido.
func proporDevolucaoCancelamento(ctx *ServidorContexto, reservaID, dataViagem, passageiroLogin string) {
	if ctx.CoordenadorLedger == nil {
		return
	}

	valorRetido, ativo := ctx.CoordenadorLedger.Ledger().ComprometimentoAtivo(reservaID)
	if !ativo {
		return
	}

	pubPassageiro, _, ok := ctx.CoordenadorLedger.Ledger().BuscarIdentidadePorLoginGlobal(passageiroLogin)
	if !ok {
		fmt.Printf("[LEDGER][AVISO] cancelamento de %s sem identidade de passageiro resolvivel - credito permanece retido\n", reservaID)
		return
	}

	tardio := true
	if dataParsed, err := time.Parse("2006-01-02", strings.TrimSpace(dataViagem)); err == nil {
		agora := time.Now()
		inicioDiaViagem := time.Date(dataParsed.Year(), dataParsed.Month(), dataParsed.Day(), 0, 0, 0, 0, agora.Location())
		tardio = !agora.Before(inicioDiaViagem)
	}

	var destinos []ledger.Destino
	if tardio {
		retencao := valorRetido * percentualRetencaoCancelamentoTardio
		destinos = []ledger.Destino{
			{Conta: pubPassageiro, Valor: valorRetido - retencao},
			{Conta: contaTaxaCancelamentoTardio, Valor: retencao},
		}
	} else {
		destinos = []ledger.Destino{{Conta: pubPassageiro, Valor: valorRetido}}
	}

	tx := ledger.Transacao{Tipo: ledger.TxDevolucao, De: pubPassageiro, Para: destinos, ReservaID: reservaID}

	ctxProp, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	_, err := ctx.CoordenadorLedger.ProporTransacao(ctxProp, tx)
	cancel()
	if err != nil {
		fmt.Printf("[LEDGER][CRITICO] falha ao devolver creditos da reserva cancelada %s: %v\n", reservaID, err)
		return
	}

	if tardio {
		txRep := ledger.Transacao{Tipo: ledger.TxCancelamentoTardio, De: pubPassageiro, ContaAlvo: pubPassageiro, Motivo: "cancelamento no dia da viagem ou depois"}
		ctxRep, cancelRep := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = ctx.CoordenadorLedger.ProporTransacao(ctxRep, txRep)
		cancelRep()
	}
}
