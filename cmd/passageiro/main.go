package main

import (
	"bufio"
	"encoding/hex"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"vaijunto/pkg/ledger"
	"vaijunto/pkg/protocolo"
)

type SessaoCliente struct {
	Token      string
	Usuario    string
	Nome       string
	Papel      string
	Identidade *ledger.Identidade
}

// caminhoChaveCliente deriva um caminho de arquivo estavel para a chave privada Ed25519 de um login -
// a chave fica SEMPRE no computador do proprio passageiro, nunca trafega para o servidor nem para
// nenhuma outra empresa (item 8 do barema - Identidade e Assinatura).
func caminhoChaveCliente(login string) string {
	return fmt.Sprintf("dados_cliente/passageiro_%s.key", login)
}

func main() {
	enderecoServidor := flag.String("servidor", "localhost:8080", "Endereco (IP:Porta) da empresa do consorcio a conectar, ex: nodo-salvador:8080")
	flag.Parse()

	fmt.Println("================================================================")
	fmt.Println("VaiJunto - Modulo Passageiro (Consorcio Multi-Empresa)")
	fmt.Printf("Conectando a empresa em: %s...\n", *enderecoServidor)
	fmt.Println("================================================================")

	conn, err := conectarComRetentativas(*enderecoServidor, 5, 2*time.Second)
	if err != nil {
		fmt.Printf("[ERRO] Nao foi possivel conectar a empresa em %s: %v\n", *enderecoServidor, err)
		os.Exit(1)
	}
	defer conn.Close()

	fmt.Println("[STATUS] Conexao estabelecida com sucesso.")

	scannerRede := protocolo.CriarScanner(conn)
	scannerTeclado := bufio.NewScanner(os.Stdin)

	var sessao *SessaoCliente

	for {
		if sessao == nil {
			fmt.Println("\n--- MENU PASSAGEIRO ---")
			fmt.Println("1. Cadastrar novo passageiro")
			fmt.Println("2. Entrar (Login)")
			fmt.Println("3. Sair")
			fmt.Print("Opcao: ")

			opcao := lerLinha(scannerTeclado)
			switch opcao {
			case "1":
				cadastrar(conn, scannerRede, scannerTeclado)
			case "2":
				sessao = login(conn, scannerRede, scannerTeclado)
			case "3", "sair":
				fmt.Println("[INFO] Aplicacao encerrada.")
				return
			default:
				fmt.Println("[AVISO] Opcao invalida.")
			}
		} else {
			fmt.Printf("\n--- PAINEL DO PASSAGEIRO [%s | Login: %s] ---\n", sessao.Nome, sessao.Usuario)
			fmt.Println("1. Buscar e Reservar Vaga")
			fmt.Println("2. Minhas reservas ativas")
			fmt.Println("3. Cancelar reserva")
			fmt.Println("4. Ver saldo (creditos VJC)")
			fmt.Println("5. Ver extrato (ledger - valor e reputacao)")
			fmt.Println("6. Concluir viagem (liberar pagamento aos motoristas)")
			fmt.Println("7. Avaliar motorista")
			fmt.Println("8. Denunciar motorista")
			fmt.Println("9. Logout")
			fmt.Println("10. Encerrar aplicacao")
			fmt.Print("Opcao: ")

			opcao := lerLinha(scannerTeclado)
			switch opcao {
			case "1":
				buscarEReservar(conn, scannerRede, scannerTeclado, sessao)
			case "2":
				listarMinhasReservas(conn, scannerRede, sessao.Token)
			case "3":
				cancelarReserva(conn, scannerRede, scannerTeclado, sessao.Token)
			case "4":
				verSaldo(conn, scannerRede, sessao.Token)
			case "5":
				verExtrato(conn, scannerRede, sessao.Token)
			case "6":
				concluirViagem(conn, scannerRede, scannerTeclado, sessao)
			case "7":
				avaliarOuDenunciar(conn, scannerRede, scannerTeclado, sessao, protocolo.AcaoAvaliar)
			case "8":
				avaliarOuDenunciar(conn, scannerRede, scannerTeclado, sessao, protocolo.AcaoDenunciar)
			case "9":
				fmt.Printf("[INFO] Logout efetuado para o usuario '%s'.\n", sessao.Usuario)
				sessao = nil
			case "10", "sair":
				fmt.Println("[INFO] Aplicacao encerrada.")
				return
			default:
				fmt.Println("[AVISO] Opcao invalida.")
			}
		}
	}
}

func buscarEReservar(conn net.Conn, scannerRede, scannerTeclado *bufio.Scanner, sessao *SessaoCliente) {
	token := sessao.Token
	cidades := obterCidades(conn, scannerRede)
	if len(cidades) == 0 {
		fmt.Println("[ERRO] Nao foi possivel obter o catalogo de cidades do servidor.")
		return
	}

	fmt.Println("\n--- BUSCA DE VIAGENS ---")
	origem := escolherCidade(scannerTeclado, cidades, "Selecione a ORIGEM")
	destino := escolherCidade(scannerTeclado, cidades, "Selecione o DESTINO")

	fmt.Print("Data da viagem (AAAA-MM-DD): ")
	data := lerLinha(scannerTeclado)

	req := protocolo.Requisicao{
		Acao:    protocolo.AcaoBuscarItinerarios,
		Origem:  origem,
		Destino: destino,
		Data:    data,
	}

	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha ao enviar busca: %v\n", err)
		return
	}

	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta da busca: %v\n", err)
		return
	}

	if resp.Status != protocolo.StatusOK || len(resp.Itinerarios) == 0 {
		fmt.Println("[INFO] Nenhuma viagem disponivel para este trecho e data.")
		return
	}

	fmt.Println("\n--- ITINERARIOS ENCONTRADOS (Ordenados por Menor Preco) ---")
	for i, itin := range resp.Itinerarios {
		tagDestaque := ""
		if i == 0 {
			tagDestaque = " [MELHOR OFERTA - MAIS BARATA]"
		}

		infoHorario := ""
		if itin.HorarioPartida != "" {
			infoHorario = fmt.Sprintf(" | Partida: %s", itin.HorarioPartida)
			if itin.HorarioChegada != "" {
				infoHorario += fmt.Sprintf(" -> Chegada Prevista: %s", itin.HorarioChegada)
			}
		}

		fmt.Printf("\nOpcao [%d]%s - Preco Total: R$ %.2f%s\n", i+1, tagDestaque, itin.PrecoTotal, infoHorario)
		for _, t := range itin.Trechos {
			fmt.Printf("   -> Carona %s: %s -> %s (R$ %.2f)\n", t.CaronaID, t.Origem, t.Destino, t.Preco)
		}
	}

	fmt.Print("\nDigite o numero da opcao desejada para reservar (ou 0 para cancelar): ")
	op, _ := strconv.Atoi(lerLinha(scannerTeclado))

	if op > 0 && op <= len(resp.Itinerarios) {
		escolhido := resp.Itinerarios[op-1]

		reqReserva := protocolo.Requisicao{
			Acao:    protocolo.AcaoReservar,
			Token:   token,
			Trechos: escolhido.Trechos,
		}

		if err := protocolo.EnviarMensagem(conn, reqReserva); err != nil {
			fmt.Printf("[ERRO] Falha no envio da reserva: %v\n", err)
			return
		}

		var respReserva protocolo.Resposta
		if err := protocolo.LerMensagem(scannerRede, &respReserva); err != nil {
			fmt.Printf("[ERRO] Falha na leitura da resposta da reserva: %v\n", err)
			return
		}

		if respReserva.Status != protocolo.StatusOK {
			fmt.Printf("\n[FALHA ATOMICA] %s\n", respReserva.Erro)
			return
		}

		fmt.Printf("\n[SUCESSO] Reserva %s realizada com sucesso! Comprometendo os creditos no ledger do consorcio...\n", respReserva.ReservaID)

		// Segundo passo da reserva atomica: so agora, com o ReservaID real em maos, o passageiro
		// consegue assinar a transacao que retem os creditos equivalentes - ver
		// acaoComprometerCreditos (cmd/servidor) para o motivo de ser uma chamada separada da
		// reserva de vagas acima.
		txComprometimento := ledger.Transacao{
			Tipo:      ledger.TxComprometimento,
			De:        sessao.Identidade.ChavePublicaHex(),
			Para:      []ledger.Destino{{Conta: ledger.ContaRetida(respReserva.ReservaID), Valor: escolhido.PrecoTotal}},
			ReservaID: respReserva.ReservaID,
		}
		if err := txComprometimento.Assinar(sessao.Identidade); err != nil {
			fmt.Printf("[ERRO] Falha ao assinar comprometimento de creditos: %v\n", err)
			return
		}

		reqComprometer := protocolo.Requisicao{
			Acao:            protocolo.AcaoComprometerCreditos,
			Token:           token,
			ReservaID:       respReserva.ReservaID,
			TransacaoLedger: &txComprometimento,
		}
		if err := protocolo.EnviarMensagem(conn, reqComprometer); err != nil {
			fmt.Printf("[ERRO] Falha ao enviar comprometimento de creditos: %v\n", err)
			return
		}
		var respComprometer protocolo.Resposta
		if err := protocolo.LerMensagem(scannerRede, &respComprometer); err != nil {
			fmt.Printf("[ERRO] Falha ao ler resposta do comprometimento: %v\n", err)
			return
		}
		if respComprometer.Status == protocolo.StatusOK {
			fmt.Printf("[SUCESSO] %s\n", respComprometer.Mensagem)
		} else {
			fmt.Printf("[FALHA] %s\n", respComprometer.Erro)
		}
	}
}

func listarMinhasReservas(conn net.Conn, scannerRede *bufio.Scanner, token string) {
	req := protocolo.Requisicao{
		Acao:  protocolo.AcaoListarReservas,
		Token: token,
	}

	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha ao buscar reservas: %v\n", err)
		return
	}

	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta: %v\n", err)
		return
	}

	if resp.Status != protocolo.StatusOK || len(resp.Reservas) == 0 {
		fmt.Println("[INFO] Voce nao possui reservas cadastradas.")
		return
	}

	fmt.Println("\n====================================================")
	fmt.Println("             MINHAS RESERVAS DE VIAGEM")
	fmt.Println("====================================================")

	for _, r := range resp.Reservas {
		fmt.Printf("\n🎫 Reserva ID: %s | Data: %s | Status: [%s] | Total: R$ %.2f\n", r.ReservaID, r.Data, r.Status, r.PrecoTotal)
		fmt.Println("   Trechos reservados:")
		for _, t := range r.Trechos {
			fmt.Printf("      - Carona %s: %s -> %s (R$ %.2f)\n", t.CaronaID, t.Origem, t.Destino, t.Preco)
		}
	}
}

func cancelarReserva(conn net.Conn, scannerRede, scannerTeclado *bufio.Scanner, token string) {
	listarMinhasReservas(conn, scannerRede, token)

	fmt.Print("\nDigite o ID da reserva que deseja cancelar (ex: r-1) ou pressione Enter para voltar: ")
	id := lerLinha(scannerTeclado)
	if id == "" {
		return
	}

	req := protocolo.Requisicao{
		Acao:      protocolo.AcaoCancelarReserva,
		Token:     token,
		ReservaID: id,
	}

	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha ao enviar cancelamento: %v\n", err)
		return
	}

	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta: %v\n", err)
		return
	}

	if resp.Status == protocolo.StatusOK {
		fmt.Printf("\n[SUCESSO] %s\n", resp.Mensagem)
	} else {
		fmt.Printf("\n[ERRO] %s\n", resp.Erro)
	}
}

// verSaldo consulta o saldo corrente (derivado do ledger replicado do consorcio) da propria conta.
func verSaldo(conn net.Conn, scannerRede *bufio.Scanner, token string) {
	req := protocolo.Requisicao{Acao: protocolo.AcaoConsultarSaldo, Token: token}
	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha ao consultar saldo: %v\n", err)
		return
	}
	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta: %v\n", err)
		return
	}
	if resp.Status != protocolo.StatusOK {
		fmt.Printf("[ERRO] %s\n", resp.Erro)
		return
	}
	fmt.Printf("\n[SALDO] Creditos disponiveis (VJC): %.2f\n", resp.Saldo)
}

// verExtrato lista o historico completo (valor + reputacao) da propria conta direto do ledger
// replicado - qualquer nodo do consorcio responderia o mesmo (item 9 - Auditoria).
func verExtrato(conn net.Conn, scannerRede *bufio.Scanner, token string) {
	req := protocolo.Requisicao{Acao: protocolo.AcaoConsultarExtrato, Token: token}
	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha ao consultar extrato: %v\n", err)
		return
	}
	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta: %v\n", err)
		return
	}
	if resp.Status != protocolo.StatusOK {
		fmt.Printf("[ERRO] %s\n", resp.Erro)
		return
	}
	if len(resp.Extrato) == 0 {
		fmt.Println("\n[INFO] Nenhum evento registrado ainda no ledger para esta conta.")
		return
	}
	fmt.Println("\n====================================================")
	fmt.Println("     EXTRATO DO LEDGER (bloco a bloco, com hash)")
	fmt.Println("====================================================")
	for _, b := range resp.Extrato {
		t := b.Transacao
		fmt.Printf("[bloco %d] tipo=%s reserva=%s valor_total=%.2f hash=%s...\n", b.Indice, t.Tipo, t.ReservaID, t.ValorTotal(), b.Hash[:16])
	}
}

// concluirViagem autoriza a liberacao do pagamento aos motoristas de cada trecho da reserva - a
// assinatura e sobre o ReservaID apenas (ver ledger.Transacao.ValidarAssinatura, caso TxLiberacao): o
// servidor calcula o rateio exato entre os motoristas (que podem ser de empresas diferentes).
func concluirViagem(conn net.Conn, scannerRede, scannerTeclado *bufio.Scanner, sessao *SessaoCliente) {
	if sessao.Identidade == nil {
		fmt.Println("[ERRO] Identidade criptografica local indisponivel - nao e possivel confirmar a conclusao.")
		return
	}
	listarMinhasReservas(conn, scannerRede, sessao.Token)
	fmt.Print("\nDigite o ID da reserva cuja viagem foi concluida (ex: r-1): ")
	reservaID := lerLinha(scannerTeclado)
	if reservaID == "" {
		return
	}

	assinatura := sessao.Identidade.Assinar([]byte(reservaID))
	req := protocolo.Requisicao{
		Acao:                protocolo.AcaoConcluirViagem,
		Token:               sessao.Token,
		ReservaID:           reservaID,
		AssinaturaConclusao: hex.EncodeToString(assinatura),
	}
	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha ao enviar confirmacao de conclusao: %v\n", err)
		return
	}
	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta: %v\n", err)
		return
	}
	if resp.Status == protocolo.StatusOK {
		fmt.Printf("[SUCESSO] %s\n", resp.Mensagem)
	} else {
		fmt.Printf("[ERRO] %s\n", resp.Erro)
	}
}

// avaliarOuDenunciar monta e assina uma transacao de reputacao (AVALIACAO ou DENUNCIA) vinculada ao
// login do motorista informado - precisa primeiro resolver a chave publica desse motorista no ledger
// (CONSULTAR_CHAVE_PUBLICA), porque e essa chave que entra no campo assinado ContaAlvo.
func avaliarOuDenunciar(conn net.Conn, scannerRede, scannerTeclado *bufio.Scanner, sessao *SessaoCliente, acao string) {
	if sessao.Identidade == nil {
		fmt.Println("[ERRO] Identidade criptografica local indisponivel.")
		return
	}

	fmt.Print("\nLogin do motorista: ")
	loginAlvo := lerLinha(scannerTeclado)

	reqChave := protocolo.Requisicao{Acao: protocolo.AcaoConsultarChavePublica, Usuario: loginAlvo}
	if err := protocolo.EnviarMensagem(conn, reqChave); err != nil {
		fmt.Printf("[ERRO] Falha ao consultar chave do motorista: %v\n", err)
		return
	}
	var respChave protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &respChave); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta: %v\n", err)
		return
	}
	if respChave.Status != protocolo.StatusOK {
		fmt.Printf("[ERRO] %s\n", respChave.Erro)
		return
	}

	tx := ledger.Transacao{ContaAlvo: respChave.ChavePublica, De: sessao.Identidade.ChavePublicaHex()}

	if acao == protocolo.AcaoAvaliar {
		tx.Tipo = ledger.TxAvaliacao
		fmt.Print("Nota (1 a 5): ")
		nota, _ := strconv.Atoi(lerLinha(scannerTeclado))
		tx.Nota = nota
	} else {
		tx.Tipo = ledger.TxDenuncia
		fmt.Print("Motivo da denuncia: ")
		tx.Motivo = lerLinha(scannerTeclado)
	}

	if err := tx.Assinar(sessao.Identidade); err != nil {
		fmt.Printf("[ERRO] Falha ao assinar: %v\n", err)
		return
	}

	req := protocolo.Requisicao{Acao: acao, Token: sessao.Token, TransacaoLedger: &tx}
	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha ao enviar: %v\n", err)
		return
	}
	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta: %v\n", err)
		return
	}
	if resp.Status == protocolo.StatusOK {
		fmt.Printf("[SUCESSO] %s\n", resp.Mensagem)
	} else {
		fmt.Printf("[ERRO] %s\n", resp.Erro)
	}
}

func escolherCidade(scanner *bufio.Scanner, cidades []string, titulo string) string {
	fmt.Printf("\n--- %s ---\n", titulo)
	for i, c := range cidades {
		fmt.Printf("[%d] %s\n", i+1, c)
	}
	for {
		fmt.Print("Escolha o numero ou digite o nome: ")
		entrada := lerLinha(scanner)
		if idx, err := strconv.Atoi(entrada); err == nil && idx >= 1 && idx <= len(cidades) {
			return cidades[idx-1]
		}
		for _, c := range cidades {
			if strings.EqualFold(c, entrada) {
				return c
			}
		}
		fmt.Println("[AVISO] Cidade invalida. Tente novamente.")
	}
}

func obterCidades(conn net.Conn, scannerRede *bufio.Scanner) []string {
	req := protocolo.Requisicao{Acao: protocolo.AcaoObterCidades}
	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		return nil
	}
	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		return nil
	}
	return resp.Cidades
}

func cadastrar(conn net.Conn, scannerRede *bufio.Scanner, scannerTeclado *bufio.Scanner) {
	fmt.Println("\n--- CADASTRO DE PASSAGEIRO ---")
	fmt.Print("Nome completo: ")
	nome := lerLinha(scannerTeclado)
	fmt.Print("Nome de usuario (login): ")
	usuario := lerLinha(scannerTeclado)
	fmt.Print("Senha: ")
	senha := lerLinha(scannerTeclado)

	// Gera (ou carrega, se ja existir) a identidade criptografica deste login - a chave privada
	// nunca sai deste processo. O registro de identidade no ledger e auto-assinado: prova que quem
	// esta se cadastrando possui mesmo a chave privada correspondente.
	identidade, err := ledger.CarregarOuCriarIdentidade(caminhoChaveCliente(usuario))
	if err != nil {
		fmt.Printf("[ERRO] Falha ao preparar identidade criptografica local: %v\n", err)
		return
	}
	txIdentidade := ledger.Transacao{
		Tipo:          ledger.TxRegistroIdentidade,
		De:            identidade.ChavePublicaHex(),
		LoginCadastro: usuario,
	}
	if err := txIdentidade.Assinar(identidade); err != nil {
		fmt.Printf("[ERRO] Falha ao assinar registro de identidade: %v\n", err)
		return
	}

	req := protocolo.Requisicao{
		Acao:            protocolo.AcaoCadastrar,
		Nome:            nome,
		Usuario:         usuario,
		Senha:           senha,
		Papel:           protocolo.PapelPassageiro,
		TransacaoLedger: &txIdentidade,
	}

	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha no envio da requisicao: %v\n", err)
		return
	}

	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta do servidor: %v\n", err)
		return
	}

	if resp.Status == protocolo.StatusOK {
		fmt.Printf("[SUCESSO] %s\n", resp.Mensagem)
	} else {
		fmt.Printf("[ERRO] %s\n", resp.Erro)
	}
}

func login(conn net.Conn, scannerRede *bufio.Scanner, scannerTeclado *bufio.Scanner) *SessaoCliente {
	fmt.Println("\n--- LOGIN DE PASSAGEIRO ---")
	fmt.Print("Usuario: ")
	usuario := lerLinha(scannerTeclado)
	fmt.Print("Senha: ")
	senha := lerLinha(scannerTeclado)

	req := protocolo.Requisicao{
		Acao:    protocolo.AcaoAutenticar,
		Usuario: usuario,
		Senha:   senha,
	}

	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha no envio das credenciais: %v\n", err)
		return nil
	}

	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta do servidor: %v\n", err)
		return nil
	}

	if resp.Status == protocolo.StatusOK {
		if resp.Papel != protocolo.PapelPassageiro {
			fmt.Printf("[ERRO] Esta conta esta cadastrada como '%s', nao como passageiro. Use o cliente de %s para entrar.\n", resp.Papel, resp.Papel)
			return nil
		}
		fmt.Printf("[SUCESSO] %s\n", resp.Mensagem)

		identidade, err := ledger.CarregarOuCriarIdentidade(caminhoChaveCliente(usuario))
		if err != nil {
			fmt.Printf("[AVISO] Falha ao carregar identidade criptografica local (recursos de ledger ficarao indisponiveis nesta sessao): %v\n", err)
		}

		return &SessaoCliente{
			Token:      resp.Token,
			Usuario:    usuario,
			Nome:       resp.Nome,
			Papel:      resp.Papel,
			Identidade: identidade,
		}
	}

	fmt.Printf("[ERRO] %s\n", resp.Erro)
	return nil
}

// conectarComRetentativas tenta conectar a empresa algumas vezes com espera entre tentativas:
// em um consorcio multi-instancia, o servidor-alvo pode ainda estar executando a recuperacao
// via WAL (ou o container pode ainda estar subindo) no momento em que o cliente inicia.
func conectarComRetentativas(endereco string, tentativas int, espera time.Duration) (net.Conn, error) {
	var ultimoErro error
	for i := 1; i <= tentativas; i++ {
		conn, err := net.Dial("tcp", endereco)
		if err == nil {
			return conn, nil
		}
		ultimoErro = err
		if i < tentativas {
			fmt.Printf("[AVISO] Tentativa %d/%d de conexao falhou (%v). Tentando novamente em %s...\n", i, tentativas, err, espera)
			time.Sleep(espera)
		}
	}
	return nil, ultimoErro
}

func lerLinha(scanner *bufio.Scanner) string {
	if scanner.Scan() {
		return strings.TrimSpace(scanner.Text())
	}
	return ""
}