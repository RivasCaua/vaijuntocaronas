package main

import (
	"bufio"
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
// a chave fica SEMPRE no computador do proprio motorista, nunca trafega para o servidor nem para
// nenhuma outra empresa (item 8 do barema - Identidade e Assinatura).
func caminhoChaveCliente(login string) string {
	return fmt.Sprintf("dados_cliente/motorista_%s.key", login)
}

func main() {
	enderecoServidor := flag.String("servidor", "localhost:8080", "Endereco (IP:Porta) da empresa do consorcio a conectar, ex: nodo-salvador:8080")
	flag.Parse()

	fmt.Println("================================================================")
	fmt.Println("VaiJunto - Modulo Motorista (Consorcio Multi-Empresa)")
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
			fmt.Println("\n--- MENU MOTORISTA ---")
			fmt.Println("1. Cadastrar novo motorista")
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
			fmt.Printf("\n--- PAINEL DO MOTORISTA [%s | Login: %s] ---\n", sessao.Nome, sessao.Usuario)
			fmt.Println("1. Publicar carona (Estilo Uber: Inicio -> Fim -> Paradas)")
			fmt.Println("2. Minhas caronas publicadas")
			fmt.Println("3. Cancelar carona")
			fmt.Println("4. Ver saldo (creditos VJC)")
			fmt.Println("5. Ver extrato (ledger - valor e reputacao)")
			fmt.Println("6. Avaliar passageiro")
			fmt.Println("7. Denunciar passageiro")
			fmt.Println("8. Logout")
			fmt.Println("9. Encerrar aplicacao")
			fmt.Print("Opcao: ")

			opcao := lerLinha(scannerTeclado)
			switch opcao {
			case "1":
				publicarCarona(conn, scannerRede, scannerTeclado, sessao.Token)
			case "2":
				listarMinhasCaronas(conn, scannerRede, sessao.Token)
			case "3":
				cancelarCarona(conn, scannerRede, scannerTeclado, sessao.Token)
			case "4":
				verSaldo(conn, scannerRede, sessao.Token)
			case "5":
				verExtrato(conn, scannerRede, sessao.Token)
			case "6":
				avaliarOuDenunciar(conn, scannerRede, scannerTeclado, sessao, protocolo.AcaoAvaliar)
			case "7":
				avaliarOuDenunciar(conn, scannerRede, scannerTeclado, sessao, protocolo.AcaoDenunciar)
			case "8":
				fmt.Printf("[INFO] Logout efetuado para o usuario '%s'.\n", sessao.Usuario)
				sessao = nil
			case "9", "sair":
				fmt.Println("[INFO] Aplicacao encerrada.")
				return
			default:
				fmt.Println("[AVISO] Opcao invalida.")
			}
		}
	}
}

func publicarCarona(conn net.Conn, scannerRede, scannerTeclado *bufio.Scanner, token string) {
	cidades := obterCidades(conn, scannerRede)
	if len(cidades) == 0 {
		fmt.Println("[ERRO] Nao foi possivel obter o catalogo de cidades do servidor.")
		return
	}

	fmt.Println("\n====================================================")
	fmt.Println("   PUBLICAR CARONA (Estilo Uber / Passo a Passo)")
	fmt.Println("====================================================")

	origem := escolherCidade(scannerTeclado, cidades, "Ponto de INICIO (Origem)")
	destino := escolherCidade(scannerTeclado, cidades, "Ponto FIM (Destino Final)")
	for destino == origem {
		fmt.Println("[AVISO] O destino nao pode ser igual a origem!")
		destino = escolherCidade(scannerTeclado, cidades, "Ponto FIM (Destino Final)")
	}

	rota := []string{origem}

	fmt.Printf("\nDeseja adicionar paradas intermediarias entre %s e %s? (s/n): ", origem, destino)
	if resp := lerLinha(scannerTeclado); strings.ToLower(resp) == "s" || strings.ToLower(resp) == "sim" {
		fmt.Print("Quantas paradas intermediarias deseja adicionar? ")
		qtd, _ := strconv.Atoi(lerLinha(scannerTeclado))

		for i := 1; i <= qtd; i++ {
			prompt := fmt.Sprintf("Escolha a Parada Intermediaria #%d", i)
			parada := escolherCidade(scannerTeclado, cidades, prompt)
			rota = append(rota, parada)
		}
	}

	rota = append(rota, destino)

	fmt.Printf("\n--> Rota configurada: %v\n", rota)

	fmt.Print("Data da viagem (AAAA-MM-DD): ")
	data := lerLinha(scannerTeclado)

	fmt.Print("Horario de partida (HH:MM): ")
	horario := lerLinha(scannerTeclado)

	fmt.Print("Horario previsto de chegada (HH:MM): ")
	horarioChegada := lerLinha(scannerTeclado)

	fmt.Print("Quantidade de assentos livres: ")
	assentos, _ := strconv.Atoi(lerLinha(scannerTeclado))

	fmt.Print("Preco por trecho (R$): ")
	preco, _ := strconv.ParseFloat(lerLinha(scannerTeclado), 64)

	req := protocolo.Requisicao{
		Acao:           protocolo.AcaoPublicarCarona,
		Token:          token,
		Rota:           rota,
		Data:           data,
		Horario:        horario,
		HorarioChegada: horarioChegada,
		Assentos:       assentos,
		PrecoPorTrecho: preco,
	}

	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha ao enviar requisicao: %v\n", err)
		return
	}

	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta do servidor: %v\n", err)
		return
	}

	if resp.Status == protocolo.StatusOK {
		fmt.Printf("\n[SUCESSO] %s (ID: %s)\n", resp.Mensagem, resp.CaronaID)
	} else {
		fmt.Printf("\n[ERRO] %s\n", resp.Erro)
	}
}

func listarMinhasCaronas(conn net.Conn, scannerRede *bufio.Scanner, token string) {
	req := protocolo.Requisicao{
		Acao:  protocolo.AcaoListarCaronas,
		Token: token,
	}

	if err := protocolo.EnviarMensagem(conn, req); err != nil {
		fmt.Printf("[ERRO] Falha ao buscar caronas: %v\n", err)
		return
	}

	var resp protocolo.Resposta
	if err := protocolo.LerMensagem(scannerRede, &resp); err != nil {
		fmt.Printf("[ERRO] Falha ao ler resposta: %v\n", err)
		return
	}

	if resp.Status != protocolo.StatusOK || len(resp.Caronas) == 0 {
		fmt.Println("[INFO] Voce nao possui caronas ativas publicadas.")
		return
	}

	fmt.Println("\n====================================================")
	fmt.Println("           MINHAS CARONAS PUBLICADAS")
	fmt.Println("====================================================")

	for _, c := range resp.Caronas {
		fmt.Printf("\n🚘 Carona ID: %s | Data: %s | Horario: %s -> %s\n", c.CaronaID, c.Data, c.Horario, c.HorarioChegada)
		fmt.Printf("   Rota: %v | Capacidade: %d assentos | Preco/Trecho: R$ %.2f\n", c.Rota, c.Assentos, c.PrecoPorTrecho)
		fmt.Println("   Ocupacao por trecho:")
		for _, t := range c.Trechos {
			passStr := "nenhum passageiro"
			if len(t.Passageiros) > 0 {
				passStr = strings.Join(t.Passageiros, ", ")
			}
			fmt.Printf("      - Sub-trecho [%s]: %d vagas livres | Passageiros: %s\n", t.Trecho, t.VagasLivres, passStr)
		}
	}
}

func cancelarCarona(conn net.Conn, scannerRede, scannerTeclado *bufio.Scanner, token string) {
	listarMinhasCaronas(conn, scannerRede, token)

	fmt.Print("\nDigite o ID da carona que deseja cancelar (ex: c-1) ou pressione Enter para voltar: ")
	id := lerLinha(scannerTeclado)
	if id == "" {
		return
	}

	req := protocolo.Requisicao{
		Acao:     protocolo.AcaoCancelarCarona,
		Token:    token,
		CaronaID: id,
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

// avaliarOuDenunciar monta e assina uma transacao de reputacao (AVALIACAO ou DENUNCIA) vinculada ao
// login do passageiro informado - precisa primeiro resolver a chave publica desse passageiro no
// ledger (CONSULTAR_CHAVE_PUBLICA), porque e essa chave que entra no campo assinado ContaAlvo.
func avaliarOuDenunciar(conn net.Conn, scannerRede, scannerTeclado *bufio.Scanner, sessao *SessaoCliente, acao string) {
	if sessao.Identidade == nil {
		fmt.Println("[ERRO] Identidade criptografica local indisponivel.")
		return
	}

	fmt.Print("\nLogin do passageiro: ")
	loginAlvo := lerLinha(scannerTeclado)

	reqChave := protocolo.Requisicao{Acao: protocolo.AcaoConsultarChavePublica, Usuario: loginAlvo}
	if err := protocolo.EnviarMensagem(conn, reqChave); err != nil {
		fmt.Printf("[ERRO] Falha ao consultar chave do passageiro: %v\n", err)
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
	fmt.Println("\n--- CADASTRO DE MOTORISTA ---")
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
		Papel:           protocolo.PapelMotorista,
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
	fmt.Println("\n--- LOGIN DE MOTORISTA ---")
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
		if resp.Papel != protocolo.PapelMotorista {
			fmt.Printf("[ERRO] Esta conta esta cadastrada como '%s', nao como motorista. Use o cliente de %s para entrar.\n", resp.Papel, resp.Papel)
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