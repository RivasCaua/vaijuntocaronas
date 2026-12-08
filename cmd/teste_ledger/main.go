// Comando teste_ledger valida, contra processos reais de cmd/servidor (sem mocks), os quatro pontos
// que o barema do Problema 3 pede explicitamente para testar: gasto duplo, pagamento de itinerario
// (inclusive entre motoristas de empresas diferentes), adulteracao de historico e falha de nos
// durante o consenso do ledger distribuido.
package main

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"vaijunto/pkg/ledger"
	"vaijunto/pkg/protocolo"
)

type nodeSpec struct {
	ID        string
	Regiao    string
	PortaTCP  int
	PortaREST int
	WALPath   string
	ChavePath string
	LedgerPath string
}

type nodeProc struct {
	spec    nodeSpec
	cmd     *exec.Cmd
	logFile *os.File
	logPath string
}

var falhas int

func reportar(ok bool, formato string, args ...any) {
	status := "PASS"
	if !ok {
		status = "FALHOU"
		falhas++
	}
	fmt.Printf("[%s] %s\n", status, fmt.Sprintf(formato, args...))
}

// main apenas despacha para executarTeste e repassa o codigo de saida - os.Exit() nunca executa
// "defer"s pendentes, entao TODA a logica real (incluindo os.Exit -> return abaixo) fica em
// executarTeste(), cujo retorno normal de funcao garante que encerrarTodos(nodos)/limpeza() sempre
// rodem antes do processo morrer - sem isso, qualquer saida antecipada deixaria os 3 processos de
// cmd/servidor orfaos, ainda escutando as portas de teste.
func main() {
	os.Exit(executarTeste())
}

func executarTeste() int {
	goBin := flag.String("go-bin", "go", "Caminho do executavel da toolchain Go")
	raizModulo := flag.String("raiz-modulo", ".", "Diretorio raiz do modulo Go (contendo go.mod)")
	dirTrabalho := flag.String("dir-trabalho", "", "Diretorio de trabalho (vazio = temporario descartavel)")
	manterArquivos := flag.Bool("manter-arquivos", false, "Nao remove o diretorio de trabalho ao final")
	portaTCPBase := flag.Int("porta-tcp-base", 18580, "Porta TCP inicial")
	portaRESTBase := flag.Int("porta-rest-base", 19590, "Porta REST inicial")
	flag.Parse()

	fmt.Println("================================================================")
	fmt.Println("   VaiJunto - Validacao do Ledger Distribuido (Problema 3)")
	fmt.Println("   Gasto duplo | Pagamento cross-empresa | Adulteracao | Falha de no")
	fmt.Println("================================================================")

	workDir, limpeza, err := prepararDiretorioTrabalho(*dirTrabalho, *manterArquivos)
	if err != nil {
		fmt.Printf("[ERRO CRITICO] %v\n", err)
		return 1
	}
	defer limpeza()

	binPath := filepath.Join(workDir, "servidor_bin")
	fmt.Println("[SETUP] Compilando o binario real de cmd/servidor...")
	if err := compilarServidor(*goBin, *raizModulo, binPath); err != nil {
		fmt.Printf("[ERRO CRITICO] Falha ao compilar cmd/servidor: %v\n", err)
		return 1
	}

	especificacoes := []nodeSpec{
		{ID: "nodo-salvador", Regiao: "RMS", PortaTCP: *portaTCPBase, PortaREST: *portaRESTBase},
		{ID: "nodo-feira", Regiao: "Portal do Sertão", PortaTCP: *portaTCPBase + 1, PortaREST: *portaRESTBase + 1},
		{ID: "nodo-reconcavo", Regiao: "Recôncavo", PortaTCP: *portaTCPBase + 2, PortaREST: *portaRESTBase + 2},
	}
	for i := range especificacoes {
		especificacoes[i].WALPath = filepath.Join(workDir, especificacoes[i].ID+".wal")
		especificacoes[i].ChavePath = filepath.Join(workDir, especificacoes[i].ID+".nodekey")
		especificacoes[i].LedgerPath = filepath.Join(workDir, especificacoes[i].ID+".ledger")
	}

	fmt.Println("\n[FASE 1] Subindo os 3 nos do consorcio como processos de SO independentes...")
	nodos := make(map[string]*nodeProc)
	for _, spec := range especificacoes {
		np, err := iniciarNodo(binPath, workDir, spec, especificacoes)
		if err != nil {
			fmt.Printf("[ERRO CRITICO] Falha ao iniciar %s: %v\n", spec.ID, err)
			encerrarTodos(nodos)
			return 1
		}
		nodos[spec.ID] = np
	}
	defer encerrarTodos(nodos)

	for _, spec := range especificacoes {
		if err := aguardarSaude(spec.PortaREST, 15*time.Second); err != nil {
			fmt.Printf("[ERRO CRITICO] %s nunca respondeu /health: %v\n", spec.ID, err)
			return 1
		}
	}
	// So prossegue quando o CoordenadorLedger dos 3 nos ja estiver anexado (bootstrap de chaves entre
	// os validadores concluido) - /health sobe assim que o listener REST abre, bem ANTES do bootstrap
	// do ledger terminar, entao esperar so por /health nao e suficiente.
	for _, spec := range especificacoes {
		if err := aguardarLedgerPronto(spec.PortaREST, 20*time.Second); err != nil {
			fmt.Printf("[ERRO CRITICO] ledger de %s nunca ficou pronto: %v\n", spec.ID, err)
			return 1
		}
	}
	fmt.Println("[FASE 1] Topologia completa no ar, bootstrap do ledger concluido nos 3 nos.")

	// --- FASE 2: CADASTRO COM IDENTIDADE CRIPTOGRAFICA + EMISSAO INICIAL ---
	fmt.Println("\n[FASE 2] Cadastro de passageiro e motoristas de empresas diferentes, com identidade propria...")

	passageiro := novoClienteTeste(especificacoes[0]) // conectado a nodo-salvador
	defer passageiro.fechar()
	motoristaA := novoClienteTeste(especificacoes[0]) // motorista da empresa nodo-salvador
	defer motoristaA.fechar()
	motoristaB := novoClienteTeste(especificacoes[1]) // motorista da empresa nodo-feira (PARCEIRA)
	defer motoristaB.fechar()

	if err := passageiro.cadastrarELogar("passageiro_teste", protocolo.PapelPassageiro); err != nil {
		fmt.Printf("[ERRO CRITICO] cadastro do passageiro: %v\n", err)
		return 1
	}
	if err := motoristaA.cadastrarELogar("motorista_a", protocolo.PapelMotorista); err != nil {
		fmt.Printf("[ERRO CRITICO] cadastro do motorista A: %v\n", err)
		return 1
	}
	if err := motoristaB.cadastrarELogar("motorista_b", protocolo.PapelMotorista); err != nil {
		fmt.Printf("[ERRO CRITICO] cadastro do motorista B: %v\n", err)
		return 1
	}

	saldoInicial, err := passageiro.consultarSaldo()
	reportar(err == nil && saldoInicial == 500, "emissao inicial de boas-vindas creditada ao passageiro (esperado 500, obtido %.2f)", saldoInicial)

	// --- FASE 3: PAGAMENTO DE ITINERARIO ENTRE EMPRESAS DIFERENTES ---
	fmt.Println("\n[FASE 3] Publicando caronas em 2 empresas diferentes e reservando um itinerario combinado...")

	caronaA, err := motoristaA.publicarCarona([]string{"Salvador", "Feira de Santana"}, "2026-12-08", "08:00", "10:00", 2, 20.0)
	if err != nil {
		fmt.Printf("[ERRO CRITICO] publicar carona A: %v\n", err)
		return 1
	}
	caronaB, err := motoristaB.publicarCarona([]string{"Feira de Santana", "Santo Antônio de Jesus"}, "2026-12-08", "10:30", "12:00", 2, 30.0)
	if err != nil {
		fmt.Printf("[ERRO CRITICO] publicar carona B: %v\n", err)
		return 1
	}

	trechos := []protocolo.ItemTrecho{
		{CaronaID: caronaA, EmpresaID: "nodo-salvador", Origem: "Salvador", Destino: "Feira de Santana", Preco: 20.0},
		{CaronaID: caronaB, EmpresaID: "nodo-feira", Origem: "Feira de Santana", Destino: "Santo Antônio de Jesus", Preco: 30.0},
	}
	reservaID, err := passageiro.reservar(trechos)
	reportar(err == nil, "reserva atomica cross-empresa confirmada (reserva=%s): %v", reservaID, err)

	if err := passageiro.comprometerCreditos(reservaID, 50.0); err != nil {
		reportar(false, "comprometimento de creditos para %s: %v", reservaID, err)
	} else {
		reportar(true, "creditos comprometidos (retidos) para a reserva %s", reservaID)
	}

	saldoAposComprometer, _ := passageiro.consultarSaldo()
	reportar(saldoAposComprometer == 450, "saldo do passageiro apos comprometimento (esperado 450, obtido %.2f)", saldoAposComprometer)

	if err := passageiro.concluirViagem(reservaID); err != nil {
		reportar(false, "conclusao da viagem/liberacao de pagamento: %v", err)
	} else {
		reportar(true, "viagem concluida - pagamento liberado")
	}

	// Cada motorista tambem recebeu os 500 VJC de emissao inicial no proprio cadastro (FASE 2) - o
	// saldo esperado aqui e esse bonus de boas-vindas MAIS o valor exato do trecho que dirigiu.
	saldoMotoristaA, _ := motoristaA.consultarSaldo()
	saldoMotoristaB, _ := motoristaB.consultarSaldo()
	reportar(saldoMotoristaA == 520, "motorista da empresa nodo-salvador recebeu o valor exato do seu trecho (esperado 500+20=520, obtido %.2f)", saldoMotoristaA)
	reportar(saldoMotoristaB == 530, "motorista de EMPRESA PARCEIRA (nodo-feira) recebeu o valor exato do seu trecho (esperado 500+30=530, obtido %.2f)", saldoMotoristaB)

	// --- FASE 4: GASTO DUPLO SOB CONCORRENCIA REAL ---
	fmt.Println("\n[FASE 4] Tentando gasto duplo real: duas reservas caras disputando o mesmo saldo remanescente, concorrentemente...")

	caronaCara1, _ := motoristaA.publicarCarona([]string{"Salvador", "Feira de Santana"}, "2026-12-09", "09:00", "11:00", 2, 300.0)

	var wg sync.WaitGroup
	resultados := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		idx := i
		go func() {
			defer wg.Done()
			cliente := novoClienteTeste(especificacoes[0])
			defer cliente.fechar()
			// Reutiliza a MESMA identidade/sessao do passageiro original disputando o proprio saldo -
			// faz login de novo (sessoes sao independentes por conexao TCP).
			if err := cliente.logarComIdentidade("passageiro_teste", passageiro.identidade); err != nil {
				resultados[idx] = fmt.Errorf("login: %w", err)
				return
			}
			trechos := []protocolo.ItemTrecho{{CaronaID: caronaCara1, EmpresaID: "nodo-salvador", Origem: "Salvador", Destino: "Feira de Santana", Preco: 300.0}}
			rid, err := cliente.reservar(trechos)
			if err != nil {
				resultados[idx] = fmt.Errorf("reserva de vaga: %w", err)
				return
			}
			resultados[idx] = cliente.comprometerCreditos(rid, 300.0)
		}()
	}
	wg.Wait()

	sucessos := 0
	for _, r := range resultados {
		if r == nil {
			sucessos++
		}
	}
	reportar(sucessos == 1, "exatamente 1 das 2 tentativas concorrentes de gastar o mesmo saldo (450) em 300 cada deveria vencer - resultado: %d sucesso(s) [%v, %v]", sucessos, resultados[0], resultados[1])

	saldoFinalPassageiro, _ := passageiro.consultarSaldo()
	reportar(saldoFinalPassageiro == 150, "saldo final do passageiro apos o gasto duplo resolvido (esperado 150 = 450-300, obtido %.2f)", saldoFinalPassageiro)

	// --- FASE 5: FALHA DE NO DURANTE O CONSENSO (TOLERANCIA DE QUORUM) ---
	fmt.Println("\n[FASE 5] Derrubando nodo-reconcavo (SIGKILL) e confirmando que a rede segue operando com quorum 2 de 3...")
	alvo := nodos["nodo-reconcavo"]
	_ = alvo.cmd.Process.Kill()
	_, _ = alvo.cmd.Process.Wait()
	time.Sleep(500 * time.Millisecond)

	txAposQueda := ledger.Transacao{Tipo: ledger.TxAvaliacao, De: motoristaA.identidade.ChavePublicaHex(), ContaAlvo: passageiro.identidade.ChavePublicaHex(), Nota: 5}
	_ = txAposQueda.Assinar(motoristaA.identidade)
	err = motoristaA.enviarTransacaoLedger(protocolo.AcaoAvaliar, &txAposQueda)
	reportar(err == nil, "nova transacao aceita pela rede mesmo com 1 de 3 validadores fora do ar (quorum 2/3 mantido): %v", err)

	// --- FASE 6: ADULTERACAO DE HISTORICO E AUTO-RECUPERACAO ---
	fmt.Println("\n[FASE 6] Adulterando o arquivo .ledger de um no parado e verificando deteccao + auto-resincronizacao...")
	especSalvador := especificacoes[0]

	// Para adulterar com seguranca, derruba o no, edita o arquivo em disco e reinicia - exatamente o
	// cenario que o tutor pode pedir ao vivo na arguicao.
	npSalvador := nodos["nodo-salvador"]
	_ = npSalvador.cmd.Process.Kill()
	_, _ = npSalvador.cmd.Process.Wait()
	time.Sleep(300 * time.Millisecond)

	if err := adulterarBlocoDeEmissao(especSalvador.LedgerPath); err != nil {
		reportar(false, "falha ao adulterar arquivo do ledger para o teste: %v", err)
	}

	novoProc, err := iniciarNodo(binPath, workDir, especSalvador, especificacoes)
	if err != nil {
		fmt.Printf("[ERRO CRITICO] falha ao reiniciar nodo-salvador: %v\n", err)
		return 1
	}
	nodos["nodo-salvador"] = novoProc
	if err := aguardarSaude(especSalvador.PortaREST, 10*time.Second); err != nil {
		fmt.Printf("[ERRO CRITICO] nodo-salvador nao voltou ao ar: %v\n", err)
		return 1
	}

	// Logo apos subir, o nodo detecta a adulteracao no boot e tenta resincronizar automaticamente -
	// espera o bootstrap do ledger terminar (nodo-reconcavo esta morto desde a FASE 5, entao o
	// bootstrap gasta alguns segundos tentando e desistindo da chave dele antes de seguir em frente
	// com os validadores restantes) antes de consultar o status final de integridade.
	if err := aguardarLedgerPronto(especSalvador.PortaREST, 20*time.Second); err != nil {
		fmt.Printf("[ERRO CRITICO] ledger de nodo-salvador nao ficou pronto apos reinicio: %v\n", err)
		return 1
	}
	integridade, err := consultarIntegridade(especSalvador.PortaREST)
	reportar(err == nil && integridade.Integro, "nodo-salvador se autocurou apos a adulteracao (resincronizou com um parceiro saudavel) sem intervencao manual - integro=%v", integridade.Integro)

	fmt.Println("\n================================================================")
	if falhas == 0 {
		fmt.Println("VEREDITO GERAL: ✅ TODOS OS CENARIOS DO BAREMA (item 10) PASSARAM")
	} else {
		fmt.Printf("VEREDITO GERAL: ❌ %d CENARIO(S) FALHARAM\n", falhas)
	}
	fmt.Println("================================================================")

	if falhas > 0 {
		return 1
	}
	return 0
}

// adulterarBlocoDeEmissao localiza a PRIMEIRA linha do arquivo que contem um bloco de EMISSAO e
// reescreve o valor monetario, SEM recalcular nenhum hash - exatamente o que um atacante apressado
// (ou o tutor, ao vivo) faria. Nao assume que o bloco adulterado e necessariamente o indice 1: a
// ordem real depende de qual transacao cada nodo proporcionou primeiro.
func adulterarBlocoDeEmissao(caminho string) error {
	dados, err := os.ReadFile(caminho)
	if err != nil {
		return err
	}
	linhas := strings.Split(strings.TrimRight(string(dados), "\n"), "\n")
	for i, linha := range linhas {
		adulterada := strings.Replace(linha, `"valor":500`, `"valor":999999`, 1)
		if adulterada != linha {
			linhas[i] = adulterada
			return os.WriteFile(caminho, []byte(strings.Join(linhas, "\n")+"\n"), 0644)
		}
	}
	return fmt.Errorf("nenhum bloco de emissao (valor:500) encontrado no arquivo - nada para adulterar")
}

// aguardarLedgerPronto espera ate que /api/v1/ledger/integridade responda 200 (em vez de 501) - ou
// seja, ate o CoordenadorLedger deste nodo ja estar anexado via DefinirCoordenadorLedger, o que so
// acontece depois do bootstrap de descoberta de chaves dos validadores parceiros terminar.
func aguardarLedgerPronto(portaREST int, timeout time.Duration) error {
	cliente := &http.Client{Timeout: 1 * time.Second}
	limite := time.Now().Add(timeout)
	url := fmt.Sprintf("http://127.0.0.1:%d/api/v1/ledger/integridade", portaREST)
	var ultimoStatus int
	for time.Now().Before(limite) {
		resp, err := cliente.Get(url)
		if err == nil {
			ultimoStatus = resp.StatusCode
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("timeout aguardando ledger pronto (ultimo status HTTP: %d)", ultimoStatus)
}

func consultarIntegridade(portaREST int) (*integridadeResp, error) {
	url := fmt.Sprintf("http://127.0.0.1:%d/api/v1/ledger/integridade", portaREST)
	resp, err := http.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var r integridadeResp
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, err
	}
	return &r, nil
}

type integridadeResp struct {
	Integro bool `json:"integro"`
}

// --- INFRAESTRUTURA DE PROCESSOS (mesma receita de cmd/teste_falhas) ---

func prepararDiretorioTrabalho(caminho string, manter bool) (string, func(), error) {
	if strings.TrimSpace(caminho) != "" {
		if err := os.MkdirAll(caminho, 0755); err != nil {
			return "", nil, err
		}
		return caminho, func() {}, nil
	}
	dir, err := os.MkdirTemp("", "vaijunto-teste-ledger-*")
	if err != nil {
		return "", nil, err
	}
	return dir, func() {
		if manter {
			fmt.Printf("\n[LIMPEZA] -manter-arquivos ativo: diretorio preservado em %s\n", dir)
			return
		}
		_ = os.RemoveAll(dir)
	}, nil
}

func compilarServidor(goBin, raizModulo, binPath string) error {
	cmd := exec.Command(goBin, "build", "-o", binPath, "./cmd/servidor")
	cmd.Dir = raizModulo
	saida, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w\n%s", err, string(saida))
	}
	return nil
}

func iniciarNodo(binPath, workDir string, spec nodeSpec, todas []nodeSpec) (*nodeProc, error) {
	var membros []string
	for _, outra := range todas {
		if outra.ID == spec.ID {
			continue
		}
		membros = append(membros, fmt.Sprintf("%s@127.0.0.1:%d", outra.ID, outra.PortaREST))
	}

	args := []string{
		"-empresa-id=" + spec.ID,
		"-regiao=" + spec.Regiao,
		"-endereco=127.0.0.1",
		fmt.Sprintf("-porta=%d", spec.PortaTCP),
		fmt.Sprintf("-porta-rest=%d", spec.PortaREST),
		"-wal=" + spec.WALPath,
		"-chave-nodo=" + spec.ChavePath,
		"-ledger=" + spec.LedgerPath,
		"-membros=" + strings.Join(membros, ","),
	}

	logPath := filepath.Join(workDir, spec.ID+".log")
	logFile, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}

	cmd := exec.Command(binPath, args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile

	if err := cmd.Start(); err != nil {
		logFile.Close()
		return nil, err
	}

	return &nodeProc{spec: spec, cmd: cmd, logFile: logFile, logPath: logPath}, nil
}

func encerrarTodos(nodos map[string]*nodeProc) {
	for _, np := range nodos {
		if np.cmd.Process != nil {
			_ = np.cmd.Process.Kill()
			_, _ = np.cmd.Process.Wait()
		}
		if np.logFile != nil {
			np.logFile.Close()
		}
	}
}

func aguardarSaude(portaREST int, timeout time.Duration) error {
	cliente := &http.Client{Timeout: 500 * time.Millisecond}
	limite := time.Now().Add(timeout)
	url := fmt.Sprintf("http://127.0.0.1:%d/health", portaREST)
	var ultimoErro error
	for time.Now().Before(limite) {
		resp, err := cliente.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		} else {
			ultimoErro = err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timeout: %v", ultimoErro)
}

// --- CLIENTE TCP DE TESTE (reutiliza o protocolo real, pkg/protocolo) ---

type clienteTeste struct {
	spec       nodeSpec
	conn       net.Conn
	scanner    *bufio.Scanner
	token      string
	identidade *ledger.Identidade
}

func novoClienteTeste(spec nodeSpec) *clienteTeste {
	var conn net.Conn
	var err error
	for i := 0; i < 10; i++ {
		conn, err = net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", spec.PortaTCP))
		if err == nil {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	return &clienteTeste{spec: spec, conn: conn, scanner: protocolo.CriarScanner(conn)}
}

func (c *clienteTeste) fechar() {
	if c.conn != nil {
		c.conn.Close()
	}
}

func (c *clienteTeste) enviarRecv(req protocolo.Requisicao) (protocolo.Resposta, error) {
	var resp protocolo.Resposta
	if err := protocolo.EnviarMensagem(c.conn, req); err != nil {
		return resp, err
	}
	if err := protocolo.LerMensagem(c.scanner, &resp); err != nil {
		return resp, err
	}
	if resp.Status != protocolo.StatusOK {
		return resp, fmt.Errorf("%s recusado: %s", req.Acao, resp.Erro)
	}
	return resp, nil
}

func (c *clienteTeste) cadastrarELogar(login, papel string) error {
	id, err := ledger.GerarIdentidade()
	if err != nil {
		return err
	}
	c.identidade = id

	tx := ledger.Transacao{Tipo: ledger.TxRegistroIdentidade, De: id.ChavePublicaHex(), LoginCadastro: login}
	if err := tx.Assinar(id); err != nil {
		return err
	}

	_, err = c.enviarRecv(protocolo.Requisicao{
		Acao: protocolo.AcaoCadastrar, Usuario: login, Senha: "senha123", Nome: login, Papel: papel,
		TransacaoLedger: &tx,
	})
	if err != nil {
		return err
	}

	resp, err := c.enviarRecv(protocolo.Requisicao{Acao: protocolo.AcaoAutenticar, Usuario: login, Senha: "senha123"})
	if err != nil {
		return err
	}
	c.token = resp.Token

	// Da um tempo para a transacao de REGISTRO_IDENTIDADE + EMISSAO (propostas de forma assincrona
	// pelo servidor apos o cadastro TCP responder) atingirem quorum antes do proximo passo do teste.
	time.Sleep(400 * time.Millisecond)
	return nil
}

func (c *clienteTeste) logarComIdentidade(login string, id *ledger.Identidade) error {
	c.identidade = id
	resp, err := c.enviarRecv(protocolo.Requisicao{Acao: protocolo.AcaoAutenticar, Usuario: login, Senha: "senha123"})
	if err != nil {
		return err
	}
	c.token = resp.Token
	return nil
}

func (c *clienteTeste) publicarCarona(rota []string, data, horario, horarioChegada string, assentos int, preco float64) (string, error) {
	resp, err := c.enviarRecv(protocolo.Requisicao{
		Acao: protocolo.AcaoPublicarCarona, Token: c.token, Rota: rota, Data: data,
		Horario: horario, HorarioChegada: horarioChegada, Assentos: assentos, PrecoPorTrecho: preco,
	})
	if err != nil {
		return "", err
	}
	return resp.CaronaID, nil
}

func (c *clienteTeste) reservar(trechos []protocolo.ItemTrecho) (string, error) {
	resp, err := c.enviarRecv(protocolo.Requisicao{Acao: protocolo.AcaoReservar, Token: c.token, Trechos: trechos})
	if err != nil {
		return "", err
	}
	return resp.ReservaID, nil
}

func (c *clienteTeste) comprometerCreditos(reservaID string, valor float64) error {
	tx := ledger.Transacao{
		Tipo: ledger.TxComprometimento, De: c.identidade.ChavePublicaHex(),
		Para: []ledger.Destino{{Conta: ledger.ContaRetida(reservaID), Valor: valor}}, ReservaID: reservaID,
	}
	if err := tx.Assinar(c.identidade); err != nil {
		return err
	}
	_, err := c.enviarRecv(protocolo.Requisicao{Acao: protocolo.AcaoComprometerCreditos, Token: c.token, ReservaID: reservaID, TransacaoLedger: &tx})
	return err
}

func (c *clienteTeste) concluirViagem(reservaID string) error {
	assinatura := c.identidade.Assinar([]byte(reservaID))
	_, err := c.enviarRecv(protocolo.Requisicao{Acao: protocolo.AcaoConcluirViagem, Token: c.token, ReservaID: reservaID, AssinaturaConclusao: hex.EncodeToString(assinatura)})
	return err
}

func (c *clienteTeste) consultarSaldo() (float64, error) {
	resp, err := c.enviarRecv(protocolo.Requisicao{Acao: protocolo.AcaoConsultarSaldo, Token: c.token})
	if err != nil {
		return 0, err
	}
	return resp.Saldo, nil
}

func (c *clienteTeste) enviarTransacaoLedger(acao string, tx *ledger.Transacao) error {
	_, err := c.enviarRecv(protocolo.Requisicao{Acao: acao, Token: c.token, TransacaoLedger: tx})
	return err
}
