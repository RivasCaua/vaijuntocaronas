package ledger

import (
	"bufio"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Timestamp e o relogio logico de Lamport usado para desempate de precedencia entre propostas
// concorrentes de bloco - mesmo papel e mesma semantica de pkg/consorcio.Timestamp, redeclarado aqui
// para manter pkg/ledger livre de dependencia do pacote pkg/consorcio (evita import ciclico, já que
// pkg/consorcio passa a importar pkg/ledger para expor os endpoints REST).
type Timestamp struct {
	Tempo  uint64
	NodoID string
}

// MenorQue implementa a ordem total de Lamport: menor "Tempo" vence; empate e desempatado pelo NodoID
// em ordem lexicografica - identico ao criterio ja usado em pkg/protocolo.Timestamp.Comparar.
func (t Timestamp) MenorQue(outro Timestamp) bool {
	if t.Tempo != outro.Tempo {
		return t.Tempo < outro.Tempo
	}
	return t.NodoID < outro.NodoID
}

// comprometimento rastreia uma retencao de creditos ativa vinculada a uma reserva (item 5 do barema).
type comprometimento struct {
	ReservaID string
	Valor     float64
	Liberado  bool
}

// slotAltura guarda, por altura da cadeia, a proposta de bloco atualmente "reservada" para aquele
// indice - o mesmo papel que um Hold (pkg/estado/hold.go) desempenha para uma vaga de carona, so que
// aqui o recurso disputado e a PROXIMA altura da cadeia em vez de um assento. TTL + precedencia de
// Lamport resolvem disputa concorrente exatamente como ja acontece no 2PC de reservas.
type slotAltura struct {
	HashBloco        string
	TimestampLamport Timestamp
	ProponenteID     string
	Finalizado       bool
	ExpiraEm         time.Time
}

// Ledger mantem a cadeia replicada de blocos de um nodo validador: o arquivo append-only em disco
// (uma linha JSON por bloco, no mesmo espirito do WAL do consorcio), a cadeia em memoria e o estado
// derivado (saldos, comprometimentos, identidades registradas) obtido fazendo replay de cada bloco em
// ordem - nunca guardado "a parte" sem poder ser reconstruido do zero a partir do arquivo.
type Ledger struct {
	mu sync.Mutex

	nodoLocalID    string
	caminhoArquivo string
	arquivo        *os.File

	cadeia []*Bloco

	validadores map[string]ed25519.PublicKey // nodo_id -> chave publica do validador
	quorum      int

	// Estado derivado (reconstruido por replay a partir da cadeia - nunca a fonte de verdade)
	saldos           map[string]float64
	comprometimentos map[string]*comprometimento // reservaID -> comprometimento
	identidadePorLogin map[string]string         // "empresa/login" -> chave publica hex
	loginPorIdentidade map[string]string         // chave publica hex -> "empresa/login"
	emissaoRealizada  map[string]bool            // chave publica hex -> ja recebeu emissao de boas-vindas

	slotsPendentes map[uint64]*slotAltura

	integro bool // false quando a verificacao de integridade da cadeia local falhou no boot
}

// ConfigLedger agrupa os parametros de inicializacao de um Ledger.
type ConfigLedger struct {
	NodoLocalID    string
	CaminhoArquivo string
	Validadores    map[string]ed25519.PublicKey // conjunto fixo e conhecido de nodos validadores do consorcio
	Quorum         int                          // minimo de assinaturas distintas para um bloco finalizar (maioria simples recomendada)
}

// NovoLedger abre (ou cria) o arquivo local do ledger, le toda a cadeia existente, verifica a
// integridade do encadeamento de hashes e de assinaturas de quorum bloco a bloco, e reconstroi o
// estado derivado (saldos, comprometimentos, identidades) por replay em ordem - nunca a partir de um
// snapshot separado. Se a verificacao de integridade falhar em algum indice (adulteracao local), a
// cadeia em memoria e truncada ANTES do bloco suspeito e o Ledger fica marcado como nao-integro
// (ver EstaIntegro/Resincronizar) - o nodo continua operando (pode propor/votar normalmente a partir
// do ultimo bloco confiavel), mas registra o problema de forma bem visivel em vez de confiar
// silenciosamente num arquivo que pode ter sido adulterado.
func NovoLedger(cfg ConfigLedger) (*Ledger, error) {
	if strings.TrimSpace(cfg.CaminhoArquivo) == "" {
		return nil, errors.New("caminho do arquivo do ledger nao pode ser vazio")
	}
	if cfg.Quorum <= 0 {
		return nil, errors.New("quorum deve ser maior que zero")
	}

	dir := filepath.Dir(cfg.CaminhoArquivo)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("falha ao criar diretorio para o ledger (%s): %w", dir, err)
		}
	}

	arquivo, err := os.OpenFile(cfg.CaminhoArquivo, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("falha ao abrir arquivo do ledger (%s): %w", cfg.CaminhoArquivo, err)
	}

	l := &Ledger{
		nodoLocalID:        cfg.NodoLocalID,
		caminhoArquivo:     cfg.CaminhoArquivo,
		arquivo:            arquivo,
		validadores:        cfg.Validadores,
		quorum:             cfg.Quorum,
		saldos:             make(map[string]float64),
		comprometimentos:   make(map[string]*comprometimento),
		identidadePorLogin: make(map[string]string),
		loginPorIdentidade: make(map[string]string),
		emissaoRealizada:   make(map[string]bool),
		slotsPendentes:     make(map[uint64]*slotAltura),
		integro:            true,
	}

	blocosEmDisco, err := l.lerTodosBlocos()
	if err != nil {
		arquivo.Close()
		return nil, fmt.Errorf("falha de I/O ao ler ledger existente: %w", err)
	}

	l.carregarCadeiaValidandoIntegridade(blocosEmDisco)

	return l, nil
}

// carregarCadeiaValidandoIntegridade reconstroi l.cadeia e o estado derivado a partir dos blocos lidos
// do disco, parando no primeiro bloco que falhar a verificacao de hash/encadeamento/quorum - tudo a
// partir dali (inclusive) e tratado como nao confiavel e descartado da cadeia em memoria, mesmo que
// ainda exista fisicamente no arquivo (o arquivo so e reescrito quando uma Resincronizacao bem-sucedida
// acontece - ver Resincronizar).
func (l *Ledger) carregarCadeiaValidandoIntegridade(blocos []*Bloco) {
	hashAnterior := HashGenese
	for i, b := range blocos {
		if err := l.verificarBlocoIndependente(b, uint64(i+1), hashAnterior); err != nil {
			log.Printf("[LEDGER][CRITICO] integridade comprometida a partir do bloco %d em '%s': %v - cadeia local truncada ali, nodo marcado como NAO-INTEGRO ate resincronizar com um parceiro saudavel", b.Indice, l.caminhoArquivo, err)
			l.integro = false
			return
		}
		l.aplicarEfeitoBloco(b)
		l.cadeia = append(l.cadeia, b)
		hashAnterior = b.Hash
	}
}

// verificarBlocoIndependente confere, sem depender do estado em memoria do Ledger alem do que foi
// passado explicitamente, que um bloco e auto-consistente: indice sequencial correto, hash do bloco
// bate com seu conteudo, encadeamento com o hash anterior esperado, e pelo menos "quorum" assinaturas
// validas de validadores DISTINTOS e conhecidos sobre esse hash.
func (l *Ledger) verificarBlocoIndependente(b *Bloco, indiceEsperado uint64, hashAnteriorEsperado string) error {
	if b.Indice != indiceEsperado {
		return fmt.Errorf("indice inesperado: esperava %d, encontrado %d", indiceEsperado, b.Indice)
	}
	if b.HashAnterior != hashAnteriorEsperado {
		return fmt.Errorf("encadeamento quebrado: hash_anterior '%s' nao bate com o hash do bloco %d ('%s')", b.HashAnterior, indiceEsperado-1, hashAnteriorEsperado)
	}
	if err := b.VerificarHash(); err != nil {
		return err
	}
	if err := b.Transacao.ValidarAssinatura(); err != nil {
		return fmt.Errorf("transacao do bloco %d com assinatura invalida: %w", b.Indice, err)
	}
	if err := l.contarAssinaturasValidas(b); err != nil {
		return err
	}
	return nil
}

// contarAssinaturasValidas confere que o bloco tem ao menos "quorum" assinaturas Ed25519 validas de
// validadores DISTINTOS e conhecidos sobre o seu proprio hash - sem isso, qualquer bloco "finalizado"
// seria apenas a palavra de um unico nodo, nao uma decisao replicada.
func (l *Ledger) contarAssinaturasValidas(b *Bloco) error {
	validas := 0
	for nodoID, assinaturaHex := range b.Assinaturas {
		chavePublica, ok := l.validadores[nodoID]
		if !ok {
			continue // assinatura de um nodo desconhecido nao conta para o quorum
		}
		assinatura, err := hex.DecodeString(assinaturaHex)
		if err != nil || len(assinatura) != ed25519.SignatureSize {
			continue
		}
		if ed25519.Verify(chavePublica, []byte(b.Hash), assinatura) {
			validas++
		}
	}
	if validas < l.quorum {
		return fmt.Errorf("bloco %d tem apenas %d assinatura(s) valida(s) de validador conhecido, quorum exige %d", b.Indice, validas, l.quorum)
	}
	return nil
}

// aplicarEfeitoBloco muta o estado derivado (saldos, comprometimentos, identidades) de acordo com o
// tipo da transacao do bloco. Assume que o bloco ja foi integralmente validado antes desta chamada -
// esta funcao NUNCA recusa um bloco, apenas aplica seu efeito (a validacao acontece em
// ValidarTransacaoContraEstado, chamada antes, tanto ao votar quanto ao finalizar).
func (l *Ledger) aplicarEfeitoBloco(b *Bloco) {
	t := b.Transacao
	switch t.Tipo {
	case TxEmissao:
		for _, d := range t.Para {
			l.saldos[d.Conta] += d.Valor
			l.emissaoRealizada[d.Conta] = true
		}
	case TxTransferencia:
		l.saldos[t.De] -= t.ValorTotal()
		for _, d := range t.Para {
			l.saldos[d.Conta] += d.Valor
		}
	case TxComprometimento:
		valor := t.ValorTotal()
		l.saldos[t.De] -= valor
		l.saldos[ContaRetida(t.ReservaID)] += valor
		l.comprometimentos[t.ReservaID] = &comprometimento{ReservaID: t.ReservaID, Valor: valor, Liberado: false}
	case TxLiberacao, TxDevolucao:
		contaEscrow := ContaRetida(t.ReservaID)
		valor := t.ValorTotal()
		l.saldos[contaEscrow] -= valor
		for _, d := range t.Para {
			l.saldos[d.Conta] += d.Valor
		}
		if c, ok := l.comprometimentos[t.ReservaID]; ok {
			c.Liberado = true
		}
	case TxRegistroIdentidade:
		chave := t.EmpresaCadastro + "/" + t.LoginCadastro
		l.identidadePorLogin[chave] = t.De
		l.loginPorIdentidade[t.De] = chave
	case TxAvaliacao, TxDenuncia, TxAusencia, TxCancelamentoTardio:
		// Puramente informativo/reputacional - nao move saldo, so fica registrado na cadeia para
		// consulta via ObterHistoricoConta/ObterReputacao.
	}
}

// lerTodosBlocos realiza a leitura fisica do arquivo do inicio ao fim. Assume que a trava ja esta
// segura (so chamado durante NovoLedger, antes de qualquer concorrencia).
func (l *Ledger) lerTodosBlocos() ([]*Bloco, error) {
	if _, err := l.arquivo.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("erro ao posicionar ponteiro no inicio do ledger: %w", err)
	}

	scanner := bufio.NewScanner(l.arquivo)
	buffer := make([]byte, 64*1024)
	scanner.Buffer(buffer, 4*1024*1024)

	var blocos []*Bloco
	for scanner.Scan() {
		texto := strings.TrimSpace(scanner.Text())
		if texto == "" {
			continue
		}
		b, err := blocoDeJSON([]byte(texto))
		if err != nil {
			return nil, fmt.Errorf("linha corrompida (JSON invalido): %w", err)
		}
		blocos = append(blocos, b)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("erro ao escanear arquivo do ledger: %w", err)
	}

	if _, err := l.arquivo.Seek(0, io.SeekEnd); err != nil {
		return nil, fmt.Errorf("erro ao reposicionar ponteiro no fim do ledger: %w", err)
	}

	return blocos, nil
}

// EstaIntegro reporta se a cadeia local passou integralmente pela verificacao de hash/encadeamento/
// quorum no boot. false indica que este nodo detectou adulteracao em seu proprio arquivo e deveria
// resincronizar com um parceiro saudavel (ver Resincronizar) antes de ser tratado como fonte confiavel
// de auditoria.
func (l *Ledger) EstaIntegro() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.integro
}

// TopoIndice devolve o indice do ultimo bloco confiavel da cadeia local (0 se vazia/genesis).
func (l *Ledger) TopoIndice() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.topoIndiceTravado()
}

func (l *Ledger) topoIndiceTravado() uint64 {
	if len(l.cadeia) == 0 {
		return 0
	}
	return l.cadeia[len(l.cadeia)-1].Indice
}

// TopoHash devolve o hash do ultimo bloco confiavel da cadeia local (HashGenese se vazia).
func (l *Ledger) TopoHash() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.topoHashTravado()
}

func (l *Ledger) topoHashTravado() string {
	if len(l.cadeia) == 0 {
		return HashGenese
	}
	return l.cadeia[len(l.cadeia)-1].Hash
}

// ObterSaldo devolve o saldo corrente (derivado da cadeia) de uma conta - 0 se nunca apareceu no
// ledger.
func (l *Ledger) ObterSaldo(conta string) float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.saldos[conta]
}

// JaRecebeuEmissao reporta se uma conta ja recebeu a emissao inicial de boas-vindas (impede emissao
// repetida para a mesma conta).
func (l *Ledger) JaRecebeuEmissao(conta string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.emissaoRealizada[conta]
}

// ResolverIdentidadePorLogin devolve a chave publica ja registrada para "empresa/login", se existir.
func (l *Ledger) ResolverIdentidadePorLogin(empresaID, login string) (string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	chave, ok := l.identidadePorLogin[empresaID+"/"+login]
	return chave, ok
}

// BuscarIdentidadePorLoginGlobal localiza a chave publica registrada para um login, em QUALQUER
// empresa do consorcio - usado para resolver "qual e a chave publica do motorista/passageiro X" ao
// montar uma transacao de avaliacao/denuncia/liberacao, quando quem pergunta so conhece o login, nao
// a empresa exata de cadastro. Simplificacao deliberada: assume login globalmente unico no consorcio
// (coerente com o cadastro existente, que ja rejeita login duplicado so dentro de uma empresa - esta
// e uma extensao consciente dessa suposicao para o escopo do ledger).
func (l *Ledger) BuscarIdentidadePorLoginGlobal(login string) (chavePublica string, empresaCadastro string, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	sufixo := "/" + login
	for chaveComposta, pub := range l.identidadePorLogin {
		if strings.HasSuffix(chaveComposta, sufixo) {
			empresa := strings.TrimSuffix(chaveComposta, sufixo)
			return pub, empresa, true
		}
	}
	return "", "", false
}

// ComprometimentoAtivo devolve o comprometimento de uma reserva, se existir e ainda nao liberado.
func (l *Ledger) ComprometimentoAtivo(reservaID string) (valor float64, ativo bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	c, ok := l.comprometimentos[reservaID]
	if !ok || c.Liberado {
		return 0, false
	}
	return c.Valor, true
}

// ObterHistoricoConta devolve, em ordem, todos os blocos da cadeia em que a conta aparece como
// remetente (De), destino (Para) ou alvo (ContaAlvo) - a base da auditoria do item 9 do barema:
// qualquer participante do consorcio pode reconstruir o historico completo de um usuario ou de uma
// reserva direto do ledger replicado, sem depender do servidor de nenhuma empresa envolvida.
func (l *Ledger) ObterHistoricoConta(conta string) []*Bloco {
	l.mu.Lock()
	defer l.mu.Unlock()

	var resultado []*Bloco
	for _, b := range l.cadeia {
		t := b.Transacao
		pertence := t.De == conta || t.ContaAlvo == conta
		if !pertence {
			for _, d := range t.Para {
				if d.Conta == conta {
					pertence = true
					break
				}
			}
		}
		if pertence {
			resultado = append(resultado, b.clonar())
		}
	}
	return resultado
}

// ObterHistoricoReserva devolve todos os blocos vinculados a uma reserva especifica (comprometimento,
// liberacao/devolucao) - permite auditar um itinerario sem depender do servidor de nenhuma empresa.
func (l *Ledger) ObterHistoricoReserva(reservaID string) []*Bloco {
	l.mu.Lock()
	defer l.mu.Unlock()

	var resultado []*Bloco
	for _, b := range l.cadeia {
		if b.Transacao.ReservaID == reservaID {
			resultado = append(resultado, b.clonar())
		}
	}
	return resultado
}

// ObterCadeiaDesde devolve todos os blocos confiaveis com indice MAIOR que "desde" - usado tanto pela
// sincronizacao de nos defasados/recem-recuperados quanto pela ferramenta de auditoria cruzada entre
// nodos.
func (l *Ledger) ObterCadeiaDesde(desde uint64) []*Bloco {
	l.mu.Lock()
	defer l.mu.Unlock()

	var resultado []*Bloco
	for _, b := range l.cadeia {
		if b.Indice > desde {
			resultado = append(resultado, b.clonar())
		}
	}
	return resultado
}

// Fechar descarrega os buffers pendentes e encerra o descritor de arquivo.
func (l *Ledger) Fechar() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	_ = l.arquivo.Sync()
	return l.arquivo.Close()
}
