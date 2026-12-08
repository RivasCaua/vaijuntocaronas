package ledger

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Identidade representa um par de chaves Ed25519 de um participante do consorcio - um usuario
// (motorista/passageiro) ou um nodo validador. A chave privada NUNCA trafega pela rede: assinaturas
// sao calculadas localmente (no cliente CLI, no caso dos usuarios; no proprio processo do servidor, no
// caso de um nodo validador) e apenas a assinatura + a chave publica acompanham cada transacao. Isso
// e o que impede, por construcao, que um servidor de empresa gaste creditos alheios, reserve em nome
// de outro usuario ou lance uma avaliacao se passando por alguem que nao e quem alega ser (item 8 do
// barema "Identidade e Assinatura") - o servidor nunca tem acesso a chave privada de ninguem, so repassa
// transacoes ja assinadas pelo dono.
type Identidade struct {
	ChavePublica ed25519.PublicKey
	ChavePrivada ed25519.PrivateKey
}

// GerarIdentidade cria um novo par de chaves Ed25519 criptograficamente aleatorio.
func GerarIdentidade() (*Identidade, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("falha ao gerar par de chaves ed25519: %w", err)
	}
	return &Identidade{ChavePublica: pub, ChavePrivada: priv}, nil
}

// CarregarOuCriarIdentidade le a semente da chave privada (hex-codificada) do arquivo em "caminho"; se
// o arquivo ainda nao existir, gera uma identidade nova e a persiste com permissao 0600 (leitura e
// escrita restritas ao dono do processo) antes de devolve-la. E assim que motoristas e passageiros
// obtem uma identidade estavel entre execucoes do cliente CLI, e que cada nodo validador obtem a chave
// com a qual assina os blocos que propoe/vota no consenso do ledger.
func CarregarOuCriarIdentidade(caminho string) (*Identidade, error) {
	dados, err := os.ReadFile(caminho)
	if err == nil {
		semente, errHex := hex.DecodeString(strings.TrimSpace(string(dados)))
		if errHex != nil || len(semente) != ed25519.SeedSize {
			return nil, fmt.Errorf("arquivo de chave '%s' corrompido ou em formato invalido", caminho)
		}
		priv := ed25519.NewKeyFromSeed(semente)
		pub, ok := priv.Public().(ed25519.PublicKey)
		if !ok {
			return nil, fmt.Errorf("falha interna ao derivar chave publica a partir da semente em '%s'", caminho)
		}
		return &Identidade{ChavePublica: pub, ChavePrivada: priv}, nil
	}
	if !os.IsNotExist(err) {
		return nil, fmt.Errorf("falha ao ler arquivo de chave '%s': %w", caminho, err)
	}

	id, err := GerarIdentidade()
	if err != nil {
		return nil, err
	}

	dir := filepath.Dir(caminho)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("falha ao criar diretorio para chave '%s': %w", dir, err)
		}
	}

	semente := id.ChavePrivada.Seed()
	if err := os.WriteFile(caminho, []byte(hex.EncodeToString(semente)), 0600); err != nil {
		return nil, fmt.Errorf("falha ao persistir chave privada em '%s': %w", caminho, err)
	}

	return id, nil
}

// ChavePublicaHex devolve a chave publica - o identificador de conta usado em todo o ledger - em
// hexadecimal.
func (id *Identidade) ChavePublicaHex() string {
	return hex.EncodeToString(id.ChavePublica)
}

// Assinar calcula a assinatura Ed25519 (64 bytes) sobre uma mensagem/hash arbitrario.
func (id *Identidade) Assinar(mensagem []byte) []byte {
	return ed25519.Sign(id.ChavePrivada, mensagem)
}

// VerificarAssinatura confere se "assinaturaHex" e uma assinatura Ed25519 valida de "mensagem" pela
// chave publica informada (ambas em hexadecimal). Todo validador roda isto antes de votar em qualquer
// transacao de valor ou de reputacao - e a garantia criptografica de que a transacao foi mesmo
// originada por quem alega ser o remetente.
func VerificarAssinatura(chavePublicaHex string, mensagem []byte, assinaturaHex string) bool {
	chavePublica, err := hex.DecodeString(chavePublicaHex)
	if err != nil || len(chavePublica) != ed25519.PublicKeySize {
		return false
	}
	assinatura, err := hex.DecodeString(assinaturaHex)
	if err != nil || len(assinatura) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(chavePublica), mensagem, assinatura)
}

// ErrIdentidadeNaoCorresponde e devolvido quando se tenta assinar uma transacao com uma identidade
// cuja chave publica nao bate com o campo "De" ja preenchido na transacao.
var ErrIdentidadeNaoCorresponde = errors.New("a identidade informada nao corresponde ao remetente (De) da transacao")
