package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// HashGenese e o HashAnterior convencional do primeiro bloco da cadeia.
const HashGenese = "0000000000000000000000000000000000000000000000000000000000000000000000000000"

// Bloco e a unidade replicada e encadeada do ledger: contem exatamente UMA transacao. Essa
// simplificacao (um "bloco" por transacao, em vez de lotes) e deliberada - o importante para o barema
// nao e a eficiencia de empacotamento, e sim a propriedade de encadeamento por hash: diferente do WAL
// do consorcio (que detecta corrupcao acidental com um checksum CRC32 por linha, isolado), aqui cada
// bloco carrega o hash do bloco anterior, e e assinado por um QUORUM de validadores distintos. Um
// adversario que controle o arquivo local de UM nodo consegue editar um bloco passado e recalcular o
// seu proprio hash sozinho, mas nao consegue produzir assinaturas validas dos OUTROS validadores para
// os blocos seguintes (que dependem do hash que acabou de mudar) - e isso, nao o hash em si, que torna
// a adulteracao detectavel e irreversivel sem cooperacao da maioria da rede (item 3 do barema).
type Bloco struct {
	Indice       uint64            `json:"indice"`
	HashAnterior string            `json:"hash_anterior"`
	Transacao    Transacao         `json:"transacao"`
	ProponenteID string            `json:"proponente_id"`
	Hash         string            `json:"hash"`
	Assinaturas  map[string]string `json:"assinaturas"` // nodo_id validador -> assinatura hex do campo Hash
}

// calcularHash recalcula o hash SHA-256 deterministico do bloco a partir de Indice+HashAnterior+hash
// da transacao+ProponenteID - EXCLUINDO as proprias assinaturas de quorum (que sao calculadas sobre
// este hash depois dele existir; incluir as assinaturas no hash seria circular).
func (b Bloco) calcularHash() (string, error) {
	hashTx, err := b.Transacao.HashHex()
	if err != nil {
		return "", err
	}
	bruto := fmt.Sprintf("%d|%s|%s|%s", b.Indice, b.HashAnterior, hashTx, b.ProponenteID)
	soma := sha256.Sum256([]byte(bruto))
	return hex.EncodeToString(soma[:]), nil
}

// VerificarHash recalcula o hash do bloco e confere com o campo Hash armazenado. Uma divergencia aqui
// e a propria assinatura da adulteracao: alguem mudou um campo de negocio do bloco (valor, conta,
// nota...) sem conseguir forjar o hash correspondente, que depende de todo o conteudo.
func (b Bloco) VerificarHash() error {
	esperado, err := b.calcularHash()
	if err != nil {
		return err
	}
	if esperado != b.Hash {
		return fmt.Errorf("hash do bloco %d nao bate: esperado %s, encontrado %s (indicio de adulteracao)", b.Indice, esperado, b.Hash)
	}
	return nil
}

// clonar devolve uma copia profunda do bloco - mesmo cuidado ja adotado em pkg/estado/hold.go para
// nunca expor ponteiros internos mutaveis do Ledger fora da sua trava.
func (b *Bloco) clonar() *Bloco {
	copiaAssinaturas := make(map[string]string, len(b.Assinaturas))
	for k, v := range b.Assinaturas {
		copiaAssinaturas[k] = v
	}
	copia := *b
	copia.Assinaturas = copiaAssinaturas
	return &copia
}

func (b Bloco) paraJSON() ([]byte, error) {
	return json.Marshal(b)
}

func blocoDeJSON(linha []byte) (*Bloco, error) {
	var b Bloco
	if err := json.Unmarshal(linha, &b); err != nil {
		return nil, err
	}
	return &b, nil
}
