package consorcio

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// VotarLedger envia uma proposta de bloco a um validador parceiro para votacao (Fase de Votacao do
// consenso do ledger).
func (c *ClienteREST) VotarLedger(ctx context.Context, enderecoBase string, reqDTO VotoLedgerReqDTO) (*VotoLedgerRespDTO, error) {
	url := formatarURL(enderecoBase, "/api/v1/ledger/votar")
	corpoBytes, err := json.Marshal(reqDTO)
	if err != nil {
		return nil, fmt.Errorf("falha ao serializar voto de ledger: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(corpoBytes))
	if err != nil {
		return nil, fmt.Errorf("falha ao criar requisicao de voto de ledger: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("falha na comunicacao de voto de ledger com %s: %w", url, err)
	}
	defer resp.Body.Close()

	var respDTO VotoLedgerRespDTO
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&respDTO); err != nil {
		return nil, fmt.Errorf("falha ao decodificar resposta de voto de ledger: %w", err)
	}
	return &respDTO, nil
}

// FinalizarLedger transmite um bloco ja com quorum de assinaturas para que um validador parceiro o
// aplique em definitivo (Fase de Finalizacao do consenso do ledger).
func (c *ClienteREST) FinalizarLedger(ctx context.Context, enderecoBase string, reqDTO FinalizarLedgerReqDTO) (*FinalizarLedgerRespDTO, error) {
	url := formatarURL(enderecoBase, "/api/v1/ledger/finalizar")
	corpoBytes, err := json.Marshal(reqDTO)
	if err != nil {
		return nil, fmt.Errorf("falha ao serializar finalizacao de ledger: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(corpoBytes))
	if err != nil {
		return nil, fmt.Errorf("falha ao criar requisicao de finalizacao de ledger: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("falha na comunicacao de finalizacao de ledger com %s: %w", url, err)
	}
	defer resp.Body.Close()

	var respDTO FinalizarLedgerRespDTO
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&respDTO); err != nil {
		return nil, fmt.Errorf("falha ao decodificar resposta de finalizacao de ledger: %w", err)
	}
	return &respDTO, nil
}

// ConsultarCadeiaLedger pede a um parceiro todos os blocos com indice maior que "desde" - usado para
// sincronizar um nodo defasado/recem-recuperado e pela ferramenta de auditoria cruzada entre nodos.
func (c *ClienteREST) ConsultarCadeiaLedger(ctx context.Context, enderecoBase string, desde uint64) (*CadeiaLedgerRespDTO, error) {
	url := formatarURL(enderecoBase, fmt.Sprintf("/api/v1/ledger/cadeia?desde=%d", desde))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("falha ao criar requisicao de cadeia do ledger: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("falha na comunicacao de cadeia do ledger com %s: %w", url, err)
	}
	defer resp.Body.Close()

	var respDTO CadeiaLedgerRespDTO
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&respDTO); err != nil {
		return nil, fmt.Errorf("falha ao decodificar resposta de cadeia do ledger: %w", err)
	}
	return &respDTO, nil
}

// ConsultarIntegridadeLedger pede a um parceiro o topo de hash/indice da sua cadeia local - usado pela
// ferramenta de auditoria cruzada para comparar entre todos os nodos e detectar adulteracao (item 3).
func (c *ClienteREST) ConsultarIntegridadeLedger(ctx context.Context, enderecoBase string) (*IntegridadeLedgerRespDTO, error) {
	url := formatarURL(enderecoBase, "/api/v1/ledger/integridade")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("falha ao criar requisicao de integridade do ledger: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("falha na comunicacao de integridade do ledger com %s: %w", url, err)
	}
	defer resp.Body.Close()

	var respDTO IntegridadeLedgerRespDTO
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&respDTO); err != nil {
		return nil, fmt.Errorf("falha ao decodificar resposta de integridade do ledger: %w", err)
	}
	return &respDTO, nil
}

// ObterChaveNodo pergunta a um nodo parceiro qual e a sua chave publica de validador - usado no
// bootstrap do consenso do ledger, antes do CoordenadorLedger deste nodo existir, para descobrir as
// chaves de todos os parceiros e montar o conjunto de validadores conhecidos.
func (c *ClienteREST) ObterChaveNodo(ctx context.Context, enderecoBase string) (chavePublicaHex string, err error) {
	url := formatarURL(enderecoBase, "/api/v1/ledger/chave-nodo")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", fmt.Errorf("falha ao criar requisicao de chave do nodo: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("falha na comunicacao de chave do nodo com %s: %w", url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		corpo, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return "", fmt.Errorf("resposta HTTP %d de %s: %s", resp.StatusCode, url, string(corpo))
	}

	var corpo struct {
		NodoID       string `json:"nodo_id"`
		ChavePublica string `json:"chave_publica"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&corpo); err != nil {
		return "", fmt.Errorf("falha ao decodificar resposta de chave do nodo: %w", err)
	}
	return corpo.ChavePublica, nil
}

// ObterMotoristaCaronaChave pergunta a um nodo parceiro (dono de uma carona especifica) quem e o
// motorista e qual a chave publica dele registrada no ledger - usado ao montar o rateio de pagamento
// (LIBERACAO) de uma reserva com trechos de mais de uma empresa.
func (c *ClienteREST) ObterMotoristaCaronaChave(ctx context.Context, enderecoBase, caronaID string) (*MotoristaCaronaRespDTO, error) {
	url := formatarURL(enderecoBase, "/api/v1/caronas/motorista-chave?carona_id="+caronaID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("falha ao criar requisicao de motorista da carona: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("falha na comunicacao de motorista da carona com %s: %w", url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		corpo, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("resposta HTTP %d de %s: %s", resp.StatusCode, url, string(corpo))
	}

	var respDTO MotoristaCaronaRespDTO
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&respDTO); err != nil {
		return nil, fmt.Errorf("falha ao decodificar resposta de motorista da carona: %w", err)
	}
	return &respDTO, nil
}

// ConsultarSaldoLedger pede a um parceiro o saldo corrente de uma conta - usado pela auditoria
// cruzada para conferir que todos os nodos do consorcio concordam sobre o mesmo saldo.
func (c *ClienteREST) ConsultarSaldoLedger(ctx context.Context, enderecoBase, conta string) (*SaldoLedgerRespDTO, error) {
	url := formatarURL(enderecoBase, "/api/v1/ledger/saldo?conta="+conta)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("falha ao criar requisicao de saldo do ledger: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("falha na comunicacao de saldo do ledger com %s: %w", url, err)
	}
	defer resp.Body.Close()

	var respDTO SaldoLedgerRespDTO
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&respDTO); err != nil {
		return nil, fmt.Errorf("falha ao decodificar resposta de saldo do ledger: %w", err)
	}
	return &respDTO, nil
}
