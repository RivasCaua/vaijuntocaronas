package main

import (
	"sync"

	"vaijunto/pkg/protocolo"
)

// cacheReservas guarda, em memoria, a ReservaDTO completa (passageiro, trechos, preco total) de cada
// reserva confirmada por ESTE nodo - indexada pelo ReservaID exatamente como devolvido ao cliente, que
// para uma reserva com participantes de MULTIPLAS empresas e o identificador COMPOSTO da transacao 2PC
// (ex: "2pc-nodo-salvador-7"), nao um ID resolvivel via GerenciadorEstado.ObterReserva (que so conhece
// o estado local deste nodo). As acoes do ledger que precisam dos dados da reserva depois dela
// confirmada (COMPROMETER_CREDITOS, CONCLUIR_VIAGEM, a regra de cancelamento) usam este cache em vez
// de tentar resolver a reserva localmente - funciona identicamente para reservas de uma empresa so e
// para reservas que atravessam varias, sem depender da limitacao ja documentada de
// listar/cancelar reservas multi-empresa (docs/api_consorcio.md secao 10.3).
type cacheReservas struct {
	mu    sync.Mutex
	dados map[string]*protocolo.ReservaDTO
}

func novoCacheReservas() *cacheReservas {
	return &cacheReservas{dados: make(map[string]*protocolo.ReservaDTO)}
}

// guardar e obter toleram um receptor nil (ServidorContexto montado manualmente, como em alguns
// testes unitarios pre-existentes, pode nao inicializar ReservasPendentes) - nesse caso o cache
// simplesmente se comporta como sempre vazio, em vez de panicar.
func (c *cacheReservas) guardar(r *protocolo.ReservaDTO) {
	if c == nil || r == nil || r.ReservaID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	copia := *r
	c.dados[r.ReservaID] = &copia
}

func (c *cacheReservas) obter(reservaID string) (*protocolo.ReservaDTO, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.dados[reservaID]
	return r, ok
}
