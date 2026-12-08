package protocolo

import "vaijunto/pkg/ledger"

const (
	// Constantes de ações para mensagens
	AcaoCadastrar         = "CADASTRAR"
	AcaoAutenticar        = "AUTENTICAR"
	AcaoPublicarCarona    = "PUBLICAR_CARONA"
	AcaoBuscarItinerarios = "BUSCAR_ITINERARIOS"
	AcaoReservar          = "RESERVAR"
	AcaoListarCaronas     = "LISTAR_CARONAS"
	AcaoListarReservas    = "LISTAR_RESERVAS"
	AcaoCancelarReserva   = "CANCELAR_RESERVA"
	AcaoCancelarCarona    = "CANCELAR_CARONA"
	AcaoObterCidades      = "OBTER_CIDADES"
	AcaoPrepararHold      = "PREPARAR_HOLD"
	AcaoConfirmarHold     = "CONFIRMAR_HOLD"
	AcaoAbortarHold       = "ABORTAR_HOLD"

	// Ações do ledger distribuído (Problema 3 - moeda digital, pagamento, reputação, identidade)
	AcaoConsultarChavePublica = "CONSULTAR_CHAVE_PUBLICA" // resolve a chave publica ja registrada de um login
	AcaoComprometerCreditos   = "COMPROMETER_CREDITOS"     // retem os creditos do passageiro apos a reserva de vagas confirmar
	AcaoConcluirViagem        = "CONCLUIR_VIAGEM"           // libera o comprometimento, pagando os motoristas de cada trecho
	AcaoAvaliar               = "AVALIAR"                   // registra uma avaliacao (nota 1-5) vinculada ao usuario avaliado
	AcaoDenunciar             = "DENUNCIAR"                 // registra uma denuncia vinculada ao usuario denunciado
	AcaoConsultarSaldo        = "CONSULTAR_SALDO"           // saldo corrente da propria conta no ledger
	AcaoConsultarExtrato      = "CONSULTAR_EXTRATO"         // historico completo (valor + reputacao) da propria conta
)

const (
	// Constantes para o status da resposta 
	StatusOK   = "OK"
	StatusErro = "ERRO"
)

const (
	// Constantes para o papel do usuário
	PapelMotorista  = "motorista"
	PapelPassageiro = "passageiro"
)

// ItemTrecho representa um segmento reservável (CaronaID + Origem + Destino)
type ItemTrecho struct {
	CaronaID       string  `json:"carona_id"`
	EmpresaID      string  `json:"empresa_id,omitempty"`
	Origem         string  `json:"origem"`
	Destino        string  `json:"destino"`
	Preco          float64 `json:"preco,omitempty"`
	HorarioPartida string  `json:"horario_partida,omitempty"`
	HorarioChegada string  `json:"horario_chegada,omitempty"`
}

// ItinerarioDTO representa uma opção de viagem (pode combinar 1 ou mais trechos)
type ItinerarioDTO struct {
	Trechos        []ItemTrecho `json:"trechos"`
	PrecoTotal     float64      `json:"preco_total"`
	HorarioPartida string       `json:"horario_partida,omitempty"`
	HorarioChegada string       `json:"horario_chegada,omitempty"`
}

// TrechoCaronaDTO detalha a ocupação por sub-trecho de uma carona
type TrechoCaronaDTO struct {
	Trecho      string   `json:"trecho"`
	Origem      string   `json:"origem"`
	Destino     string   `json:"destino"`
	VagasLivres int      `json:"vagas_livres"`
	Passageiros []string `json:"passageiros"`
}

// CaronaDTO representa os dados públicos de uma carona cadastrada
type CaronaDTO struct {
	CaronaID       string            `json:"carona_id"`
	EmpresaID      string            `json:"empresa_id,omitempty"`
	Motorista      string            `json:"motorista,omitempty"`
	Rota           []string          `json:"rota"`
	Data           string            `json:"data"`
	Horario        string            `json:"horario"`
	HorarioChegada string            `json:"horario_chegada,omitempty"`
	Assentos       int               `json:"assentos"`
	PrecoPorTrecho float64           `json:"preco_por_trecho"`
	Trechos        []TrechoCaronaDTO `json:"trechos,omitempty"`
}

// ReservaDTO representa uma reserva realizada por um passageiro
type ReservaDTO struct {
	ReservaID  string       `json:"reserva_id"`
	Passageiro string       `json:"passageiro,omitempty"`
	Trechos    []ItemTrecho `json:"trechos"`
	PrecoTotal float64      `json:"preco_total"`
	Data       string       `json:"data"`
	Status     string       `json:"status"`
}

// HoldDTO representa um bloqueio temporário (Lease / Fase 1 do 2PC)
type HoldDTO struct {
	HoldID           string       `json:"hold_id"`
	Passageiro       string       `json:"passageiro,omitempty"`
	Trechos          []ItemTrecho `json:"trechos"`
	PrecoTotal       float64      `json:"preco_total"`
	Data             string       `json:"data"`
	Status           string       `json:"status"`
	LamportTempo     uint64       `json:"lamport_tempo,omitempty"`
	LamportNodoID    string       `json:"lamport_nodo_id,omitempty"`
	ExpiraEmUnixMs   int64        `json:"expira_em_unix_ms,omitempty"`
}

type Requisicao struct {
	// Dados enviados do cliente para o servidor
	Acao           string       `json:"acao"`
	Usuario        string       `json:"usuario,omitempty"`
	Senha          string       `json:"senha,omitempty"`
	Nome           string       `json:"nome,omitempty"`
	Papel          string       `json:"papel,omitempty"`
	Token          string       `json:"token,omitempty"`
	EmpresaID      string       `json:"empresa_id,omitempty"`
	Rota           []string     `json:"rota,omitempty"`
	Data           string       `json:"data,omitempty"`
	Horario        string       `json:"horario,omitempty"`
	HorarioChegada string       `json:"horario_chegada,omitempty"`
	Assentos       int          `json:"assentos,omitempty"`
	PrecoPorTrecho float64      `json:"preco_por_trecho,omitempty"`
	Origem         string       `json:"origem,omitempty"`
	Destino        string       `json:"destino,omitempty"`
	CaronaID       string       `json:"carona_id,omitempty"`
	ReservaID      string       `json:"reserva_id,omitempty"`
	HoldID         string       `json:"hold_id,omitempty"`
	TTLMillis      int64        `json:"ttl_millis,omitempty"`
	LamportTempo   uint64       `json:"lamport_tempo,omitempty"`
	LamportNodoID  string       `json:"lamport_nodo_id,omitempty"`
	Trechos        []ItemTrecho `json:"trechos,omitempty"`

	// Campos do ledger distribuido - preenchidos e ja assinados PELO CLIENTE (a chave privada nunca
	// sai do processo do cliente). TransacaoLedger carrega qualquer transacao pre-assinada: o registro
	// de identidade no cadastro, o comprometimento de creditos na reserva, uma avaliacao ou denuncia.
	ChavePublica       string             `json:"chave_publica,omitempty"`
	TransacaoLedger    *ledger.Transacao  `json:"transacao_ledger,omitempty"`
	AssinaturaConclusao string            `json:"assinatura_conclusao,omitempty"` // CONCLUIR_VIAGEM: assinatura do ReservaID
}

type Resposta struct {
	// Mensagem enviada do servidor para o cliente
	Status      string          `json:"status"`
	Mensagem    string          `json:"mensagem,omitempty"`
	Erro        string          `json:"erro,omitempty"`
	Token       string          `json:"token,omitempty"`
	Papel       string          `json:"papel,omitempty"`
	Nome        string          `json:"nome,omitempty"`
	CaronaID    string          `json:"carona_id,omitempty"`
	ReservaID   string          `json:"reserva_id,omitempty"`
	HoldID      string          `json:"hold_id,omitempty"`
	Cidades     []string        `json:"cidades,omitempty"`
	Itinerarios []ItinerarioDTO `json:"itinerarios,omitempty"`
	Caronas     []CaronaDTO     `json:"caronas,omitempty"`
	Reservas    []ReservaDTO    `json:"reservas,omitempty"`
	Holds       []HoldDTO       `json:"holds,omitempty"`
	Hold        *HoldDTO        `json:"hold,omitempty"`

	// Campos de resposta do ledger distribuido
	ChavePublica string          `json:"chave_publica,omitempty"`
	Saldo        float64         `json:"saldo,omitempty"`
	Extrato      []*ledger.Bloco `json:"extrato,omitempty"`
}