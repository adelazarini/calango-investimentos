CREATE DATABASE calango_agro;

\c calango_agro

CREATE SCHEMA IF NOT EXISTS auditoria;

-- Registro de cada execução do pipeline de coleta (incluindo execuções que falharam)
CREATE TABLE IF NOT EXISTS auditoria.execucoes_coleta (
    flow_run_id TEXT PRIMARY KEY,
    data_referencia DATE NOT NULL,
    total_municipios INTEGER NOT NULL,
    total_ok INTEGER NOT NULL,
    total_suspeitos INTEGER NOT NULL,
    total_falhas INTEGER NOT NULL,
    taxa_falha DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('concluida', 'falha')),
    mensagem TEXT,
    worker_hostname TEXT NOT NULL,
    executado_em TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_execucoes_coleta_data
    ON auditoria.execucoes_coleta (data_referencia, executado_em DESC);

-- Histórico por execução de cada município coletado (mantém trilha mesmo em coletas que falharam)
CREATE TABLE IF NOT EXISTS auditoria.coletas_historico (
    id BIGSERIAL PRIMARY KEY,
    flow_run_id TEXT NOT NULL,
    data_referencia DATE NOT NULL,
    municipio TEXT NOT NULL,
    uf CHAR(2) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    chuva_acumulada_30d_mm DOUBLE PRECISION,
    chuva_prevista_7d_mm DOUBLE PRECISION,
    temp_open_meteo_c DOUBLE PRECISION,
    temp_openweathermap_c DOUBLE PRECISION,
    diferenca_temp_c DOUBLE PRECISION,
    status TEXT NOT NULL CHECK (status IN ('ok', 'suspeito', 'falha')),
    erro TEXT,
    worker_hostname TEXT NOT NULL,
    coletado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (flow_run_id, municipio, uf)
);

-- Snapshot diário canônico de coleta por município (lido pelo pipeline de indenização)
CREATE TABLE IF NOT EXISTS auditoria.coletas_municipios (
    data_referencia DATE NOT NULL,
    municipio TEXT NOT NULL,
    uf CHAR(2) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    chuva_acumulada_30d_mm DOUBLE PRECISION,
    chuva_prevista_7d_mm DOUBLE PRECISION,
    temp_open_meteo_c DOUBLE PRECISION,
    temp_openweathermap_c DOUBLE PRECISION,
    diferenca_temp_c DOUBLE PRECISION,
    status TEXT NOT NULL CHECK (status IN ('ok', 'suspeito', 'falha')),
    erro TEXT,
    flow_run_id TEXT NOT NULL,
    worker_hostname TEXT NOT NULL,
    coletado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (data_referencia, municipio, uf)
);

-- Decisões de auditoria por apólice e data de referência
CREATE TABLE IF NOT EXISTS auditoria.decisoes_apolices (
    data_referencia DATE NOT NULL,
    apolice TEXT NOT NULL,
    municipio TEXT NOT NULL,
    uf CHAR(2) NOT NULL,
    cultura TEXT NOT NULL,
    limite_chuva_mm DOUBLE PRECISION NOT NULL,
    valor_segurado NUMERIC(14, 2) NOT NULL,
    fator DOUBLE PRECISION NOT NULL,
    chuva_acumulada_30d_mm DOUBLE PRECISION,
    chuva_prevista_7d_mm DOUBLE PRECISION,
    temp_open_meteo_c DOUBLE PRECISION,
    temp_openweathermap_c DOUBLE PRECISION,
    diferenca_temp_c DOUBLE PRECISION,
    status_coleta TEXT NOT NULL,
    decisao TEXT NOT NULL CHECK (decisao IN ('indenizacao', 'alerta', 'conferencia_manual', 'normal')),
    valor_indenizacao NUMERIC(14, 2) NOT NULL DEFAULT 0,
    motivo TEXT NOT NULL,
    flow_run_id TEXT NOT NULL,
    worker_hostname TEXT NOT NULL,
    decidido_em TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (data_referencia, apolice)
);

CREATE OR REPLACE VIEW auditoria.vw_resumo_diario AS
SELECT
    data_referencia,
    COUNT(*) AS total_apolices,
    COUNT(*) FILTER (WHERE decisao = 'indenizacao') AS total_indenizacoes,
    COALESCE(SUM(valor_indenizacao) FILTER (WHERE decisao = 'indenizacao'), 0) AS valor_total_indenizacoes,
    COUNT(*) FILTER (WHERE decisao = 'alerta') AS total_alertas,
    COUNT(*) FILTER (WHERE decisao = 'conferencia_manual') AS total_conferencia_manual,
    COUNT(*) FILTER (WHERE decisao = 'normal') AS total_normais,
    MAX(decidido_em) AS ultima_atualizacao
FROM auditoria.decisoes_apolices
GROUP BY data_referencia
ORDER BY data_referencia DESC;
