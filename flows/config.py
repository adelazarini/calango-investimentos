"""Configurações e constantes dos pipelines Calango Agro."""
from __future__ import annotations

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CARTEIRA_PATH = BASE_DIR / "carteira.csv"

TIMEZONE = os.getenv("CALANGO_TIMEZONE", "America/Sao_Paulo")
CARTEIRA_PATH = Path(os.getenv("CALANGO_CARTEIRA_PATH", str(DEFAULT_CARTEIRA_PATH)))
CALANGO_DB_URL = os.getenv(
    "CALANGO_DB_URL",
    "postgresql://prefect:prefect@postgres:5432/calango_agro",
)

WORK_POOL_NAME = os.getenv("WORK_POOL_NAME", "calango-agro-pool")
SECRET_BLOCK_NAME = os.getenv("SECRET_BLOCK_NAME", "openweathermap-api-key")
ULTIMA_DATA_VARIABLE = os.getenv("ULTIMA_DATA_VARIABLE", "calango_ultima_data_referencia")

COLETA_FLOW_NAME = "coleta-clima"
COLETA_DEPLOYMENT_NAME = "coleta-diaria"
INDENIZACAO_FLOW_NAME = "calculo-indenizacao"
INDENIZACAO_DEPLOYMENT_NAME = "calculo-indenizacao"
AUTOMATION_NAME = "calango-disparar-indenizacao-apos-coleta"

TEMP_DIFF_THRESHOLD_C = 3.0
MAX_FAILURE_RATIO = 0.20
ALERT_RAIN_RATIO = 1.20
ALERT_FORECAST_MIN_MM = 5.0
REQUEST_TIMEOUT_SECONDS = 20
OPEN_METEO_PAST_DAYS = 30
OPEN_METEO_FORECAST_DAYS = 7
