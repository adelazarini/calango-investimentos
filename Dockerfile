FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /opt/prefect/app

ENV PYTHONPATH=/opt/prefect/app \
    PYTHONUNBUFFERED=1 \
    TZ=America/Sao_Paulo

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY carteira.csv .
COPY flows ./flows
COPY scripts ./scripts
COPY tests ./tests
