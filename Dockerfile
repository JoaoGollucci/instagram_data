FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY ig_client.py processar_instagram.py ./

# Entrada: pasta no GCS -> usa o .csv mais recente dela (a coluna PERFIS_COLUNA_INSTAGRAM tem o @).
#          Também aceita o caminho de um arquivo específico.
# Saída:   gs://GCS_BUCKET_NAME/instagram/output_final_YYYYMMDD.csv
# JSONs brutos desligados: nada além do CSV final é gravado (o disco do container é descartado).
# Tudo pode ser sobrescrito no Cloud Run Job com --update-env-vars.
ENV PERFIS_PATH=gs://projeto-meli-teste/instagram/config/ \
    PERFIS_COLUNA_INSTAGRAM=instagram \
    GCS_BUCKET_NAME=projeto-meli-teste \
    MANTER_ARQUIVOS_BRUTOS=false

# Demais variáveis definidas no Cloud Run Job (ver DEPLOY.md): GCP_PROJECT, IG_SESSION_SECRET
CMD ["python", "processar_instagram.py"]
