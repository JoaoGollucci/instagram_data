FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY ig_client.py processar_instagram.py ./

# CSV de entrada (colunas livres; a coluna PERFIS_COLUNA_INSTAGRAM tem o @ a consultar).
# Pode ser sobrescrito no Cloud Run Job com --set-env-vars / --update-env-vars.
ENV PERFIS_PATH=gs://projeto-meli-teste/instagram/config/perfis_instagram.csv \
    PERFIS_COLUNA_INSTAGRAM=instagram \
    GCS_BUCKET_NAME=projeto-meli-teste

# Demais variáveis definidas no Cloud Run Job (ver DEPLOY.md): GCP_PROJECT, IG_SESSION_SECRET
CMD ["python", "processar_instagram.py"]
