# Deploy — Cloud Run Job

## Como funciona
- **`processar_instagram.py`** (job diário, Cloud Run): usa a sessão salva, baixa `/stories/{perfil}/` por HTTP como uma navegação normal (o HTML traz o JSON `xdt_api__v1__feed__reels_media` com os `story_link_stickers`) e grava `instagram/output_final_YYYYMMDD.csv` no GCS com todas as colunas do CSV de entrada + `origin` e `date` (uma linha por perfil × origem encontrada). **Nunca faz login.** Nenhum JSON bruto é guardado.
- **`renovar_sessao.py`** (local, raramente): login no Chrome (2FA via TOTP automático, se configurado), testa os endpoints e publica a sessão no Secret Manager.
- Exit codes: **3** = sessão caiu → rodar `python renovar_sessao.py` | **4** = Instagram mudou a página → revisar `extrair_reels_do_html`.
- Perfis renomeados/removidos aparecem no log como "perfil indisponível" (não derrubam o job).

## Setup único
```bash
PROJECT=<projeto>; REGION=us-central1; BUCKET=projeto-meli-teste
SA=ig-stories-job@$PROJECT.iam.gserviceaccount.com

gcloud iam service-accounts create ig-stories-job --project $PROJECT
gcloud secrets create ig-session --replication-policy=automatic --project $PROJECT
gcloud secrets add-iam-policy-binding ig-session --member=serviceAccount:$SA \
  --role=roles/secretmanager.secretAccessor --project $PROJECT
gcloud storage buckets add-iam-policy-binding gs://$BUCKET --member=serviceAccount:$SA \
  --role=roles/storage.objectAdmin

# CSV de perfis: o job usa o .csv mais recente de instagram/config/ (PERFIS_PATH no Dockerfile).
# Para atualizar a base, basta subir o arquivo novo nessa pasta.
gcloud storage cp perfis_instagram_nov_2026.csv gs://$BUCKET/instagram/config/
```

## Primeira sessão (local)
```bash
pip install -r requirements-local.txt
# .env: LOGIN, SENHA, GCP_PROJECT=<projeto>, IG_SESSION_SECRET=ig-session (opcional IG_TOTP_SECRET)
gcloud auth application-default login
python renovar_sessao.py alvorada_mental bemironico
```

## Job + agendamento
```bash
gcloud run jobs deploy ig-stories --source . --region $REGION --project $PROJECT \
  --service-account $SA --max-retries 0 --task-timeout 90m \
  --set-env-vars GCP_PROJECT=$PROJECT,IG_SESSION_SECRET=ig-session,GCS_BUCKET_NAME=$BUCKET

gcloud run jobs execute ig-stories --region $REGION --wait   # teste manual

gcloud scheduler jobs create http ig-stories-diario --location $REGION --schedule "0 21 * * *" \
  --time-zone America/Sao_Paulo --http-method POST \
  --uri "https://run.googleapis.com/v2/projects/$PROJECT/locations/$REGION/jobs/ig-stories:run" \
  --oauth-service-account-email $SA
# (a SA também precisa de roles/run.invoker no job)
```
`--max-retries 0`: retentar com sessão inválida só aumenta o risco de bloqueio.

## Alerta de falha
Cloud Monitoring → política de alerta em log: `resource.type="cloud_run_job" AND (textPayload:"SESSÃO INVÁLIDA" OR textPayload:"ESTRUTURA DO INSTAGRAM MUDOU")` → e-mail.

## Rodar localmente
```bash
python processar_instagram.py --sem-upload   # usa cookies_instagram.json se IG_SESSION_SECRET estiver vazio
```
