# Deploy — Cloud Run Job `meli-ig-extract`

## Como funciona
- **`processar_instagram.py`** (job diário, Cloud Run): usa a sessão salva, baixa `/stories/{perfil}/` por HTTP como uma navegação normal (o HTML traz o JSON `xdt_api__v1__feed__reels_media` com os `story_link_stickers`) e grava `instagram/output_final_YYYYMMDD.csv` no GCS com todas as colunas do CSV de entrada + `origin`, `date`, `promo_link` e `id` (uma linha por perfil × link distinto). Em seguida carrega o CSV na partição do dia da tabela `BQ_TABLE` (substitui a partição, então rodar de novo no mesmo dia não duplica). **Nunca faz login.** Nenhum JSON bruto é guardado.
- **`renovar_sessao.py`** (local, raramente): login no Chrome (2FA via TOTP automático, se configurado), testa os endpoints e publica a sessão no Secret Manager.
- Exit codes: **3** = sessão caiu → rodar `python renovar_sessao.py` | **4** = Instagram mudou a página → revisar `extrair_reels_do_html`.
- Perfis renomeados/removidos aparecem no log como "perfil indisponível" (não derrubam o job).

## Recursos (projeto gauge-prod, us-central1)
| Recurso | Nome |
|---|---|
| Cloud Run Job | `meli-ig-extract` (imagem `us-central1-docker.pkg.dev/gauge-prod/projeto-meli/insta_data:latest`) |
| Service account do job | `ig-stories-job@gauge-prod.iam.gserviceaccount.com` |
| Secret da sessão | `ig-session` |
| Entrada | `gs://projeto-meli-teste/instagram/config/` (usa o `.csv` mais recente) |
| Saída | `gs://projeto-meli-teste/instagram/output_final_YYYYMMDD.csv` |
| BigQuery | `gauge-prod.projeto_meli.instagram_raw_data` (tabela nativa, partição por `date`) |
| Agendamento | Cloud Scheduler `meli-ig-extract-scheduler-trigger`: `0 8 * * *` America/Sao_Paulo (11:00 UTC) |
| Alerta | política "meli-ig-extract - falha na execução" (`alerta_meli_ig_extract.json`) → e-mail |

As colunas do CSV entram no BigQuery **por posição** (perfil_social→aff_id, tien→tier, ...). Se o CSV de perfis ganhar ou perder colunas, a carga falha com mensagem clara (alerta) e a tabela precisa ser ajustada.

- **`promo_link`**: link do sticker como publicado, sem o redirect do Instagram e sem o `fbclid` (muda a cada visualização).
- **`id`**: 12 caracteres do SHA-256 de todas as colunas; reprocessar o mesmo dia com os mesmos dados gera os mesmos IDs.
- Até 2026-12-11 a tabela tinha uma linha por perfil × **origem**, sem `promo_link` (NULL). Para comparar com esse período, use `COUNT(DISTINCT CONCAT(aff_id, instagram, origin))`. Os CSVs dessa época têm 7 colunas e não podem mais ser recarregados com `--carregar-bq`.

## Permissões da service account do job
```bash
SA=serviceAccount:ig-stories-job@gauge-prod.iam.gserviceaccount.com
gcloud secrets add-iam-policy-binding ig-session --member=$SA --role=roles/secretmanager.secretAccessor
gcloud storage buckets add-iam-policy-binding gs://projeto-meli-teste --member=$SA --role=roles/storage.objectUser
bq add-iam-policy-binding --member=$SA --role=roles/bigquery.dataEditor gauge-prod:projeto_meli.instagram_raw_data
gcloud projects add-iam-policy-binding gauge-prod --member=$SA --role=roles/bigquery.jobUser --condition=None
```

## Primeira sessão / renovação (local)
```bash
pip install -r requirements-local.txt
# .env: LOGIN, SENHA, GCP_PROJECT=gauge-prod, IG_SESSION_SECRET=ig-session (opcional IG_TOTP_SECRET)
gcloud auth application-default login
python renovar_sessao.py alvorada_mental
```

## Nova versão da imagem
```bash
gcloud builds submit --region us-central1 --tag us-central1-docker.pkg.dev/gauge-prod/projeto-meli/insta_data:latest .
gcloud run jobs update meli-ig-extract --region us-central1 \
  --image us-central1-docker.pkg.dev/gauge-prod/projeto-meli/insta_data:latest   # o job fixa o digest no update
```

## Operação
```bash
gcloud run jobs execute meli-ig-extract --region us-central1 --wait          # execução manual
gcloud scheduler jobs run meli-ig-extract-scheduler-trigger --location us-central1   # dispara pelo agendamento
# Recarregar no BigQuery um CSV que já está no GCS (sem coletar de novo):
BQ_TABLE=gauge-prod.projeto_meli.instagram_raw_data python processar_instagram.py \
  --carregar-bq gs://projeto-meli-teste/instagram/output_final_YYYYMMDD.csv
```
`--max-retries 0`: retentar com sessão inválida só aumenta o risco de bloqueio.

## Rodar localmente
```bash
python processar_instagram.py --sem-upload   # usa cookies_instagram.json se IG_SESSION_SECRET estiver vazio
```
