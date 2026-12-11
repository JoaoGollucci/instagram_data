"""Job diário: busca os stories dos perfis do CSV de entrada, extrai os links dos stickers e grava CSV no GCS.

Não abre navegador nem faz login: usa a sessão salva por renovar_sessao.py.
Exit codes: 0 = ok | 1 = erro inesperado | 3 = sessão inválida (rodar renovar_sessao.py)
            4 = página do Instagram mudou de estrutura (revisar extrair_reels_do_html)

Uso local:  python processar_instagram.py [--sem-upload]
            python processar_instagram.py --carregar-bq gs://.../output_final_YYYYMMDD.csv  (só recarga no BQ)
"""
import base64
import collections
import hashlib
import io
import json
import os
import re
import sys
from datetime import datetime
from urllib.parse import parse_qs, urlparse

import pandas as pd
from dotenv import load_dotenv

from ig_client import (EstruturaMudou, InstagramClient, PerfilIndisponivel, SessaoInvalida,
                       carregar_sessao)

load_dotenv()

hoje = datetime.now()

# Configurações (caminhos começando com gs:// são lidos/gravados no GCS)
BUCKET_NAME = os.getenv('GCS_BUCKET_NAME', 'projeto-meli-teste')
PERFIS_PATH = os.getenv('PERFIS_PATH', 'perfis_instagram_nov_2026.csv')
COLUNA_INSTAGRAM = os.getenv('PERFIS_COLUNA_INSTAGRAM', 'instagram')
JSON_FOLDER = os.getenv('JSON_FOLDER', 'teste_json')
ORIGEM_PADRAO = 'Outros'  # link com domínio não mapeado
OUTPUT_FOLDER = 'instagram'
MANTER_ARQUIVOS_BRUTOS = os.getenv('MANTER_ARQUIVOS_BRUTOS', 'false').lower() == 'true'
BQ_TABLE = os.getenv('BQ_TABLE', '')  # projeto.dataset.tabela particionada por `date`; vazio = não carrega

# Origem -> domínios. Casa o domínio exato e qualquer subdomínio (www., produto., etc.).
# Links de domínio não listado entram como ORIGEM_PADRAO ('Outros').
# Domínios próprios de perfis (ex.: helainevieira.com.br/p/...) e encurtadores genéricos são páginas
# intermediárias cuja loja varia por link -> ficam em 'Outros'.
_ORIGENS_POR_LOJA = {
    # varejo
    'Amazon': ['amazon.com.br', 'amazon.com', 'link.amazon', 'amzn.to', 'amzlink.to', 'amzn.promos.link', 'a.co'],
    'Mercado Livre': ['mercadolivre.com.br', 'mercadolivre.com', 'meli.la', 'mercadolibre.com'],
    'Shopee': ['shopee.com.br', 'shp.ee', 'collshp.com'],
    'Magazine Luiza': ['magazineluiza.com.br', 'magazinevoce.com.br', 'magazineluiza.onelink.me', 'magalu.com', 'magalu.com.br'],
    'AliExpress': ['aliexpress.com', 'aliexpress.us', 'a.aliexpress.com'],
    'KaBuM!': ['kabum.com.br'],
    'TikTok': ['tiktok.com', 'vt.tiktok.com', 'vm.tiktok.com'],
    'Shein': ['shein.com', 'shein.com.br', 'onelink.shein.com'],
    'Temu': ['temu.com'],
    'Casas Bahia': ['casasbahia.com.br'],
    'Americanas': ['americanas.com.br'],
    'Carrefour': ['carrefour.com.br'],
    'Netshoes': ['netshoes.com.br'],
    'Centauro': ['centauro.com.br'],
    'Nike': ['nike.com.br'],
    'Renner': ['lojasrenner.com.br'],
    'Camicado': ['camicado.com.br'],
    "Sam's Club": ['samsclub.com.br'],
    'Terabyte': ['terabyteshop.com.br'],
    'Pichau': ['pichau.com.br'],
    'Webcontinental': ['webcontinental.com.br'],
    'Electrolux': ['electrolux.com.br', 'electrolux.mais.app'],
    # beleza
    'Natura': ['natura.com.br', 'natura.com'],
    'O Boticário': ['boticario.com.br'],
    'Beleza na Web': ['belezanaweb.com.br', 'blz.to'],
    'Sephora': ['sephora.com.br'],
    'Época Cosméticos': ['epocacosmeticos.com.br'],
    'Ela Usa': ['elausa.com.br'],
    'MAC': ['maccosmetics.com.br'],
    # canais / não-varejo
    'WhatsApp': ['whatsapp.com', 'wa.me', 'redirecionazap.com'],
    'Telegram': ['t.me', 'telegram.me'],
    'YouTube': ['youtube.com', 'youtu.be', 'openyou.tube', 'openinyoutu.be'],
    'Instagram': ['instagram.com'],
    'Link na bio': ['linktr.ee', 'beacons.ai'],
    'Google': ['google.com', 'google.com.br'],
    'Encurtador': ['encurtador.com.br', 'tinyurl.com', 'curt.link', 'bit.ly'],
}
ORIGENS = {dom: loja for loja, doms in _ORIGENS_POR_LOJA.items() for dom in doms}

# Redes de afiliados que carregam a URL final num parâmetro (dá para classificar sem requisição extra)
_PARAM_DESTINO = {'click.linksynergy.com': 'murl', 'awin1.com': 'ued'}


def origem(dom):
    """Loja do domínio, testando o domínio e seus sufixos (produto.mercadolivre.com.br -> mercadolivre.com.br)."""
    partes = (dom or '').split('.')
    for i in range(len(partes) - 1):
        loja = ORIGENS.get('.'.join(partes[i:]))
        if loja:
            return loja
    return None


# ---------------------------------------------------------------- GCS / arquivos

def _gcs_blob(caminho):
    from google.cloud import storage
    bucket, _, nome = caminho[len('gs://'):].partition('/')
    return storage.Client().bucket(bucket).blob(nome)


def escrever_json(caminho, dados):
    with open(caminho, 'w', encoding='utf-8') as f:
        json.dump(dados, f, ensure_ascii=False, indent=1)


def upload_to_gcs(bucket_name, source_file, destination_blob):
    _gcs_blob(f"gs://{bucket_name}/{destination_blob}").upload_from_filename(source_file)
    print(f"✓ Arquivo enviado para: gs://{bucket_name}/{destination_blob}")


def carregar_bigquery(uri, tabela):
    """Substitui a partição do dia (data do nome output_final_YYYYMMDD.csv) pelo conteúdo do CSV.

    WRITE_TRUNCATE na partição: rodar de novo no mesmo dia substitui em vez de duplicar.
    As colunas entram por posição na ordem do schema da tabela (os nomes do CSV são ignorados),
    então a quantidade de colunas precisa bater, senão os dados entrariam deslocados.
    """
    from google.cloud import bigquery
    dia = re.search(r'(\d{8})\.csv$', uri).group(1)
    client = bigquery.Client(project=tabela.split('.')[0])

    cabecalho = _gcs_blob(uri).download_as_bytes(start=0, end=4095).decode('utf-8-sig').splitlines()[0]
    n_csv, n_tabela = len(cabecalho.split(',')), len(client.get_table(tabela).schema)
    if n_csv != n_tabela:
        raise RuntimeError(f"CSV tem {n_csv} colunas e {tabela} tem {n_tabela}: ajuste a tabela ou o "
                           f"CSV de perfis antes de carregar ({uri})")

    # CREATE_NEVER: a tabela já existe; sem isso o load exige bigquery.tables.create no dataset inteiro
    config = bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.CSV, skip_leading_rows=1,
                                    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                                    create_disposition=bigquery.CreateDisposition.CREATE_NEVER)
    job = client.load_table_from_uri(uri, f"{tabela}${dia}", job_config=config)
    job.result()
    print(f"✓ BigQuery: {job.output_rows} linhas em {tabela} (partição {dia})")


# ---------------------------------------------------------------- perfis

_HANDLE_VALIDO = re.compile(r'^[a-z0-9._]{1,30}$')


def extrair_handles(valor):
    """Normaliza a célula da coluna instagram em uma lista de @ válidos.
    Aceita '@perfil', URL do perfil e mais de um @ na mesma célula ('a e b', 'a b').
    Retorna (handles_validos, tokens_invalidos)."""
    texto = str(valor or '').strip().lower()
    texto = re.sub(r'https?://(www\.)?instagram\.com/', ' ', texto)
    texto = re.sub(r'\?\S*', ' ', texto)  # query string de URL (?igsh=...)
    validos, invalidos = [], []
    for token in re.split(r'[\s,;/|]+|\s+e\s+', texto):
        token = token.strip().lstrip('@').strip('.')
        if not token or token == 'e':
            continue
        if _HANDLE_VALIDO.match(token) and not re.search(r'(instagram|youtube)\.com', token):
            validos.append(token)
        else:
            invalidos.append(token)
    return validos, invalidos


def resolver_arquivo_perfis(caminho):
    """Arquivo -> ele mesmo. Pasta (termina em '/' ou é diretório local) -> o .csv mais recente dentro dela
    (sem descer em subpastas). Assim basta subir o CSV do mês na pasta, sem reconfigurar o job."""
    if caminho.startswith('gs://'):
        if not caminho.endswith('/'):
            return caminho
        from google.cloud import storage
        bucket, _, prefixo = caminho[len('gs://'):].partition('/')
        blobs = [b for b in storage.Client().list_blobs(bucket, prefix=prefixo, delimiter='/')
                 if b.name.lower().endswith('.csv')]
        if not blobs:
            raise FileNotFoundError(f"Nenhum .csv em {caminho}")
        return f"gs://{bucket}/{max(blobs, key=lambda b: b.updated).name}"
    if os.path.isdir(caminho):
        csvs = [os.path.join(caminho, f) for f in os.listdir(caminho) if f.lower().endswith('.csv')]
        if not csvs:
            raise FileNotFoundError(f"Nenhum .csv em {caminho}")
        return max(csvs, key=os.path.getmtime)
    return caminho


def carregar_perfis():
    """Lê o CSV de entrada (local ou gs://, arquivo ou pasta) mantendo todas as colunas; adiciona `_handles`."""
    arquivo = resolver_arquivo_perfis(PERFIS_PATH)
    print(f"📄 Perfis: {arquivo}")
    if arquivo.startswith('gs://'):
        texto = _gcs_blob(arquivo).download_as_bytes().decode('utf-8-sig')
        df = pd.read_csv(io.StringIO(texto), dtype=str, keep_default_na=False)
    else:
        df = pd.read_csv(arquivo, dtype=str, keep_default_na=False, encoding='utf-8-sig')
    if COLUNA_INSTAGRAM not in df.columns:
        raise ValueError(f"Coluna '{COLUNA_INSTAGRAM}' não encontrada em {arquivo}: {list(df.columns)}")
    extraidos = df[COLUNA_INSTAGRAM].map(extrair_handles)
    df['_handles'] = extraidos.map(lambda x: x[0])
    invalidos = [(v, inv) for v, (_, inv) in zip(df[COLUNA_INSTAGRAM], extraidos) if inv]
    if invalidos:
        print(f"⚠ {len(invalidos)} valores inválidos na coluna '{COLUNA_INSTAGRAM}' (ignorados): "
              + ", ".join(f"'{v}'" for v, _ in invalidos))
    return df


# ---------------------------------------------------------------- links

def url_destino(url):
    """Desembrulha redirects conhecidos (l.instagram.com/?u=, linksynergy murl=, awin ued=)."""
    for _ in range(3):
        p = urlparse(url or '')
        host = p.netloc.lower().split(':')[0]
        host = host[4:] if host.startswith('www.') else host
        param = 'u' if host.endswith('l.instagram.com') else _PARAM_DESTINO.get(host)
        alvo = parse_qs(p.query).get(param) if param else None
        if not alvo:
            return url
        url = alvo[0]
    return url


def dominio(url):
    host = urlparse(url_destino(url)).netloc.lower().split(':')[0]
    return host[4:] if host.startswith('www.') else host


def link_publicado(url):
    """Link como o perfil publicou: sem o redirect do Instagram e sem o fbclid, que muda a cada
    visualização (o mesmo link pareceria novo todo dia). Os parâmetros de afiliado são mantidos."""
    p = urlparse(url)
    if p.netloc.lower().endswith('l.instagram.com'):
        url = (parse_qs(p.query).get('u') or [url])[0]
    url = re.sub(r'(?<=[?&])fbclid=[^&#]*&?', '', url)
    return re.sub(r'[?&](?=#|$)', '', url)


def extrair_links(reel):
    """[(username, link_publicado, dominio)] de todos os stickers de link de um reel."""
    username = (reel.get('user') or {}).get('username')
    saida = []
    for item in reel.get('items') or []:
        for sticker in item.get('story_link_stickers') or []:
            url = (sticker.get('story_link') or {}).get('url')
            if url:
                saida.append((username, link_publicado(url), dominio(url)))
    return saida


def gerar_id(valores):
    """ID curto do registro: 12 caracteres (a-z, 2-7) do SHA-256 de todas as colunas.
    É determinístico: reprocessar o mesmo dia gera os mesmos IDs."""
    digest = hashlib.sha256('|'.join(map(str, valores)).encode('utf-8')).digest()
    return base64.b32encode(digest).decode('ascii')[:12].lower()


def montar_csv(resultados, perfis):
    """Uma linha por (linha do CSV de entrada, link distinto), com todas as colunas de entrada
    + `origin`, `date`, `promo_link` e `id`. Links de domínio não mapeado entram como 'Outros';
    perfis sem nenhum sticker de link não entram."""
    links_por_handle = {
        h: {(origem(d) or ORIGEM_PADRAO, link) for reel in reels for (_, link, d) in extrair_links(reel)}
        for h, reels in resultados.items()
    }
    colunas = [c for c in perfis.columns if c != '_handles']
    linhas = []
    for _, row in perfis.iterrows():
        links = set().union(*(links_por_handle.get(h, set()) for h in row['_handles']))
        for loja, link in sorted(links):
            linhas.append({**{c: row[c] for c in colunas}, 'origin': loja,
                           'date': hoje.strftime('%Y-%m-%d'), 'promo_link': link})
    df = pd.DataFrame(linhas, columns=colunas + ['origin', 'date', 'promo_link'])
    df = df.drop_duplicates().reset_index(drop=True)
    df['id'] = [gerar_id(v) for v in df.itertuples(index=False, name=None)]
    return df


# ---------------------------------------------------------------- coleta

def coletar_reels(client, usernames):
    """Uma requisição por perfil (/stories/{u}/), com pausa aleatória entre elas.
    Retorna {username: [reels]} só dos perfis consultados com sucesso."""
    resultados, falhas_estrutura, indisponiveis, ok = {}, [], [], 0
    print(f"📸 Buscando stories de {len(usernames)} perfis...")
    for i, u in enumerate(usernames):
        if i:
            client.pausa()
        try:
            achados = client.buscar_reels(u)
            ok += 1
        except SessaoInvalida:
            raise
        except PerfilIndisponivel:
            indisponiveis.append(u)
            print(f"  ✗ {u}: perfil indisponível")
            continue
        except EstruturaMudou as e:
            falhas_estrutura.append(u)
            print(f"  ✗ {u} - {e}")
            if not ok and len(falhas_estrutura) >= 3:
                raise  # 3 primeiros perfis sem o bloco de dados: não adianta continuar
            continue
        except Exception as e:
            print(f"  ✗ {u} - {str(e)[:100]}")
            continue
        n = sum(len(r.get('items') or []) for r in achados)
        print(f"  {'✓' if n else '·'} {u}: {n} stories")
        resultados[u] = achados
    if indisponiveis:
        print(f"⚠ {len(indisponiveis)} perfis indisponíveis (revisar planilha): {indisponiveis}")
    if falhas_estrutura:
        print(f"⚠ {len(falhas_estrutura)} perfis sem bloco de dados: {falhas_estrutura}")
    return resultados


def main(upload=True):
    print("=" * 60)
    print("INSTAGRAM STORIES CAPTURE")
    print("=" * 60)

    perfis = carregar_perfis()
    usernames = list(dict.fromkeys(h for hs in perfis['_handles'] for h in hs))  # únicos, na ordem
    print(f"✓ {len(perfis)} linhas -> {len(usernames)} perfis únicos para consultar")

    client = InstagramClient(carregar_sessao())
    conta = client.validar_sessao()
    print(f"✓ Sessão válida (user_id {conta})")

    # A sessão é somente leitura aqui: só renovar_sessao.py grava (evita o job sobrescrever
    # uma renovação feita enquanto ele rodava).
    resultados = coletar_reels(client, usernames)
    reels = [r for rs in resultados.values() for r in rs]

    print(f"✓ {sum(1 for r in reels if r.get('items'))} perfis com story ativo")

    if MANTER_ARQUIVOS_BRUTOS:
        os.makedirs(JSON_FOLDER, exist_ok=True)
        for reel in reels:
            nome = (reel.get('user') or {}).get('username', reel.get('id'))
            escrever_json(os.path.join(JSON_FOLDER, f"{nome}_stories.json"), [reel])
        print(f"📁 Arquivos brutos mantidos em: {JSON_FOLDER}/")

    nao_mapeados = collections.Counter(d for r in reels for (_, _, d) in extrair_links(r) if not origem(d))
    if nao_mapeados:
        print(f"ℹ Domínios sem origem mapeada (entram como {ORIGEM_PADRAO}): {dict(nao_mapeados.most_common(20))}")

    df = montar_csv(resultados, perfis)
    csv_filename = f"output_final_{hoje.strftime('%Y%m%d')}.csv"
    df.to_csv(csv_filename, index=False)
    print(f"✓ CSV gerado: {csv_filename} ({len(df)} linhas, {df[COLUNA_INSTAGRAM].nunique()} perfis)")

    if upload:
        upload_to_gcs(BUCKET_NAME, csv_filename, f"{OUTPUT_FOLDER}/{csv_filename}")
        os.remove(csv_filename)
        if BQ_TABLE:
            carregar_bigquery(f"gs://{BUCKET_NAME}/{OUTPUT_FOLDER}/{csv_filename}", BQ_TABLE)

    print("=" * 60)
    print("✅ PROCESSAMENTO CONCLUÍDO COM SUCESSO")
    print("=" * 60)


if __name__ == '__main__':
    if '--carregar-bq' in sys.argv:
        # Recarga manual de arquivos já no GCS (sem coletar):
        #   python processar_instagram.py --carregar-bq gs://.../output_final_YYYYMMDD.csv [...]
        if not BQ_TABLE:
            sys.exit("Defina BQ_TABLE (projeto.dataset.tabela)")
        for uri in sys.argv[sys.argv.index('--carregar-bq') + 1:]:
            carregar_bigquery(uri, BQ_TABLE)
        sys.exit(0)
    try:
        main(upload='--sem-upload' not in sys.argv)
    except SessaoInvalida as e:
        print(f"\n✗ SESSÃO INVÁLIDA: {e}\n  → Rode localmente: python renovar_sessao.py")
        sys.exit(3)
    except EstruturaMudou as e:
        print(f"\n✗ ESTRUTURA DO INSTAGRAM MUDOU: {e}")
        sys.exit(4)
    except Exception as e:
        import traceback
        print(f"\n✗ ERRO: {e}")
        traceback.print_exc()
        sys.exit(1)
