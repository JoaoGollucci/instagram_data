"""Cliente HTTP do Instagram (sem navegador) que reutiliza uma sessão já autenticada.

A sessão é criada localmente por `renovar_sessao.py` (login com navegador, 2FA etc.)
e guardada no Secret Manager (ou num arquivo local). Este módulo NUNCA faz login:
se a sessão estiver inválida ele levanta `SessaoInvalida` e o job falha rápido.
"""
import json
import os
import random
import re
import time

try:  # fingerprint TLS de Chrome (menos detectável); cai para requests se não instalado
    from curl_cffi import requests as http
    _IMPERSONATE = {"impersonate": "chrome"}
except ImportError:  # pragma: no cover
    import requests as http
    _IMPERSONATE = {}

BASE = "https://www.instagram.com"
UA_PADRAO = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
             "(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36")
SESSION_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cookies_instagram.json")


class SessaoInvalida(Exception):
    """Sessão expirada, deslogada ou em checkpoint: precisa rodar renovar_sessao.py."""


class EstruturaMudou(Exception):
    """A página não traz mais o bloco de dados esperado: o parser precisa ser revisto."""


class PerfilIndisponivel(Exception):
    """Instagram devolveu a página de erro (perfil renomeado, removido, banido ou bloqueou a conta)."""


# ---------------------------------------------------------------- persistência da sessão

def _secret_name():
    secret = os.getenv("IG_SESSION_SECRET", "")
    if secret and not secret.startswith("projects/"):
        secret = f"projects/{os.environ['GCP_PROJECT']}/secrets/{secret}"
    return secret


def _normalizar(dados):
    """Aceita o formato novo {"cookies": [...], "user_agent": ...} ou a lista antiga do Selenium."""
    if isinstance(dados, list):
        dados = {"cookies": dados}
    dados.setdefault("user_agent", UA_PADRAO)
    return dados


def carregar_sessao():
    secret = _secret_name()
    if secret:
        from google.cloud import secretmanager
        client = secretmanager.SecretManagerServiceClient()
        resp = client.access_secret_version(name=f"{secret}/versions/latest")
        return _normalizar(json.loads(resp.payload.data.decode("utf-8")))
    if not os.path.exists(SESSION_FILE):
        raise SessaoInvalida(f"Nenhuma sessão encontrada ({SESSION_FILE}). Rode renovar_sessao.py.")
    with open(SESSION_FILE, "r", encoding="utf-8") as f:
        return _normalizar(json.load(f))


def salvar_sessao(dados):
    """Grava a sessão (nova versão no Secret Manager, ou arquivo local). Usado só por renovar_sessao.py."""
    payload = json.dumps(dados, ensure_ascii=False).encode("utf-8")
    secret = _secret_name()
    if secret:
        from google.cloud import secretmanager
        client = secretmanager.SecretManagerServiceClient()
        client.add_secret_version(parent=secret, payload={"data": payload})
        _limpar_versoes_antigas(client, secret)
        return f"secret {secret}"
    with open(SESSION_FILE, "wb") as f:
        f.write(payload)
    return SESSION_FILE


def _limpar_versoes_antigas(client, secret, manter=5):
    """Desabilita versões antigas para não acumular (cada execução gera uma nova)."""
    try:
        from google.cloud import secretmanager
        ativas = [v for v in client.list_secret_versions(parent=secret)
                  if v.state == secretmanager.SecretVersion.State.ENABLED]
        for v in ativas[manter:]:  # a API lista da mais nova para a mais antiga
            client.disable_secret_version(name=v.name)
    except Exception as e:
        print(f"  ⚠ Não foi possível limpar versões antigas do secret: {e}")


# ---------------------------------------------------------------- cliente

class InstagramClient:
    """Baixa /stories/{username}/ como uma navegação normal de navegador.

    Validado em 2026-11: o documento HTML dessa página traz o JSON `xdt_api__v1__feed__reels_media`
    com os stories e `story_link_stickers`. Já as APIs JSON do web (web_profile_info, feed/reels_media)
    respondem 404/vazio para essa finalidade, por isso não são usadas.
    """

    def __init__(self, sessao, delay=(3, 8)):
        self.sessao = sessao
        self.delay = delay
        self.s = http.Session(**_IMPERSONATE)
        for c in sessao["cookies"]:
            self.s.cookies.set(c["name"], c["value"], domain=".instagram.com")
        self.s.headers.update({
            "User-Agent": sessao["user_agent"],
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "same-origin",
            "Sec-Fetch-User": "?1",
            "Upgrade-Insecure-Requests": "1",
            "Referer": f"{BASE}/",
        })
        ca = os.getenv("IG_CA_BUNDLE")  # só para redes com inspeção TLS (ex.: rede corporativa)
        self.verify = ca if ca else True

    def pausa(self):
        time.sleep(random.uniform(*self.delay))

    def _get_html(self, path, tentativas=4):
        for i in range(tentativas):
            r = self.s.get(BASE + path, allow_redirects=False, verify=self.verify, timeout=30)
            if r.status_code == 429 or r.status_code >= 500:
                espera = (2 ** i) * 30 + random.uniform(0, 10)
                print(f"  ⚠ HTTP {r.status_code} - aguardando {espera:.0f}s")
                time.sleep(espera)
                continue
            self._checar_auth(r)
            if r.status_code in (301, 302, 404):
                return None  # perfil inexistente / sem story -> redireciona para o perfil
            if r.status_code != 200:
                raise RuntimeError(f"HTTP {r.status_code} em {path}: {r.text[:200]}")
            if "not-logged-in" in r.text[:3000]:
                raise SessaoInvalida(f"Servidor respondeu como deslogado ({path})")
            return r.text
        raise RuntimeError(f"Excesso de tentativas (rate limit) em {path}")

    @staticmethod
    def _checar_auth(r):
        if r.status_code in (301, 302):
            destino = r.headers.get("location", "")
            if any(p in destino for p in ("/accounts/login", "/challenge", "/checkpoint", "/suspended")):
                raise SessaoInvalida(f"Redirecionado para {destino}")
        if r.status_code in (401, 403):
            raise SessaoInvalida(f"HTTP {r.status_code}: {r.text[:200]}")

    def validar_sessao(self):
        """/accounts/edit/ só abre logado (deslogado redireciona p/ login). Retorna o ds_user_id."""
        if not self.s.cookies.get("sessionid"):
            raise SessaoInvalida("Cookie sessionid ausente")
        if self._get_html("/accounts/edit/") is None:
            raise SessaoInvalida("/accounts/edit/ não abriu (sessão provavelmente expirada)")
        return self.s.cookies.get("ds_user_id")

    def buscar_reels(self, username):
        """Lista de reels (normalmente 0 ou 1) com os stories ativos do perfil."""
        html = self._get_html(f"/stories/{username}/")
        if html is None:
            return []
        if "xdt_api__v1__feed__reels_media" not in html:
            if '"canonicalRouteName":"comet.igweb.PolarisErrorRoute"' in html:
                raise PerfilIndisponivel(username)
            # rota de story válida mas sem o bloco de dados: estrutura do Instagram pode ter mudado
            raise EstruturaMudou(f"/stories/{username}/ sem xdt_api__v1__feed__reels_media")
        return extrair_reels_do_html(html)


# ---------------------------------------------------------------- parse

def _procurar(obj, chave):
    """Busca recursiva da primeira ocorrência de `chave` (independe do caminho `require[0][3]...`)."""
    if isinstance(obj, dict):
        if chave in obj:
            return obj[chave]
        filhos = obj.values()
    elif isinstance(obj, list):
        filhos = obj
    else:
        return None
    for v in filhos:
        achado = _procurar(v, chave)
        if achado is not None:
            return achado
    return None


def extrair_reels_do_html(html):
    """Procura `xdt_api__v1__feed__reels_media.reels_media` nos <script data-sjs> da página."""
    for bloco in re.findall(r'<script type="application/json"[^>]*data-sjs[^>]*>(.*?)</script>', html, re.DOTALL):
        if "xdt_api__v1__feed__reels_media" not in bloco:
            continue
        try:
            dados = _procurar(json.loads(bloco), "xdt_api__v1__feed__reels_media")
        except json.JSONDecodeError:
            continue
        if dados and dados.get("reels_media") is not None:
            return dados["reels_media"]
    return []
