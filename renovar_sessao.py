"""Renova a sessão do Instagram (rodar LOCALMENTE, só quando o job diário avisar que a sessão expirou).

Abre o Chrome, reaproveita a sessão do perfil persistente se o servidor ainda a aceitar ou faz login com
LOGIN/SENHA do .env (2FA por app autenticador é preenchido sozinho se IG_TOTP_SECRET estiver definido;
captcha/checkpoint você resolve na janela). Depois testa a sessão exatamente como o job faz (HTTP, sem
navegador) e só então a publica no Secret Manager (IG_SESSION_SECRET) ou em cookies_instagram.json.

Uso:  python renovar_sessao.py [usuario_para_teste ...]
"""
import os
import sys
import time

from dotenv import load_dotenv

load_dotenv()

from instagram_network_capture import (criar_driver, fazer_login_instagram,  # noqa: E402
                                       verificar_sessao_ativa)
from ig_client import (EstruturaMudou, InstagramClient, PerfilIndisponivel,  # noqa: E402
                       SessaoInvalida, salvar_sessao)

_FETCH_JS = """
const [url, done] = [arguments[0], arguments[arguments.length - 1]];
fetch(url, {credentials: 'include'})
  .then(r => r.text().then(t => done({status: r.status, url: r.url, body: t})))
  .catch(e => done({status: -1, url: '', body: String(e)}));
"""


def sessao_autenticada(driver):
    """Pergunta ao servidor (não à interface) se a sessão está logada.
    /accounts/edit/ exige login: deslogado redireciona para /accounts/login/ ou vem 'not-logged-in'.
    Retorna True, False, ou None quando inconclusivo (ex.: 429)."""
    if not any(c["name"] == "sessionid" for c in driver.get_cookies()):
        print("  · cookie sessionid ausente")
        return False
    if "instagram.com" not in driver.current_url:
        driver.get("https://www.instagram.com/")
        time.sleep(3)
    driver.set_script_timeout(30)
    r = driver.execute_async_script(_FETCH_JS, "/accounts/edit/")
    final = r.get("url") or ""
    if any(p in final for p in ("/accounts/login", "/challenge", "/checkpoint")) or \
            "not-logged-in" in (r["body"] or "")[:3000]:
        print(f"  · servidor rejeitou a sessão ({final or r['status']})")
        return False
    if r["status"] == 200:
        return True
    print(f"  · verificação inconclusiva: HTTP {r['status']}")
    return None


def testar_como_job(sessao, usuarios):
    """Mesmo caminho do job: HTTP puro com a sessão exportada. Retorna True se funcionou."""
    client = InstagramClient(sessao, delay=(2, 4))
    try:
        client.validar_sessao()
        print("  ✓ /accounts/edit/ via HTTP: logado")
        for i, u in enumerate(usuarios):
            if i:
                client.pausa()
            try:
                reels = client.buscar_reels(u)
            except PerfilIndisponivel:
                print(f"  · /stories/{u}/: perfil indisponível (use outro perfil de teste)")
                continue
            stories = sum(len(r.get("items") or []) for r in reels)
            links = sum(len(it.get("story_link_stickers") or []) for r in reels for it in r.get("items") or [])
            print(f"  ✓ /stories/{u}/: {stories} stories, {links} links")
        return True
    except (SessaoInvalida, EstruturaMudou, RuntimeError) as e:
        print(f"  ✗ {type(e).__name__}: {e}")
        return False


def main():
    usuarios_teste = sys.argv[1:] or ["alvorada_mental"]
    driver, _, _ = criar_driver(headless=False)
    if driver is None:
        sys.exit(1)
    try:
        verificar_sessao_ativa(driver)  # abre a home e deixa os cookies do perfil carregados
        auth = sessao_autenticada(driver)
        if auth is False:
            print("→ Sessão inválida - fazendo login")
            driver.delete_all_cookies()  # descarta a sessão morta antes de logar de novo
            resultado = fazer_login_instagram(driver, os.getenv("LOGIN"), os.getenv("SENHA"))
            if resultado != "sucesso":
                print(f"✗ Login não concluído: {resultado}")
                sys.exit(1)
            if sessao_autenticada(driver) is False:
                print("✗ Login aparentou sucesso mas o servidor não reconhece a sessão - nada foi salvo")
                sys.exit(1)
        print("✓ Sessão do navegador aceita pelo servidor")

        sessao = {
            "cookies": [{k: c[k] for k in ("name", "value", "domain", "path", "expiry") if k in c}
                        for c in driver.get_cookies()],
            "user_agent": driver.execute_script("return navigator.userAgent"),
        }
    finally:
        driver.quit()

    print("Testando como o job (HTTP, sem navegador):")
    if not testar_como_job(sessao, usuarios_teste):
        print("✗ Teste falhou - sessão NÃO foi salva")
        sys.exit(2)
    print(f"✓ Sessão salva em {salvar_sessao(sessao)}")


if __name__ == "__main__":
    main()
