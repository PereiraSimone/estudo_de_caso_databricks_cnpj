# Databricks notebook source
# COMMAND ----------
"""
Ingestão Automatizada via Protocolo WebDAV na Base Aberta da Receita Federal do Brasil (Landing Zone)
Conforme Seção 3.4.1 e Figuras 5 e 6 da Monografia A.L.I.C.E. (p. 40-41).

Funcionalidades:
1. Conecta ao servidor Nextcloud/WebDAV público da Receita Federal (tratando cookie de sessão F5).
2. Mapeia os diretórios de competência mensal (ex: ['2026-01', ..., '2026-10']) e identifica o mês mais recente.
3. Extrai todos os links de download `.zip` por categoria (Empresas, Estabelecimentos, Sócios e Tabelas de Apoio).
4. Faz a replicação idempotente para o Databricks Volume (`/Volumes/workspace/default/cnpj_ingestion/bronze`),
   pulando arquivos já existentes no Volume para otimizar tempo e banda.
"""

import os
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET
from typing import Dict, List, Optional

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

TOKEN_COMPARTILHAMENTO = "YggdBLfdninEJX9"
BASE_URL_RFB = "https://arquivos.receitafederal.gov.br"
URL_WEBDAV = f"{BASE_URL_RFB}/public.php/webdav/"
LANDING_VOLUME_BASE = "/Volumes/workspace/default/cnpj_ingestion/bronze"

HEADERS = {
    "Depth": "1",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
}

CATEGORIAS_ARQUIVOS = {
    "Empresas": "Empresas",
    "Estabelecimentos": "Estabelecimentos",
    "Socios": "Socios",
    "Tabelas_Apoio": "(Cnaes|Motivos|Municipios|Naturezas|Paises|Qualificacoes|Simples)",
}


def criar_sessao_webdav() -> Optional[requests.Session]:
    """Inicializa sessão HTTP autenticada com cookie do balanceador F5 da Receita Federal."""
    for tentativa in range(3):
        try:
            session = requests.Session()
            session.verify = False
            session.get(f"{BASE_URL_RFB}/", headers=HEADERS, timeout=15)
            resp = session.request(
                "PROPFIND",
                URL_WEBDAV,
                auth=(TOKEN_COMPARTILHAMENTO, ""),
                headers=HEADERS,
                timeout=15,
            )
            resp.raise_for_status()
            if resp.content:
                return session
            print(f"Tentativa {tentativa + 1}: resposta vazia do servidor, tentando novamente...")
        except requests.exceptions.RequestException as exc:
            print(f"Tentativa {tentativa + 1} falhou devido a erro de conexão: {exc}")
        if tentativa < 2:
            time.sleep(3)
    print("Não foi possível estabelecer conexão com o servidor WebDAV após 3 tentativas.")
    return None


def listar_itens_webdav(session: requests.Session, sub_path: str = "") -> List[str]:
    """Executa PROPFIND em um diretório WebDAV e retorna a lista de itens contidos nele."""
    target_url = f"{URL_WEBDAV.rstrip('/')}/{sub_path.strip('/')}" if sub_path else URL_WEBDAV
    resp = session.request(
        "PROPFIND",
        target_url,
        auth=(TOKEN_COMPARTILHAMENTO, ""),
        headers=HEADERS,
        timeout=20,
    )
    resp.raise_for_status()

    root = ET.fromstring(resp.content)
    namespaces = {"d": "DAV:"}
    itens: List[str] = []

    for response_node in root.findall("d:response", namespaces):
        href_node = response_node.find("d:href", namespaces)
        if href_node is None or not href_node.text:
            continue
        nome_item = urllib.parse.unquote(href_node.text.strip("/").split("/")[-1])
        if nome_item and nome_item not in (TOKEN_COMPARTILHAMENTO, sub_path.strip("/"), "webdav"):
            itens.append(nome_item)

    return sorted(itens)


def mapear_diretorios_e_links(
    session: requests.Session,
    ano_filtro: str = "2026",
) -> Dict[str, Dict[str, List[str]]]:
    """
    Mapeia todos os diretórios mensais do ano especificado (Figura 5 e Figura 6 da monografia)
    e retorna os links de download direto agrupados por competência e categoria.
    """
    print("1. Acessando o servidor para encontrar a pasta do mês mais recente...")
    todos_itens = listar_itens_webdav(session)
    pastas_mensais = sorted([item for item in todos_itens if re.match(r"^\d{4}-\d{2}$", item)])

    if not pastas_mensais:
        print("Nenhuma pasta mensal (YYYY-MM) encontrada na raiz do WebDAV.")
        return {}

    pasta_mais_atual = pastas_mensais[-1]
    print(f"-> Pasta mais atual encontrada: {pasta_mais_atual}\n")
    print(f"2. Entrando na pasta '{pasta_mais_atual}' para capturar os arquivos .zip...\n")

    pastas_ano = [p for p in pastas_mensais if p.startswith(ano_filtro)] or [pasta_mais_atual]
    print(f"Mapeando diretórios de {ano_filtro} no servidor...")
    print(f"Encontrados {len(pastas_ano)} meses de {ano_filtro}: {pastas_ano}")

    catalogo_links: Dict[str, Dict[str, List[str]]] = {}

    for pasta_mes in pastas_ano:
        print(f"  -> Extraindo links da pasta {pasta_mes}...")
        arquivos_mes = listar_itens_webdav(session, pasta_mes)
        arquivos_zip = [arq for arq in arquivos_mes if arq.lower().endswith(".zip")]

        catalogo_links[pasta_mes] = {cat: [] for cat in CATEGORIAS_ARQUIVOS}
        for arq in arquivos_zip:
            download_url = (
                f"{BASE_URL_RFB}/index.php/s/{TOKEN_COMPARTILHAMENTO}/download"
                f"?path=/{pasta_mes}&files={urllib.parse.quote(arq)}"
            )
            for categoria, padrao_regex in CATEGORIAS_ARQUIVOS.items():
                if re.search(padrao_regex, arq, re.IGNORECASE):
                    catalogo_links[pasta_mes][categoria].append(download_url)
                    break

    # Exibe resumo dos links capturados da pasta mais recente (conforme Figura 5)
    print("\n--- Links Capturados com Sucesso! ---\n")
    links_recentes = catalogo_links.get(pasta_mais_atual, {})
    for categoria, lista_links in links_recentes.items():
        if not lista_links:
            continue
        print(f"[{categoria}] - {len(lista_links)} arquivo(s):")
        for link in lista_links[:3]:  # Mostra os 3 primeiros para não poluir muito a tela
            print(f"  - {link}")
        if len(lista_links) > 3:
            print(f"  - ... e mais {len(lista_links) - 3} arquivo(s).")

    return catalogo_links


def replicar_arquivos_para_volume(
    session: requests.Session,
    catalogo_links: Dict[str, Dict[str, List[str]]],
    volume_base: str = LANDING_VOLUME_BASE,
    executar_download: bool = True,
) -> None:
    """
    Realiza a replicação idempotente dos arquivos .zip para o Volume do Databricks (Figura 6).
    Caso o arquivo já exista no Volume, pula o download.
    """
    for categoria in CATEGORIAS_ARQUIVOS:
        print("\n" + "=" * 55)
        print(f" INICIANDO INGESTÃO DA CATEGORIA: {categoria.upper()}")
        print("=" * 55)

        for pasta_mes, dict_categorias in catalogo_links.items():
            lista_links = dict_categorias.get(categoria, [])
            if not lista_links:
                continue

            print(f"\n {categoria} | MÊS: {pasta_mes} | Total de arquivos: {len(lista_links)}")
            destino_dir = os.path.join(volume_base, categoria.lower(), pasta_mes)

            if executar_download and os.path.exists("/Volumes"):
                os.makedirs(destino_dir, exist_ok=True)

            for link in lista_links:
                parsed_qs = urllib.parse.parse_qs(urllib.parse.urlparse(link).query)
                nome_arquivo = parsed_qs.get("files", ["arquivo.zip"])[0]
                caminho_arquivo = os.path.join(destino_dir, nome_arquivo)

                if os.path.exists(caminho_arquivo) and os.path.getsize(caminho_arquivo) > 0:
                    print(f"   Pulando: {nome_arquivo} (Já existe no Volume)")
                    continue

                if not executar_download or not os.path.exists("/Volumes"):
                    print(f"   [DRY-RUN] Pronto para replicar: {nome_arquivo} -> {caminho_arquivo}")
                    continue

                print(f"   Baixando: {nome_arquivo} -> {caminho_arquivo} ...")
                with session.get(link, headers=HEADERS, stream=True, timeout=120) as r:
                    r.raise_for_status()
                    with open(caminho_arquivo, "wb") as f_out:
                        for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                            if chunk:
                                f_out.write(chunk)
                print(f"   Concluído: {nome_arquivo}")


def executar_replicacao_webdav(ano_filtro: str = "2026", executar_download: bool = True) -> None:
    """Ponto de entrada principal da etapa de Landing Zone WebDAV."""
    session = criar_sessao_webdav()
    if not session:
        return
    catalogo = mapear_diretorios_e_links(session, ano_filtro=ano_filtro)
    if catalogo:
        replicar_arquivos_para_volume(
            session=session,
            catalogo_links=catalogo,
            volume_base=LANDING_VOLUME_BASE,
            executar_download=executar_download,
        )


if __name__ == "__main__":
    executar_replicacao_webdav(ano_filtro="2026", executar_download=True)
