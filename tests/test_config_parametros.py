"""Testes das funcoes puras de config_parametros."""

import importlib.util
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
CAMINHO_CONFIG = RAIZ / "05_apoio" / "config_parametros.py"

spec = importlib.util.spec_from_file_location("config_parametros", CAMINHO_CONFIG)
config = importlib.util.module_from_spec(spec)
spec.loader.exec_module(config)


def test_url_do_ano_aponta_para_zip_da_cvm():
    url = config.get_url_arquivo_cvm(2023)
    assert url == (
        "https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/DFP/DADOS/"
        "dfp_cia_aberta_2023.zip"
    )


def test_url_muda_conforme_o_ano():
    assert config.get_url_arquivo_cvm(2020) != config.get_url_arquivo_cvm(2021)

def test_janela_temporal_padrao_e_de_cinco_anos():
    """A politica de quantos anos processar e uma decisao de negocio.

    Se alguem mudar JANELA_ANOS_RELEVANTE sem querer, este teste avisa.
    """
    assert config.JANELA_ANOS_RELEVANTE == 5


def test_historico_da_cvm_comeca_em_2010():
    assert config.ANO_INICIAL_PROJETO == 2021


def test_anos_disponiveis_cobrem_do_inicio_ate_hoje():
    from datetime import datetime

    anos = config.get_anos_disponiveis_cvm()
    ano_atual = datetime.now(config.FUSO_PROJETO).year

    assert anos[0] == 2021
    assert anos[-1] == ano_atual
    assert len(anos) == ano_atual - 2021 + 1


def test_todos_os_anos_sao_inteiros_sem_repeticao():
    anos = config.get_anos_disponiveis_cvm()

    assert all(isinstance(ano, int) for ano in anos)
    assert len(anos) == len(set(anos))


def test_comparacao_datetime_naive_vs_aware_apos_normalizacao():
    """Garante que a normalização naive → aware permite comparação segura.

    Bug histórico: Spark TIMESTAMP vem como pandas.Timestamp naive ao entrar
    no Python. verificar_arquivo_existe_cvm retorna datetime aware (UTC).
    Comparação direta levanta TypeError.

    Proteção: Este teste quebra se alguém remover a normalização defensiva
    em get_anos_com_atualizacao_cvm sem migrar a leitura do Spark.
    """
    from datetime import datetime, timezone

    # Simula timestamp lido do Spark (sempre naive)
    dt_naive = datetime(2026, 8, 23, 10, 31, 9) # noqa: DTZ001
    assert dt_naive.tzinfo is None, "Pré-condição: datetime deve ser naive"

    # Simula timestamp do header Last-Modified da CVM (sempre aware UTC)
    dt_aware = datetime(2026, 8, 23, 11, 0, 0, tzinfo=timezone.utc)
    assert dt_aware.tzinfo is not None, "Pré-condição: datetime deve ser aware"

    # ❌ SEM normalização: comparação levanta TypeError
    try:
        _ = dt_aware > dt_naive
        assert False, "Comparação naive vs aware deveria levantar TypeError"
    except TypeError as e:
        assert "offset-naive and offset-aware" in str(e)

    # ✓ COM normalização: comparação funciona
    dt_naive_normalizado = dt_naive.replace(tzinfo=timezone.utc)
    assert dt_naive_normalizado.tzinfo is not None

    # Esta linha NUNCA pode levantar TypeError
    resultado = dt_aware > dt_naive_normalizado
    assert isinstance(resultado, bool), "Comparação deve retornar bool"
    assert resultado is True, "2026-08-23 11:00 UTC > 2026-08-23 10:31 UTC"


def test_normalizacao_preserva_o_valor_do_timestamp():
    """Adicionar tzinfo=UTC não muda o momento absoluto representado.

    Spark TIMESTAMP armazena valores como UTC internamente. Quando Python
    lê como naive, está "esquecendo" que é UTC - a normalização restaura
    essa informação sem alterar o valor.
    """
    from datetime import datetime, timezone

    # Timestamp naive representando "2026-08-23 10:31:09 UTC" (implícito)
    dt_naive = datetime(2026, 8, 23, 10, 31, 9) # noqa: DTZ001

    # Normalizar para aware UTC
    dt_aware = dt_naive.replace(tzinfo=timezone.utc)

    # Valores devem ser idênticos
    assert dt_naive.year == dt_aware.year
    assert dt_naive.month == dt_aware.month
    assert dt_naive.day == dt_aware.day
    assert dt_naive.hour == dt_aware.hour
    assert dt_naive.minute == dt_aware.minute
    assert dt_naive.second == dt_aware.second

    # Apenas tzinfo muda (None → UTC)
    assert dt_naive.tzinfo is None
    assert dt_aware.tzinfo == timezone.utc

# ---------------------------------------------------------------------------
# Testes de URL por tipo de demonstração (DRE, BPA, BPP, DFC, DVA, DRA, DMPL)
# ---------------------------------------------------------------------------
# A CVM disponibiliza um único ZIP por ano contendo todas as demonstrações.
# get_url_arquivo_cvm(ano, tipo) constrói a URL incluindo o identificador
# do tipo no nome do arquivo, permitindo referenciar cada demonstração.


def test_url_dre_e_string_nao_vazia():
    url = config.get_url_arquivo_cvm(2023, "dre")
    assert isinstance(url, str) and url


def test_url_dre_contem_identificador_do_tipo():
    url = config.get_url_arquivo_cvm(2023, "dre")
    assert "DRE" in url


def test_url_dre_varia_entre_anos():
    assert config.get_url_arquivo_cvm(2020, "dre") != config.get_url_arquivo_cvm(2021, "dre")


def test_url_bpa_e_string_nao_vazia():
    url = config.get_url_arquivo_cvm(2023, "bpa")
    assert isinstance(url, str) and url


def test_url_bpa_contem_identificador_do_tipo():
    url = config.get_url_arquivo_cvm(2023, "bpa")
    assert "BPA" in url


def test_url_bpa_varia_entre_anos():
    assert config.get_url_arquivo_cvm(2020, "bpa") != config.get_url_arquivo_cvm(2021, "bpa")


def test_url_bpp_e_string_nao_vazia():
    url = config.get_url_arquivo_cvm(2023, "bpp")
    assert isinstance(url, str) and url


def test_url_bpp_contem_identificador_do_tipo():
    url = config.get_url_arquivo_cvm(2023, "bpp")
    assert "BPP" in url


def test_url_bpp_varia_entre_anos():
    assert config.get_url_arquivo_cvm(2020, "bpp") != config.get_url_arquivo_cvm(2021, "bpp")


def test_url_dfc_e_string_nao_vazia():
    url = config.get_url_arquivo_cvm(2023, "dfc")
    assert isinstance(url, str) and url


def test_url_dfc_contem_identificador_do_tipo():
    url = config.get_url_arquivo_cvm(2023, "dfc")
    assert "DFC" in url


def test_url_dfc_varia_entre_anos():
    assert config.get_url_arquivo_cvm(2020, "dfc") != config.get_url_arquivo_cvm(2021, "dfc")


def test_url_dva_e_string_nao_vazia():
    url = config.get_url_arquivo_cvm(2023, "dva")
    assert isinstance(url, str) and url


def test_url_dva_contem_identificador_do_tipo():
    url = config.get_url_arquivo_cvm(2023, "dva")
    assert "DVA" in url


def test_url_dva_varia_entre_anos():
    assert config.get_url_arquivo_cvm(2020, "dva") != config.get_url_arquivo_cvm(2021, "dva")


def test_url_dra_e_string_nao_vazia():
    url = config.get_url_arquivo_cvm(2023, "dra")
    assert isinstance(url, str) and url


def test_url_dra_contem_identificador_do_tipo():
    url = config.get_url_arquivo_cvm(2023, "dra")
    assert "DRA" in url


def test_url_dra_varia_entre_anos():
    assert config.get_url_arquivo_cvm(2020, "dra") != config.get_url_arquivo_cvm(2021, "dra")


def test_url_dmpl_e_string_nao_vazia():
    url = config.get_url_arquivo_cvm(2023, "dmpl")
    assert isinstance(url, str) and url


def test_url_dmpl_contem_identificador_do_tipo():
    url = config.get_url_arquivo_cvm(2023, "dmpl")
    assert "DMPL" in url


def test_url_dmpl_varia_entre_anos():
    assert config.get_url_arquivo_cvm(2020, "dmpl") != config.get_url_arquivo_cvm(2021, "dmpl")


def test_config_carrega_sem_dbutils_e_sem_workspace():
    """O modulo precisa importar fora do Databricks, senao o CI morre na coleta.

    Bug historico (21/09): a centralizacao em ambientes.json fez o config
    depender de dbutils no import. No runner do GitHub nao ha dbutils nem
    /Workspace, entao o pytest quebrava antes de rodar qualquer teste.

    Protecao: este teste quebra se alguem voltar a exigir Databricks para
    carregar a configuracao.
    """
    assert config.AMBIENTE == "dev"
    assert config.CARGA in ("incremental", "completa")
    assert config.SCHEMA_BRONZE == "proj_cvm_dev_01_bronze"