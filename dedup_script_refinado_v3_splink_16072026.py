"""
Probabilistic Record Linkage System for Brazilian Health Data SUS
====================================================

This script performs probabilistic deduplication of individual records in health databases,
using record linkage with DuckDB and Splink. The complete process includes:

1. Reading and automatic encoding detection for multiple formats (CSV, DBF, Parquet, Excel, DBC e TXT)
2. Data standardization and cleaning (names, dates, sex, municipality)
3. Probabilistic deduplication with Splink using Expectation-Maximization algorithm
4. Rule-based decision refinement system for borderline pairs
5. Transitive clustering of duplicate records
6. Generation of final datasets with preserved original data

Authors: Dayan Oliveira, Alexandre Vilhena, Mário Junior e Julia Stefanie
Last update: 27 de Outubro de 2026
"""
from __future__ import annotations

from collections import defaultdict
import duckdb
import re
import csv
from pathlib import Path
from dataclasses import dataclass, field
from typing import Optional, List, Dict, Tuple
from enum import Enum
from datetime import datetime
import unicodedata
from splink import DuckDBAPI, Linker, SettingsCreator, block_on
from splink.blocking_rule_library import CustomRule
import psutil
import os
import pandas as pd
import polars as pl
import json
import time
import math
import gc
import sys

# ========================================================================================
# LOG SYSTEM CONFIGURATION
# ========================================================================================

# This system captures all console output (stdout and stderr) and saves to a .txt file
# with timestamp. Enables complete traceability of processing and debugging.

class Logger:
    """
    Class to duplicate console output to log file.   
    Captures all print() messages and errors, saving simultaneously
    to terminal and file. Essential for auditing long-running processes.
    """
    def __init__(self, filename):
        self.terminal = sys.stdout
        self.log = open(filename, 'w', encoding='utf-8')
    
    def write(self, message):
        self.terminal.write(message)
        self.log.write(message)
        self.log.flush()
    
    def flush(self):
        self.terminal.flush()
        self.log.flush()

# Create log file with unique timestamp for each execution
log_filename = f"log_deduplicacao_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
sys.stdout = Logger(log_filename)
sys.stderr = sys.stdout

print(f"Log will be saved at: {log_filename}")
print("="*60 + "\n")

# ========================================================================================
# MEMORY MANAGEMENT AND DUCKDB CONFIGURATION
# ========================================================================================

# DuckDB can process data larger than RAM through disk spillover.
# These functions configure adaptive memory limits based on available system RAM,
# ensuring stable processing even with large data volumes.

def get_available_memory_gb() -> float:
    """Get available system memory in GB
    Uses psutil to query virtual memory available at call time.
    Important: returns AVAILABLE memory, not total system memory.
    """
    mem = psutil.virtual_memory()
    available_gb = mem.available / (1024 ** 3)
    return available_gb

# Variáveis globais para controle de tempo
_block_start_time = None
_last_step_time = None
_block_peak_ram = 0.0
_block_name = ""
_block_registros = 0
_block_pares_gerados = 0
_block_pares_aprovados = 0

def monitor(etapa: str, bloco: str = "", registros: int = 0, pares: int = 0, is_final: bool = False):
    """
    Monitora memória e tempo em formato padronizado.
    Formato: [MONITOR] etapa | Bloco: X | Registros: X | Pares: X | RAM: X.XXGB (XX.X%) | Tempo etapa: Xs | Tempo acum: Xs
    
    Args:
        etapa: Nome da etapa (ex: "01_dados_carregados")
        bloco: Identificador do bloco (ex: "1990" ou "1990-1992")
        registros: Número de registros no bloco
        pares: Número de pares (gerados ou aprovados, dependendo da etapa)
        is_final: Se True, exibe resumo do bloco
    """
    global _block_start_time, _last_step_time, _block_peak_ram
    global _block_name, _block_registros, _block_pares_gerados, _block_pares_aprovados
    
    current_time = time.time()
    mem = psutil.virtual_memory()
    usado_gb = mem.used / (1024 ** 3)
    total_gb = mem.total / (1024 ** 3)
    
    # Atualiza pico de RAM do bloco
    if usado_gb > _block_peak_ram:
        _block_peak_ram = usado_gb
    
    # Atualiza informações do bloco
    if bloco:
        _block_name = bloco
    if registros > 0:
        _block_registros = registros
    
    # Calcula tempos
    if _last_step_time is None:
        tempo_etapa = 0.0
        tempo_acum = 0.0
    else:
        tempo_etapa = current_time - _last_step_time
        tempo_acum = current_time - _block_start_time if _block_start_time else 0.0
    
    _last_step_time = current_time
    
    # Monta a linha de log
    parts = [f"[MONITOR] {etapa}"]
    if _block_name:
        parts.append(f"Bloco: {_block_name}")
    if _block_registros > 0:
        parts.append(f"Registros: {_block_registros:,}")
    if pares > 0:
        parts.append(f"Pares: {pares:,}")
    parts.append(f"RAM: {usado_gb:.1f}GB ({mem.percent:.1f}%)")
    parts.append(f"Tempo etapa: {tempo_etapa:.1f}s")
    parts.append(f"Tempo acum: {tempo_acum:.1f}s")
    
    print("    " + " | ".join(parts))
    
    # Se é etapa final, exibe resumo do bloco
    if is_final:
        _print_block_summary(tempo_acum)

def monitor_init_block(bloco: str):
    """
    Inicializa o monitoramento para um novo bloco.
    DEVE ser chamado no início de process_year_block.
    """
    global _block_start_time, _last_step_time, _block_peak_ram
    global _block_name, _block_registros, _block_pares_gerados, _block_pares_aprovados
    
    _block_start_time = time.time()
    _last_step_time = _block_start_time
    _block_peak_ram = 0.0
    _block_name = bloco
    _block_registros = 0
    _block_pares_gerados = 0
    _block_pares_aprovados = 0

def monitor_set_pares_gerados(pares: int):
    """Registra o número de pares gerados pelo Splink."""
    global _block_pares_gerados
    _block_pares_gerados = pares

def monitor_set_pares_aprovados(pares: int):
    """Registra o número de pares aprovados."""
    global _block_pares_aprovados
    _block_pares_aprovados = pares

def _print_block_summary(tempo_total: float):
    """Imprime resumo consolidado do bloco."""
    global _block_name, _block_registros, _block_pares_gerados, _block_pares_aprovados, _block_peak_ram
    
    # Formata tempo
    if tempo_total >= 60:
        minutos = int(tempo_total // 60)
        segundos = int(tempo_total % 60)
        tempo_fmt = f"{minutos}m {segundos}s"
    else:
        tempo_fmt = f"{tempo_total:.1f}s"
    
    print(f"    [MONITOR] {'='*60}")
    print(f"    [MONITOR] RESUMO BLOCO {_block_name}")
    print(f"    [MONITOR] Registros: {_block_registros:,} | Pares gerados: {_block_pares_gerados:,} | Pares aprovados: {_block_pares_aprovados:,}")
    print(f"    [MONITOR] Pico RAM: {_block_peak_ram:.1f}GB | Tempo total: {tempo_fmt}")
    print(f"    [MONITOR] {'='*60}")

def configure_duckdb_memory(con: duckdb.DuckDBPyConnection, memory_percentage: float = 0.75) -> str:
    """Configure DuckDB to use a percentage of available memory with disk spillover
    DuckDB is configured to:
    1. Use up to memory_percentage% of available RAM (default 75%)
    2. Spillover to disk when exceeding the limit
    3. Disable object cache to free memory
    """
    available_gb = get_available_memory_gb()
    memory_limit_gb = available_gb * memory_percentage
    memory_limit_gb = max(1.0, min(memory_limit_gb, available_gb))
    
    # Create temporary directory for spillover (operations exceeding RAM)
    temp_dir = "./temp_duckdb"
    os.makedirs(temp_dir, exist_ok=True)
    
    # Configure DuckDB limits and behavior:

    # 1. memory_limit: defines max RAM before spilling to disk
    con.execute(f"SET memory_limit = '{memory_limit_gb:.1f}GB'")
    # 2. temp_directory: where to write temporary data during spillover
    con.execute(f"SET temp_directory = '{temp_dir}'")
    # 3. enable_object_cache: disable object caching to save RAM
    con.execute("SET enable_object_cache = false")
    
    config_msg = (
        f"DuckDB Memory Configuration:\n"
        f"  Available memory: {available_gb:.2f} GB\n"
        f"  Memory limit set: {memory_limit_gb:.2f} GB ({memory_percentage*100:.0f}%)\n"
        f"  Temp directory: {temp_dir}\n"
        f"  Spillover to disk: ENABLED"
    )
    
    return config_msg

# ========================================================================================
# USER CONFIGURATION AND DATA STRUCTURES
# ========================================================================================

# This section defines all configurable parameters for the deduplication process,
# including variable name mappings, comparison thresholds, blocking strategies,
# and data quality rules. Users should modify UserConfig parameters to adapt
# the system to their specific datasets and linkage needs.

def normalize_text(text: str) -> str:
    """Remove accents and special characters, convert to lowercase
    
    The normalization is used for name cleaning and standardization.
    Process:
    1. Decompose unicode characters (NFD normalization) - i.e. Canonical Decomposition to separate accents
    2. Remove diacritical marks (accents, tildes, etc.)
    3. Remove all non-alphabetic characters except spaces
    4. Convert to lowercase
    5. Collapse multiple spaces into single spaces
    """
    if not text:
        return ""
    nfd = unicodedata.normalize('NFD', text)
    without_accents = ''.join(char for char in nfd if unicodedata.category(char) != 'Mn')
    cleaned = re.sub(r'[^a-zA-Z ]', ' ', without_accents)
    result = ' '.join(cleaned.lower().split())
    # Remover prefixos de tratamento (senhor, senhora, sr, sra)
    result = re.sub(r'^(senhora|senhor|sra|sr)\s+(?=\S+\s+\S+)', '', result).strip()
    return result

@dataclass
class UserConfig:
    """
    This dataclass centralizes all user-configurable settings
    """

    # ========================================================================
    # PATH CONFIGURATION
    # ========================================================================
    # Modify here the paths to your files


    # PATH TO FOLDER WITH SOURCE FILES
    data_folder: str = "E:/SINAN_RN/BASES"

    # OUTPUT FOLDERS
    complete_files_folder: str = "E:/SINAN_RN/BASES/COMPLETE_WITH_ID"
    results_folder: str = "E:/SINAN_RN/BASES/DEDUP_RESULTS"

    # DATABASE FILE
    database_file: str = "E:/SINAN_RN/BASES/dedup_database.duckdb"


    #DONT MODIFY IN HERE, KEEP SCROLLING

    # LISTS OF POSSIBLE NAMES FOR EACH VARIABLE
    possible_names_nome: List[str] = None
    possible_names_nome_mae: List[str] = None
    possible_names_nome_pai: List[str] = None
    possible_names_cod_municipio: List[str] = None
    possible_names_data_nascimento: List[str] = None
    possible_names_sexo: List[str] = None
    possible_names_idade: List[str] = None
    possible_names_data_notificacao: List[str] = None
    possible_names_data_obito: List[str] = None
    possible_names_cpf: List[str] = None

    # ========================================================================
    # LEVENSHTEIN SIMILARITY THRESHOLDS (0.0 to 1.0)
    # ========================================================================
    # Control fuzzy matching strictness for each variable:
    # - 1.0 = exact match required
    # - 0.8-0.9 = high similarity (few character differences)
    # - 0.6-0.7 = moderate similarity (several character differences)
    # - 0.0 = disable comparison (ignore this variable)
    #
    # Higher thresholds reduce false positives but may miss valid matches.
    # Lower thresholds increase recall but may create false duplicates.

    # LEVENSHTEIN THRESHOLDS (0.0 to 1.0)
    threshold_nome: float = 0.50
    # Particoes de salting do Splink (paraleliza o predict apesar da chave ano/sexo de baixa cardinalidade)
    salting_partitions: int = 16
    threshold_nome_mae: float = 0.0
    threshold_nome_pai: float = 0.0
    threshold_data_nascimento: float = 0.85
    threshold_cod_municipio: float = 0.0

    # ====== FAIXAS DE SCORE DE NOME PARA REFINAMENTO ======
    # Três faixas estratificadas: A (60-85), B (85-95), C (>=95).
    # Cada faixa aplica critérios próprios de primeiro nome e sobrenome.
    # Aplicado POR CAMPO (pessoa, mãe, pai): o critério depende do score do próprio campo.
    threshold_nome_faixa_b_min: float = 0.85
    threshold_nome_faixa_c_min: float = 0.95
    threshold_nome_idade_mode_pais_ausentes: float = 0.85
    threshold_nome_abreviacao: float = 0.85
    # ====== LEVENSHTEIN DINÂMICO DE PRIMEIRO NOME ======
    # FAIXA A (60-85): mais rígido (conservador)
    threshold_primnome_faixa_a_tam3: float = 75.0
    threshold_primnome_faixa_a_tam5: float = 70.0
    threshold_primnome_faixa_a_tam8: float = 67.0
    threshold_primnome_faixa_a_tammax: float = 65.0

    # FAIXAS B (85-95) e C (>=95): tabela com tam>8 = 60
    threshold_primnome_faixa_bc_tam3: float = 65.0
    threshold_primnome_faixa_bc_tam5: float = 60.0
    threshold_primnome_faixa_bc_tam8: float = 57.0
    threshold_primnome_faixa_bc_tammax: float = 60.0

    # SURNAME OVERLAP CONFIGURATION
    max_sobrenome_faltante_pessoa: int = 1
    max_sobrenome_trocado_pessoa: int = 0
    max_sobrenome_faltante_pais: int = 2
    max_sobrenome_trocado_pais: int = 1
    threshold_sobrenome_grudado_total: int = 85

    # ========================================================================
    # BLOCKING STRATEGY CONFIGURATION
    # ========================================================================
    # Blocking reduces computational complexity by only comparing records
    # within the same exact block. Essential for large datasets.
    #
    # Trade-off: Blocking improves performance but may miss matches across
    # block boundaries (e.g., birth year data entry errors).
    # Important: Blocking on municipality will require exact match on cod_municipio
    # This is pre-defining that individuals do not migrate within its territory

    # BLOCKING VARIABLES
    usar_blocagem_municipio: bool = False
    usar_blocagem_ano: bool = True
    usar_blocagem_sexo: bool = True

    # ========================================================================
    # SPLINK PROBABILITY THRESHOLDS
    # ========================================================================
    # Splink calculates match probabilities using Expectation-Maximization.
    # Two thresholds control decision boundaries:
    #
    # threshold_match_probability_predict: Initial threshold for predictions
    #   - Lower values = more potential matches sent to refinement
    #   - Typical range: 0.2-0.4
    #
    # threshold_match_probability_cluster: Final threshold for clustering
    #   - Higher values = stricter clustering, fewer false positives
    #   - Typical range: 0.7-0.9

    # SPLINK THRESHOLD CONFIGURATION
    threshold_match_probability_predict: float = 0.6
    threshold_match_probability_cluster: float = 0.02
    threshold_match_probability_predict_idade: float = 0.01
    threshold_match_probability_cluster_idade: float = 0.07

    # ========================================================================
    # TRUE MATCHES METHOD DECISION
    # ========================================================================
    # Splink system activation
    usar_splink: bool = True
    # Refinement system activation
    usar_decisao_refinada: bool = True

    # ========================================================================
    # SINASC CONFIGURATION
    # ========================================================================
    # When a SINASC database is detected (filename contains "SINASC"),
    # these flags control which individual is being deduplicated.
    # If SINASC is not detected, these flags are ignored.
    # mae=True: deduplicate mothers (NOMEMAE as individual)
    # filho=True: deduplicate children (NOMEMAE as individual, DTNASC as birth date)
    # Both True or both False with SINASC detected = ERROR

    sinasc_mae: bool = True
    sinasc_filho: bool = False

    # ========================================================================
    # BASES DE REFERÊNCIA NA SAÍDA FINAL (SIM / CADUNICO)
    # ========================================================================
    SIM_BASE_FINAL: bool = False
    CADUNIC_BASE_FINAL: bool = False

    # ========================================================================
    # LEITURA DE ARQUIVOS (PART 1)
    # ========================================================================
    # Força o encoding de bases específicas, quando o log alertar encoding duvidoso.
    # Chave: nome do arquivo sem extensão (Excel: <arquivo>_<aba>).
    # Valores comuns em bases antigas: 'cp850', 'cp1252', 'cp860', 'latin-1'.
    # Ex.: encoding_forcado = {'SINAN_TB_2003': 'cp850'}
    encoding_forcado: Dict[str, str] = field(default_factory=dict)

    # Pasta onde os DBC são descomprimidos temporariamente (precisa de espaço livre).
    # None = subpasta _temp_leitura dentro de data_folder.
    pasta_temporaria_leitura: Optional[str] = None

    # ========================================================================
    # DATAS DE EVENTO (NOTIFICAÇÃO × ÓBITO) — DESAMBIGUAÇÃO TEMPORAL
    # ========================================================================
    # Percentual mínimo de datas válidas para a coluna de notificação de maior
    # prioridade ser a principal. As demais colunas encontradas preenchem,
    # linha a linha e na ordem da lista, os registros em que a principal está
    # vazia ou inválida.
    minimo_preenchimento_dtnotific: float = 0.95

    # ========================================================================
    # NAME CLEANING CONFIGURATION
    # ========================================================================
    aplicar_limpeza_nomes: bool = True
    tamanho_minimo_nome: int = 4
    termos_invalidos_exatos: List[str] = field(default_factory=lambda: [
        'sem informacao',
        'ni',
        'nao tem',
        'sem informaaao',
        'sem inf',
        'sem nome',
        'ignorado',
        'ignorada',
        'n inf',
        'nao informado',
        'desconhece',
        'sem doc',
        'sem documento',
        'desconhecida',
        'desconhecido',
        'ignordo',
        'ignorda',
        'falecida',
        'falecido',
        'ignrado',
        'nao consta',
        'nao',
        'nan',
        'no consta',
        'rua c',
        'rua',
        'casa',
        'dddd',
        'ignora',
        'brasileiro',
        'brasileira',
        'ru a',
        'hospital',
        'apartamento',
        'ignoradao',
        'sem informao',
        'nao inf',
        'sem id',
        'sem identidade',
        'nao imformado',
        'sem registro',
        'nao informada',
        'nao se sabe',
        'desconhecidoa',
        'nc',
        'na',
        'nd',
        'si',
        'sn',
        'snome',
        'sinformacao',
        'informacao ausente',
        'info ausente',
        'nao ha',
        'nae',
        'n sei',
        'nao sei',
        'sem mae',
        'smae',
        'ausente',
        'nao possui',
        'nao possui mae',
        'sem info',
        'desc',
        'nao identificado',
        'nome ignorado',
        'nome desconhecido',
        'nome nao informado',
        'n sabe',
        'n consta',
        'nao ha registro',
        'sem identificacao',
        'sid',
        'ilegivel',
        'nome ilegivel',
        'incompleto',
        'sem sobrenome',
        'mae desconhecida',
        'nao declarado',
        'sem dados',
        'sdados',
        'prejudicado',
        'prej',
        'em branco',
        'nao disponivel',
        'nao aplicavel',
        'ignorar',
        'anonimo',
        'anonima',
        'indefinido',
        'indefinida',
        'indeterminado',
        'indeterminada',
        'inexistente',
        'nao existe',
        'sem registro civil',
        'nao consta registro',
        'sem mae conhecida',
        'ignora se',
        'sem certidao',
        'mae falecida',
        'mae adotiva',
        'sem registro oficial',
        'nao se aplica',
        'sem documentos',
        'estudante',
    ])
    termos_invalidos_regex: List[str] = field(default_factory=lambda: [
        'rua',
        'quadra',
        'avenida',
        'estrada',
        'travessa',
        'logradouro',
        'conj',
        'alameda',
        'praca',
        'ladeira',
        'largo',
        'rodovia',
        'lote',
        'condominio',
        'cond',
        'passagem',
        'vila',
        'conjunto',
        'esposa',
        'mae',
        'pai',
        'esposo',
        'rn',
        'fm',
        'rm',
        'avo',
        'lactante',
        'lactente',
        'gemelar',
        'nati',
        'nm',
        'ignorado',
        'famoso',
        'conhecido',
        'vulgo',
        'vestido',
        'roupa',
        'calca',
        'camiseta',
        'bermuda',
        'saia',
        'identificado',
        'identificacao',
        'marido',
        'mulher',
        'sobrinho',
        'sobrinha',
        'cunhado',
        'cunhada',
        'sogro',
        'sogra',
        'parente',
        'genitora',
        'genitor',
        'padrasto',
        'madrasta',
        'enteado',
        'enteada',
        'bebe',
        'crianca',
        'paciente',
        'enfermo',
        'gestante',
        'puerpera',
        'internado',
        'internada',
        'obito',
        'falecimento',
        'doente',
        'enfermaria',
        'leito',
        'diagnostico',
        'emergencia',
        'parto',
        'cesariana',
        'cesarea',
        'forceps',
        'natimorto',
        'natimorta',
        'feto',
        'prematuro',
        'prematura',
        'recem',
        'nascido',
        'nascida',
        'recemnascido',
        'hospital',
        'posto',
        'clinica',
        'ambulatorio',
        'ubs',
        'upa',
        'maternidade',
        'domicilio',
        'residencia',
        'moradia',
        'predio',
        'apartamento',
        'andar',
        'quarto',
        'desconhecida',
        'desconhecido',
        'anonima',
        'anonimo',
        'indigente',
        'indigena',
        'estrangeiro',
        'estrangeira',
        'viajante',
        'pendente',
        'provisorio',
        'provisoria',
        'temporario',
        'temporaria',
        'ausente',
        'incognito',
        'incognita',
        'apelido',
        'citada',
        'citado',
        'mencionada',
        'mencionado',
        'referida',
        'referido',
    ])

    # ========================================================================
    # VARIABLE NAME MAPPINGS
    # ========================================================================
    # Lists of possible column names for each standardized variable.
    # The system will search for the first matching column name in source files.
    # Add variations found in your datasets to these lists below.

    def __post_init__(self):
        # Possible names for variables
        if self.possible_names_nome is None:
            self.possible_names_nome = [
                'nome',
                'nome_paciente',
                'nm_pessoa',
                'nome_completo',
                'Paciente.Nome1',
                'NOM_PESSOA',
                'NO_PESSOA',
                'NOME',
                'individuo',
                'NM_PACIENTE',
                'no_nome_paciente',
                'NM_PACIENT',
                'NOME_VITIMA_RAT',
                'Envolvido_Nome',
                'NO_GESTANTE',
                'nome_paciente1',
                'CO_APA_NMPCN',
                'NO_PACIENTE_NOME',
                'NOME_SINASC'                
            ]

        if self.possible_names_nome_mae is None:
            self.possible_names_nome_mae = [
                'nome_mae',
                'nm_mae',
                'nome_genitora',
                'mae',
                'no_nome_mae',
                'nomemae',
                'NOM_COMPLETO_MAE_PESSOA',
                'NO_COMPLETO_MAE_PESSOA',
                'NOME_MAE',
                'Paciente.Nome.Mae1',
                'NM_MAE_PACIENTE',
                'NOMEMAE',
                'NM_MAE_PAC',
                'MAE',
                'CO_APA_MAEPCN',
                'NO_PACIENTE_NOME_MAE'
            ]

        if self.possible_names_nome_pai is None:
            self.possible_names_nome_pai = [
                'nome_pai',
                'nm_pai',
                'pai',
                'NOME_PAI',
                'NOM_COMPLETO_PAI_PESSOA',
                'NO_COMPLETO_PAI_PESSOA',
                'Paciente.Nome.Pai1',
                'NM_PAI_PACIENTE',
                'NOMEPAI',
                'PAI',
            ]

        if self.possible_names_cod_municipio is None:
            self.possible_names_cod_municipio = [
                'cod_municipio',
                'codigo_municipio',
                'cd_municipio',
                'ID_MUNICIP',
                'COD_IBGE_MUNIC_NASC_PESSOA',
                'CO_IBGE_MUNIC_NASC_PESSOA',
                'cod_mun',
                'codmun',
                'CODMUN',
                'municipio_ibge',
                'Paciente.Municipio.Ibge',
                'CD_MUN',
                'CODMUNRES',
                'codmunres',
                'codigo_ibge',
                'Municipio_Fato',
                'CO_MUNICIPIO_IBGE_GESTANTE',
                'CO_APA_MUNPCN',
                'NU_PACIENTE_LOGR_MUNICIPIO',
                'ID_MN_RESI'
            ]

        if self.possible_names_data_nascimento is None:
            self.possible_names_data_nascimento = [
                'data_nascimento',
                'dt_nascimento',
                'data_nasc',
                'dtnasc',
                'DTNASC',
                'DT_NASC',
                'Paciente.Data.Nascimento',
                'DATA_NASCIMENTO',
                'DT_NASCIMENTO',
                'DTA_NASC_PESSOA',
                'DT_NASC_PESSOA',
                'CO_APA_DTNASC',
                'DT_PACIENTE_NASCIMENTO',
                'DTNASCMAE'
            ]

        if self.possible_names_sexo is None:
            self.possible_names_sexo = [
                'sexo',
                'sx',
                'genero',
                'sex',
                'SEXO',
                'tp_sexo',
                'Paciente.Sexo',
                'CS_SEXO',
                'Envolvido_Sexo',
                'COD_SEXO_PESSOA',
                'CO_SEXO_PESSOA',
                'CO_APA_SEXPCN',
                'CO_PACIENTE_SEXO'
            ]

        if self.possible_names_idade is None:
            self.possible_names_idade = [
                'idade',
                'NU_IDADE',
                'nu_idade',
                'IDADE',
                'idade_anos',
                'NU_IDADE_N',
                'nu_idade_n',
                'IDADE_ANOS',
                'ID_IDADE',
                'idade_paciente',
                'IDADE_PACIENTE',
                'Envolvido_Idade',
                'IDADE_SINASC'
            ]

        if self.possible_names_data_notificacao is None:
            # Ordem = prioridade. Usada (1) no modo idade, como referência para o
            # ano de nascimento, e (2) como data de "prova de vida" comparada à
            # data de óbito do SIM. A busca não diferencia maiúsculas/minúsculas.
            # No SINASC a data usada é a DTNASC, via mapeamento fixo (sinasc_vars).
            self.possible_names_data_notificacao = [
                'DT_NOTIFIC',
                'dataNotificacao',
                'DT_OCOR',
                'DT_INTER',
                'DT_SAIDA',
                'dt_notificacao',
                'data_notificacao',
                'DT_NOTIFICACAO',
                'DT_NOTIFICA',
                'dt_notific',
                'data_notific',
                'DT_SIN_PRI',
                'DT_SINTOMAS',
                'data_sintomas',
                'CO_APA_DTINIC',
                'DT_INTERNACAO',
                'DT_NOTIFIC_SINASC'
            ]

        if self.possible_names_data_obito is None:
            # Lida apenas nas bases identificadas como SIM (âncoras de óbito).
            self.possible_names_data_obito = [
                'DTOBITO',
            ]

        if self.possible_names_cpf is None:
            # CPF da própria pessoa do registro. Busca sem diferenciar maiúsculas/minúsculas.
            # Não incluir CPF de mãe, responsável ou profissional.
            self.possible_names_cpf = [
                'cpf',
                'NUM_CPF_PESSOA',
                'NU_CPF',
                'NR_CPF',
                'num_cpf',
                'cpf_paciente',
                'NU_CPF_PACIENTE',
                'Paciente.CPF',
                'cpfPessoa',
                'cpf_pessoa',
                'NU_CPF_PCN',
                'NU_PACIENTE_NUMERO_CPF'
            ]

        # ====================================================================
        # SINASC VARIABLE NAMES (fixed, not user-configurable)
        # ====================================================================
        self.sinasc_vars = {
            'nomemae': ['NOMEMAE', 'nomemae', 'NOME_MAE', 'nome_mae', 'NM_MAE_PACIENTE', 'NM_MAE_PAC'],
            'dtnascmae': ['DTNASCMAE', 'dtnascmae', 'DT_NASC_MAE', 'dt_nasc_mae', 'DTNASC_MAE'],
            'nomernasc': ['NOMERNASC', 'nomernasc', 'NOME_RN', 'nome_rn', 'NM_RN', 'NOME_RECEM_NASCIDO'],
            'dtnasc': ['DTNASC', 'dtnasc', 'DT_NASC', 'dt_nasc', 'DATA_NASCIMENTO', 'data_nascimento'],
            'nomepai': ['NOMEPAI', 'nomepai', 'NOME_PAI', 'nome_pai', 'NM_PAI_PACIENTE'],
            'codmunres': ['CODMUNRES', 'codmunres', 'COD_MUN_RES', 'cod_mun_res', 'CODMUN_RES'],
            'sexo': ['SEXO', 'sexo', 'CS_SEXO', 'tp_sexo'],
        }

        # ====================================================================
        # DEFAULT INVALID TERMS FOR NAME CLEANING
        # ====================================================================
        # Comprehensive list of terms that indicate missing/invalid data.
        # Based on analysis of Brazilian health databases (DATASUS systems).
        if self.termos_invalidos_exatos is None:
            self.termos_invalidos_exatos = [
                'sem informacao',
                'ni',
                'nao tem',
                'sem informaaao',
                'sem inf',
                'sem nome',
                'ignorado',
                'ignorada',
                'n inf',
                'nao informado',
                'desconhece',
                'sem doc',
                'sem documento',
                'desconhecida',
                'desconhecido',
                'ignordo',
                'ignorda',
                'falecida',
                'falecido',
                'ignrado',
                'nao consta',
                'nao',
                'nan',
                'no consta',
                'rua c',
                'rua',
                'casa',
                'dddd',
                'ignora',
                'brasileiro',
                'brasileira',
                'ru a',
                'hospital',
                'apartamento',
                'ignoradao',
                'sem informao',
                'nao inf',
                'sem id',
                'sem identidade',
                'nao imformado',
                'sem registro',
                'nao informada',
                'nao se sabe',
                'desconhecidoa',
                'nc',
                'na',
                'nd',
                'si',
                'sn',
                'snome',
                'sinformacao',
                'informacao ausente',
                'info ausente',
                'nao ha',
                'nae',
                'n sei',
                'nao sei',
                'sem mae',
                'smae',
                'ausente',
                'nao possui',
                'nao possui mae',
                'sem info',
                'desc',
                'nao identificado',
                'nome ignorado',
                'nome desconhecido',
                'nome nao informado',
                'n sabe',
                'n consta',
                'nao ha registro',
                'sem identificacao',
                'sid',
                'ilegivel',
                'nome ilegivel',
                'incompleto',
                'sem sobrenome',
                'mae desconhecida',
                'nao declarado',
                'sem dados',
                'sdados',
                'prejudicado',
                'prej',
                'em branco',
                'nao disponivel',
                'nao aplicavel',
                'ignorar',
                'anonimo',
                'anonima',
                'indefinido',
                'indefinida',
                'indeterminado',
                'indeterminada',
                'inexistente',
                'nao existe',
                'sem registro civil',
                'nao consta registro',
                'sem mae conhecida',
                'ignora se',
                'sem certidao',
                'mae falecida',
                'mae adotiva',
                'sem registro oficial',
                'nao se aplica',
                'sem documentos',
                'estudante',
            ]

        # ====================================================================
        # DEFAULT REGEX PATTERNS FOR INVALID NAMES
        # ====================================================================
        # Regular expressions to catch invalid patterns:
        # - Repetitive characters (AAAA, XXXX, 1111, etc.)
        # - Very short entries with numbers
        # - Single letters repeated
        # - Common address patterns
        if self.termos_invalidos_regex is None:
            self.termos_invalidos_regex = [
                'rua',
                'quadra',
                'avenida',
                'estrada',
                'travessa',
                'logradouro',
                'conj',
                'alameda',
                'praca',
                'ladeira',
                'largo',
                'rodovia',
                'lote',
                'condominio',
                'cond',
                'passagem',
                'vila',
                'conjunto',
                'esposa',
                'mae',
                'pai',
                'esposo',
                'rn',
                'fm',
                'rm',
                'avo',
                'lactante',
                'lactente',
                'gemelar',
                'nati',
                'nm',
                'ignorado',
                'famoso',
                'conhecido',
                'vulgo',
                'vestido',
                'roupa',
                'calca',
                'camiseta',
                'bermuda',
                'saia',
                'identificado',
                'identificacao',
                'marido',
                'mulher',
                'sobrinho',
                'sobrinha',
                'cunhado',
                'cunhada',
                'sogro',
                'sogra',
                'parente',
                'genitora',
                'genitor',
                'padrasto',
                'madrasta',
                'enteado',
                'enteada',
                'bebe',
                'crianca',
                'paciente',
                'enfermo',
                'gestante',
                'puerpera',
                'internado',
                'internada',
                'obito',
                'falecimento',
                'doente',
                'enfermaria',
                'leito',
                'diagnostico',
                'emergencia',
                'parto',
                'cesariana',
                'cesarea',
                'forceps',
                'natimorto',
                'natimorta',
                'feto',
                'prematuro',
                'prematura',
                'recem',
                'nascido',
                'nascida',
                'recemnascido',
                'hospital',
                'posto',
                'clinica',
                'ambulatorio',
                'ubs',
                'upa',
                'maternidade',
                'domicilio',
                'residencia',
                'moradia',
                'predio',
                'apartamento',
                'andar',
                'quarto',
                'desconhecida',
                'desconhecido',
                'anonima',
                'anonimo',
                'indigente',
                'indigena',
                'estrangeiro',
                'estrangeira',
                'viajante',
                'pendente',
                'provisorio',
                'provisoria',
                'temporario',
                'temporaria',
                'ausente',
                'incognito',
                'incognita',
                'apelido',
                'citada',
                'citado',
                'mencionada',
                'mencionado',
                'referida',
                'referido',
            ]

@dataclass
class VariableMapping:
    nome: str
    codigo_municipio: Optional[str] = None
    nome_mae: Optional[str] = None
    nome_pai: Optional[str] = None
    data_nascimento: Optional[str] = None
    sexo: Optional[str] = None
    idade: Optional[str] = None
    data_notificacao: Optional[str] = None
    cpf: Optional[str] = None
    tem_idade_sem_data_nasc: bool = False

def detect_sinasc_in_files(file_names: List[str]) -> Tuple[bool, Optional[str]]:
    """
    Verifica se algum arquivo contém 'SINASC' no nome.
    Retorna (sinasc_detectado, nome_do_arquivo_sinasc).
    """
    for name in file_names:
        if 'SINASC' in name.upper():
            return True, name
    return False, None

def validate_sinasc_config(user_config: UserConfig, sinasc_detectado: bool, sinasc_file: str):
    """
    Valida configuração SINASC. Chamado após detecção de arquivos.
    Se SINASC detectado, verifica que mae/filho não são ambos True ou ambos False.
    """
    if not sinasc_detectado:
        return  # Não é SINASC, ignora flags
    
    print(f"\n  ℹ SINASC DETECTED in file: {sinasc_file}")
    
    if user_config.sinasc_mae and user_config.sinasc_filho:
        raise ValueError(
            f"SINASC CONFIGURATION ERROR:\n"
            f"  Both sinasc_mae=True and sinasc_filho=True.\n"
            f"  You must choose ONE: either deduplicate mothers OR children.\n"
            f"  Set sinasc_mae=True/sinasc_filho=False to deduplicate mothers.\n"
            f"  Set sinasc_mae=False/sinasc_filho=True to deduplicate children."
        )
    
    if not user_config.sinasc_mae and not user_config.sinasc_filho:
        raise ValueError(
            f"SINASC CONFIGURATION ERROR:\n"
            f"  Both sinasc_mae=False and sinasc_filho=False.\n"
            f"  SINASC database detected ({sinasc_file}) but no deduplication target defined.\n"
            f"  Set sinasc_mae=True to deduplicate mothers.\n"
            f"  Set sinasc_filho=True to deduplicate children."
        )
    
    if user_config.sinasc_mae:
        print(f"  Mode: MOTHER deduplication (NOMEMAE → nome_std, DTNASCMAE → data_nascimento_std)")
    else:
        print(f"  Mode: CHILD deduplication (NOMEMAE → nome_std, DTNASC → data_nascimento_std, NOMEPAI → support)")

def detect_sinasc_variables(con: duckdb.DuckDBPyConnection, table_name: str,
                             user_config: UserConfig, file_name: str,
                             is_mae: bool) -> VariableMapping:
    """
    Detecta variáveis para base SINASC usando mapeamento específico.
    Retorna VariableMapping com a promoção de variáveis já aplicada.
    """
    print(f"  ℹ SINASC mode: detecting SINASC-specific variables...")
    
    if is_mae:
        # MAE: NOMEMAE → nome_std, DTNASCMAE → data_nascimento_std
        col_nome = detect_column(con, table_name, user_config.sinasc_vars['nomemae'])
        if not col_nome:
            raise ValueError(
                f"SINASC MAE mode: Column 'NOMEMAE' not found in {file_name}\n"
                f"  Searched for: {user_config.sinasc_vars['nomemae']}"
            )
        
        col_data_nasc = detect_column(con, table_name, user_config.sinasc_vars['dtnascmae'])
        if not col_data_nasc:
            raise ValueError(
                f"SINASC MAE mode: Column 'DTNASCMAE' not found in {file_name}\n"
                f"  Searched for: {user_config.sinasc_vars['dtnascmae']}"
            )
        
        col_cod_mun = detect_column(con, table_name, user_config.sinasc_vars['codmunres'])
        if not col_cod_mun:
            raise ValueError(
                f"SINASC MAE mode: Column 'CODMUNRES' not found in {file_name}\n"
                f"  Searched for: {user_config.sinasc_vars['codmunres']}"
            )
        
        print(f"    NOMEMAE ({col_nome}) → nome_std")
        print(f"    DTNASCMAE ({col_data_nasc}) → data_nascimento_std")
        print(f"    CODMUNRES ({col_cod_mun}) → codigo_municipio_std")
        print(f"    sexo → forced 'F'")
        print(f"    nome_mae_std → NULL (no grandmother info)")
        print(f"    nome_pai_std → NULL")
        
        return VariableMapping(
            nome=col_nome,
            codigo_municipio=col_cod_mun,
            nome_mae=None,
            nome_pai=None,
            data_nascimento=col_data_nasc,
            sexo=None  # Will be forced to 'F' in standardization SQL
        )
    
    else:
        # FILHO: NOMEMAE → nome_std, DTNASC → data, NOMEPAI → nome_mae_std (support)
        col_nomemae = detect_column(con, table_name, user_config.sinasc_vars['nomemae'])
        if not col_nomemae:
            raise ValueError(
                f"SINASC FILHO mode: Column 'NOMEMAE' not found in {file_name}\n"
                f"  Searched for: {user_config.sinasc_vars['nomemae']}"
            )
        
        col_dtnasc = detect_column(con, table_name, user_config.sinasc_vars['dtnasc'])
        if not col_dtnasc:
            raise ValueError(
                f"SINASC FILHO mode: Column 'DTNASC' not found in {file_name}\n"
                f"  Searched for: {user_config.sinasc_vars['dtnasc']}"
            )
        
        col_nomepai = detect_column(con, table_name, user_config.sinasc_vars['nomepai'])
        if not col_nomepai:
            print(f"  ⚠ WARNING: NOMEPAI not found in {file_name} - will use NULL as support")
        
        col_cod_mun = detect_column(con, table_name, user_config.sinasc_vars['codmunres'])
        if not col_cod_mun:
            raise ValueError(
                f"SINASC FILHO mode: Column 'CODMUNRES' not found in {file_name}\n"
                f"  Searched for: {user_config.sinasc_vars['codmunres']}"
            )
        
        col_sexo = detect_column(con, table_name, user_config.sinasc_vars['sexo'])
        
        print(f"    NOMEMAE ({col_nomemae}) → nome_std (promoted)")
        print(f"    DTNASC ({col_dtnasc}) → data_nascimento_std")
        print(f"    NOMEPAI ({col_nomepai}) → nome_mae_std (support role)")
        print(f"    CODMUNRES ({col_cod_mun}) → codigo_municipio_std")
        if col_sexo:
            print(f"    SEXO ({col_sexo}) → sexo_std")
        print(f"    nome_pai_std → NULL")
        print(f"    NOMERNASC → ignored (not used in deduplication)")
        
        return VariableMapping(
            nome=col_nomemae,          # NOMEMAE promoted to nome
            codigo_municipio=col_cod_mun,
            nome_mae=col_nomepai,      # NOMEPAI in support role (mapped to nome_mae_std)
            nome_pai=None,             # No second support
            data_nascimento=col_dtnasc,
            sexo=col_sexo
        )

def get_user_config() -> UserConfig:
    return UserConfig()

#Identifica a base do sim pelo nome
def get_normalized_source(file_name: str) -> str:
    """
    Normaliza o nome da fonte.
    Se contém 'SIM', retorna 'SIM' (base de referência, não deduplica entre si).
    Se contém 'SINASC', retorna 'SINASC'.
    Caso contrário, retorna o nome original do arquivo.
    """
    upper_name = file_name.upper()

    # Verificar SINASC primeiro para evitar que "SINASC" seja capturado por "SIM" 
    # (não acontece, mas por segurança)
    if "SINASC" in upper_name:
        return "SINASC"
    if "CADUNICO" in upper_name:
        return "CADUNICO"
    if "SIM" in upper_name:
        return "SIM"
    return file_name

# ========================================================================================
# FILE READING (PART 1): ROBUST INGESTION FOR ANY FORMAT AND ENCODING
# ========================================================================================
# Contrato: todo arquivo suportado vira um parquet com colunas TEXTO em UTF-8 válido
# (mais a coluna unique_id), ou falha com motivo claro no log, sem derrubar os demais.
#
# Como funciona:
# 1. Os bytes são lidos intactos (nenhum arquivo quebra por causa de encoding):
#    CSV/TXT em blocos de bytes; DBF por largura fixa (vetorizado); DBC descomprimido
#    para DBF temporário; Parquet com colunas texto lidas como binário; Excel aba a aba.
# 2. Teste objetivo por valor: o que é UTF-8 válido fica como UTF-8 (checado em bloco).
# 3. O que não é UTF-8 é decodificado com o encoding single-byte do arquivo, escolhido
#    entre cp1252, cp850 e cp860 pelo texto mais plausível em português numa amostra
#    espalhada pelo arquivo (ou forçado em UserConfig.encoding_forcado).
# 4. Dupla codificação ("GonÃ§alves") só é corrigida onde o padrão é detectado.
# 5. Conferência: se os valores corrigidos ainda parecerem errados, sai alerta no log.
#
# Uma passada por arquivo, em lotes dimensionados pela RAM livre da máquina.

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pa_csv
import pyarrow.dataset as pa_ds
import pyarrow.parquet as pq
import io
import random
import shutil
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date

# Threads para converter as colunas de um lote em paralelo (numpy e Arrow liberam o GIL).
# Adapta-se à máquina: um por núcleo, até 8. Não aumenta a memória: o lote é o mesmo.
N_THREADS_LEITURA = max(1, min(8, os.cpu_count() or 1))
_POOL_LEITURA = None
_TRAVA_DECOD = threading.Lock()


def _converter_colunas_em_paralelo(funcoes: Dict[str, object]) -> Dict[str, pa.Array]:
    """Executa {nome_coluna: função sem argumentos} em paralelo; devolve na mesma ordem."""
    global _POOL_LEITURA
    if N_THREADS_LEITURA == 1 or len(funcoes) <= 1:
        return {nome: f() for nome, f in funcoes.items()}
    if _POOL_LEITURA is None:
        _POOL_LEITURA = ThreadPoolExecutor(max_workers=N_THREADS_LEITURA)
    futuros = {nome: _POOL_LEITURA.submit(f) for nome, f in funcoes.items()}
    return {nome: fut.result() for nome, fut in futuros.items()}

def _valores_nao_utf8(col, limite: int = 1000) -> List[bytes]:
    """Até `limite` valores não-UTF-8 de uma coluna binária (vazio se a coluna for toda UTF-8)."""
    if not (pa.types.is_binary(col.type) or pa.types.is_large_binary(col.type)
            or pa.types.is_string(col.type) or pa.types.is_large_string(col.type)):
        return []
    saida = []
    pedacos = col.chunks if isinstance(col, pa.ChunkedArray) else [col]
    for pedaco in pedacos:
        if pa.types.is_string(pedaco.type) or pa.types.is_large_string(pedaco.type):
            pedaco = pedaco.view(pa.binary() if pa.types.is_string(pedaco.type) else pa.large_binary())
        if pa.types.is_large_binary(pedaco.type):
            pedaco = pedaco.cast(pa.binary())
        try:
            pedaco.view(pa.string()).validate(full=True)
            continue
        except pa.ArrowInvalid:
            pass
        sub = pc.filter(pedaco, _mascara_utf8_invalido(pedaco))
        saida.extend(v.rstrip(b' \x00') for v in sub.slice(0, limite - len(saida)).to_pylist())
        if len(saida) >= limite:
            break
    return saida


def _decidir_encoding_lote(colunas: Dict[str, object], decod) -> None:
    """
    Reserva: decide o encoding num lote, ANTES da conversão em paralelo, quando a amostra
    espalhada não encontrou nenhum valor acentuado. Usa as colunas de nome primeiro e,
    na ordem fixa do arquivo, para a decisão ser sempre a mesma a cada execução.
    """
    if decod.encoding is not None:
        return
    amostras = {nome: _valores_nao_utf8(col) for nome, col in colunas.items()}
    with _TRAVA_DECOD:
        decod.decidir_por_colunas(amostras)

try:
    import ftfy as _ftfy
except ImportError:
    _ftfy = None

FORMATOS_SUPORTADOS = {
    '.csv': 'csv', '.txt': 'csv', '.parquet': 'parquet',
    '.dbf': 'dbf', '.dbc': 'dbc', '.xlsx': 'excel', '.xls': 'excel',
}
ENCODINGS_CANDIDATOS = ['cp1252', 'cp850', 'cp860']

# Mínimo de valores acentuados (fora do UTF-8) nas colunas de nome para decidirem o encoding
# sozinhas; abaixo disso, as demais colunas de texto completam a amostra
MINIMO_AMOSTRA_NOMES = 20

_LETRAS_PT = set('áéíóúàâêôãõçüÁÉÍÓÚÀÂÊÔÃÕÇÜ')
_LETRAS_RARAS = set('äëïöÄËÏÖåÅæÆøØðÐþÞßÿñÑìòùÌÒÙîûÎÛýÝ')
_NEUTROS = set('ªº°')
_PADRAO_MOJIBAKE = re.compile('Ã[\u0080-¿]|Â[\u0080-¿]|â€')
_PADRAO_MOJIBAKE_RE2 = 'Ã[\\x{80}-\\x{BF}]|Â[\\x{80}-\\x{BF}]|â€'


class FalhaLeitura(Exception):
    """Falha esperada na leitura de um arquivo, com mensagem clara para o log."""
    pass


def nome_base_seguro(nome: str) -> str:
    """
    Nome da base a partir do nome do arquivo (ou arquivo + aba do Excel).
    Troca por '_' só caracteres que quebram SQL ou caminhos (aspas, barras etc.).
    Nomes comuns (letras, números, '_', '-', espaço) ficam idênticos ao de antes.
    """
    return re.sub(r"[^\w\- ]", "_", nome).strip() or "base_sem_nome"


def nome_tabela_segura(prefixo: str, nome_base: str) -> str:
    """Nome de tabela DuckDB válido (sem hífen, espaço etc.)."""
    return prefixo + re.sub(r"\W", "_", nome_base)


def _sql_literal(texto: str) -> str:
    """Escapa um texto para uso como literal SQL entre aspas simples."""
    return str(texto).replace("'", "''")


def _registros_por_lote(bytes_por_registro: float) -> int:
    """
    Tamanho do lote adaptado à máquina: ~10% da RAM livre por lote, considerando
    que a conversão faz algumas cópias dos dados (fator 6).
    """
    disponivel = get_available_memory_gb() * (1024 ** 3)
    n = int(disponivel * 0.10 / max(bytes_por_registro * 6, 1))
    return max(10_000, min(n, 2_000_000))


def _nomes_colunas_unicos(nomes: List[str]) -> List[str]:
    """Normaliza nomes de colunas: vazio vira coluna_N; repetido ganha sufixo _2, _3..."""
    vistos = {}
    saida = []
    for i, nome in enumerate(nomes, start=1):
        nome = (nome or '').strip().strip('"').strip()
        if not nome:
            nome = f"coluna_{i}"
        if nome.lower() == 'unique_id':
            nome = 'unique_id_arquivo'
        base, k = nome, 1
        while nome.lower() in vistos:
            k += 1
            nome = f"{base}_{k}"
        vistos[nome.lower()] = True
        saida.append(nome)
    return saida


def _pontuar_texto(texto: str) -> int:
    """Plausibilidade de um texto decodificado como português (só caracteres não-ASCII contam)."""
    pontos = 0
    for ch in texto:
        if ord(ch) < 128 or ch in _NEUTROS:
            continue
        if ch in _LETRAS_PT:
            pontos += 1
        elif ch in _LETRAS_RARAS or ch.isalpha():
            pontos -= 1
        else:
            pontos -= 3   # símbolos, controles, desenho de caixa, '€', '‡' etc.
    return pontos


def _texto_suspeito(texto: str) -> bool:
    """True se o texto tem caracteres típicos de decodificação errada."""
    for ch in texto:
        if ord(ch) < 128 or ch in _NEUTROS or ch in _LETRAS_PT:
            continue
        if not ch.isalpha():
            return True
    return False


def _corrigir_mojibake(texto: str) -> str:
    """Desfaz dupla codificação ('JOÃƒO' -> 'JOÃO'). Usa ftfy se instalado."""
    if _ftfy is not None:
        return _ftfy.fix_encoding(texto)
    atual = texto
    for _ in range(3):
        n_antes = len(_PADRAO_MOJIBAKE.findall(atual))
        if n_antes == 0:
            break
        melhorou = False
        for enc in ('cp1252', 'latin-1'):
            try:
                novo = atual.encode(enc).decode('utf-8')
            except (UnicodeEncodeError, UnicodeDecodeError):
                continue
            if len(_PADRAO_MOJIBAKE.findall(novo)) < n_antes:
                atual, melhorou = novo, True
                break
        if not melhorou:
            break
    return atual


class DecodificadorTexto:
    """
    Guarda a decisão de encoding de um arquivo e as estatísticas de reparo.
    UTF-8 válido nunca passa por aqui; só os valores que não são UTF-8.
    """
    def __init__(self, nome_base: str, encoding_forcado: Optional[str] = None):
        self.nome_base = nome_base
        self.encoding = encoding_forcado
        self.forcado = encoding_forcado is not None
        self.pontuacoes = {}
        self.n_reparados = 0
        self.n_suspeitos = 0
        self.n_mojibake = 0
        self.exemplos_suspeitos = []
        self.colunas_nome_cfg = set()   # nomes de colunas de nome do UserConfig (minúsculas)
        self.origem_amostra = None      # de quais colunas veio a amostra que decidiu
        self.n_amostra = 0

    def e_coluna_nome(self, coluna: str) -> bool:
        """Coluna de nome usada no linkage (listas do UserConfig: nome, mãe, pai e SINASC)."""
        return coluna.strip().lower() in self.colunas_nome_cfg

    def decidir_por_colunas(self, amostras_por_coluna: Dict[str, List[bytes]]) -> None:
        """
        Decide o encoding com valores não-UTF-8 por coluna (até 1.000 por coluna), em ordem fixa.
        As colunas de nome do linkage decidem sozinhas se tiverem ao menos MINIMO_AMOSTRA_NOMES
        valores; abaixo disso, as demais colunas de texto completam a amostra.
        Datas e códigos não entram na prática: só têm dígitos, iguais em qualquer encoding.
        """
        if self.encoding is not None:
            return
        com_valores = {c: v for c, v in amostras_por_coluna.items() if v}
        if not com_valores:
            return
        de_nome = {c: v for c, v in com_valores.items() if self.e_coluna_nome(c)}
        n_nome = sum(len(v) for v in de_nome.values())
        if n_nome >= MINIMO_AMOSTRA_NOMES:
            escolhidas = de_nome
            self.origem_amostra = "colunas de nome (" + ", ".join(de_nome) + ")"
        else:
            escolhidas = com_valores
            outras = [c for c in com_valores if c not in de_nome]
            if outras:
                self.origem_amostra = (f"colunas de nome + outras colunas de texto ({', '.join(outras)}); "
                                       f"só {n_nome} valor(es) nas colunas de nome")
            else:
                self.origem_amostra = (f"colunas de nome ({', '.join(de_nome)}); só {n_nome} valor(es), "
                                       f"nenhuma outra coluna de texto com acento")
        amostra = [v for valores in escolhidas.values() for v in valores[:1000]]
        self.decidir(amostra)

    def decidir(self, amostra: List[bytes]) -> None:
        """Escolhe o encoding single-byte pelo texto mais plausível na amostra."""
        if self.encoding is not None or not amostra:
            return
        self.n_amostra = len(amostra)
        for enc in ENCODINGS_CANDIDATOS:
            self.pontuacoes[enc] = sum(
                _pontuar_texto(v.decode(enc, errors='replace')) for v in amostra)
        self.encoding = max(ENCODINGS_CANDIDATOS, key=lambda e: self.pontuacoes[e])

    def decodificar(self, valores: List[bytes]) -> List[str]:
        """Decodifica valores que NÃO são UTF-8 válido."""
        if self.encoding is None:
            self.decidir(valores)
        enc = self.encoding or 'cp1252'
        saida = []
        for v in valores:
            t = v.decode(enc, errors='replace')
            if _texto_suspeito(t):
                self.n_suspeitos += 1
                if len(self.exemplos_suspeitos) < 5:
                    self.exemplos_suspeitos.append(t[:60])
            saida.append(t)
        self.n_reparados += len(valores)
        return saida

    def resumo(self) -> List[str]:
        """Linhas de log com o que aconteceu no arquivo."""
        linhas = []
        if self.n_reparados == 0:
            linhas.append("Encoding: UTF-8 (todos os valores válidos)")
        else:
            origem = "forçado em UserConfig" if self.forcado else "escolhido pela amostra"
            linhas.append(f"Encoding: UTF-8 + {self.encoding} ({origem}) em {self.n_reparados:,} valores")
            if self.pontuacoes:
                linhas.append("  Pontuação dos candidatos: " +
                              ", ".join(f"{e}={p}" for e, p in self.pontuacoes.items()))
            if self.origem_amostra:
                linhas.append(f"  Amostra: {self.n_amostra:,} valores de {self.origem_amostra}")
        if self.n_mojibake:
            linhas.append(f"Dupla codificação corrigida em {self.n_mojibake:,} valores"
                          + ("" if _ftfy else " (ftfy não instalado: correção básica)"))
        return linhas

    def alerta(self) -> Optional[str]:
        """Conferência: alerta se os valores reparados continuam com cara de encoding errado."""
        if self.n_reparados >= 20 and self.n_suspeitos / self.n_reparados > 0.05:
            return (f"{self.n_suspeitos:,} de {self.n_reparados:,} valores reparados ainda parecem "
                    f"com encoding errado (ex.: {self.exemplos_suspeitos}). Confira e, se preciso, "
                    f"force o encoding em UserConfig.encoding_forcado['{self.nome_base}']")
        return None

    def alerta_evidencia(self) -> Optional[str]:
        """Alerta quando o encoding foi decidido com pouca informação ou candidatos empatados."""
        if self.forcado or not self.pontuacoes:
            return None
        ordem = sorted(self.pontuacoes.values(), reverse=True)
        margem = ordem[0] - ordem[1] if len(ordem) > 1 else ordem[0]
        motivos = []
        if self.n_amostra < MINIMO_AMOSTRA_NOMES:
            motivos.append(f"só {self.n_amostra} valor(es) acentuado(s) na amostra")
        if margem < 10:
            motivos.append(f"candidatos muito próximos (diferença de {margem})")
        if not motivos:
            return None
        return (f"encoding {self.encoding} decidido com pouca evidência ({'; '.join(motivos)}). "
                f"Confira e, se preciso, force em UserConfig.encoding_forcado['{self.nome_base}']")

def _mascara_utf8_invalido(arr: pa.Array) -> pa.Array:
    """
    Máscara (True = valor não é UTF-8 válido), vetorizada com numpy, sem laço em Python.
    Só os bytes não-ASCII são examinados: cada byte inicial (C2-F4) precisa ser seguido
    pelo número certo de bytes de continuação (80-BF) dentro do mesmo valor, com as
    restrições de faixa do padrão (E0, ED, F0, F4), e não pode sobrar continuação solta.
    """
    n = len(arr)
    buffers = arr.buffers()
    if n == 0 or buffers[2] is None:
        return pa.array(np.zeros(n, dtype=bool))
    offsets = np.frombuffer(buffers[1], dtype=np.int32)[arr.offset:arr.offset + n + 1].astype(np.int64)
    dados = np.frombuffer(buffers[2], dtype=np.uint8)[offsets[0]:offsets[-1]]
    offsets = offsets - offsets[0]
    altos = np.flatnonzero(dados >= 0x80)
    invalido = np.zeros(n, dtype=bool)
    if len(altos) == 0:
        return pa.array(invalido)
    b = dados[altos]
    valor = np.searchsorted(offsets, altos, side='right') - 1
    fim = offsets[valor + 1]
    continuacao = b <= 0xBF
    precisa = np.select([(b >= 0xC2) & (b <= 0xDF), (b >= 0xE0) & (b <= 0xEF), (b >= 0xF0) & (b <= 0xF4)],
                        [1, 2, 3], 0)
    inicial = precisa > 0
    invalido[valor[~continuacao & ~inicial]] = True       # C0, C1, F5-FF nunca aparecem em UTF-8
    idx = np.flatnonzero(inicial)
    pos, nec, lim = altos[idx], precisa[idx], fim[idx]
    ok = (pos + nec) < lim
    ultimo = len(dados) - 1
    for k in (1, 2, 3):
        m = nec >= k
        q = np.minimum(pos[m] + k, ultimo)
        ok[m] &= (dados[q] >= 0x80) & (dados[q] <= 0xBF)
    seg = dados[np.minimum(pos + 1, ultimo)]
    lb = dados[pos]
    ok &= ~((lb == 0xE0) & (seg < 0xA0)) & ~((lb == 0xED) & (seg > 0x9F))
    ok &= ~((lb == 0xF0) & (seg < 0x90)) & ~((lb == 0xF4) & (seg > 0x8F))
    invalido[valor[idx[~ok]]] = True
    # Continuações soltas: por valor, nº de continuações deve ser igual ao exigido pelos iniciais
    n_cont = np.bincount(valor[continuacao], minlength=n)
    n_prec = np.bincount(valor, weights=precisa, minlength=n).astype(np.int64)
    invalido |= n_cont != n_prec
    return pa.array(invalido)


_TABELAS_SINGLE_BYTE = {}


def _tabela_single_byte(enc: str):
    """Para cada byte (0-255): bytes UTF-8 equivalentes no encoding, tamanho e se é suspeito."""
    if enc not in _TABELAS_SINGLE_BYTE:
        tab = np.zeros((256, 3), dtype=np.uint8)
        tam = np.zeros(256, dtype=np.int64)
        suspeito = np.zeros(256, dtype=bool)
        for b in range(256):
            ch = bytes([b]).decode(enc, errors='replace')
            u = ch.encode('utf-8')
            tab[b, :len(u)] = list(u)
            tam[b] = len(u)
            suspeito[b] = b >= 128 and _texto_suspeito(ch)
        _TABELAS_SINGLE_BYTE[enc] = (tab, tam, suspeito)
    return _TABELAS_SINGLE_BYTE[enc]


def _converter_single_byte(sub: pa.Array, enc: str) -> Tuple[pa.Array, np.ndarray]:
    """
    Converte um array binário (sem nulos) de encoding single-byte para UTF-8, vetorizado:
    cada byte vira 1 a 3 bytes UTF-8 por tabela. Devolve (array texto, nº de bytes suspeitos por valor).
    """
    tab, tam, suspeito = _tabela_single_byte(enc)
    buffers = sub.buffers()
    offsets = np.frombuffer(buffers[1], dtype=np.int32)[sub.offset:sub.offset + len(sub) + 1].astype(np.int64)
    dados = np.frombuffer(buffers[2], dtype=np.uint8)[offsets[0]:offsets[-1]]
    offsets = offsets - offsets[0]
    tam_bytes = tam[dados]
    acumulado = np.concatenate(([0], np.cumsum(tam_bytes)))
    # Primeiro byte UTF-8 de cada byte de entrada; 2º e 3º só onde existem (acentos)
    saida = np.empty(int(acumulado[-1]), dtype=np.uint8)
    saida[acumulado[:-1]] = tab[dados, 0]
    for k in (1, 2):
        idx = np.flatnonzero(tam_bytes > k)
        if len(idx):
            saida[acumulado[idx] + k] = tab[dados[idx], k]
    novos_offsets = acumulado[offsets]
    pos_susp = np.flatnonzero(suspeito[dados])
    n_susp = np.diff(np.searchsorted(pos_susp, offsets))
    if novos_offsets[-1] < 2 ** 31:
        texto = pa.Array.from_buffers(pa.string(), len(sub), [None, pa.py_buffer(novos_offsets.astype(np.int32)),
                                                              pa.py_buffer(saida)])
    else:
        texto = pa.Array.from_buffers(pa.large_string(), len(sub), [None, pa.py_buffer(novos_offsets),
                                                                    pa.py_buffer(saida)]).cast(pa.string())
    return texto, n_susp

def _binario_para_texto(arr: pa.Array, decod: DecodificadorTexto, vazio_para_nulo: bool = True) -> pa.Array:
    """
    Converte um array binário em texto UTF-8 válido, todo em código compilado:
    1. valida o bloco inteiro de uma vez (caminho rápido: arquivo UTF-8);
    2. se houver valores inválidos, identifica quais (numpy, vetorizado) e converte só esses
       do encoding single-byte escolhido, por tabela (numpy), sem laço em Python.
    """
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    if pa.types.is_large_binary(arr.type):
        arr = arr.cast(pa.binary())
    if vazio_para_nulo and len(arr):
        arr = pc.if_else(pc.equal(pc.binary_length(arr), 0), pa.scalar(None, pa.binary()), arr)
    texto = arr.view(pa.string())
    try:
        texto.validate(full=True)
    except pa.ArrowInvalid:
        invalidos = _mascara_utf8_invalido(arr)
        sub = pc.filter(arr, invalidos)
        with _TRAVA_DECOD:
            if decod.encoding is None:
                decod.decidir(sub.slice(0, 5000).to_pylist())
            enc = decod.encoding or 'cp1252'
        convertidos, n_susp = _converter_single_byte(sub, enc)
        texto = pc.replace_with_mask(texto, invalidos, convertidos)
        com_susp = np.flatnonzero(n_susp > 0)
        with _TRAVA_DECOD:
            decod.n_reparados += len(sub)
            decod.n_suspeitos += len(com_susp)
            for i in com_susp[:max(0, 5 - len(decod.exemplos_suspeitos))]:
                decod.exemplos_suspeitos.append(convertidos[int(i)].as_py()[:60])
        texto.validate(full=True)
    return _corrigir_mojibake_array(texto, decod)

def _corrigir_mojibake_array(texto: pa.Array, decod: DecodificadorTexto) -> pa.Array:
    """Corrige dupla codificação só nos valores em que o padrão aparece."""
    if len(texto) == 0:
        return texto
    # Pré-filtro barato: o padrão começa com 'Ã', 'Â' ou 'â' (bytes C3 83, C3 82, C3 A2).
    # Colunas sem esses bytes (códigos, números, datas, nomes sem o padrão) saem direto.
    buffers = texto.buffers()
    if buffers[2] is None:
        return texto
    offsets = np.frombuffer(buffers[1], dtype=np.int32)[texto.offset:texto.offset + len(texto) + 1]
    dados = np.frombuffer(buffers[2], dtype=np.uint8)[offsets[0]:offsets[-1]]
    pos = np.flatnonzero(dados[:-1] == 0xC3)
    seguinte = dados[pos + 1]
    if not ((seguinte == 0x83) | (seguinte == 0x82) | (seguinte == 0xA2)).any():
        return texto
    mascara = pc.match_substring_regex(texto, _PADRAO_MOJIBAKE_RE2)
    if not pc.any(mascara).as_py():
        return texto
    valores = texto.to_pylist()
    n_corrigidos = 0
    for i in np.flatnonzero(mascara.fill_null(False).to_numpy(zero_copy_only=False)):
        novo = _corrigir_mojibake(valores[i])
        if novo != valores[i]:
            valores[i] = novo
            n_corrigidos += 1
    with _TRAVA_DECOD:
        decod.n_mojibake += n_corrigidos
    return pa.array(valores, type=pa.string())

# ---------------------------------------------------------------------------------------
# CSV / TXT
# ---------------------------------------------------------------------------------------

def _detectar_delimitador(amostra: bytes) -> str:
    """Delimitador mais consistente entre as linhas da amostra (; , tab |)."""
    linhas = [l for l in amostra.split(b'\n')[:200] if l.strip()]
    if len(linhas) > 1:
        linhas = linhas[:-1]   # a última pode estar cortada
    melhor, melhor_nota = ',', -1.0
    for d in [b';', b',', b'\t', b'|']:
        contagens = [l.count(d) for l in linhas]
        if not contagens or max(contagens) == 0:
            continue
        moda = max(set(contagens), key=contagens.count)
        if moda == 0:
            continue
        consistencia = contagens.count(moda) / len(contagens)
        nota = consistencia * 1000 + moda
        if nota > melhor_nota:
            melhor, melhor_nota = d.decode(), nota
    return melhor


def _amostra_espalhada_csv(caminho: Path, n_blocos: int = 32, tam_bloco: int = 65536) -> List[bytes]:
    """Linhas inteiras lidas de posições espalhadas pelo arquivo (sem ler o arquivo todo)."""
    tamanho = caminho.stat().st_size
    linhas = []
    with open(caminho, 'rb') as f:
        if tamanho <= n_blocos * tam_bloco:
            return f.read().split(b'\n')
        for k in range(n_blocos):
            f.seek(int(k * (tamanho - tam_bloco) / max(n_blocos - 1, 1)))
            bloco = f.read(tam_bloco).split(b'\n')
            linhas.extend(bloco[1:-1])
    return linhas

def _ler_csv(caminho: Path, decod: DecodificadorTexto, rejeitadas: List[bytes],
             recuperadas: Optional[List[Tuple[str, bytes, bytes]]] = None):
    """
    Gera tabelas (lotes) de texto a partir de um CSV/TXT, sem falhar por encoding.
    Linhas defeituosas são separadas; as recuperáveis com segurança (aspas soltas,
    linha quebrada, delimitador sobrando no fim) voltam ao lote, se passarem na
    conferência pelo perfil das colunas. As demais vão para `rejeitadas`.
    """
    if recuperadas is None:
        recuperadas = []
    with open(caminho, 'rb') as f:
        inicio = f.read(1024 * 1024)
    if not inicio.strip():
        raise FalhaLeitura("arquivo vazio")
    if inicio.startswith(b'\xef\xbb\xbf'):
        inicio = inicio[3:]
        pos_dados = 3
    else:
        pos_dados = 0
    delim = _detectar_delimitador(inicio)
    fim_cabecalho = inicio.find(b'\n')
    linha_cab = inicio if fim_cabecalho < 0 else inicio[:fim_cabecalho]
    pos_dados += len(linha_cab) + (1 if fim_cabecalho >= 0 else 0)
    linha_cab = linha_cab.rstrip(b'\r')
    try:
        cab_texto = linha_cab.decode('utf-8')
    except UnicodeDecodeError:
        cab_texto = linha_cab.decode('cp1252', errors='replace')
    nomes_cab = cab_texto.split(delim)
    while len(nomes_cab) > 1 and not nomes_cab[-1].strip().strip('"'):
        nomes_cab.pop()          # delimitador sobrando no fim do cabeçalho
    colunas = _nomes_colunas_unicos(nomes_cab)
    n_cols = len(colunas)

    # Delimitador sobrando no fim de (quase) toda linha de dados: lê uma coluna
    # fantasma vazia e descarta depois, sem passar as linhas pela recuperação.
    amostra_dados = [l for l in inicio.split(b'\n')[1:-1][:200] if l.strip()]
    amostra_dados = [l.rstrip(b'\r') for l in amostra_dados]
    com_fim_vazio = sum(1 for l in amostra_dados if l.endswith(delim.encode()) and b'"' not in l
                        and l.count(delim.encode()) == n_cols)
    coluna_fantasma = bool(amostra_dados) and com_fim_vazio / len(amostra_dados) >= 0.9
    colunas_leitura = colunas + (['__vazio_fim__'] if coluna_fantasma else [])
    print(f"  Delimitador: '{delim}' | Colunas: {n_cols}"
          + (" | delimitador sobrando no fim das linhas (coluna vazia descartada)" if coluna_fantasma else ""))

    # Decisão de encoding: amostra espalhada pelo arquivo, valores não-UTF-8 por coluna
    # (colunas de nome têm prioridade; ver DecodificadorTexto.decidir_por_colunas)
    if decod.encoding is None:
        amostras = {c: [] for c in colunas}
        delim_b = delim.encode()
        for l in _amostra_espalhada_csv(caminho):
            try:
                l.decode('utf-8')
                continue
            except UnicodeDecodeError:
                pass
            for c, v in zip(colunas, l.rstrip(b'\r').split(delim_b)):
                v = v.strip().strip(b'"')
                if len(amostras[c]) < 1000:
                    try:
                        v.decode('utf-8')
                    except UnicodeDecodeError:
                        amostras[c].append(v)
        decod.decidir_por_colunas(amostras)

    tam_medio = max(len(inicio) / max(inicio.count(b'\n'), 1), 50)
    tam_bloco = int(min(max(_registros_por_lote(tam_medio) * tam_medio, 4 * 1024 ** 2), 512 * 1024 ** 2))

    def ao_rejeitar(linha):
        rejeitadas.append(linha.text.encode('utf-8', errors='replace'))
        return 'skip'

    opcoes_leitura = pa_csv.ReadOptions(column_names=colunas_leitura, block_size=max(tam_bloco // 4, 1 << 20))
    opcoes_parse = pa_csv.ParseOptions(delimiter=delim, quote_char='"', newlines_in_values=False,
                                       invalid_row_handler=ao_rejeitar)
    opcoes_conv = pa_csv.ConvertOptions(column_types={c: pa.binary() for c in colunas_leitura},
                                        check_utf8=False, strings_can_be_null=False,
                                        quoted_strings_can_be_null=False)
    estado = {'delim': delim.encode(), 'n_alvo': len(colunas_leitura), 'n_cols': n_cols,
              'fantasma': coluna_fantasma, 'perfil': None}
    with open(caminho, 'rb') as f:
        f.seek(pos_dados)
        sobra = b''
        while True:
            bloco = f.read(tam_bloco)
            fim_arquivo = not bloco
            dados = sobra + bloco
            if not fim_arquivo:
                corte = dados.rfind(b'\n')
                if corte < 0:
                    sobra = dados
                    continue
                dados, sobra = dados[:corte + 1], dados[corte + 1:]
            else:
                sobra = b''
            if dados.strip():
                dados, adiar = _separar_e_recuperar_linhas(dados, estado, rejeitadas, recuperadas,
                                                           ultimo_bloco=fim_arquivo)
                sobra = adiar + sobra
                if dados.strip():
                    tabela = pa_csv.read_csv(io.BytesIO(dados), read_options=opcoes_leitura,
                                             parse_options=opcoes_parse, convert_options=opcoes_conv)
                    if decod.encoding is None:
                        _decidir_encoding_lote({c: tabela[c] for c in colunas}, decod)
                    convertidas = _converter_colunas_em_paralelo(
                        {c: (lambda col=tabela[c]: _binario_para_texto(col, decod)) for c in colunas})
                    yield pa.table(convertidas)
            if fim_arquivo:
                break


def _campos_csv(linha: bytes, delim: bytes) -> Tuple[List[bytes], bool]:
    """
    Separa uma linha em campos. Aspas em número par: regras normais do CSV.
    Aspas em número ímpar (aspa solta): remove todas as aspas e separa pelo delimitador.
    Devolve (campos, tinha_aspa_solta).
    """
    if linha.count(b'"') % 2 == 1:
        return linha.replace(b'"', b'').split(delim), True
    if b'"' not in linha:
        return linha.split(delim), False
    texto = linha.decode('latin-1')
    campos = next(csv.reader([texto], delimiter=delim.decode('latin-1')), [])
    return [c.encode('latin-1') for c in campos], False


def _criar_perfil_colunas(linhas_boas: List[bytes], delim: bytes, n_alvo: int) -> List[Dict]:
    """
    Perfil de cada coluna a partir das linhas boas: só dígitos (tamanho fixo exigido só
    quando a coluna tem tamanho fixo, como datas e município; ids e idades variam),
    um caractere (ex.: sexo), texto com letras, ou livre. Usado para conferir linhas recuperadas.
    """
    valores = [[] for _ in range(n_alvo)]
    for l in linhas_boas[:5000]:
        partes = l.split(delim)
        if len(partes) == n_alvo:
            for j, v in enumerate(partes):
                v = v.strip()
                if v:
                    valores[j].append(v)
    perfil = []
    for vs in valores:
        if len(vs) < 20:
            perfil.append({'tipo': 'livre'})
            continue
        digitos = [v for v in vs if v.isdigit()]
        if len(digitos) >= 0.95 * len(vs):
            tamanhos = [len(v) for v in digitos]
            mais_comum = max(set(tamanhos), key=tamanhos.count)
            fixo = mais_comum if tamanhos.count(mais_comum) >= 0.99 * len(tamanhos) else None
            perfil.append({'tipo': 'digitos', 'tamanho_fixo': fixo})
        elif sum(1 for v in vs if len(v) == 1) >= 0.95 * len(vs):
            perfil.append({'tipo': 'curto'})
        elif sum(1 for v in vs if any(chr(b).isalpha() for b in v)) >= 0.95 * len(vs):
            perfil.append({'tipo': 'texto'})
        else:
            perfil.append({'tipo': 'livre'})
    return perfil


def _confere_perfil(campos: List[bytes], perfil: List[Dict]) -> bool:
    """True se cada campo tem a mesma cara da coluna nas linhas boas (vazio é aceito)."""
    for v, p in zip(campos, perfil):
        v = v.strip()
        if not v or p['tipo'] == 'livre':
            continue
        if p['tipo'] == 'digitos':
            if not v.isdigit():
                return False
            if p['tamanho_fixo'] is not None and len(v) != p['tamanho_fixo']:
                return False
        elif p['tipo'] == 'curto':
            if len(v) != 1:
                return False
        elif p['tipo'] == 'texto':
            if not any(chr(b).isalpha() for b in v):
                return False
    return True


def _serializar_linha(campos: List[bytes], delim: bytes) -> bytes:
    """Monta uma linha CSV válida (com aspas onde precisa) a partir dos campos."""
    saida = io.StringIO()
    csv.writer(saida, delimiter=delim.decode('latin-1'), quoting=csv.QUOTE_MINIMAL,
               lineterminator='\n').writerow([c.decode('latin-1') for c in campos])
    return saida.getvalue().encode('latin-1')


def _separar_e_recuperar_linhas(dados: bytes, estado: Dict, rejeitadas: List[bytes],
                                recuperadas: List[Tuple[str, bytes, bytes]],
                                ultimo_bloco: bool) -> Tuple[bytes, bytes]:
    """
    Separa as linhas com número de campos errado e tenta recuperá-las com segurança:
      - aspas soltas: remove as aspas;
      - linha quebrada: costura com as linhas seguintes (também defeituosas) até
        fechar o número de colunas; se passar, desiste;
      - delimitador sobrando no fim: descarta campos extras VAZIOS.
    Toda recuperação precisa passar no perfil das colunas. Campo extra com conteúdo
    é sempre rejeitado. Contagem de campos vetorizada com numpy: só as linhas
    suspeitas passam por Python.
    Devolve (bytes do lote para o leitor, bytes adiados para o próximo lote).
    """
    delim, n_alvo = estado['delim'], estado['n_alvo']
    buf = np.frombuffer(dados, dtype=np.uint8)
    fins = np.flatnonzero(buf == 10)
    if len(fins) == 0 or fins[-1] != len(buf) - 1:
        fins = np.append(fins, len(buf) - 1)
    inicios = np.concatenate(([0], fins[:-1] + 1))

    limites = np.concatenate(([-1], fins))

    def contagem_por_linha(byte):
        # Posições do byte + busca binária pelos fins de linha: memória proporcional
        # ao número de ocorrências, não ao tamanho do lote (cumsum usaria 8x o lote)
        posicoes = np.flatnonzero(buf == byte)
        return np.diff(np.searchsorted(posicoes, limites, side='right'))

    n_delim = contagem_por_linha(delim[0])
    n_aspas = contagem_por_linha(34)
    vazias = (fins - inicios + 1) <= 2
    boas = (n_aspas == 0) & (n_delim == n_alvo - 1)
    # Linhas com aspas em número par e contagem certa de delimitadores: o leitor resolve
    boas |= (n_aspas > 0) & (n_aspas % 2 == 0) & (n_delim == n_alvo - 1)
    boas |= vazias

    def linha(i):
        return dados[inicios[i]:fins[i] + 1].rstrip(b'\r\n')

    if estado['perfil'] is None:
        idx_boas = np.flatnonzero(boas & (n_aspas == 0) & ~vazias)[:5000]
        estado['perfil'] = _criar_perfil_colunas([linha(i) for i in idx_boas], delim, n_alvo)

    suspeitas = np.flatnonzero(~boas)
    if len(suspeitas) == 0:
        return dados, b''

    # Linhas com aspas em número par e contagem "errada" podem ser CSV válido
    # (delimitador dentro de campo entre aspas): confere com o parser de CSV.
    campos_cache = {}
    ruins = []
    for i in suspeitas:
        campos, solta = _campos_csv(linha(i), delim)
        campos_cache[i] = (campos, solta)
        if not solta and len(campos) == n_alvo:
            boas[i] = True
        else:
            ruins.append(i)
    if not ruins:
        return dados, b''

    # Linhas curtas no fim de um lote intermediário podem continuar no próximo lote
    adiar_desde = len(fins)
    if not ultimo_bloco:
        k = len(ruins) - 1
        while (k >= 0 and ruins[k] == adiar_desde - 1 and len(campos_cache[ruins[k]][0]) < n_alvo
               and len(fins) - ruins[k] <= n_alvo):
            adiar_desde = ruins[k]
            k -= 1
        ruins = [i for i in ruins if i < adiar_desde]

    perfil = estado['perfil']
    substituir = {}      # índice da linha -> bytes da linha recuperada
    remover = set()      # linhas consumidas (rejeitadas ou costuradas)
    conjunto_ruins = set(ruins)
    pos = 0
    while pos < len(ruins):
        i = ruins[pos]
        campos, solta = campos_cache[i]
        campos = list(campos)
        originais = [linha(i)]
        tipo = 'aspas' if solta else None
        usadas = [i]

        if estado['fantasma'] and len(campos) == n_alvo - 1:
            campos.append(b'')
            tipo = tipo or 'delimitador_no_fim'
        if len(campos) > n_alvo:
            extras = campos[n_alvo:]
            if all(not e.strip() for e in extras):
                campos = campos[:n_alvo]
                tipo = tipo or 'delimitador_no_fim'
            else:
                campos = None
        elif len(campos) < n_alvo:
            # Costura com as linhas seguintes, enquanto forem defeituosas e consecutivas
            j = i + 1
            while campos is not None and len(campos) < n_alvo and j in conjunto_ruins and j < adiar_desde:
                prox, solta_prox = campos_cache[j]
                campos = campos[:-1] + [campos[-1].rstrip() + b' ' + prox[0].lstrip()] + list(prox[1:])
                originais.append(linha(j))
                usadas.append(j)
                j += 1
                if estado['fantasma'] and len(campos) == n_alvo - 1:
                    campos.append(b'')
                if len(campos) > n_alvo:
                    extras = campos[n_alvo:]
                    campos = campos[:n_alvo] if all(not e.strip() for e in extras) else None
            if campos is not None and len(campos) == n_alvo:
                tipo = 'linha_quebrada'
            else:
                campos = None

        if campos is not None and len(campos) == n_alvo and _confere_perfil(campos, perfil):
            nova = _serializar_linha(campos, delim)
            substituir[i] = nova
            remover.update(usadas[1:])
            recuperadas.append((tipo or 'aspas', b' <QUEBRA> '.join(originais), nova.rstrip(b'\n')))
            pos += len(usadas)
        else:
            rejeitadas.append(linha(i))
            remover.add(i)
            pos += 1

    # Remonta o lote: trechos de linhas boas copiados em bloco (sem laço por linha),
    # linhas recuperadas no lugar original, defeituosas e costuradas removidas
    partes = []
    inicio_trecho = 0
    for k in sorted(conjunto_ruins | remover):
        if k > inicio_trecho:
            partes.append(dados[inicios[inicio_trecho]:fins[k - 1] + 1])
        if k in substituir:
            partes.append(substituir[k])
        inicio_trecho = k + 1
    if adiar_desde > inicio_trecho:
        partes.append(dados[inicios[inicio_trecho]:fins[adiar_desde - 1] + 1])
    adiar = dados[inicios[adiar_desde]:] if adiar_desde < len(fins) else b''
    return b''.join(partes), adiar

# ---------------------------------------------------------------------------------------
# DBF / DBC
# ---------------------------------------------------------------------------------------

_LDID_DBF = {0x01: 'cp437', 0x02: 'cp850', 0x03: 'cp1252', 0x57: 'cp1252', 0x58: 'cp1252',
             0x59: 'cp1252', 0x64: 'cp852', 0x65: 'cp866'}


def _ler_cabecalho_dbf(caminho: Path) -> Dict:
    """Lê o cabeçalho do DBF: contagem, tamanhos e campos (nome, tipo, tamanho, offset)."""
    with open(caminho, 'rb') as f:
        h = f.read(32)
        if len(h) < 32:
            raise FalhaLeitura("arquivo DBF vazio ou corrompido (cabeçalho incompleto)")
        n_registros = int.from_bytes(h[4:8], 'little')
        tam_header = int.from_bytes(h[8:10], 'little')
        tam_registro = int.from_bytes(h[10:12], 'little')
        ldid = h[29]
        if tam_header < 33 or tam_registro < 1:
            raise FalhaLeitura("cabeçalho DBF inválido")
        descritores = f.read(tam_header - 32)
    campos = []
    for k in range(0, len(descritores) - 31, 32):
        d = descritores[k:k + 32]
        if d[0] == 0x0D:
            break
        nome = d[:11].split(b'\x00')[0].decode('latin-1').strip()
        tipo = chr(d[11]).upper()
        tamanho, decimais = d[16], d[17]
        campos.append([nome, tipo, tamanho, decimais])
    if not campos:
        raise FalhaLeitura("DBF sem campos no cabeçalho")
    soma = 1 + sum(c[2] for c in campos)
    if soma != tam_registro:
        # Convenção Clipper/FoxPro: campo C com mais de 255 bytes usa 'decimais' como byte alto
        alternativa = 1 + sum(c[2] + (c[3] * 256 if c[1] == 'C' else 0) for c in campos)
        if alternativa == tam_registro:
            for c in campos:
                if c[1] == 'C':
                    c[2] += c[3] * 256
        elif soma > tam_registro:
            raise FalhaLeitura(f"campos somam {soma} bytes, mas o registro tem {tam_registro}")
    offset = 1
    for c in campos:
        c.append(offset)
        offset += c[2]
    return {'n_registros': n_registros, 'tam_header': tam_header, 'tam_registro': tam_registro,
            'campos': campos, 'ldid': ldid}


def _ler_dbf(caminho: Path, decod: DecodificadorTexto, avisos: List[str]):
    """Gera tabelas (lotes) de texto a partir de um DBF, por largura fixa e vetorizado."""
    cab = _ler_cabecalho_dbf(caminho)
    n, th, tr = cab['n_registros'], cab['tam_header'], cab['tam_registro']
    tamanho_arquivo = caminho.stat().st_size
    n_completos = max(0, (tamanho_arquivo - th) // tr)
    if n_completos < n:
        raise FalhaLeitura(f"arquivo truncado: o cabeçalho indica {n:,} registros, "
                           f"mas o arquivo só contém {n_completos:,} completos")
    if n == 0:
        raise FalhaLeitura("arquivo sem registros")
    if cab['ldid'] in _LDID_DBF:
        print(f"  Cabeçalho DBF indica página de código {_LDID_DBF[cab['ldid']]} (só informativo)")

    texto_tipos = {'C', 'N', 'F', 'D', 'L'}
    usados, ignorados = [], []
    for nome, tipo, tam, dec, off in cab['campos']:
        if tipo in texto_tipos or (tipo in ('I', '+') and tam == 4) or (tipo in ('B', 'O', 'Y') and tam == 8):
            usados.append((nome, tipo, tam, dec, off))
        elif tipo != '0':
            ignorados.append(f"{nome}({tipo})")
    if ignorados:
        avisos.append(f"campos ignorados (memo/binário, não usados no linkage): {', '.join(ignorados)}")
    nomes = _nomes_colunas_unicos([c[0] for c in usados])
    dtype = np.dtype({'names': ['_flag'] + [f"c{i}" for i in range(len(usados))],
                      'formats': ['S1'] + [f"S{c[2]}" if c[1] not in ('I', '+', 'B', 'O', 'Y') else
                                          {'I': '<i4', '+': '<i4', 'B': '<f8', 'O': '<f8', 'Y': '<i8'}[c[1]]
                                          for c in usados],
                      'offsets': [0] + [c[4] for c in usados], 'itemsize': tr})

    # Decisão de encoding: amostra espalhada de registros (acesso direto pela posição)
    # (valores não-UTF-8 por coluna; colunas de nome têm prioridade)
    if decod.encoding is None:
        idx_texto = [i for i, c in enumerate(usados) if c[1] == 'C']
        amostras = {nomes[i]: [] for i in idx_texto}
        with open(caminho, 'rb') as f:
            for r in sorted(random.Random(0).sample(range(n), min(n, 3000))):
                f.seek(th + r * tr)
                reg = np.frombuffer(f.read(tr), dtype=dtype)
                for i in idx_texto:
                    v = bytes(reg[f"c{i}"][0]).rstrip(b' \x00')
                    try:
                        v.decode('utf-8')
                    except UnicodeDecodeError:
                        if len(amostras[nomes[i]]) < 1000:
                            amostras[nomes[i]].append(v)
        decod.decidir_por_colunas(amostras)

    lote = _registros_por_lote(tr)
    n_deletados = 0
    with open(caminho, 'rb') as f:
        f.seek(th)
        lidos = 0
        while lidos < n:
            k = min(lote, n - lidos)
            regs = np.frombuffer(f.read(k * tr), dtype=dtype)
            lidos += k
            vivos = regs['_flag'] != b'*'
            n_deletados += int((~vivos).sum())
            regs = regs[vivos]
            def converter(bruto, tipo):
                if tipo in ('I', '+'):
                    return pa.array(bruto.astype(np.int64)).cast(pa.string())
                if tipo in ('B', 'O'):
                    return pa.array(bruto).cast(pa.string())
                if tipo == 'Y':
                    return pa.array(bruto / 10000.0).cast(pa.string())
                # Igual à leitura antiga (dbfread): texto vazio fica '', número/data vazio fica nulo
                limpo = np.char.rstrip(bruto, b' \x00') if tipo == 'C' else np.char.strip(bruto, b' \x00')
                return _binario_para_texto(pa.array(limpo, type=pa.binary()), decod,
                                           vazio_para_nulo=(tipo != 'C'))

            if len(regs):
                if decod.encoding is None:
                    _decidir_encoding_lote(
                        {nomes[i]: pa.array(regs[f"c{i}"], type=pa.binary())
                         for i in range(len(usados)) if usados[i][1] == 'C'}, decod)
                colunas = _converter_colunas_em_paralelo(
                    {nomes[i]: (lambda b=regs[f"c{i}"], t=usados[i][1]: converter(b, t))
                     for i in range(len(usados))})
                yield pa.table(colunas)
    if n_deletados:
        avisos.append(f"{n_deletados:,} registros marcados como deletados no DBF foram ignorados")


def _ler_dbc(caminho: Path, decod: DecodificadorTexto, avisos: List[str], pasta_temp: Path):
    """Descomprime o DBC num DBF temporário (apagado no fim) e lê como DBF."""
    try:
        from pyreaddbc import dbc2dbf
    except ImportError:
        raise FalhaLeitura("leitura de DBC requer a biblioteca pyreaddbc (pip install pyreaddbc)")
    with open(caminho, 'rb') as f:
        h = f.read(12)
    if len(h) < 12:
        raise FalhaLeitura("arquivo DBC vazio ou corrompido")
    esperado = (int.from_bytes(h[8:10], 'little')
                + int.from_bytes(h[4:8], 'little') * int.from_bytes(h[10:12], 'little'))
    pasta_temp.mkdir(parents=True, exist_ok=True)
    livre = shutil.disk_usage(pasta_temp).free
    if livre < esperado * 1.1:
        raise FalhaLeitura(f"espaço insuficiente em {pasta_temp} para descomprimir: precisa de "
                           f"~{esperado / 1024 ** 3:.1f} GB, livre {livre / 1024 ** 3:.1f} GB "
                           f"(ajuste UserConfig.pasta_temporaria_leitura)")
    temp_dbf = pasta_temp / (nome_tabela_segura('', caminho.stem) + '_descomprimido.dbf')
    try:
        print(f"  Descomprimindo DBC (~{esperado / 1024 ** 2:,.0f} MB)...")
        dbc2dbf(str(caminho), str(temp_dbf))
        if not temp_dbf.exists():
            raise FalhaLeitura("a descompressão do DBC não gerou arquivo")
        yield from _ler_dbf(temp_dbf, decod, avisos)
    finally:
        temp_dbf.unlink(missing_ok=True)


# ---------------------------------------------------------------------------------------
# PARQUET
# ---------------------------------------------------------------------------------------

def _ler_parquet(caminho: Path, decod: DecodificadorTexto):
    """Gera tabelas de texto a partir de um parquet, lendo colunas texto como binário."""
    arquivo = pq.ParquetFile(caminho)
    esquema = arquivo.schema_arrow
    n_total = arquivo.metadata.num_rows
    if n_total == 0:
        raise FalhaLeitura("arquivo sem registros")

    def como_binario(tipo):
        if pa.types.is_string(tipo) or pa.types.is_large_string(tipo) or pa.types.is_string_view(tipo):
            return pa.binary()
        if pa.types.is_dictionary(tipo) and (pa.types.is_string(tipo.value_type)
                                             or pa.types.is_large_string(tipo.value_type)):
            return pa.binary()
        return tipo

    esquema_bin = pa.schema([pa.field(c.name, como_binario(c.type)) for c in esquema])
    nomes = _nomes_colunas_unicos(esquema.names)
    bytes_por_registro = max(arquivo.metadata.serialized_size / max(n_total, 1),
                             sum(arquivo.metadata.row_group(i).total_byte_size
                                 for i in range(arquivo.metadata.num_row_groups)) / max(n_total, 1))
    # Decisão de encoding ANTES da leitura, como no DBF e no CSV: grupos de linhas espalhados
    # pelo arquivo (começo, meio e fim); primeiro só as colunas de nome, e as demais
    # colunas de texto apenas se os nomes tiverem menos que MINIMO_AMOSTRA_NOMES valores.
    if decod.encoding is None:
        n_grupos = arquivo.metadata.num_row_groups
        grupos = sorted({round(k * (n_grupos - 1) / 7) for k in range(8)}) if n_grupos > 1 else [0]
        texto = [c.name for c in esquema_bin if pa.types.is_binary(c.type)]
        de_nome = [c for c in texto if decod.e_coluna_nome(c)]
        amostras = {}
        for conjunto in ([de_nome, [c for c in texto if c not in de_nome]] if de_nome else [texto]):
            if not conjunto:
                continue
            # Nomes primeiro; as demais colunas só se os nomes tiverem menos que o mínimo
            if amostras and sum(len(v) for v in amostras.values()) >= MINIMO_AMOSTRA_NOMES:
                break
            amostras.update({c: [] for c in conjunto})
            for g in grupos:
                # Só o começo de cada grupo (até 20 mil linhas): amostra, não leitura completa
                lote_g = next(arquivo.iter_batches(batch_size=20000, row_groups=[g], columns=conjunto), None)
                if lote_g is None:
                    continue
                for c in conjunto:
                    if len(amostras[c]) < 1000:
                        amostras[c].extend(_valores_nao_utf8(lote_g.column(c), 1000 - len(amostras[c])))
        decod.decidir_por_colunas(amostras)
    dataset = pa_ds.dataset(str(caminho), format='parquet', schema=esquema_bin)
    for lote in dataset.to_batches(batch_size=_registros_por_lote(bytes_por_registro)):
        def converter(col):
            if pa.types.is_binary(col.type) or pa.types.is_large_binary(col.type):
                # Mantém '' como '' (igual à leitura antiga de parquet)
                return _binario_para_texto(col, decod, vazio_para_nulo=False)
            try:
                return pc.cast(col, pa.string())
            except (pa.ArrowNotImplementedError, pa.ArrowInvalid):
                return pa.array([None if v is None else str(v) for v in col.to_pylist()], type=pa.string())
        if decod.encoding is None:
            _decidir_encoding_lote({campo.name: lote.column(campo.name) for campo in esquema_bin}, decod)
        colunas = _converter_colunas_em_paralelo(
            {nome_saida: (lambda c=lote.column(campo.name): converter(c))
             for nome_saida, campo in zip(nomes, esquema_bin)})
        yield pa.table(colunas)


# ---------------------------------------------------------------------------------------
# EXCEL
# ---------------------------------------------------------------------------------------

def _motor_excel() -> Optional[str]:
    """'calamine' (Rust, 5-10x mais rápido) se python-calamine estiver instalado; senão o padrão."""
    try:
        import python_calamine  # noqa: F401
        return 'calamine'
    except ImportError:
        return None


def _listar_abas_excel(caminho: Path) -> List[str]:
    with pd.ExcelFile(caminho, engine=_motor_excel()) as xl:
        return list(xl.sheet_names)


def _valor_excel_para_texto(v):
    """Converte uma célula do Excel em texto sem perder informação."""
    if v is None:
        return None
    if isinstance(v, float):
        if math.isnan(v):
            return None
        return str(int(v)) if v.is_integer() else repr(v)
    if isinstance(v, (pd.Timestamp, datetime)):
        if pd.isna(v):
            return None
        return v.strftime('%Y-%m-%d') if (v.hour, v.minute, v.second) == (0, 0, 0) else v.strftime('%Y-%m-%d %H:%M:%S')
    if v is pd.NaT:
        return None
    if isinstance(v, date):
        return v.strftime('%Y-%m-%d')
    texto = str(v)
    return texto if texto != '' else None


def _ler_excel(caminho: Path, aba: str, decod: DecodificadorTexto):
    """Lê UMA aba do Excel como texto (datas como AAAA-MM-DD, inteiros sem '.0').
    Usa o leitor calamine quando instalado (pip install python-calamine)."""
    try:
        df = pd.read_excel(caminho, sheet_name=aba, dtype=object, engine=_motor_excel())
    except ImportError as e:
        raise FalhaLeitura(f"leitura de Excel requer openpyxl (.xlsx) ou xlrd (.xls): {e}")
    if df.empty:
        raise FalhaLeitura(f"aba '{aba}' sem registros")
    nomes = _nomes_colunas_unicos([str(c) for c in df.columns])
    colunas = {}
    for nome, original in zip(nomes, df.columns):
        valores = [_valor_excel_para_texto(v) for v in df[original].tolist()]
        colunas[nome] = _corrigir_mojibake_array(pa.array(valores, type=pa.string()), decod)
    yield pa.table(colunas)


# ---------------------------------------------------------------------------------------
# ORQUESTRAÇÃO: ARQUIVO -> PARQUET COM unique_id
# ---------------------------------------------------------------------------------------

def listar_entradas(user_config: UserConfig) -> List[Dict]:
    """
    Lista as bases da pasta de dados (só o nível de cima; subpastas são ignoradas).
    Cada aba de Excel vira uma base própria: <arquivo>_<aba>.
    """
    pasta = Path(user_config.data_folder)
    entradas, usados = [], set()
    for caminho in sorted(p for p in pasta.iterdir() if p.is_file()):
        formato = FORMATOS_SUPORTADOS.get(caminho.suffix.lower())
        if formato is None:
            continue
        if formato == 'excel':
            try:
                abas = _listar_abas_excel(caminho)
            except Exception as e:
                entradas.append({'nome_base': nome_base_seguro(caminho.stem), 'caminho': caminho,
                                 'formato': formato, 'aba': None, 'erro': f"não foi possível abrir o Excel: {e}"})
                continue
            for aba in abas:
                entradas.append({'nome_base': nome_base_seguro(f"{caminho.stem}_{aba}"),
                                 'caminho': caminho, 'formato': formato, 'aba': aba})
        else:
            entradas.append({'nome_base': nome_base_seguro(caminho.stem), 'caminho': caminho,
                             'formato': formato, 'aba': None})
    # Mesmo nome em arquivos diferentes (ex.: X.csv e X.dbf): acrescenta a extensão
    contagem = {}
    for e in entradas:
        contagem[e['nome_base'].lower()] = contagem.get(e['nome_base'].lower(), 0) + 1
    for e in entradas:
        if contagem[e['nome_base'].lower()] > 1:
            e['nome_base'] = nome_base_seguro(f"{e['nome_base']}_{e['caminho'].suffix.lstrip('.')}")
    return entradas


def converter_para_parquet(entrada: Dict, destino: Path, user_config: UserConfig) -> Dict:
    """
    Lê uma base de qualquer formato e grava um parquet (texto UTF-8 + unique_id).
    Grava primeiro num .tmp; o chamador decide se promove para o nome final.
    Devolve estatísticas para o log.
    """
    nome_base = entrada['nome_base']
    caminho = entrada['caminho']
    formato = entrada['formato']
    forcados = {k.lower(): v for k, v in (user_config.encoding_forcado or {}).items()}
    decod = DecodificadorTexto(nome_base, forcados.get(nome_base.lower()) or forcados.get(caminho.stem.lower()))
    # Colunas de nome do linkage: as mesmas listas que a Part 1 usa (inclusive as do SINASC)
    sinasc = getattr(user_config, 'sinasc_vars', {}) or {}
    decod.colunas_nome_cfg = {n.strip().lower() for lista in (user_config.possible_names_nome,
                                                              user_config.possible_names_nome_mae,
                                                              user_config.possible_names_nome_pai,
                                                              sinasc.get('nomemae'),
                                                              sinasc.get('nomepai'),
                                                              sinasc.get('nomernasc'))
                              for n in (lista or [])}
    avisos, rejeitadas, recuperadas = [], [], []
    pasta_temp = Path(user_config.pasta_temporaria_leitura or Path(user_config.data_folder) / "_temp_leitura")

    if formato == 'csv':
        gerador = _ler_csv(caminho, decod, rejeitadas, recuperadas)
    elif formato == 'dbf':
        gerador = _ler_dbf(caminho, decod, avisos)
    elif formato == 'dbc':
        gerador = _ler_dbc(caminho, decod, avisos, pasta_temp)
    elif formato == 'parquet':
        gerador = _ler_parquet(caminho, decod)
    elif formato == 'excel':
        gerador = _ler_excel(caminho, entrada['aba'], decod)
    else:
        raise FalhaLeitura(f"formato não suportado: {caminho.suffix}")

    destino.parent.mkdir(parents=True, exist_ok=True)

    # Espaço em disco: a cópia em COMPLETE_WITH_ID ocupa espaço da ordem do arquivo de entrada
    # (parquet de entrada vira texto e pode crescer; DBC é comprimido e cresce ao abrir)
    tamanho_entrada = caminho.stat().st_size
    fator = {'parquet': 1.5, 'dbc': 1.5, 'excel': 1.0}.get(formato, 1.0)
    necessario = tamanho_entrada * fator
    livre = shutil.disk_usage(destino.parent).free
    if livre < necessario:
        raise FalhaLeitura(f"espaço insuficiente em {destino.parent} para gravar a base: estimado "
                           f"~{necessario / 1024 ** 3:.1f} GB, livre {livre / 1024 ** 3:.1f} GB")

    # Gravação sobreposta: o lote anterior é gravado em segundo plano enquanto o próximo é
    # convertido. No máximo um lote esperando gravação (memória controlada).
    escritor = None
    gravacao = None
    pool_gravacao = ThreadPoolExecutor(max_workers=1)
    n_total = 0
    prefixo = pa.scalar(f"{nome_base}_")
    try:
        for tabela in gerador:
            if tabela.num_rows == 0:
                continue
            ids = pc.binary_join_element_wise(
                prefixo, pa.array(np.arange(n_total + 1, n_total + tabela.num_rows + 1)).cast(pa.string()), '')
            tabela = tabela.add_column(0, 'unique_id', ids)
            if escritor is None:
                escritor = pq.ParquetWriter(str(destino), tabela.schema)
            if gravacao is not None:
                gravacao.result()
            gravacao = pool_gravacao.submit(escritor.write_table, tabela)
            n_total += tabela.num_rows
        if gravacao is not None:
            gravacao.result()
    finally:
        pool_gravacao.shutdown(wait=True)
        if escritor is not None:
            escritor.close()

    if n_total == 0:
        destino.unlink(missing_ok=True)
        raise FalhaLeitura("arquivo sem registros")

    if recuperadas:
        pasta_rej = Path(user_config.results_folder) / "linhas_rejeitadas"
        pasta_rej.mkdir(parents=True, exist_ok=True)
        arq_rec = pasta_rej / f"{nome_base}_linhas_recuperadas.txt"
        nomes_tipo = {'aspas': 'aspas soltas', 'linha_quebrada': 'linha quebrada',
                      'delimitador_no_fim': 'delimitador sobrando no fim'}
        with open(arq_rec, 'wb') as f:
            for tipo, original, nova in recuperadas:
                f.write(f"[{nomes_tipo.get(tipo, tipo)}]\n".encode('utf-8'))
                f.write(b"  ORIGINAL:   " + original + b"\n")
                f.write(b"  RECUPERADA: " + nova + b"\n\n")
        contagem = {}
        for tipo, _, _ in recuperadas:
            contagem[tipo] = contagem.get(tipo, 0) + 1
        detalhe = ", ".join(f"{nomes_tipo.get(t, t)}: {n:,}" for t, n in contagem.items())
        avisos.append(f"{len(recuperadas):,} linhas defeituosas recuperadas ({detalhe}); detalhes em {arq_rec}")

    if rejeitadas:
        pasta_rej = Path(user_config.results_folder) / "linhas_rejeitadas"
        pasta_rej.mkdir(parents=True, exist_ok=True)
        arq_rej = pasta_rej / f"{nome_base}_linhas_rejeitadas.txt"
        with open(arq_rej, 'wb') as f:
            f.write(b'\n'.join(rejeitadas) + b'\n')
        avisos.append(f"{len(rejeitadas):,} linhas malformadas separadas em {arq_rej}")

    for alerta in (decod.alerta(), decod.alerta_evidencia()):
        if alerta:
            avisos.append(alerta)
    return {'registros': n_total, 'log': decod.resumo(), 'avisos': avisos}

# ========================================================================================
# COLUMN DETECTION AND MAPPING
# ========================================================================================

# Functions to identify and map columns from source files to standardized variable names.
# Handles case-insensitive matching and multiple naming conventions across different
# data sources. Critical for creating a unified schema from heterogeneous input files.

def escape_column_name(col_name: str) -> str:
    """Escape column names with special characters"""
    if '.' in col_name or ' ' in col_name or '-' in col_name:
        return f'"{col_name}"'
    return col_name

def detect_column(con: duckdb.DuckDBPyConnection, table_name: str, 
                 possible_names: List[str]) -> Optional[str]:
    """Detect column by trying possible names"""
    columns = con.execute(f"DESCRIBE {table_name}").fetchall()
    column_names = [col[0] for col in columns]
    column_names_lower = [col.lower() for col in column_names]
    
    for possible_name in possible_names:
        possible_lower = possible_name.lower()
        if possible_lower in column_names_lower:
            idx = column_names_lower.index(possible_lower)
            return escape_column_name(column_names[idx])
    
    return None



def detect_variables(con: duckdb.DuckDBPyConnection, table_name: str, 
                    user_config: UserConfig, file_name: str) -> VariableMapping:
    """Detect required variables in the table"""
    
    columns = con.execute(f"DESCRIBE {table_name}").fetchall()
    available_columns = [col[0] for col in columns]
    
    col_nome = detect_column(con, table_name, user_config.possible_names_nome)
    if not col_nome:
        raise ValueError(
            f"Column 'nome' not found in {file_name}\n"
            f"  Searched for: {user_config.possible_names_nome}\n"
            f"  Available columns: {available_columns}"
        )
    
    col_nome_mae = detect_column(con, table_name, user_config.possible_names_nome_mae)
    if not col_nome_mae:
        print(f"  ⚠ WARNING: Column 'nome_mae' not found in {file_name} - will use NULL")

    col_nome_pai = detect_column(con, table_name, user_config.possible_names_nome_pai)
    if not col_nome_pai:
        print(f"  ⚠ WARNING: Column 'nome_pai' not found in {file_name} - will use NULL")
       
    col_data_nasc = detect_column(con, table_name, user_config.possible_names_data_nascimento)
    col_idade = None
    col_data_notific = None
    tem_idade_sem_data_nasc = False

    if not col_data_nasc:
        # Não tem data de nascimento — procura idade
        col_idade = detect_column(con, table_name, user_config.possible_names_idade)
        
        if not col_idade:
            raise ValueError(
                f"Neither 'data_nascimento' nor 'idade' found in {file_name}\n"
                f"  Searched for data_nascimento: {user_config.possible_names_data_nascimento}\n"
                f"  Searched for idade: {user_config.possible_names_idade}\n"
                f"  Available columns: {available_columns}"
            )
        
        # Tem idade — procura data de notificação
        col_data_notific = detect_column(con, table_name, user_config.possible_names_data_notificacao)
        
        if not col_data_notific:
            raise ValueError(
                f"Column 'idade' found but 'data_notificacao' not found in {file_name}\n"
                f"  Base has 'idade' ({col_idade}) but no reference date for year calculation.\n"
                f"  Searched for data_notificacao: {user_config.possible_names_data_notificacao}\n"
                f"  Available columns: {available_columns}"
            )
        
        print(f"  ℹ Base {file_name}: No 'data_nascimento' found. Using 'idade' ({col_idade}) + 'data_notificacao' ({col_data_notific})")
        tem_idade_sem_data_nasc = True
    
    col_cod_mun = detect_column(con, table_name, user_config.possible_names_cod_municipio)
    if not col_cod_mun:
        print(f"  ⚠ WARNING: Column 'codigo_municipio' not found in {file_name} - will use NULL")
    
    col_sexo = detect_column(con, table_name, user_config.possible_names_sexo)

    col_cpf = detect_column(con, table_name, user_config.possible_names_cpf)
    if col_cpf:
        print(f"  ℹ CPF encontrado em {file_name}: {col_cpf}")
    
    return VariableMapping(
        nome=col_nome,
        nome_mae=col_nome_mae,
        nome_pai=col_nome_pai,
        data_nascimento=col_data_nasc,
        codigo_municipio=col_cod_mun,
        sexo=col_sexo,
        idade=col_idade,
        data_notificacao=col_data_notific,
        cpf=col_cpf,
        tem_idade_sem_data_nasc=tem_idade_sem_data_nasc
    )

# ========================================================================================
# DATE FORMAT DETECTION AND STANDARDIZATION
# ========================================================================================
# Automatic detection and conversion of date formats to standardized DDMMYYYY string format.
# 
# Process:
# 1. Samples dates from the column to detect predominant format
# 2. Uses validate_date() to test if parsed dates are logically valid
# 3. Selects format with highest number of valid parses
# 4. Generates SQL to convert ALL dates to DDMMYYYY format (as strings)
#
# IMPORTANT LIMITATION:
# - Format detection uses validation to IDENTIFY the format
# - BUT the actual conversion does NOT reject invalid dates
# - Invalid dates (e.g., Feb 30, Month 13) are converted and KEPT in the data
# - They remain as invalid string values (e.g., "30022023")
# - No warnings or flags are generated for invalid dates
# - Invalid dates will still be compared during deduplication (as strings)
#
# This means: If source data has "30/02/2023", it becomes "30022023" and stays in the dataset.

class DateFormat(Enum):
    DDMMYYYY = "DDMMYYYY"
    DDMMYY = "DDMMYY"
    MMDDYYYY = "MMDDYYYY"
    MMDDYY = "MMDDYY"
    YYYYMMDD = "YYYYMMDD"
    YYMMDD = "YYMMDD"
    YYYYDDMM = "YYYYDDMM"
    YYDDMM = "YYDDMM"

def validate_date(day: int, month: int, year: int) -> bool:
    if year < 1900 or year > datetime.now().year:
        return False
    if month < 1 or month > 12:
        return False
    if day < 1 or day > 31:
        return False
    
    if month == 2:
        is_leap = (year % 4 == 0 and year % 100 != 0) or (year % 400 == 0)
        return day <= (29 if is_leap else 28)
    elif month in [4, 6, 9, 11]:
        return day <= 30
    else:
        return day <= 31

def fix_invalid_year(year: int) -> int:
    """
    Corrige anos inválidos (fora da faixa 1900..ano_atual).
    
    Se o ano está dentro da faixa válida, retorna inalterado.
    Se está fora, pega os 2 últimos dígitos e aplica:
      - yy <= ano_atual_2dig -> 20xx
      - yy > ano_atual_2dig  -> 19xx
    
    Exemplos (assumindo ano atual = 2026):
      0993  -> fora da faixa -> 93 > 26 -> 1993
      0018  -> fora da faixa -> 18 <= 26 -> 2018
      1001  -> fora da faixa -> 01 <= 26 -> 2001
      2907  -> fora da faixa -> 07 <= 26 -> 2007
      2093  -> fora da faixa -> 93 > 26 -> 1993
      4584  -> fora da faixa -> 84 > 26 -> 1984
      1993  -> dentro da faixa -> 1993 (inalterado)
      2015  -> dentro da faixa -> 2015 (inalterado)
    """
    current_year = datetime.now().year
    
    if 1900 <= year <= current_year:
        return year  # ano válido, não mexe
    
    # Ano fora da faixa: pega últimos 2 dígitos e aplica regra <100 anos
    yy = year % 100
    current_year_2dig = current_year % 100
    return 2000 + yy if yy <= current_year_2dig else 1900 + yy

def try_format_for_detection(clean_date: str, date_format: DateFormat) -> Optional[Tuple[int, int, int]]:
    length = len(clean_date)
    
    try:
        if date_format == DateFormat.DDMMYYYY and length == 8:
            d, m, a = int(clean_date[0:2]), int(clean_date[2:4]), int(clean_date[4:8])
        elif date_format == DateFormat.DDMMYY and length == 6:
            d, m = int(clean_date[0:2]), int(clean_date[2:4])
            yy = int(clean_date[4:6])
            current_year_2dig = datetime.now().year % 100
            a = 2000 + yy if yy <= current_year_2dig else 1900 + yy
        elif date_format == DateFormat.MMDDYYYY and length == 8:
            m, d, a = int(clean_date[0:2]), int(clean_date[2:4]), int(clean_date[4:8])
        elif date_format == DateFormat.MMDDYY and length == 6:
            m, d = int(clean_date[0:2]), int(clean_date[2:4])
            yy = int(clean_date[4:6])
            current_year_2dig = datetime.now().year % 100
            a = 2000 + yy if yy <= current_year_2dig else 1900 + yy
        elif date_format == DateFormat.YYYYMMDD and length == 8:
            a, m, d = int(clean_date[0:4]), int(clean_date[4:6]), int(clean_date[6:8])
        elif date_format == DateFormat.YYMMDD and length == 6:
            yy = int(clean_date[0:2])
            current_year_2dig = datetime.now().year % 100
            a = 2000 + yy if yy <= current_year_2dig else 1900 + yy
            m, d = int(clean_date[2:4]), int(clean_date[4:6])
        elif date_format == DateFormat.YYYYDDMM and length == 8:
            a, d, m = int(clean_date[0:4]), int(clean_date[4:6]), int(clean_date[6:8])
        elif date_format == DateFormat.YYDDMM and length == 6:
            yy = int(clean_date[0:2])
            current_year_2dig = datetime.now().year % 100
            a = 2000 + yy if yy <= current_year_2dig else 1900 + yy
            d, m = int(clean_date[2:4]), int(clean_date[4:6])
        else:
            return None
        
        # Corrige anos com 0 na frente (erro de digitação)
        a = fix_invalid_year(a)
        
        if validate_date(d, m, a):
            return (d, m, a)
        return None
    except:
        return None

def detect_date_format(con: duckdb.DuckDBPyConnection, table_name: str,
                      column_name: str, sample_percent: float = 0.10) -> DateFormat:
    """Detect date format in a column"""
    
    total_records = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    sample_size = max(500, min(int(total_records * sample_percent), total_records))
    
    # Amostra determinística (mesmo resultado a cada execução), espalhada pela tabela
    sample_data = con.execute(f"""
        SELECT {column_name}
        FROM {table_name} AS _amostra
        ORDER BY hash(_amostra)
        LIMIT {sample_size}
    """).fetchall()
    
    regex_clean = re.compile(r"[^0-9]")
    counters = {fmt: 0 for fmt in DateFormat}
    total_processed = 0
    
    for (date_str,) in sample_data:
        if date_str is None:
            continue

        date_str_raw = str(date_str).strip().split(' ')[0]
        # Detecta delimitador (qualquer caractere não-numérico) e faz zero-padding
        # Primeiro remove tudo após espaço (hora), depois identifica separador
        delimiter_match = re.search(r'[^0-9]', date_str_raw)
        if delimiter_match:
            delimiter = delimiter_match.group()
            parts = date_str_raw.split(delimiter)
            if len(parts) == 3:
                # Extrai só dígitos de cada parte
                raw_parts = [regex_clean.sub("", p) for p in parts]
                # Identifica qual parte é o ano (a que tem mais dígitos, ou >2)
                # e expande ano de 2 dígitos para 4 se necessário
                expanded_parts = []
                for rp in raw_parts:
                    if len(rp) == 2:
                        expanded_parts.append(rp)  # pode ser dia, mês ou ano curto
                    elif len(rp) == 4:
                        expanded_parts.append(rp)  # ano longo, dia/mês improvável
                    elif len(rp) == 1:
                        expanded_parts.append(rp.zfill(2))  # dia ou mês sem zero
                    else:
                        expanded_parts.append(rp)  # qualquer outro comprimento
                clean_date = ''.join(expanded_parts)
            else:
                clean_date = regex_clean.sub("", date_str_raw)
        else:
            clean_date = regex_clean.sub("", date_str_raw)

        if not clean_date or len(clean_date) < 6 or len(clean_date) > 8:
            continue

        found_valid = False
        for date_format in DateFormat:
            if try_format_for_detection(clean_date, date_format):
                counters[date_format] += 1
                found_valid = True
        
        if found_valid:
            total_processed += 1
    
    if not any(counters.values()):
        raise ValueError("Could not detect any valid date format")
    
    detected_format = max(counters.items(), key=lambda x: x[1])[0]
    
    return detected_format

def detect_data_notificacao_type(con: duckdb.DuckDBPyConnection, table_name: str,
                                  column_name: str, sample_percent: float = 0.10) -> str:
    """
    Detecta o tipo de informação no campo data_notificacao.
    Retorna: '2_digitos', '4_digitos', ou 'data_completa'
    
    Amostra o campo, limpa para ficar só dígitos, e classifica pelo
    comprimento predominante na amostra.
    """
    total_records = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    sample_size = max(100, min(int(total_records * sample_percent), total_records))
    
    sample_data = con.execute(f"""
        SELECT {column_name}
        FROM {table_name} AS _amostra
        WHERE {column_name} IS NOT NULL AND CAST({column_name} AS VARCHAR) != ''
        ORDER BY hash(_amostra)
        LIMIT {sample_size}
    """).fetchall()
    
    regex_clean = re.compile(r"[^0-9]")
    contagem = {'2_digitos': 0, '4_digitos': 0, 'data_completa': 0}
    
    for (valor,) in sample_data:
        if valor is None:
            continue
        valor_raw = str(valor).strip().split(' ')[0]
        delimiter_match = re.search(r'[^0-9]', valor_raw)
        if delimiter_match:
            delimiter = delimiter_match.group()
            parts = valor_raw.split(delimiter)
            if len(parts) == 3:
                padded_parts = []
                for p in parts:
                    digits = regex_clean.sub("", p)
                    if len(digits) <= 2:
                        digits = digits.zfill(2)
                    padded_parts.append(digits)
                clean = ''.join(padded_parts)
            else:
                clean = regex_clean.sub("", valor_raw)
        else:
            clean = regex_clean.sub("", valor_raw)
        if not clean:
            continue

        length = len(clean)
        if length == 2:
            contagem['2_digitos'] += 1
        elif length == 4:
            contagem['4_digitos'] += 1
        elif length > 4:
            contagem['data_completa'] += 1
    
    if not any(contagem.values()):
        raise ValueError(f"Could not detect data_notificacao type in column {column_name}")
    
    tipo_detectado = max(contagem.items(), key=lambda x: x[1])[0]
    
    print(f"  Data notificacao type detected: {tipo_detectado}")
    print(f"    Distribution: 2_digitos={contagem['2_digitos']}, 4_digitos={contagem['4_digitos']}, data_completa={contagem['data_completa']}")
    
    return tipo_detectado

def get_ano_notificacao_sql(tipo_data_notific: str, col_data_notific: str, 
                             col_idade: str) -> str:
    """
    Gera SQL para extrair o ano de notificação com base no tipo detectado.
    
    - '4_digitos': usa direto como ano
    - '2_digitos': expande para 4 dígitos usando a idade como referência
    - 'data_completa': trata como data, extrai o ano
    """
    clean_col = f"regexp_replace(CAST({col_data_notific} AS VARCHAR), '[^0-9]', '', 'g')"
    idade_col = f"CAST({col_idade} AS INTEGER)"
    
    if tipo_data_notific == '4_digitos':
        return f"CAST({clean_col} AS INTEGER)"
    
    elif tipo_data_notific == '2_digitos':
        # Se idade < 100, tenta 2000+yy. Valida se (2000+yy)-idade está entre 1900 e ano atual.
        # Se não faz sentido, usa 1900+yy.
        return f"""
            CASE
                WHEN {idade_col} IS NOT NULL AND {idade_col} < 100
                     AND (2000 + CAST({clean_col} AS INTEGER)) - {idade_col} BETWEEN 1900 AND EXTRACT(YEAR FROM CURRENT_DATE)
                THEN 2000 + CAST({clean_col} AS INTEGER)
                ELSE 1900 + CAST({clean_col} AS INTEGER)
            END
        """
    
    else:
        # data_completa: será tratada pelo detect_date_format normal
        # Este caso é resolvido externamente antes de chamar esta função
        # Retorna placeholder — o chamador deve usar get_date_conversion_sql + extração de ano
        return None

def get_date_conversion_sql(format_detected: DateFormat, column_name: str, is_sinasc: bool = False) -> str:
    """Generate SQL for date conversion based on detected format"""
    
    current_year_2dig = datetime.now().year % 100
    # Normaliza datas com delimitador (ex: "1/1/2026") via zero-padding antes de limpar.
    # Se a data contém separador (/ - .) e 3 partes, faz lpad nas duas primeiras (dia/mês).
    raw_col = f"TRIM(string_split(CAST({column_name} AS VARCHAR), ' ')[1])"
    
    # Detecta o primeiro caractere não-numérico como delimitador
    delim_expr = f"regexp_extract({raw_col}, '([^0-9])', 1)"
    
    # Se tem delimitador e 3 partes: extrai dígitos de cada parte, faz zero-padding
    # em partes com 1 dígito, mantém partes com 2+ dígitos como estão
    clean_col = f"""CASE
        WHEN {raw_col} ~ '[^0-9]'
             AND array_length(string_split({raw_col}, {delim_expr}), 1) = 3
        THEN (CASE WHEN length(regexp_replace(string_split({raw_col}, {delim_expr})[1], '[^0-9]', '', 'g')) <= 2
                   THEN lpad(regexp_replace(string_split({raw_col}, {delim_expr})[1], '[^0-9]', '', 'g'), 2, '0')
                   ELSE regexp_replace(string_split({raw_col}, {delim_expr})[1], '[^0-9]', '', 'g')
              END)
          || (CASE WHEN length(regexp_replace(string_split({raw_col}, {delim_expr})[2], '[^0-9]', '', 'g')) <= 2
                   THEN lpad(regexp_replace(string_split({raw_col}, {delim_expr})[2], '[^0-9]', '', 'g'), 2, '0')
                   ELSE regexp_replace(string_split({raw_col}, {delim_expr})[2], '[^0-9]', '', 'g')
              END)
          || (CASE WHEN length(regexp_replace(string_split({raw_col}, {delim_expr})[3], '[^0-9]', '', 'g')) <= 2
                   THEN lpad(regexp_replace(string_split({raw_col}, {delim_expr})[3], '[^0-9]', '', 'g'), 2, '0')
                   ELSE regexp_replace(string_split({raw_col}, {delim_expr})[3], '[^0-9]', '', 'g')
              END)
        ELSE regexp_replace({raw_col}, '[^0-9]', '', 'g')
    END"""
    
    conversions = {
        DateFormat.DDMMYYYY: f"""
            CASE 
                WHEN length({clean_col}) = 8 THEN {clean_col}
                WHEN length({clean_col}) = 7 THEN '0' || {clean_col}
                WHEN length({clean_col}) = 6 THEN
                    substr({clean_col}, 1, 2) ||
                    substr({clean_col}, 3, 2) ||
                    CASE 
                        WHEN CAST(substr({clean_col}, 5, 2) AS INTEGER) <= {current_year_2dig}
                            THEN '20' || substr({clean_col}, 5, 2)
                        ELSE '19' || substr({clean_col}, 5, 2)
                    END
                ELSE {clean_col}
            END
        """,
       
        DateFormat.DDMMYY: f"""
            CASE 
                WHEN length({clean_col}) = 6 THEN
                    substr({clean_col}, 1, 2) ||
                    substr({clean_col}, 3, 2) ||
                    CASE 
                        WHEN CAST(substr({clean_col}, 5, 2) AS INTEGER) <= {current_year_2dig}
                            THEN '20' || substr({clean_col}, 5, 2)
                        ELSE '19' || substr({clean_col}, 5, 2)
                    END
                WHEN length({clean_col}) = 5 THEN
                    '0' || substr({clean_col}, 1, 1) ||
                    substr({clean_col}, 2, 2) ||
                    CASE 
                        WHEN CAST(substr({clean_col}, 4, 2) AS INTEGER) <= {current_year_2dig}
                            THEN '20' || substr({clean_col}, 4, 2)
                        ELSE '19' || substr({clean_col}, 4, 2)
                    END
                ELSE {clean_col}
            END
        """,

        DateFormat.MMDDYYYY: f"""
            CASE 
                WHEN length({clean_col}) = 8 THEN
                    substr({clean_col}, 3, 2) ||
                    substr({clean_col}, 1, 2) ||
                    substr({clean_col}, 5, 4)
                WHEN length({clean_col}) = 6 THEN
                    substr({clean_col}, 3, 2) ||
                    substr({clean_col}, 1, 2) ||
                    CASE 
                        WHEN CAST(substr({clean_col}, 5, 2) AS INTEGER) <= {current_year_2dig}
                            THEN '20' || substr({clean_col}, 5, 2)
                        ELSE '19' || substr({clean_col}, 5, 2)
                    END
                WHEN length({clean_col}) = 7 THEN '0' || {clean_col}
                ELSE {clean_col}
            END
        """,
        
        DateFormat.MMDDYY: f"""
            CASE 
                WHEN length({clean_col}) = 6 THEN
                    substr({clean_col}, 3, 2) ||
                    substr({clean_col}, 1, 2) ||
                    CASE 
                        WHEN CAST(substr({clean_col}, 5, 2) AS INTEGER) <= {current_year_2dig}
                            THEN '20' || substr({clean_col}, 5, 2)
                        ELSE '19' || substr({clean_col}, 5, 2)
                    END
                WHEN length({clean_col}) = 5 THEN '0' || {clean_col}
                ELSE {clean_col}
            END
        """,
        
        DateFormat.YYYYMMDD: f"""
            CASE 
                WHEN length({clean_col}) = 8 THEN
                    substr({clean_col}, 7, 2) ||
                    substr({clean_col}, 5, 2) ||
                    substr({clean_col}, 1, 4)
                WHEN length({clean_col}) = 6 THEN
                    substr({clean_col}, 5, 2) ||
                    substr({clean_col}, 3, 2) ||
                    CASE 
                        WHEN CAST(substr({clean_col}, 1, 2) AS INTEGER) <= {current_year_2dig}
                            THEN '20' || substr({clean_col}, 1, 2)
                        ELSE '19' || substr({clean_col}, 1, 2)
                    END
                ELSE {clean_col}
            END
        """,
        
        DateFormat.YYMMDD: f"""
            CASE 
                WHEN length({clean_col}) = 6 THEN
                    substr({clean_col}, 5, 2) ||
                    substr({clean_col}, 3, 2) ||
                    CASE 
                        WHEN CAST(substr({clean_col}, 1, 2) AS INTEGER) <= {current_year_2dig}
                            THEN '20' || substr({clean_col}, 1, 2)
                        ELSE '19' || substr({clean_col}, 1, 2)
                    END
                ELSE {clean_col}
            END
        """,
        
        DateFormat.YYYYDDMM: f"""
            CASE 
                WHEN length({clean_col}) = 8 THEN
                    substr({clean_col}, 5, 2) ||
                    substr({clean_col}, 7, 2) ||
                    substr({clean_col}, 1, 4)
                WHEN length({clean_col}) = 6 THEN
                    substr({clean_col}, 3, 2) ||
                    substr({clean_col}, 5, 2) ||
                    CASE 
                        WHEN CAST(substr({clean_col}, 1, 2) AS INTEGER) <= {current_year_2dig}
                            THEN '20' || substr({clean_col}, 1, 2)
                        ELSE '19' || substr({clean_col}, 1, 2)
                    END
                ELSE {clean_col}
            END
        """,
        
        DateFormat.YYDDMM: f"""
            CASE 
                WHEN length({clean_col}) = 6 THEN
                    substr({clean_col}, 3, 2) ||
                    substr({clean_col}, 5, 2) ||
                    CASE 
                        WHEN CAST(substr({clean_col}, 1, 2) AS INTEGER) <= {current_year_2dig}
                            THEN '20' || substr({clean_col}, 1, 2)
                        ELSE '19' || substr({clean_col}, 1, 2)
                    END
                ELSE {clean_col}
            END
        """
    }
    
    conversion_sql = conversions.get(format_detected, clean_col)
    
    # Faixa válida de ano: 1900 até ano_atual (+1 para SINASC)
    current_year = datetime.now().year
    year_margin = 1 if is_sinasc else 0
    max_year = current_year + year_margin
    
    # Após conversão para DDMMYYYY (8 dígitos), corrige ano inválido.
    # O ano está nas posições 5-8 do resultado DDMMYYYY.
    # Se o ano está fora de 1900..max_year, pega os 2 últimos dígitos:
    #   yy <= ano_atual_2dig -> 20xx
    #   yy > ano_atual_2dig  -> 19xx
    fix_year_sql = f"""
        CASE
            WHEN length({conversion_sql}) = 8
                 AND (CAST(substr({conversion_sql}, 5, 4) AS INTEGER) < 1900
                      OR CAST(substr({conversion_sql}, 5, 4) AS INTEGER) > {max_year})
            THEN
                substr({conversion_sql}, 1, 4) ||
                CASE
                    WHEN CAST(substr({conversion_sql}, 7, 2) AS INTEGER) <= {current_year_2dig}
                        THEN '20' || substr({conversion_sql}, 7, 2)
                    ELSE '19' || substr({conversion_sql}, 7, 2)
                END
            ELSE {conversion_sql}
        END
    """
    
    return fix_year_sql


# ========================================================================================
# DATAS DE EVENTO: NOTIFICAÇÃO (PROVA DE VIDA) E ÓBITO (SIM)
# ========================================================================================
# Cada registro recebe duas colunas padronizadas:
#   dtnotific_std -> data em que a pessoa comprovadamente estava viva (bases não-SIM)
#   dtobito_std   -> data do óbito (apenas registros do SIM)
# Valores possíveis nas duas colunas:
#   'DDMMYYYY' -> data completa e real de calendário (comparação por dia)
#   'YYYY'     -> só o ano é válido (dia/mês inválidos, ou base que só tem o ano)
#   NULL       -> sem data utilizável (não dispara gatilho; compatível com qualquer grupo)

def registrar_macros_datas(con: duckdb.DuckDBPyConnection) -> None:
    """
    Registra a macro norm_data_evento(s) no DuckDB.
    Recebe a data já padronizada pelo pipeline ('DDMMYYYY' ou 'YYYY', ano já corrigido)
    e devolve 'DDMMYYYY' se for um dia real, 'YYYY' se só o ano for válido, ou NULL.
    """
    ano_max = datetime.now().year
    con.execute(f"""
        CREATE OR REPLACE TEMP MACRO norm_data_evento(s) AS (
            CASE
                WHEN s IS NULL THEN NULL
                WHEN length(s) = 8
                     AND TRY_CAST(substr(s, 5, 4) AS INTEGER) BETWEEN 1900 AND {ano_max}
                     AND try_strptime(s, '%d%m%Y') IS NOT NULL
                    THEN s
                WHEN length(s) = 8
                     AND TRY_CAST(substr(s, 5, 4) AS INTEGER) BETWEEN 1900 AND {ano_max}
                    THEN substr(s, 5, 4)
                WHEN length(s) = 4
                     AND TRY_CAST(s AS INTEGER) BETWEEN 1900 AND {ano_max}
                    THEN s
                ELSE NULL
            END
        )
    """)

def registrar_macros_cpf(con: duckdb.DuckDBPyConnection) -> None:
    """
    Registra no DuckDB as macros de CPF:
      limpa_cpf(x)  -> 11 dígitos (com zeros à esquerda) ou NULL
                       1) notação científica ('1.401374077e+10') volta a ser número inteiro;
                       2) '.0' ou ',0' no fim ('14013740770.0') é cortado;
                       3) fica só com os dígitos (sai ponto, vírgula, traço, espaço...);
                       4) mais de 11 dígitos ou nenhum dígito -> NULL.
      cpf_dv_ok(s)  -> True se s tem 11 dígitos, não é sequência repetida e os dois
                       dígitos verificadores (módulo 11) conferem.
    """
    con.execute("""
        CREATE OR REPLACE TEMP MACRO _cpf_sem_notacao(t) AS (
            CASE
                WHEN regexp_full_match(t, '[0-9]+([.,][0-9]+)?[eE][+]?[0-9]+')
                    THEN CAST(CAST(round(TRY_CAST(replace(t, ',', '.') AS DOUBLE)) AS BIGINT) AS VARCHAR)
                WHEN regexp_full_match(t, '[0-9]+[.,]0+')
                    THEN regexp_replace(t, '[.,]0+$', '')
                ELSE t
            END
        )
    """)
    con.execute("""
        CREATE OR REPLACE TEMP MACRO _cpf_digitos(x) AS (
            regexp_replace(_cpf_sem_notacao(trim(CAST(x AS VARCHAR))), '[^0-9]', '', 'g')
        )
    """)
    con.execute("""
        CREATE OR REPLACE TEMP MACRO limpa_cpf(x) AS (
            CASE WHEN length(_cpf_digitos(x)) BETWEEN 1 AND 11 THEN lpad(_cpf_digitos(x), 11, '0') END
        )
    """)

    def digito_verificador(n):
        # n = 9 (1º dígito, pesos 10..2) ou 10 (2º dígito, pesos 11..2)
        soma = ' + '.join(f"TRY_CAST(substr(s, {i + 1}, 1) AS INTEGER) * {n + 1 - i}" for i in range(n))
        return f"((({soma}) * 10) % 11) % 10 = TRY_CAST(substr(s, {n + 1}, 1) AS INTEGER)"

    con.execute(f"""
        CREATE OR REPLACE TEMP MACRO cpf_dv_ok(s) AS (
            CASE
                WHEN s IS NULL OR NOT regexp_full_match(s, '[0-9]{{11}}') THEN false
                WHEN s = repeat(substr(s, 1, 1), 11) THEN false
                ELSE COALESCE(({digito_verificador(9)}) AND ({digito_verificador(10)}), false)
            END
        )
    """)


def criar_cpf_match(con: duckdb.DuckDBPyConnection, tabela: str = 'master_dedup') -> None:
    """
    Marca cpf_valido e cria o cpf_match: um código sequencial (cpfm_000001, ...) por CPF
    válido, o mesmo em todas as bases. A numeração segue o menor unique_id de cada CPF,
    não o valor do CPF. CPF ausente ou inválido fica com cpf_match NULL.
    """
    print("\n=== CPF: VALIDAÇÃO E CPF_MATCH ===")
    registrar_macros_cpf(con)
    con.execute(f"ALTER TABLE {tabela} ADD COLUMN IF NOT EXISTS cpf_std VARCHAR")
    con.execute(f"ALTER TABLE {tabela} ADD COLUMN IF NOT EXISTS cpf_valido BOOLEAN")
    con.execute(f"ALTER TABLE {tabela} ADD COLUMN IF NOT EXISTS cpf_match VARCHAR")
    con.execute(f"UPDATE {tabela} SET cpf_valido = cpf_dv_ok(cpf_std)")

    n_cpfs = con.execute(f"SELECT COUNT(DISTINCT cpf_std) FROM {tabela} WHERE cpf_valido").fetchone()[0]
    n_digitos = max(6, len(str(n_cpfs)))
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _cpf_match AS
        SELECT cpf_std,
               'cpfm_' || lpad(CAST(row_number() OVER (ORDER BY menor_uid) AS VARCHAR), {n_digitos}, '0') AS cpf_match
        FROM (SELECT cpf_std, min(unique_id) AS menor_uid FROM {tabela} WHERE cpf_valido GROUP BY cpf_std)
    """)
    con.execute(f"UPDATE {tabela} SET cpf_match = NULL")
    con.execute(f"""
        UPDATE {tabela} AS t SET cpf_match = c.cpf_match
        FROM _cpf_match c
        WHERE t.cpf_valido AND t.cpf_std = c.cpf_std
    """)
    con.execute("DROP TABLE IF EXISTS _cpf_match")

    # Resumo por fonte (registros originais: triplicados do modo idade contam uma vez)
    resumo = con.execute(f"""
        SELECT fonte,
               COUNT(DISTINCT COALESCE(unique_id_original, unique_id)) AS registros,
               COUNT(DISTINCT COALESCE(unique_id_original, unique_id)) FILTER (WHERE cpf_std IS NOT NULL) AS com_cpf,
               COUNT(DISTINCT COALESCE(unique_id_original, unique_id)) FILTER (WHERE cpf_valido) AS validos
        FROM {tabela} GROUP BY fonte
        HAVING COUNT(cpf_std) > 0
        ORDER BY fonte
    """).fetchall()
    if not resumo:
        print("  Nenhuma base com CPF identificado")
        return
    for fonte, n, com_cpf, validos in resumo:
        print(f"  {fonte}: {n:,} registros | com CPF: {com_cpf:,} | válidos: {validos:,} | "
              f"inválidos: {com_cpf - validos:,} | ausentes: {n - com_cpf:,}")
    n_grupos, n_varios, n_entre_bases = con.execute(f"""
        SELECT COUNT(*), COUNT(*) FILTER (WHERE n > 1), COUNT(*) FILTER (WHERE n_fontes > 1)
        FROM (SELECT cpf_match, COUNT(DISTINCT COALESCE(unique_id_original, unique_id)) AS n,
                     COUNT(DISTINCT fonte) AS n_fontes
              FROM {tabela} WHERE cpf_match IS NOT NULL GROUP BY cpf_match)
    """).fetchone()
    print(f"  cpf_match: {n_grupos:,} CPFs válidos | {n_varios:,} com 2+ registros | "
          f"{n_entre_bases:,} presentes em 2+ bases")

def detectar_colunas_candidatas(con: duckdb.DuckDBPyConnection, table_name: str,
                                possible_names: List[str]) -> List[str]:
    """
    Retorna TODAS as colunas da tabela que constam em possible_names,
    na ordem de prioridade da lista (busca sem diferenciar maiúsculas/minúsculas).
    """
    colunas = [row[0] for row in con.execute(f"DESCRIBE {table_name}").fetchall()]
    mapa = {}
    for c in colunas:
        mapa.setdefault(c.lower(), c)

    encontradas = []
    for nome in possible_names:
        real = mapa.get(nome.lower())
        if real is not None:
            esc = escape_column_name(real)
            if esc not in encontradas:
                encontradas.append(esc)
    return encontradas


def sql_data_evento_coluna(con: duckdb.DuckDBPyConnection, table_name: str,
                           coluna: str, is_sinasc: bool = False) -> Optional[str]:
    """
    Gera a expressão SQL que converte UMA coluna de data para 'DDMMYYYY' (data completa)
    ou 'YYYY' (coluna que só tem o ano). A validação final é feita depois por norm_data_evento.
    Reaproveita a detecção de formato e a correção de ano já usadas no pipeline.
    Retorna None se a coluna não tiver valores utilizáveis.
    """
    try:
        tipo = detect_data_notificacao_type(con, table_name, coluna)
    except Exception as e:
        print(f"    {coluna}: sem valores utilizáveis ({str(e)[:60]})")
        return None

    limpo = f"regexp_replace(CAST({coluna} AS VARCHAR), '[^0-9]', '', 'g')"

    if tipo == 'data_completa':
        try:
            fmt = detect_date_format(con, table_name, coluna)
        except Exception as e:
            print(f"    {coluna}: formato de data não identificado ({str(e)[:60]})")
            return None
        print(f"    {coluna}: formato {fmt.value}")
        conv = get_date_conversion_sql(fmt, coluna, is_sinasc=is_sinasc)
        return f"({conv})"

    if tipo == '4_digitos':
        print(f"    {coluna}: apenas ano (4 dígitos)")
        return f"(CASE WHEN length({limpo}) = 4 THEN {limpo} END)"

    # 2 dígitos: expande pelo ano corrente (yy <= ano atual -> 20yy, senão 19yy)
    yy_atual = datetime.now().year % 100
    print(f"    {coluna}: apenas ano (2 dígitos)")
    return (
        f"(CASE WHEN length({limpo}) = 2 THEN "
        f"(CASE WHEN TRY_CAST({limpo} AS INTEGER) <= {yy_atual} THEN '20' ELSE '19' END) || {limpo} "
        f"END)"
    )


def preparar_datas_evento(con: duckdb.DuckDBPyConnection, table_name: str,
                          user_config: UserConfig, file_name: str,
                          is_sinasc_file: bool) -> str:
    """
    Cria uma tabela temporária com (unique_id, dtnotific_std, dtobito_std) para uma base.

    - SIM: lê apenas a data de óbito; dtnotific_std = NULL.
    - SINASC: dtnotific_std vem da DTNASC (mapeamento fixo); dtobito_std = NULL.
    - Demais bases: dtnotific_std a partir de possible_names_data_notificacao.
      A primeira coluna da lista com preenchimento >= minimo_preenchimento_dtnotific
      é a principal; as demais preenchem, na ordem da lista, as linhas em que a
      principal está vazia/inválida. Data completa em qualquer coluna tem prioridade
      sobre "só ano" em outra.

    Funciona sobre a tabela processed_ (Part 2) ou sobre uma view do parquet de
    COMPLETE_WITH_ID (complemento da base padronizada). Retorna o nome da tabela criada.
    """
    registrar_macros_datas(con)

    fonte = get_normalized_source(file_name)
    tabela_saida = "_datas_evento_" + re.sub(r'\W', '_', file_name)
    print(f"  Datas de evento ({fonte}):")

    exprs_notif = []   # [(coluna, expressao_sql)]
    expr_obito = None

    if fonte == 'SIM':
        cols_obito = detectar_colunas_candidatas(con, table_name, user_config.possible_names_data_obito)
        if cols_obito:
            expr_obito = sql_data_evento_coluna(con, table_name, cols_obito[0])
        if expr_obito is None:
            print("    ⚠ Data de óbito não identificada: registros deste SIM não gerarão restrição temporal")
    else:
        if is_sinasc_file:
            candidatas = detectar_colunas_candidatas(con, table_name, user_config.sinasc_vars['dtnasc'])[:1]
        else:
            candidatas = detectar_colunas_candidatas(con, table_name, user_config.possible_names_data_notificacao)
        for col in candidatas:
            expr = sql_data_evento_coluna(con, table_name, col, is_sinasc=is_sinasc_file)
            if expr is not None:
                exprs_notif.append((col, expr))
        if not exprs_notif:
            print("    ℹ Nenhuma data de notificação utilizável: registros desta base ficarão livres")

    # Passo 1: materializa cada coluna convertida (expressões longas calculadas uma única vez)
    sel = ["unique_id"]
    for k, (_, expr) in enumerate(exprs_notif):
        sel.append(f"{expr} AS _bruta_n{k}")
    sel.append(f"{expr_obito} AS _bruta_o" if expr_obito else "CAST(NULL AS VARCHAR) AS _bruta_o")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE {tabela_saida}_bruta AS
        SELECT {', '.join(sel)} FROM {table_name}
    """)

    # Passo 2: valida -> 'DDMMYYYY' (dia real), 'YYYY' (só ano válido) ou NULL
    sel = ["unique_id"]
    sel += [f"norm_data_evento(_bruta_n{k}) AS _n{k}" for k in range(len(exprs_notif))]
    sel.append("norm_data_evento(_bruta_o) AS dtobito_std")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE {tabela_saida}_norm AS
        SELECT {', '.join(sel)} FROM {tabela_saida}_bruta
    """)
    con.execute(f"DROP TABLE IF EXISTS {tabela_saida}_bruta")

    # Passo 3: preenchimento de cada coluna e ordem de uso
    if exprs_notif:
        total = con.execute(f"SELECT COUNT(*) FROM {tabela_saida}_norm").fetchone()[0]
        stats = []   # [(k, coluna, perc_validas)]
        for k, (col, _) in enumerate(exprs_notif):
            validas, completas = con.execute(f"""
                SELECT COUNT(_n{k}), COUNT(*) FILTER (WHERE length(_n{k}) = 8)
                FROM {tabela_saida}_norm
            """).fetchone()
            perc = validas / total if total else 0.0
            perc_comp = completas / total if total else 0.0
            stats.append((k, col, perc))
            print(f"    {col}: {perc*100:.1f}% com data válida ({perc_comp*100:.1f}% com dia completo)")

        limiar = user_config.minimo_preenchimento_dtnotific
        principal = next((s for s in stats if s[2] >= limiar), None)
        if principal is None:
            principal = max(stats, key=lambda s: s[2])
            print(f"    ⚠ Nenhuma coluna atingiu {limiar*100:.0f}% de preenchimento; usando a mais preenchida")
        ordem = [principal] + [s for s in stats if s is not principal]
        print(f"    Ordem de uso: {' > '.join(s[1] for s in ordem)}")

        completas_sql = ", ".join(f"CASE WHEN length(_n{s[0]}) = 8 THEN _n{s[0]} END" for s in ordem)
        parciais_sql = ", ".join(f"_n{s[0]}" for s in ordem)
        expr_final = f"COALESCE({completas_sql}, {parciais_sql})"
    else:
        expr_final = "CAST(NULL AS VARCHAR)"

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE {tabela_saida} AS
        SELECT unique_id,
               CAST({expr_final} AS VARCHAR) AS dtnotific_std,
               CAST(dtobito_std AS VARCHAR) AS dtobito_std
        FROM {tabela_saida}_norm
    """)
    con.execute(f"DROP TABLE IF EXISTS {tabela_saida}_norm")

    n_total, n_notif, n_obito = con.execute(f"""
        SELECT COUNT(*), COUNT(dtnotific_std), COUNT(dtobito_std) FROM {tabela_saida}
    """).fetchone()
    print(f"    Resultado: {n_total:,} registros | com dtnotific: {n_notif:,} | com dtobito: {n_obito:,}")

    return tabela_saida


def complementar_datas_base_padronizada(user_config: UserConfig, con: duckdb.DuckDBPyConnection) -> None:
    """
    Acrescenta dtnotific_std e dtobito_std a uma base_padronizada_pre_dedup.parquet que já
    existe e ainda não tem essas colunas, lendo as datas dos parquets de COMPLETE_WITH_ID
    (que guardam os unique_id). Não refaz Part 1/2 nem o Splink; a auditoria continua válida.
    Grava num arquivo temporário, confere a contagem e só então substitui o original.
    """
    results_folder = Path(user_config.results_folder)
    base_path = results_folder / "base_padronizada_pre_dedup.parquet"
    if not base_path.exists():
        return

    colunas_base = [row[0] for row in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{base_path}')"
    ).fetchall()]
    if 'dtnotific_std' in colunas_base and 'dtobito_std' in colunas_base:
        print("  Base padronizada já contém dtnotific_std e dtobito_std.")
        return

    print("="*60)
    print("COMPLEMENTANDO BASE PADRONIZADA COM DATAS DE EVENTO")
    print("="*60)

    complete_folder = Path(user_config.complete_files_folder)
    arquivos = sorted(complete_folder.glob("*.parquet"))
    if not arquivos:
        raise RuntimeError(f"Nenhum parquet em {complete_folder} para complementar as datas.")

    sinasc_detectado, sinasc_file = detect_sinasc_in_files([a.stem for a in arquivos])
    validate_sinasc_config(user_config, sinasc_detectado, sinasc_file)

    tabelas = []
    for arq in arquivos:
        file_name = arq.stem
        view = "_complemento_" + re.sub(r'\W', '_', file_name)
        con.execute(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM read_parquet('{arq}')")
        is_sinasc_file = sinasc_detectado and 'SINASC' in file_name.upper()
        print(f"\n  {file_name}")
        tabelas.append(preparar_datas_evento(con, view, user_config, file_name, is_sinasc_file))
        con.execute(f"DROP VIEW IF EXISTS {view}")

    uniao = " UNION ALL ".join(
        f"SELECT unique_id, dtnotific_std, dtobito_std FROM {t}" for t in tabelas
    )
    con.execute(f"CREATE OR REPLACE TEMP TABLE _datas_evento_todas AS {uniao}")
    for t in tabelas:
        con.execute(f"DROP TABLE IF EXISTS {t}")

    # Se alguma das duas colunas já existia (execução anterior parcial), substitui
    excluir = [c for c in ('dtnotific_std', 'dtobito_std') if c in colunas_base]
    sel_base = f"b.* EXCLUDE ({', '.join(excluir)})" if excluir else "b.*"

    tmp_path = results_folder / "base_padronizada_pre_dedup.tmp.parquet"
    # Triplicados do modo idade (_tm1/_t0/_tp1) recebem as datas do registro original
    con.execute(f"""
        COPY (
            SELECT {sel_base}, d.dtnotific_std, d.dtobito_std
            FROM read_parquet('{base_path}') b
            LEFT JOIN _datas_evento_todas d
              ON d.unique_id = COALESCE(b.unique_id_original, b.unique_id)
        ) TO '{tmp_path}' (FORMAT PARQUET)
    """)
    con.execute("DROP TABLE IF EXISTS _datas_evento_todas")

    n_original = con.execute(f"SELECT COUNT(*) FROM read_parquet('{base_path}')").fetchone()[0]
    n_novo = con.execute(f"SELECT COUNT(*) FROM read_parquet('{tmp_path}')").fetchone()[0]
    if n_original != n_novo:
        Path(tmp_path).unlink(missing_ok=True)
        raise RuntimeError(
            f"Contagem divergente ao complementar datas ({n_original:,} vs {n_novo:,}). "
            f"Base original preservada."
        )

    os.replace(tmp_path, base_path)

    resumo = con.execute(f"""
        SELECT fonte, COUNT(*) AS n, COUNT(dtnotific_std) AS n_notif, COUNT(dtobito_std) AS n_obito
        FROM read_parquet('{base_path}')
        GROUP BY fonte ORDER BY fonte
    """).fetchall()
    print(f"\n  ✓ Base padronizada complementada: {n_novo:,} registros")
    for fonte, n, n_notif, n_obito in resumo:
        print(f"    {fonte}: {n:,} registros | dtnotific: {n_notif:,} | dtobito: {n_obito:,}")
    print("="*60 + "\n")

# ========================================================================================
# NAME CLEANING FUNCTIONS
# ========================================================================================

# SQL functions for cleaning and validating name fields (individual name,
# mother's name, father's name). Applies data quality rules defined in UserConfig to
# identify and mark invalid entries.
#
# NAME STANDARDIZATION PROCESS:
# 1. TRIM whitespace from beginning and end
# 2. NORMALIZE text (remove accents using NFD decomposition)
# 3. CONVERT to lowercase
# 4. REMOVE all non-alphabetic characters (keep only letters and spaces)
# 5. COLLAPSE multiple consecutive spaces into single space
# 6. VALIDATE against configured rules (minimum length, invalid terms, regex patterns)
# 7. SET TO NULL if validation fails, otherwise keep cleaned name
#
# These functions generate SQL CASE statements that are executed within DuckDB for
# performance (avoiding row-by-row Python processing). Invalid names are set to NULL,
# which excludes them from comparison during deduplication.

def apply_nome_cleaning(column_value: str, user_config: UserConfig) -> str:
    """Apply name cleaning rules in SQL"""
    if not user_config.aplicar_limpeza_nomes:
        return column_value
    
    termos_exatos_escaped = [t.replace("'", "''") for t in user_config.termos_invalidos_exatos]
    termos_exatos_sql = "', '".join(termos_exatos_escaped)
    
    termos_regex_pattern = '|'.join([f'\\b{termo}\\b' for termo in user_config.termos_invalidos_regex])
    
    cleaning_sql = f"""
        CASE 
            WHEN {column_value} IN ('{termos_exatos_sql}') THEN NULL
            WHEN regexp_matches({column_value}, '{termos_regex_pattern}') THEN NULL
            WHEN length({column_value}) <= {user_config.tamanho_minimo_nome} THEN NULL
            WHEN regexp_matches({column_value}, '^([a-z])\\\\1+$') THEN NULL
            ELSE {column_value}
        END
    """
    
    return cleaning_sql

# ========================================================================================
# STANDARD SEX FOR BLOCKING
# ========================================================================================

# Standardizes sex/gender values using FREQUENCY-BASED INFERENCE from first names.
# This sophisticated approach handles missing/invalid sex data by analyzing name patterns
# across the entire dataset.
#
# SEX STANDARDIZATION PROCESS (2 stages):
#
# STAGE 1 - BASIC SEX STANDARDIZATION (done earlier in pipeline):
#    Converts various representations to standard codes:
#    - 'M': Masculino, MASC, M, Male, 1
#    - 'F': Feminino, FEM, F, Female, 2  
#    - 'I': Ignorado, Ignorada, I (invalid/unknown)
#    - NULL: missing or unrecognized values
#    Result stored in: sexo_std column
#
# STAGE 2 - FREQUENCY-BASED SEX INFERENCE (this function):
#    For each record:
#    1. EXTRACT first name from full name 
#    2. ANALYZE first name frequency across ALL dataset
#       - Groups all records by primeiro_nome_std
#       - Counts how many times each first name appears as 'M' vs 'F' 
#    3. ASSIGN most frequent sex to that first name
#       - If COUNT(M) >= COUNT(F): assign 'M' to all records with that first name
#       - If COUNT(F) > COUNT(M): assign 'F' to all records with that first name
#    4. FALLBACK to original sex if:
#       - First name appears only once in dataset (no frequency pattern)
#       - First name is NULL
#       Result stored in: sexo_blocking column
#
# WHY THIS APPROACH?
# - Handles missing sex data intelligently (infers from name patterns)
# - Corrects obvious data entry errors (e.g., "MARIA" marked as M)
# - Works well for Brazilian names with strong gender associations
# - Leverages the collective information in the dataset
# - Maintains consistency: all people with same first name get same sex for blocking
#
# PERFORMED IN SQL within DuckDB for performance (not row-by-row Python)

def apply_standard_sex(con, tabela_origem='df_concat'):
    """
    Cria sexo_blocking para padronizar sexo baseado no nome mais frequente
    """
    print("\n=== CRIANDO SEXO PADRONIZADO PARA BLOCKING ===")
    
    # Criar a coluna
    con.execute(f"""
        ALTER TABLE {tabela_origem} ADD COLUMN IF NOT EXISTS sexo_blocking VARCHAR
    """)
    
    # Atualizar com sexo padronizado (PARALELO: GROUP BY + JOIN, O(N) — substitui a subconsulta correlacionada O(N²))
    # 1. Maioria de sexo por primeiro nome (basta 1 registro com sexo valido; empate -> M)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _sexo_freq AS
        SELECT primeiro_nome_std,
               CASE WHEN SUM(CASE WHEN sexo_std = 'M' THEN 1 ELSE 0 END) >=
                         SUM(CASE WHEN sexo_std = 'F' THEN 1 ELSE 0 END) THEN 'M' ELSE 'F' END AS _sexo_maj
        FROM {tabela_origem}
        WHERE sexo_std IS NOT NULL AND sexo_std != ''
        GROUP BY primeiro_nome_std
    """)
    # 2. Fallback: quem tem sexo fica com o proprio; sem informacao vai para o padrao do empate (M)
    con.execute(f"""
        UPDATE {tabela_origem}
        SET sexo_blocking = CASE WHEN sexo_std IN ('M', 'F') THEN sexo_std ELSE 'M' END
    """)
    # 3. Sobrescreve com a maioria onde o nome tem maioria definida (JOIN, nao subconsulta por linha)
    con.execute(f"""
        UPDATE {tabela_origem} AS t
        SET sexo_blocking = sf._sexo_maj
        FROM _sexo_freq sf
        WHERE sf.primeiro_nome_std = t.primeiro_nome_std
    """)
    con.execute("DROP TABLE IF EXISTS _sexo_freq")

# ========================================================================================
# PART 1: FILE READING AND ID CREATION
# ========================================================================================

# First major pipeline stage: Discovers, profiles, and ingests all source files into DuckDB.
# Creates unique global identifiers and preserves complete original data for final output.
#
# MAIN RESPONSIBILITIES:
# 1. FILE DISCOVERY: Scan data folder for supported formats (CSV, DBF, DBC, Parquet, Excel, etc.)
# 2. FORMAT DETECTION: Identify file type from extension
# 3. ENCODING: Bytes read intact; UTF-8 validated per value; non-UTF-8 values decoded with the
#    single-byte encoding (cp1252/cp850/cp860) chosen from a spread sample (see FILE READING)
# 4. DELIMITER DETECTION: For CSV files, detect separator (; , tab |)
# 5. FILE CONVERSION: Each base (each Excel sheet) becomes a UTF-8 text parquet, in batches
# 6. DATA INGESTION: Parquet loaded into DuckDB; moved to COMPLETE_WITH_ID only after detection succeeds
# 7. COLUMN DETECTION: Map source columns to standardized variable names (nome, data_nascimento, sexo, etc.)
# 8. UNIQUE ID GENERATION: Assign sequential unique_id to every record across all files
# 9. SOURCE TRACKING: Add 'fonte' column with original filename for provenance
# 10. COMPLETE FILE EXPORT: Save files with unique_id to COMPLETE_WITH_ID folder for later joining

def part1_read_files(user_config: UserConfig, con: duckdb.DuckDBPyConnection) -> Dict:
    """PART 1: Read all files and create unique IDs"""

    data_path = Path(user_config.data_folder)
    entradas = listar_entradas(user_config)

    if not entradas:
        raise ValueError(f"No supported files found in {data_path}")

    print(f"Found {len(entradas)} bases ({len(set(e['caminho'] for e in entradas))} files)")

    # Detectar SINASC nos arquivos
    file_names_list = [e['nome_base'] for e in entradas]
    sinasc_detectado, sinasc_file = detect_sinasc_in_files(file_names_list)
    validate_sinasc_config(user_config, sinasc_detectado, sinasc_file)

    # Garantir a tabela de metadata e semear file_metadata com bases ja processadas.
    # Permite retomada: bases cujo parquet ja existe nao serao reprocessadas, e seu
    # metadata (date_format, tem_idade, flags SINASC) e recuperado daqui sem abrir a base.
    con.execute("CREATE TABLE IF NOT EXISTS processing_metadata (metadata VARCHAR)")

    file_metadata = {}
    _metadata_existente = con.execute("SELECT metadata FROM processing_metadata").fetchone()
    if _metadata_existente and _metadata_existente[0]:
        _metadata_salvo = json.loads(_metadata_existente[0])
        for _nome_base, _meta in _metadata_salvo.items():
            file_metadata[_nome_base] = {
                'table_name': _meta['table_name'],
                'record_count': _meta['record_count'],
                'mapping': None,
                'date_format': DateFormat(_meta['date_format']) if _meta.get('date_format') else None,
                'output_path': _meta['output_path'],
                'tem_idade_sem_data_nasc': _meta.get('tem_idade_sem_data_nasc', False),
                'is_sinasc_mae': _meta.get('is_sinasc_mae', False),
                'is_sinasc_filho': _meta.get('is_sinasc_filho', False),
            }
        print(f"  Metadata existente carregado: {len(file_metadata)} base(s) ja processada(s)")

    def salvar_metadata():
        metadata_json = json.dumps({
            k: {
                'table_name': v['table_name'],
                'record_count': v['record_count'],
                'date_format': v['date_format'].value if v['date_format'] else None,
                'output_path': v['output_path'],
                'tem_idade_sem_data_nasc': v.get('tem_idade_sem_data_nasc', False),
                'is_sinasc_mae': v.get('is_sinasc_mae', False),
                'is_sinasc_filho': v.get('is_sinasc_filho', False)
            } for k, v in file_metadata.items()
        })
        con.execute("DELETE FROM processing_metadata")
        con.execute("INSERT INTO processing_metadata VALUES (?)", [metadata_json])

    complete_folder = Path(user_config.complete_files_folder)
    pasta_staging = complete_folder / "_em_processamento"
    failed_files = []
    avisos_gerais = []

    for entrada in entradas:
        file_name = entrada['nome_base']
        rotulo = entrada['caminho'].name + (f" [aba: {entrada['aba']}]" if entrada.get('aba') else "")

        _parquet_ja_salvo = complete_folder / f"{file_name}.parquet"
        if _parquet_ja_salvo.exists() and file_name in file_metadata:
            print(f"\n{'='*60}")
            print(f"Skipping (ja processada): {rotulo}")
            print(f"{'='*60}")
            continue

        print(f"\n{'='*60}")
        print(f"Processing: {rotulo}")
        print(f"{'='*60}")

        processed_table = nome_tabela_segura('processed_', file_name)
        staging_path = pasta_staging / f"{file_name}.parquet"
        complete_output_path = complete_folder / f"{file_name}.parquet"
        t_inicio = time.time()

        try:
            if entrada.get('erro'):
                raise FalhaLeitura(entrada['erro'])

            print(f"  Format: {entrada['formato']}")
            resultado = converter_para_parquet(entrada, staging_path, user_config)
            record_count = resultado['registros']
            for linha in resultado['log']:
                print(f"  {linha}")
            for aviso in resultado['avisos']:
                print(f"  ⚠ {aviso}")
                avisos_gerais.append((rotulo, aviso))
            print(f"  Loaded {record_count:,} records in {time.time() - t_inicio:.1f}s")

            con.execute(f"""
                CREATE OR REPLACE TABLE {processed_table} AS
                SELECT * FROM read_parquet('{_sql_literal(staging_path.as_posix())}')
            """)

            columns = con.execute(f"DESCRIBE {processed_table}").fetchall()
            column_names = [col[0] for col in columns if col[0] != 'unique_id']
            print(f"  Columns found ({len(column_names)}): {', '.join(column_names[:5])}{'...' if len(column_names) > 5 else ''}")

            print(f"  Detecting variables...")
            is_sinasc_file = sinasc_detectado and 'SINASC' in file_name.upper()

            if is_sinasc_file:
                mapping = detect_sinasc_variables(
                    con, processed_table, user_config, file_name,
                    is_mae=user_config.sinasc_mae
                )
            else:
                mapping = detect_variables(con, processed_table, user_config, file_name)

            # Guardar flag SINASC no metadata
            is_sinasc_mae = is_sinasc_file and user_config.sinasc_mae
            is_sinasc_filho = is_sinasc_file and user_config.sinasc_filho

            if not mapping.tem_idade_sem_data_nasc:
                print(f"  Detecting date format...")
                date_format = detect_date_format(con, processed_table, mapping.data_nascimento)
                print(f"  Date format detected: {date_format.value}")
            else:
                date_format = None
                print(f"  ℹ Skipping date format detection (base uses idade + data_notificacao)")

            # Só agora a base entra em COMPLETE_WITH_ID (bases que falharam não entram)
            os.replace(staging_path, complete_output_path)
            print(f"  ✓ SUCCESS: Saved {complete_output_path.name}")

            file_metadata[file_name] = {
                'table_name': processed_table,
                'record_count': record_count,
                'mapping': mapping,
                'date_format': date_format,
                'output_path': str(complete_output_path),
                'tem_idade_sem_data_nasc': mapping.tem_idade_sem_data_nasc,
                'is_sinasc_mae': is_sinasc_mae,
                'is_sinasc_filho': is_sinasc_filho
            }
            salvar_metadata()

        except Exception as e:
            error_msg = str(e) if isinstance(e, FalhaLeitura) else f"{type(e).__name__}: {e}"
            print(f"  ✗ FAILED: {error_msg}")
            failed_files.append({
                'file': rotulo,
                'error': error_msg
            })
            try:
                con.execute(f"DROP TABLE IF EXISTS {processed_table}")
            except Exception:
                pass
            staging_path.unlink(missing_ok=True)
            continue

    try:
        pasta_staging.rmdir()
    except OSError:
        pass

    print(f"\n{'='*60}")
    print(f"PART 1 SUMMARY")
    print(f"{'='*60}")
    print(f"Bases found: {len(entradas)}")
    print(f"Bases processed successfully: {len(file_metadata)}")
    print(f"Bases failed: {len(failed_files)}")

    if file_metadata:
        total_records = sum(v['record_count'] for v in file_metadata.values())
        print(f"\nSuccessfully processed bases:")
        for fname, meta in file_metadata.items():
            print(f"  ✓ {fname}: {meta['record_count']:,} records")
        print(f"\nTotal records loaded: {total_records:,}")

    if avisos_gerais:
        print(f"\nWarnings:")
        for rotulo, aviso in avisos_gerais:
            print(f"  ⚠ {rotulo}: {aviso}")

    if failed_files:
        print(f"\nFailed bases:")
        for fail in failed_files:
            print(f"  ✗ {fail['file']}")
            print(f"    Error: {fail['error']}")

    if not file_metadata:
        raise RuntimeError("No files were successfully processed. Check the errors above.")

    salvar_metadata()

    print(f"\n✓ Part 1 complete!")

    return file_metadata

# ========================================================================================
# PART 2: STANDARDIZATION
# ========================================================================================

# Second major pipeline stage: Cleans, validates, and standardizes all data for deduplication.
# Transforms raw heterogeneous data into consistent, comparable format required by Splink.
#
# MAIN RESPONSIBILITIES:
# 1. CREATE STANDARDIZED TABLE: Build master_dedup table with only mapped/standardized columns
# 2. EXTRACT FIRST NAMES: Split full names to get primeiro_nome for frequency analysis
# 3. CLEAN NAMES: Apply validation rules to identify invalid entries (IGNORADO, XX, AAAA, etc.)
# 4. STANDARDIZE SEX: Use frequency-based inference to assign sex based on first name patterns
# 5. DETECT DATE FORMATS: Analyze date columns to identify format (DD/MM/YYYY, YYYY-MM-DD, etc.)
# 6. CONVERT DATES: Transform all dates to standardized DDMMYYYY format
# 7. VALIDATE DATA: Mark invalid names as NULL, handle missing values
# 8. CREATE BLOCKING COLUMNS: Prepare ano_nascimento_std, sexo_blocking for blocking strategy
# 9. MEMORY CLEANUP: Free memory by dropping intermediate tables

# KEY FEATURES:
# - All processing done in SQL (DuckDB) for performance - NOT row-by-row Python
# - Preserves original data in COMPLETE_WITH_ID files for final output
# - Invalid data marked as NULL rather than discarded (maintains record count)
# - Frequency-based sex inference leverages collective dataset patterns
# - Date format detection handles multiple Brazilian conventions automatically
# - Memory-efficient: drops intermediate tables after use

def part2_standardize_data(user_config: UserConfig, con: duckdb.DuckDBPyConnection) -> None:
    """PART 2: Standardize data from processed files"""
    
    con.create_function("normalize_text", normalize_text)
    registrar_macros_cpf(con)
    
    metadata_result = con.execute("SELECT metadata FROM processing_metadata").fetchone()
    if not metadata_result:
        raise RuntimeError("No metadata found. Run Part 1 first.")
    
    metadata_dict = json.loads(metadata_result[0])
    
    print("Creating master deduplication table")
    # Registro de bases ja consolidadas no master_dedup (retomada da Part 2).
    # NAO dropamos o master_dedup: bases ja inseridas sao puladas; so as que faltam entram.
    con.execute("CREATE TABLE IF NOT EXISTS master_dedup_bases (file_name VARCHAR)")
    _bases_ja_consolidadas = {
        row[0] for row in con.execute("SELECT file_name FROM master_dedup_bases").fetchall()
    }
    if _bases_ja_consolidadas:
        print(f"  Retomada: {len(_bases_ja_consolidadas)} base(s) ja consolidada(s) no master_dedup")
    
    for file_name, meta in metadata_dict.items():
        if file_name in _bases_ja_consolidadas:
            print(f"Skipping (ja consolidada): {file_name}")
            continue
        print(f"Standardizing: {file_name}")

        table_name = meta['table_name']

        tem_idade = meta.get('tem_idade_sem_data_nasc', False)
        is_sinasc_mae = meta.get('is_sinasc_mae', False)
        is_sinasc_filho = meta.get('is_sinasc_filho', False)

        if is_sinasc_mae:
            print(f"  ℹ SINASC MAE mode: NOMEMAE→nome_std, DTNASCMAE→data_nasc, sexo=F forced")
        elif is_sinasc_filho:
            print(f"  ℹ SINASC FILHO mode: NOMEMAE→nome_std, DTNASC→data_nasc, NOMEPAI→support")

        is_sinasc_file = is_sinasc_mae or is_sinasc_filho
        if is_sinasc_file:
            temp_mapping = detect_sinasc_variables(
                con, table_name, user_config, file_name,
                is_mae=is_sinasc_mae
            )
        else:
            temp_mapping = detect_variables(con, table_name, user_config, file_name)

        # Datas de evento (notificação / óbito) para a desambiguação temporal
        # e, no modo idade, como referência para o ano de nascimento
        tabela_datas = preparar_datas_evento(con, table_name, user_config, file_name, is_sinasc_file)

        if not tem_idade:
            date_format = DateFormat(meta['date_format'])
            date_sql = get_date_conversion_sql(date_format, temp_mapping.data_nascimento, is_sinasc=is_sinasc_file)
        else:
            date_format = None
            date_sql = None
            # Ano de referência do modo idade = ano da data de notificação consolidada
            # (linha a linha, na ordem de prioridade da lista; 'DDMMYYYY' ou 'YYYY').
            ano_notific_sql = "TRY_CAST(right(de.dtnotific_std, 4) AS INTEGER)"

        nome_normalized = f"normalize_text(CAST({temp_mapping.nome} AS VARCHAR))"
        nome_mae_normalized = f"normalize_text(CAST({temp_mapping.nome_mae} AS VARCHAR))" if temp_mapping.nome_mae else 'CAST(NULL AS VARCHAR)'
        nome_pai_normalized = f"normalize_text(CAST({temp_mapping.nome_pai} AS VARCHAR))" if temp_mapping.nome_pai else 'CAST(NULL AS VARCHAR)'
        
        nome_cleaned = apply_nome_cleaning(nome_normalized, user_config)
        nome_mae_cleaned = apply_nome_cleaning(nome_mae_normalized, user_config) if temp_mapping.nome_mae else 'CAST(NULL AS VARCHAR)'
        nome_pai_cleaned = apply_nome_cleaning(nome_pai_normalized, user_config) if temp_mapping.nome_pai else 'CAST(NULL AS VARCHAR)'
        
        if not tem_idade:
            # ===== FLUXO NORMAL: base com data de nascimento =====
            standardization_sql = f"""
                SELECT 
                    unique_id,
                    CAST(NULL AS VARCHAR) AS unique_id_original,
                    '{get_normalized_source(file_name)}' AS fonte,
                    ({nome_cleaned}) AS nome_std,
                    ({nome_mae_cleaned}) AS nome_mae_std,
                    ({nome_pai_cleaned}) AS nome_pai_std,
                    ({date_sql}) AS data_nascimento_std,
                    CASE 
                        WHEN length(substr(({date_sql}), 5, 4)) = 4 
                        THEN CAST(substr(({date_sql}), 5, 4) AS INTEGER)
                        ELSE NULL
                    END AS ano_nascimento,
                    {f"regexp_replace(CAST({temp_mapping.codigo_municipio} AS VARCHAR), '[^0-9]', '', 'g')" if temp_mapping.codigo_municipio else "CAST(NULL AS VARCHAR)"} AS codigo_municipio_std,
                    {f"CAST('F' AS VARCHAR)" if is_sinasc_mae else f'''CASE 
                        WHEN lower(CAST({temp_mapping.sexo} AS VARCHAR)) IN ('m', 'masculino', 'homem', '1') THEN 'M'
                        WHEN lower(CAST({temp_mapping.sexo} AS VARCHAR)) IN ('f', 'feminino', 'mulher', '2') THEN 'F'
                        ELSE ''
                    END''' if temp_mapping.sexo else "CAST('' AS VARCHAR)"} AS sexo_std,
                    0 AS origem_idade,
                    NULL AS ano_exato_idade,
                    de.dtnotific_std AS dtnotific_std,
                    de.dtobito_std AS dtobito_std,
                    {f"limpa_cpf({temp_mapping.cpf})" if temp_mapping.cpf else "CAST(NULL AS VARCHAR)"} AS cpf_std
                FROM {table_name}
                LEFT JOIN {tabela_datas} AS de USING (unique_id)
            """
        else:
            # ===== FLUXO IDADE: base sem data de nascimento =====
            idade_col = f"CAST({temp_mapping.idade} AS INTEGER)"            
            standardization_sql = f"""
                SELECT 
                    CASE 
                        WHEN ano_offset.val = -1 THEN unique_id || '_tm1'
                        WHEN ano_offset.val = 0 THEN unique_id || '_t0'
                        WHEN ano_offset.val = 1 THEN unique_id || '_tp1'
                    END AS unique_id,
                    unique_id AS unique_id_original,
                    '{get_normalized_source(file_name)}' AS fonte,
                    ({nome_cleaned}) AS nome_std,
                    ({nome_mae_cleaned}) AS nome_mae_std,
                    ({nome_pai_cleaned}) AS nome_pai_std,
                    CAST(NULL AS VARCHAR) AS data_nascimento_std,
                    ({ano_notific_sql}) - {idade_col} + ano_offset.val AS ano_nascimento,
                    {f"regexp_replace(CAST({temp_mapping.codigo_municipio} AS VARCHAR), '[^0-9]', '', 'g')" if temp_mapping.codigo_municipio else "CAST(NULL AS VARCHAR)"} AS codigo_municipio_std,
                    {f'''CASE 
                        WHEN lower(CAST({temp_mapping.sexo} AS VARCHAR)) IN ('m', 'masculino', 'homem', '0') THEN 'M'
                        WHEN lower(CAST({temp_mapping.sexo} AS VARCHAR)) IN ('f', 'feminino', 'mulher', '1') THEN 'F'
                        ELSE ''
                    END''' if temp_mapping.sexo else "CAST('' AS VARCHAR)"} AS sexo_std,
                    1 AS origem_idade,
                    ({ano_notific_sql}) - {idade_col} AS ano_exato_idade,
                    de.dtnotific_std AS dtnotific_std,
                    de.dtobito_std AS dtobito_std
                FROM {table_name}
                LEFT JOIN {tabela_datas} AS de USING (unique_id)
                CROSS JOIN (SELECT -1 AS val UNION ALL SELECT 0 UNION ALL SELECT 1) AS ano_offset
                WHERE {idade_col} IS NOT NULL
                AND ({ano_notific_sql}) IS NOT NULL
            """
            
            # Log de registros descartados por falta de informação
            total_base = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
            total_com_info = con.execute(f"""
                SELECT COUNT(*) FROM {table_name}
                LEFT JOIN {tabela_datas} AS de USING (unique_id)
                WHERE CAST({temp_mapping.idade} AS INTEGER) IS NOT NULL
                AND ({ano_notific_sql}) IS NOT NULL
            """).fetchone()[0]
            descartados = total_base - total_com_info
            if descartados > 0:
                print(f"  ⚠ {file_name}: {descartados:,} records discarded (missing idade or data_notificacao)")
                print(f"    Records with valid info: {total_com_info:,} (will be triplicated to {total_com_info * 3:,})")
        
        con.execute("BEGIN TRANSACTION")
        try:
            if con.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'master_dedup'").fetchone()[0] == 0:
                con.execute(f"CREATE OR REPLACE TABLE master_dedup AS {standardization_sql}")
            else:
                # master_dedup de execução anterior pode não ter as colunas novas
                con.execute("ALTER TABLE master_dedup ADD COLUMN IF NOT EXISTS dtnotific_std VARCHAR")
                con.execute("ALTER TABLE master_dedup ADD COLUMN IF NOT EXISTS dtobito_std VARCHAR")
                con.execute("ALTER TABLE master_dedup ADD COLUMN IF NOT EXISTS cpf_std VARCHAR")
                # BY NAME: casa as colunas pelo nome, não pela posição
                con.execute(f"INSERT INTO master_dedup BY NAME {standardization_sql}")
            con.execute("INSERT INTO master_dedup_bases VALUES (?)", [file_name])
            con.execute("COMMIT")
            _bases_ja_consolidadas.add(file_name)
        except Exception:
            con.execute("ROLLBACK")
            raise
        con.execute(f"DROP TABLE IF EXISTS {tabela_datas}")
    
    # Garantir que coluna unique_id_original existe
    try:
        con.execute("ALTER TABLE master_dedup ADD COLUMN IF NOT EXISTS unique_id_original VARCHAR")
    except:
        pass

    # Garantir que colunas origem_idade e ano_exato_idade existem
    try:
        con.execute("ALTER TABLE master_dedup ADD COLUMN IF NOT EXISTS origem_idade INTEGER DEFAULT 0")
    except:
        pass
    try:
        con.execute("ALTER TABLE master_dedup ADD COLUMN IF NOT EXISTS ano_exato_idade INTEGER")
    except:
        pass

    #Criar colunas de primeiro nome
    print("Adding first name columns...")
    con.execute("ALTER TABLE master_dedup ADD COLUMN IF NOT EXISTS primeiro_nome_std VARCHAR")
    con.execute("ALTER TABLE master_dedup ADD COLUMN IF NOT EXISTS primeiro_nome_mae_std VARCHAR")
    con.execute("ALTER TABLE master_dedup ADD COLUMN IF NOT EXISTS primeiro_nome_pai_std VARCHAR")
    
    con.execute("""
        UPDATE master_dedup SET
            primeiro_nome_std = CASE 
                WHEN nome_std IS NOT NULL THEN split_part(nome_std, ' ', 1)
                ELSE NULL
            END,
            primeiro_nome_mae_std = CASE 
                WHEN nome_mae_std IS NOT NULL THEN split_part(nome_mae_std, ' ', 1)
                ELSE NULL
            END,
            primeiro_nome_pai_std = CASE 
                WHEN nome_pai_std IS NOT NULL THEN split_part(nome_pai_std, ' ', 1)
                ELSE NULL
            END
    """)    

    apply_standard_sex(con, 'master_dedup')

    # CPF: validação e cpf_match (código sequencial por CPF válido, igual em todas as bases)
    criar_cpf_match(con, 'master_dedup')

    # === FORÇAR TIPO VARCHAR PARA COLUNAS DE TEXTO (evita inferência errada do DuckDB) ===
    print("  Forcing VARCHAR type for text columns...")
    colunas_texto = ['nome_std', 'nome_mae_std', 'nome_pai_std', 
                    'primeiro_nome_std', 'primeiro_nome_mae_std', 'primeiro_nome_pai_std',
                    'sexo_std', 'sexo_blocking', 'codigo_municipio_std', 'fonte', 'unique_id',
                    'dtnotific_std', 'dtobito_std', 'cpf_std', 'cpf_match']

    for col in colunas_texto:
        try:
            con.execute(f"ALTER TABLE master_dedup ALTER COLUMN {col} SET DATA TYPE VARCHAR")
        except:
            pass  # Coluna pode não existir ou já ser VARCHAR

    # Detectar se alguma base tem idade sem data de nascimento
    tem_base_sem_data_nascimento = con.execute("""
        SELECT COUNT(*) FROM master_dedup WHERE origem_idade = 1
    """).fetchone()[0] > 0

    if tem_base_sem_data_nascimento:
        total_triplicados = con.execute("SELECT COUNT(*) FROM master_dedup WHERE origem_idade = 1").fetchone()[0]
        total_ids_unicos_triplicados = con.execute("SELECT COUNT(DISTINCT unique_id) FROM master_dedup WHERE origem_idade = 1").fetchone()[0]
        print(f"\n  ℹ IDADE MODE DETECTED:")
        print(f"    Records with origem_idade=1: {total_triplicados:,} (from {total_ids_unicos_triplicados:,} unique individuals)")
        print(f"    Splink will use nome_std only (no data_nascimento comparison)")

    total_records = con.execute("SELECT COUNT(*) FROM master_dedup").fetchone()[0]
    standardized_path = Path(user_config.results_folder) / "base_padronizada_pre_dedup.parquet"
    con.execute(f"COPY master_dedup TO '{standardized_path}' (FORMAT PARQUET)")
    
    print(f"Part 2 complete: {total_records:,} standardized records")
    print(f"Saved: {standardized_path}")
    
    # Memory cleanup before deduplication
    tables_to_drop = con.execute("SHOW TABLES").fetchall()
    for table in tables_to_drop:
        table_name = table[0]
        if table_name.startswith('processed_') or table_name.startswith('temp_'):
            print(f"  Dropping table: {table_name}")
            con.execute(f"DROP TABLE IF EXISTS {table_name}")
    
    gc.collect()
    
    available_gb = get_available_memory_gb()
    print(f"  Available memory after cleanup: {available_gb:.2f} GB")
    print("="*60 + "\n")

# ========================================================================================
# PART 3: DEDUPLICATION (SPLINK)
# ========================================================================================
# Performs probabilistic record linkage using Splink to identify duplicate records across the dataset.
# Uses Expectation-Maximization algorithm to calculate match probabilities, followed by optional rule-based 
# refinement and clustering.
#
# MAIN RESPONSIBILITIES:
# 1. PREPARE SPLINK INPUT: Select standardized columns from master_dedup for linkage
# 2. CONFIGURE BLOCKING: Define blocking rules to reduce comparison space (year, sex, municipality)
# 3. CONFIGURE COMPARISONS: Set up fuzzy matching with Levenshtein thresholds for each variable
# 4. TRAIN MODEL: Use Expectation-Maximization to learn match/non-match probabilities
# 5. PREDICT PAIRS: Generate candidate duplicate pairs with match probabilities
# 6. REFINE DECISIONS: Apply rule-based logic to borderline pairs (optional)
# 7. CLUSTER RECORDS: Group duplicates transitively using Union-Find algorithm
# 8. ASSIGN IDS: Create cluster_id and id_global for linked records
# 9. GENERATE OUTPUTS: Create multiple result files with match information
# 10. CREATE FINAL DATASETS: Join deduplication results with original complete data

# MODIFIED: Processes data block by block (by birth year) to manage memory usage.
# Each year block is processed independently and results are appended to DuckDB tables.
# Final consolidation generates global IDs and exports to Parquet.

def init_append_tables(con: duckdb.DuckDBPyConnection) -> None:
    """Initialize DuckDB tables for appending results across year blocks"""
    
    # Tabela para acumular todos os pares auditados
    con.execute("""
        CREATE TABLE IF NOT EXISTS pares_auditoria_acumulado (
            unique_id_l VARCHAR,
            unique_id_r VARCHAR,
            fonte_l VARCHAR,
            fonte_r VARCHAR,
            nome_std_l VARCHAR,
            nome_std_r VARCHAR,
            nome_mae_std_l VARCHAR,
            nome_mae_std_r VARCHAR,
            nome_pai_std_l VARCHAR,
            nome_pai_std_r VARCHAR,
            primeiro_nome_std_l VARCHAR,
            primeiro_nome_std_r VARCHAR,
            primeiro_nome_mae_std_l VARCHAR,
            primeiro_nome_mae_std_r VARCHAR,
            primeiro_nome_pai_std_l VARCHAR,
            primeiro_nome_pai_std_r VARCHAR,
            data_nascimento_std_l VARCHAR,
            data_nascimento_std_r VARCHAR,
            ano_nascimento_l INTEGER,
            ano_nascimento_r INTEGER,
            sexo_std_l VARCHAR,
            sexo_std_r VARCHAR,
            nome_score_100 FLOAT,
            mae_score_100 FLOAT,
            pai_score_100 FLOAT,
            data_score_100 FLOAT,
            primeiro_nome_score_100 FLOAT,
            primeiro_nome_mae_score_100 FLOAT,
            primeiro_nome_pai_score_100 FLOAT,
            primeiro_nome_grudado_score_100 FLOAT,
            primeiro_nome_mae_grudado_score_100 FLOAT,
            primeiro_nome_pai_grudado_score_100 FLOAT,
            decisao_refinada INTEGER,
            decisao_final INTEGER,
            decision_reason VARCHAR,
            tamanho_primeiro_nome INTEGER,
            tamanho_primeiro_nome_mae INTEGER,
            tamanho_primeiro_nome_pai INTEGER,
            origem_idade_l INTEGER,
            origem_idade_r INTEGER,
            ano_exato_idade_l INTEGER,
            ano_exato_idade_r INTEGER,
            unique_id_original_l VARCHAR,
            unique_id_original_r VARCHAR,
            ano_bloco INTEGER,
            sobrenome_faltantes_pessoa INTEGER,
            sobrenome_trocados_pessoa INTEGER,
            sobrenome_faltantes_mae INTEGER,
            sobrenome_trocados_mae INTEGER,
            sobrenome_faltantes_pai INTEGER,
            sobrenome_trocados_pai INTEGER,
            match_probability FLOAT
        )
    """)
    
    print("  ✓ Append tables initialized")

def estimate_memory_per_year(con: duckdb.DuckDBPyConnection, standardized_path: Path) -> Dict[int, Dict]:
    """
    Estimate memory usage for each year based on record count per sex block.
    Considers that blocking is done by ano_nascimento AND sexo_blocking.
    Returns dict: {ano: {'records': n, 'pairs_estimated': p, 'memory_mb': m}}
    """
    print("\nEstimating memory requirements per year (considering sex blocking)...")
    
    # Contar registros por ano E sexo para calcular pares reais do blocking
    year_sex_counts = con.execute(f"""
        SELECT 
            ano_nascimento,
            SUM(n) as total_records,
            SUM((n * (n - 1)) / 2) as pairs_estimated
        FROM (
            SELECT 
                ano_nascimento, 
                sexo_blocking, 
                COUNT(*) as n
            FROM read_parquet('{standardized_path}')
            WHERE ano_nascimento IS NOT NULL
            GROUP BY ano_nascimento, sexo_blocking
        )
        GROUP BY ano_nascimento
        ORDER BY ano_nascimento
    """).fetchall()
    
    # Bytes por par - ajuste baseado em observações empíricas
    BYTES_PER_PAIR = 0.2
    
    estimates = {}
    for ano, total_records, pairs_estimated in year_sex_counts:
        memory_bytes = pairs_estimated * BYTES_PER_PAIR
        memory_mb = memory_bytes / (1024 * 1024)
        
        estimates[ano] = {
            'records': total_records,
            'pairs_estimated': pairs_estimated,
            'memory_mb': memory_mb
        }
    
    return estimates

def group_years_by_memory(estimates: Dict[int, Dict], available_memory_mb: float, 
                          memory_percentage: float = 0.75) -> List[List[int]]:
    """
    Group years into batches that fit within available memory.
    Returns list of year groups: [[1990, 1991, 1992], [1993, 1994], ...]
    """
    memory_limit_mb = available_memory_mb * memory_percentage
    
    print(f"\nGrouping years by memory limit: {memory_limit_mb:.0f} MB ({memory_percentage*100:.0f}% of {available_memory_mb:.0f} MB)")
    
    years_sorted = sorted(estimates.keys())
    groups = []
    current_group = []
    current_memory = 0.0
    
    for ano in years_sorted:
        year_memory = estimates[ano]['memory_mb']
        
        # Se um único ano excede o limite, ele vai sozinho
        if year_memory > memory_limit_mb:
            if current_group:
                groups.append(current_group)
            groups.append([ano])
            current_group = []
            current_memory = 0.0
            print(f"  ⚠ Year {ano} exceeds limit alone ({year_memory:.0f} MB) - processing solo")
            continue
        
        # Se adicionar este ano excede o limite, fecha o grupo atual
        if current_memory + year_memory > memory_limit_mb:
            if current_group:
                groups.append(current_group)
            current_group = [ano]
            current_memory = year_memory
        else:
            current_group.append(ano)
            current_memory += year_memory
    
    # Adicionar último grupo
    if current_group:
        groups.append(current_group)
    
    # Log dos grupos
    print(f"\nYear groups created: {len(groups)}")
    for i, group in enumerate(groups):
        group_memory = sum(estimates[ano]['memory_mb'] for ano in group)
        group_records = sum(estimates[ano]['records'] for ano in group)
        print(f"  Group {i+1}: years {min(group)}-{max(group)} ({len(group)} years, {group_records:,} records, ~{group_memory:.0f} MB)")
    
    return groups

def detectar_campos_com_dados(con: duckdb.DuckDBPyConnection, tabela: str) -> dict:
    """
    Verifica quais campos opcionais realmente têm dados (não são 100% NULL).
    Retorna dict com campo -> bool (True se tem dados).
    """
    campos_opcionais = [
        'nome_mae_std', 'nome_pai_std', 
        'primeiro_nome_mae_std', 'primeiro_nome_pai_std'
    ]
    campos_com_dados = {}
    
    for campo in campos_opcionais:
        try:
            result = con.execute(f"""
                SELECT COUNT(*) as cnt 
                FROM {tabela} 
                WHERE CAST({campo} AS VARCHAR) IS NOT NULL 
                  AND CAST({campo} AS VARCHAR) != ''
                LIMIT 1
            """).fetchone()
            campos_com_dados[campo] = result[0] > 0
        except:
            campos_com_dados[campo] = False
    
    campos_ativos = [k for k, v in campos_com_dados.items() if v]
    campos_vazios = [k for k, v in campos_com_dados.items() if not v]
    
    if campos_ativos:
        print(f"  Campos opcionais COM dados: {campos_ativos}")
    if campos_vazios:
        print(f"  Campos opcionais VAZIOS (serão ignorados no score): {campos_vazios}")
    
    return campos_com_dados

def gerar_sql_scores(campos_com_dados: dict) -> dict:
    """
    Gera os fragmentos SQL para cálculo de scores baseado nos campos disponíveis.
    Retorna dict com 'select_scores', 'select_tamanhos' para usar na query.
    """
    
    # Campos que SEMPRE existem (obrigatórios)
    select_scores = """
            CASE 
                WHEN CAST(ml.nome_std AS VARCHAR) IS NULL OR CAST(mr.nome_std AS VARCHAR) IS NULL THEN NULL
                ELSE 1.0 - (CAST(levenshtein(CAST(ml.nome_std AS VARCHAR), CAST(mr.nome_std AS VARCHAR)) AS FLOAT) / 
                        CAST(GREATEST(length(CAST(ml.nome_std AS VARCHAR)), length(CAST(mr.nome_std AS VARCHAR))) AS FLOAT))
            END AS score_nome,
            
            CASE 
                WHEN CAST(ml.data_nascimento_std AS VARCHAR) IS NULL OR CAST(mr.data_nascimento_std AS VARCHAR) IS NULL THEN NULL
                ELSE 1.0 - (CAST(levenshtein(CAST(ml.data_nascimento_std AS VARCHAR), CAST(mr.data_nascimento_std AS VARCHAR)) AS FLOAT) / 
                        CAST(GREATEST(length(CAST(ml.data_nascimento_std AS VARCHAR)), length(CAST(mr.data_nascimento_std AS VARCHAR))) AS FLOAT))
            END AS score_data_nascimento,
            
            CASE 
                WHEN CAST(ml.codigo_municipio_std AS VARCHAR) IS NULL OR CAST(mr.codigo_municipio_std AS VARCHAR) IS NULL THEN NULL
                ELSE 1.0 - (CAST(levenshtein(CAST(ml.codigo_municipio_std AS VARCHAR), CAST(mr.codigo_municipio_std AS VARCHAR)) AS FLOAT) / 
                        CAST(GREATEST(length(CAST(ml.codigo_municipio_std AS VARCHAR)), length(CAST(mr.codigo_municipio_std AS VARCHAR))) AS FLOAT))
            END AS score_municipio,
            
            CASE 
                WHEN CAST(ml.primeiro_nome_std AS VARCHAR) IS NULL OR CAST(mr.primeiro_nome_std AS VARCHAR) IS NULL THEN NULL
                ELSE 1.0 - (CAST(levenshtein(CAST(ml.primeiro_nome_std AS VARCHAR), CAST(mr.primeiro_nome_std AS VARCHAR)) AS FLOAT) / 
                        CAST(GREATEST(length(CAST(ml.primeiro_nome_std AS VARCHAR)), length(CAST(mr.primeiro_nome_std AS VARCHAR))) AS FLOAT))           
            END AS score_primeiro_nome,
            
            -- Score de nome grudado (primeiro+segundo do lado menor vs primeiro do maior)
            CASE
                WHEN CAST(ml.primeiro_nome_std AS VARCHAR) IS NULL OR CAST(mr.primeiro_nome_std AS VARCHAR) IS NULL THEN NULL
                WHEN length(CAST(ml.primeiro_nome_std AS VARCHAR)) <= length(CAST(mr.primeiro_nome_std AS VARCHAR)) THEN
                    CASE
                        WHEN split_part(CAST(ml.nome_std AS VARCHAR), ' ', 2) = '' THEN NULL
                        ELSE 1.0 - (CAST(levenshtein(
                            split_part(CAST(ml.nome_std AS VARCHAR), ' ', 1) || split_part(CAST(ml.nome_std AS VARCHAR), ' ', 2),
                            CAST(mr.primeiro_nome_std AS VARCHAR)
                        ) AS FLOAT) / CAST(GREATEST(
                            length(split_part(CAST(ml.nome_std AS VARCHAR), ' ', 1) || split_part(CAST(ml.nome_std AS VARCHAR), ' ', 2)),
                            length(CAST(mr.primeiro_nome_std AS VARCHAR))
                        ) AS FLOAT))
                    END
                ELSE
                    CASE
                        WHEN split_part(CAST(mr.nome_std AS VARCHAR), ' ', 2) = '' THEN NULL
                        ELSE 1.0 - (CAST(levenshtein(
                            split_part(CAST(mr.nome_std AS VARCHAR), ' ', 1) || split_part(CAST(mr.nome_std AS VARCHAR), ' ', 2),
                            CAST(ml.primeiro_nome_std AS VARCHAR)
                        ) AS FLOAT) / CAST(GREATEST(
                            length(split_part(CAST(mr.nome_std AS VARCHAR), ' ', 1) || split_part(CAST(mr.nome_std AS VARCHAR), ' ', 2)),
                            length(CAST(ml.primeiro_nome_std AS VARCHAR))
                        ) AS FLOAT))
                    END
            END AS score_primeiro_nome_grudado,
"""
    select_tamanhos = """
            CASE 
                WHEN CAST(ml.primeiro_nome_std AS VARCHAR) IS NULL OR CAST(mr.primeiro_nome_std AS VARCHAR) IS NULL THEN NULL
                ELSE LEAST(length(CAST(ml.primeiro_nome_std AS VARCHAR)), length(CAST(mr.primeiro_nome_std AS VARCHAR)))
            END AS tamanho_primeiro_nome,
"""

    # Campos OPCIONAIS - só adiciona se tiver dados
    if campos_com_dados.get('nome_mae_std', False):
        select_scores += """
            CASE 
                WHEN CAST(ml.nome_mae_std AS VARCHAR) IS NULL OR CAST(mr.nome_mae_std AS VARCHAR) IS NULL THEN NULL
                ELSE 1.0 - (CAST(levenshtein(CAST(ml.nome_mae_std AS VARCHAR), CAST(mr.nome_mae_std AS VARCHAR)) AS FLOAT) / 
                        CAST(GREATEST(length(CAST(ml.nome_mae_std AS VARCHAR)), length(CAST(mr.nome_mae_std AS VARCHAR))) AS FLOAT))
            END AS score_nome_mae,
"""
    else:
        select_scores += """
            NULL AS score_nome_mae,
"""

    if campos_com_dados.get('nome_pai_std', False):
        select_scores += """
            CASE 
                WHEN CAST(ml.nome_pai_std AS VARCHAR) IS NULL OR CAST(mr.nome_pai_std AS VARCHAR) IS NULL THEN NULL
                ELSE 1.0 - (CAST(levenshtein(CAST(ml.nome_pai_std AS VARCHAR), CAST(mr.nome_pai_std AS VARCHAR)) AS FLOAT) / 
                        CAST(GREATEST(length(CAST(ml.nome_pai_std AS VARCHAR)), length(CAST(mr.nome_pai_std AS VARCHAR))) AS FLOAT))
            END AS score_nome_pai,
"""
    else:
        select_scores += """
            NULL AS score_nome_pai,
"""

    if campos_com_dados.get('primeiro_nome_mae_std', False):
        select_scores += """
            CASE 
                WHEN CAST(ml.primeiro_nome_mae_std AS VARCHAR) IS NULL OR CAST(mr.primeiro_nome_mae_std AS VARCHAR) IS NULL THEN NULL
                ELSE 1.0 - (CAST(levenshtein(CAST(ml.primeiro_nome_mae_std AS VARCHAR), CAST(mr.primeiro_nome_mae_std AS VARCHAR)) AS FLOAT) / 
                        CAST(GREATEST(length(CAST(ml.primeiro_nome_mae_std AS VARCHAR)), length(CAST(mr.primeiro_nome_mae_std AS VARCHAR))) AS FLOAT))
            END AS score_primeiro_nome_mae,
            
            CASE
                WHEN CAST(ml.primeiro_nome_mae_std AS VARCHAR) IS NULL OR CAST(mr.primeiro_nome_mae_std AS VARCHAR) IS NULL THEN NULL
                WHEN length(CAST(ml.primeiro_nome_mae_std AS VARCHAR)) <= length(CAST(mr.primeiro_nome_mae_std AS VARCHAR)) THEN
                    CASE
                        WHEN split_part(CAST(ml.nome_mae_std AS VARCHAR), ' ', 2) = '' THEN NULL
                        ELSE 1.0 - (CAST(levenshtein(
                            split_part(CAST(ml.nome_mae_std AS VARCHAR), ' ', 1) || split_part(CAST(ml.nome_mae_std AS VARCHAR), ' ', 2),
                            CAST(mr.primeiro_nome_mae_std AS VARCHAR)
                        ) AS FLOAT) / CAST(GREATEST(
                            length(split_part(CAST(ml.nome_mae_std AS VARCHAR), ' ', 1) || split_part(CAST(ml.nome_mae_std AS VARCHAR), ' ', 2)),
                            length(CAST(mr.primeiro_nome_mae_std AS VARCHAR))
                        ) AS FLOAT))
                    END
                ELSE
                    CASE
                        WHEN split_part(CAST(mr.nome_mae_std AS VARCHAR), ' ', 2) = '' THEN NULL
                        ELSE 1.0 - (CAST(levenshtein(
                            split_part(CAST(mr.nome_mae_std AS VARCHAR), ' ', 1) || split_part(CAST(mr.nome_mae_std AS VARCHAR), ' ', 2),
                            CAST(ml.primeiro_nome_mae_std AS VARCHAR)
                        ) AS FLOAT) / CAST(GREATEST(
                            length(split_part(CAST(mr.nome_mae_std AS VARCHAR), ' ', 1) || split_part(CAST(mr.nome_mae_std AS VARCHAR), ' ', 2)),
                            length(CAST(ml.primeiro_nome_mae_std AS VARCHAR))
                        ) AS FLOAT))
                    END
            END AS score_primeiro_nome_mae_grudado,
"""
        select_tamanhos += """
            CASE 
                WHEN CAST(ml.primeiro_nome_mae_std AS VARCHAR) IS NULL OR CAST(mr.primeiro_nome_mae_std AS VARCHAR) IS NULL THEN NULL
                ELSE LEAST(length(CAST(ml.primeiro_nome_mae_std AS VARCHAR)), length(CAST(mr.primeiro_nome_mae_std AS VARCHAR)))
            END AS tamanho_primeiro_nome_mae,
"""
    else:
        select_scores += """
            NULL AS score_primeiro_nome_mae,
            NULL AS score_primeiro_nome_mae_grudado,
"""
        select_tamanhos += """
            NULL AS tamanho_primeiro_nome_mae,
"""

    if campos_com_dados.get('primeiro_nome_pai_std', False):
        select_scores += """
            CASE 
                WHEN CAST(ml.primeiro_nome_pai_std AS VARCHAR) IS NULL OR CAST(mr.primeiro_nome_pai_std AS VARCHAR) IS NULL THEN NULL
                ELSE 1.0 - (CAST(levenshtein(CAST(ml.primeiro_nome_pai_std AS VARCHAR), CAST(mr.primeiro_nome_pai_std AS VARCHAR)) AS FLOAT) / 
                        CAST(GREATEST(length(CAST(ml.primeiro_nome_pai_std AS VARCHAR)), length(CAST(mr.primeiro_nome_pai_std AS VARCHAR))) AS FLOAT))
            END AS score_primeiro_nome_pai,
            
            CASE
                WHEN CAST(ml.primeiro_nome_pai_std AS VARCHAR) IS NULL OR CAST(mr.primeiro_nome_pai_std AS VARCHAR) IS NULL THEN NULL
                WHEN length(CAST(ml.primeiro_nome_pai_std AS VARCHAR)) <= length(CAST(mr.primeiro_nome_pai_std AS VARCHAR)) THEN
                    CASE
                        WHEN split_part(CAST(ml.nome_pai_std AS VARCHAR), ' ', 2) = '' THEN NULL
                        ELSE 1.0 - (CAST(levenshtein(
                            split_part(CAST(ml.nome_pai_std AS VARCHAR), ' ', 1) || split_part(CAST(ml.nome_pai_std AS VARCHAR), ' ', 2),
                            CAST(mr.primeiro_nome_pai_std AS VARCHAR)
                        ) AS FLOAT) / CAST(GREATEST(
                            length(split_part(CAST(ml.nome_pai_std AS VARCHAR), ' ', 1) || split_part(CAST(ml.nome_pai_std AS VARCHAR), ' ', 2)),
                            length(CAST(mr.primeiro_nome_pai_std AS VARCHAR))
                        ) AS FLOAT))
                    END
                ELSE
                    CASE
                        WHEN split_part(CAST(mr.nome_pai_std AS VARCHAR), ' ', 2) = '' THEN NULL
                        ELSE 1.0 - (CAST(levenshtein(
                            split_part(CAST(mr.nome_pai_std AS VARCHAR), ' ', 1) || split_part(CAST(mr.nome_pai_std AS VARCHAR), ' ', 2),
                            CAST(ml.primeiro_nome_pai_std AS VARCHAR)
                        ) AS FLOAT) / CAST(GREATEST(
                            length(split_part(CAST(mr.nome_pai_std AS VARCHAR), ' ', 1) || split_part(CAST(mr.nome_pai_std AS VARCHAR), ' ', 2)),
                            length(CAST(ml.primeiro_nome_pai_std AS VARCHAR))
                        ) AS FLOAT))
                    END
            END AS score_primeiro_nome_pai_grudado,
"""
        select_tamanhos += """
            CASE 
                WHEN CAST(ml.primeiro_nome_pai_std AS VARCHAR) IS NULL OR CAST(mr.primeiro_nome_pai_std AS VARCHAR) IS NULL THEN NULL
                ELSE LEAST(length(CAST(ml.primeiro_nome_pai_std AS VARCHAR)), length(CAST(mr.primeiro_nome_pai_std AS VARCHAR)))
            END AS tamanho_primeiro_nome_pai,
"""
    else:
        select_scores += """
            NULL AS score_primeiro_nome_pai,
            NULL AS score_primeiro_nome_pai_grudado,
"""
        select_tamanhos += """
            NULL AS tamanho_primeiro_nome_pai,
"""

    return {
        'select_scores': select_scores,
        'select_tamanhos': select_tamanhos
    }

def process_year_block(user_config: UserConfig, con: duckdb.DuckDBPyConnection, 
                       anos: List[int], standardized_path: Path, passada: int = 1) -> int:
    """
    Process deduplication for a group of years (loaded together, but blocking still by year).
    Returns number of approved pairs for this group.
    """
    # Identificador do grupo para logs
    if len(anos) == 1:
        grupo_str = str(anos[0])
    else:
        grupo_str = f"{min(anos)}-{max(anos)} ({len(anos)} years)"
    
    print(f"\n{'='*60}")
    print(f"PROCESSING YEAR GROUP: {grupo_str}")
    print(f"{'='*60}")
    
    monitor_init_block(grupo_str)

    # 1. Carregar dados conforme a passada
    anos_list = ", ".join(str(a) for a in anos)
    
    if passada == 1:
        # Passada 1: apenas registros com data de nascimento real
        print(f"  [PASSADA 1] Loading data for years: {anos_list}...")
        con.execute(f"""
            CREATE OR REPLACE TABLE master_dedup_block AS
            SELECT * FROM read_parquet('{standardized_path}')
            WHERE ano_nascimento IN ({anos_list})
              AND origem_idade = 0
        """)
    elif passada == 2:
        # Passada 2: TODOS os registros desses anos (idade + já deduplicados)
        print(f"  [PASSADA 2] Loading ALL data for years with age records: {anos_list}...")
        con.execute(f"""
            CREATE OR REPLACE TABLE master_dedup_block AS
            SELECT * FROM read_parquet('{standardized_path}')
            WHERE ano_nascimento IN ({anos_list})
        """)
    else:
        # Passada do CadÚnico: só linhas do CadÚnico. busca_cad marca quem procura par
        # (sem CPF válido e sem par com outra base nas passadas 1 e 2)
        print(f"  [PASSADA CADUNICO] Loading CadÚnico for years: {anos_list}...")
        con.execute(f"""
            CREATE OR REPLACE TABLE master_dedup_block AS
            SELECT *, (cpf_match IS NULL AND unique_id NOT IN ({sql_cadunico_pareado_fora()})) AS busca_cad
            FROM read_parquet('{standardized_path}')
            WHERE ano_nascimento IN ({anos_list})
              AND origem_idade = 0
              AND fonte = 'CADUNICO'
        """)
    
    # CPF: cópias exatas dentro do mesmo cpf_match ficam fora do Splink (fica a de menor unique_id).
    # Elas voltam ao mesmo id_global pelo cpf_match na consolidação.
    cols_bloco = {row[0] for row in con.execute("DESCRIBE master_dedup_block").fetchall()}
    tem_cpf = 'cpf_match' in cols_bloco
    if tem_cpf:
        antes = con.execute("SELECT COUNT(*) FROM master_dedup_block").fetchone()[0]
        con.execute("""
            DELETE FROM master_dedup_block
            WHERE cpf_match IS NOT NULL
              AND unique_id NOT IN (
                  SELECT min(unique_id) FROM master_dedup_block
                  WHERE cpf_match IS NOT NULL
                  GROUP BY cpf_match, fonte, origem_idade, nome_std, nome_mae_std, nome_pai_std,
                           data_nascimento_std, ano_nascimento, sexo_blocking, codigo_municipio_std
              )
        """)
        n_copias = antes - con.execute("SELECT COUNT(*) FROM master_dedup_block").fetchone()[0]
        if n_copias:
            print(f"  CPF: {n_copias:,} cópias exatas dentro do mesmo cpf_match ficam fora do Splink")

    block_count = con.execute("SELECT COUNT(*) FROM master_dedup_block").fetchone()[0]
    print(f"  Records in group: {block_count:,}")
    
    monitor("01_dados_carregados", grupo_str, block_count)

    # Detectar quais campos opcionais têm dados neste bloco
    campos_com_dados = detectar_campos_com_dados(con, "master_dedup_block")
    sql_fragments = gerar_sql_scores(campos_com_dados)

    if block_count == 0:
        print(f"  ⚠ No records for group {grupo_str}, skipping...")
        con.execute("DROP TABLE IF EXISTS master_dedup_block")
        return 0
    
    if block_count == 1:
        print(f"  ⚠ Only 1 record for group {grupo_str}, no pairs possible, skipping...")
        con.execute("DROP TABLE IF EXISTS master_dedup_block")
        return 0
    
    # 2. Configurar Splink para este bloco
    db_api = DuckDBAPI(connection=con)
    
    selected_blocks = []
    if user_config.usar_blocagem_ano:
        selected_blocks.append("l.ano_nascimento = r.ano_nascimento")
    if user_config.usar_blocagem_sexo:
        selected_blocks.append("l.sexo_blocking = r.sexo_blocking")
    if user_config.usar_blocagem_municipio:
        selected_blocks.append("(l.codigo_municipio_std = r.codigo_municipio_std "
                               "OR l.codigo_municipio_std IS NULL "
                               "OR r.codigo_municipio_std IS NULL)")
    
    if not selected_blocks:
        selected_blocks.append("l.ano_nascimento = r.ano_nascimento")
    
    blocking_rule_sql = " AND ".join(selected_blocks)
    # Adiciona condição que impede comparações SIM × SIM e CADUNICO x CADUNICO
    # (base de referência não deduplica entre si)
    sim_filter = " AND (l.fonte != 'SIM' OR r.fonte != 'SIM')" \
                 " AND (l.fonte != 'CADUNICO' OR r.fonte != 'CADUNICO')"
    if passada == 3:
        # Passada do CadÚnico: CadÚnico x CadÚnico, com pelo menos um lado procurando par
        sim_filter = " AND l.fonte = 'CADUNICO' AND r.fonte = 'CADUNICO' AND (l.busca_cad OR r.busca_cad)"

    # Para SINASC: verificar se existe SINASC nos dados E se é modo filho
    # Se filho=True, não deduplica SINASC×SINASC (cada registro é um indivíduo diferente)
    # Se mae=True ou SINASC não existe, não adiciona filtro
    sinasc_filter = ""
    tem_sinasc_nos_dados = con.execute("""
        SELECT COUNT(*) FROM master_dedup_block WHERE fonte = 'SINASC'
    """).fetchone()[0] > 0

    if tem_sinasc_nos_dados and user_config.sinasc_filho:
        sinasc_filter = " AND (l.fonte != 'SINASC' OR r.fonte != 'SINASC')"
        print(f"  ℹ SINASC FILHO mode: blocking SINASC×SINASC pairs")

    # Na Passada 2, impedir pares entre registros que já foram deduplicados na Passada 1
    idade_filter = ""
    if passada == 2:
        idade_filter = " AND (l.origem_idade = 1 OR r.origem_idade = 1)"
        print(f"  ℹ PASSADA 2: blocking requires at least one age-only record per pair")

    # Gate de nome empurrado PARA DENTRO do blocking (filtra no cruzamento, nao depois):
    #   P1 (so datas reais, Caso 1) -> threshold_nome (0.50) | P2 (envolve idade, Caso 2) -> 0.85
    # Espelha o WHERE de Caso 1/Caso 2 que ja roda no pares_auditoria -> mesmo resultado, sem materializar lixo.
    limiar_nome_bloco = user_config.threshold_nome if passada != 2 else 0.5
    name_gate = (
        " AND (CASE "
        "WHEN CAST(l.nome_std AS VARCHAR) IS NULL OR CAST(r.nome_std AS VARCHAR) IS NULL THEN 0 "
        "ELSE 1.0 - (CAST(levenshtein(CAST(l.nome_std AS VARCHAR), CAST(r.nome_std AS VARCHAR)) AS FLOAT) "
        "/ CAST(GREATEST(length(CAST(l.nome_std AS VARCHAR)), length(CAST(r.nome_std AS VARCHAR))) AS FLOAT)) "
        f"END) >= {limiar_nome_bloco}"
    )
    # CPF: dois registros com CPF válido nunca passam pelo Splink
    # (mesmo CPF já estão ligados pelo cpf_match; CPFs diferentes são pessoas diferentes)
    cpf_filter = " AND (l.cpf_match IS NULL OR r.cpf_match IS NULL)" if tem_cpf else ""
    blocking_rule_with_sim_filter = f"{blocking_rule_sql}{sim_filter}{sinasc_filter}{idade_filter}{cpf_filter}{name_gate}"
    # CustomRule: aceita SQL cru + salting (paraleliza apesar da chave de baixa cardinalidade)
    blocking_rules = [CustomRule(blocking_rule_with_sim_filter, salting_partitions=user_config.salting_partitions)]
    
    # Verificar se este bloco contém registros com origem_idade
    tem_idade_no_bloco = con.execute("""
        SELECT COUNT(*) FROM master_dedup_block WHERE origem_idade = 1
    """).fetchone()[0] > 0

    settings = SettingsCreator(
        link_type="dedupe_only",
        unique_id_column_name="unique_id",
        blocking_rules_to_generate_predictions=blocking_rules
    )
    
    settings.comparisons.append({
        "output_column_name": "nome_std",
        "comparison_levels": [
            {"sql_condition": "nome_std_l IS NULL OR nome_std_r IS NULL", "label_for_charts": "Null", "is_null_level": True},
            {"sql_condition": f"levenshtein(nome_std_l, nome_std_r) / CAST(GREATEST(length(nome_std_l), length(nome_std_r)) AS FLOAT) <= {1 - user_config.threshold_nome}", "label_for_charts": f"Lev >= {user_config.threshold_nome}"},
            {"sql_condition": "ELSE", "label_for_charts": "Other"}
        ]
    })

    if passada in (1, 3):
        # Passadas 1 e do CadÚnico: usa data de nascimento completa (Levenshtein) como comparison
        settings.comparisons.append({
            "output_column_name": "data_nascimento_std",
            "comparison_levels": [
                {"sql_condition": "data_nascimento_std_l IS NULL OR data_nascimento_std_r IS NULL", "label_for_charts": "Null", "is_null_level": True},
                {"sql_condition": f"levenshtein(data_nascimento_std_l, data_nascimento_std_r) / CAST(GREATEST(length(data_nascimento_std_l), length(data_nascimento_std_r)) AS FLOAT) <= {1 - user_config.threshold_data_nascimento}", "label_for_charts": f"Lev >= {user_config.threshold_data_nascimento}"},
                {"sql_condition": "ELSE", "label_for_charts": "Other"}
            ]
        })
    else:
        print(f"  ℹ PASSADA 2: Splink using nome_std only (no data_nascimento comparison)")

    # 3. Rodar Splink predict
    predict_threshold = user_config.threshold_match_probability_predict if passada != 2 else user_config.threshold_match_probability_predict_idade
    
    print(f"  Running Splink deduplication (threshold={predict_threshold})...")
    linker = Linker("master_dedup_block", settings, db_api=db_api)
    df_predictions = linker.inference.predict(
        threshold_match_probability=predict_threshold
    )
    
    monitor("02_splink_predict", grupo_str, block_count)

    # Materializar predições
    predictions_table = df_predictions.physical_name
    con.execute(f"""
        CREATE OR REPLACE TABLE temp_predictions_block AS
        SELECT * FROM {predictions_table}
    """)
    
    num_predictions = con.execute("SELECT COUNT(*) FROM temp_predictions_block").fetchone()[0]
    print(f"  Splink predictions: {num_predictions:,}")
    
    monitor_set_pares_gerados(num_predictions)
    monitor("03_predictions_materializadas", grupo_str, block_count, num_predictions)

    # 5. Criar pares_auditoria para este bloco
    # Query com scores dinâmicos baseados nos campos disponíveis
    query_pares = f"""
        CREATE OR REPLACE TABLE pares_auditoria_block AS
        SELECT 
            p.unique_id_l,
            p.unique_id_r,
            
            ml.fonte AS fonte_l,
            mr.fonte AS fonte_r,
            
            ml.nome_std AS nome_std_l,
            mr.nome_std AS nome_std_r,
            ml.nome_mae_std AS nome_mae_std_l,
            mr.nome_mae_std AS nome_mae_std_r,
            ml.nome_pai_std AS nome_pai_std_l,
            mr.nome_pai_std AS nome_pai_std_r,
            
            ml.primeiro_nome_std AS primeiro_nome_std_l,
            mr.primeiro_nome_std AS primeiro_nome_std_r,
            ml.primeiro_nome_mae_std AS primeiro_nome_mae_std_l,
            mr.primeiro_nome_mae_std AS primeiro_nome_mae_std_r,
            ml.primeiro_nome_pai_std AS primeiro_nome_pai_std_l,
            mr.primeiro_nome_pai_std AS primeiro_nome_pai_std_r,
            
            ml.data_nascimento_std AS data_nascimento_std_l,
            mr.data_nascimento_std AS data_nascimento_std_r,
            ml.ano_nascimento AS ano_nascimento_l,
            mr.ano_nascimento AS ano_nascimento_r,
            
            ml.sexo_std AS sexo_std_l,
            mr.sexo_std AS sexo_std_r,
            ml.origem_idade AS origem_idade_l,
            mr.origem_idade AS origem_idade_r,
            ml.ano_exato_idade AS ano_exato_idade_l,
            mr.ano_exato_idade AS ano_exato_idade_r,
            ml.unique_id_original AS unique_id_original_l,
            mr.unique_id_original AS unique_id_original_r,

            {sql_fragments['select_scores']}
            {sql_fragments['select_tamanhos']}
            
            CASE 
                WHEN p.match_probability IS NOT NULL AND p.match_probability >= {user_config.threshold_match_probability_cluster if passada != 2 else user_config.threshold_match_probability_cluster_idade} THEN 1 
                ELSE 0 
            END AS splink_decision,
            
            p.match_probability

        FROM temp_predictions_block p
        INNER JOIN master_dedup_block ml ON p.unique_id_l = ml.unique_id
        INNER JOIN master_dedup_block mr ON p.unique_id_r = mr.unique_id
        WHERE (
            -- Caso 1: Ambos com data real — nome >= threshold_nome (0.50)
            (
                ml.origem_idade = 0 AND mr.origem_idade = 0
                AND
                CASE 
                    WHEN CAST(ml.nome_std AS VARCHAR) IS NULL OR CAST(mr.nome_std AS VARCHAR) IS NULL THEN 0
                    ELSE 1.0 - (CAST(levenshtein(CAST(ml.nome_std AS VARCHAR), CAST(mr.nome_std AS VARCHAR)) AS FLOAT) / 
                            CAST(GREATEST(length(CAST(ml.nome_std AS VARCHAR)), length(CAST(mr.nome_std AS VARCHAR))) AS FLOAT))
                END >= {user_config.threshold_nome}
            )
            OR
            -- Caso 2: Pelo menos um sem data — nome >= 0.85
            (
                (ml.origem_idade = 1 OR mr.origem_idade = 1)
                AND
                CASE 
                    WHEN CAST(ml.nome_std AS VARCHAR) IS NULL OR CAST(mr.nome_std AS VARCHAR) IS NULL THEN 0
                    ELSE 1.0 - (CAST(levenshtein(CAST(ml.nome_std AS VARCHAR), CAST(mr.nome_std AS VARCHAR)) AS FLOAT) / 
                            CAST(GREATEST(length(CAST(ml.nome_std AS VARCHAR)), length(CAST(mr.nome_std AS VARCHAR))) AS FLOAT))
                END >= 0.85
            )
        )
        ORDER BY p.match_probability DESC NULLS LAST
    """
    
    con.execute(query_pares)
    
    # Converter scores para 0-100
    con.execute("""
        ALTER TABLE pares_auditoria_block ADD COLUMN nome_score_100 FLOAT;
        ALTER TABLE pares_auditoria_block ADD COLUMN mae_score_100 FLOAT;
        ALTER TABLE pares_auditoria_block ADD COLUMN pai_score_100 FLOAT;
        ALTER TABLE pares_auditoria_block ADD COLUMN data_score_100 FLOAT;
        ALTER TABLE pares_auditoria_block ADD COLUMN primeiro_nome_score_100 FLOAT;
        ALTER TABLE pares_auditoria_block ADD COLUMN primeiro_nome_mae_score_100 FLOAT;
        ALTER TABLE pares_auditoria_block ADD COLUMN primeiro_nome_pai_score_100 FLOAT;
        ALTER TABLE pares_auditoria_block ADD COLUMN primeiro_nome_grudado_score_100 FLOAT;
        ALTER TABLE pares_auditoria_block ADD COLUMN primeiro_nome_mae_grudado_score_100 FLOAT;
        ALTER TABLE pares_auditoria_block ADD COLUMN primeiro_nome_pai_grudado_score_100 FLOAT;
        
        UPDATE pares_auditoria_block SET
            nome_score_100 = COALESCE(score_nome * 100, 0),
            mae_score_100 = COALESCE(score_nome_mae * 100, 0),
            pai_score_100 = COALESCE(score_nome_pai * 100, 0),
            data_score_100 = COALESCE(score_data_nascimento * 100, 0),
            primeiro_nome_score_100 = score_primeiro_nome * 100,
            primeiro_nome_mae_score_100 = score_primeiro_nome_mae * 100,
            primeiro_nome_pai_score_100 = score_primeiro_nome_pai * 100,
            primeiro_nome_grudado_score_100 = score_primeiro_nome_grudado * 100,
            primeiro_nome_mae_grudado_score_100 = score_primeiro_nome_mae_grudado * 100,
            primeiro_nome_pai_grudado_score_100 = score_primeiro_nome_pai_grudado * 100
    """)
    
    # Deletar colunas de score originais
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_nome")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_nome_mae")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_nome_pai")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_data_nascimento")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_municipio")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_primeiro_nome")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_primeiro_nome_mae")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_primeiro_nome_pai")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_primeiro_nome_grudado")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_primeiro_nome_mae_grudado")
    con.execute("ALTER TABLE pares_auditoria_block DROP COLUMN score_primeiro_nome_pai_grudado")

    num_pares = con.execute("SELECT COUNT(*) FROM pares_auditoria_block").fetchone()[0]
    print(f"  Pairs after threshold filter: {num_pares:,}")
    
    monitor("04_pares_auditoria", grupo_str, block_count, num_pares)

    # 6. Aplicar refinamento se ativado
    if user_config.usar_decisao_refinada:
        print(f"  Applying refinement...")
        apply_refinement_block(user_config, con, linker, "pares_auditoria_block")
    
    # 7. Adicionar coluna de decisão final
    con.execute("ALTER TABLE pares_auditoria_block ADD COLUMN decisao_final INTEGER DEFAULT 0")    
    if user_config.usar_decisao_refinada:
            existing_cols = [row[0] for row in con.execute("DESCRIBE pares_auditoria_block").fetchall()]
            if 'decisao_refinada' in existing_cols:
                con.execute("""
                    UPDATE pares_auditoria_block 
                    SET decisao_final = COALESCE(decisao_refinada, 0)
                """)
            else:
                con.execute("""
                    UPDATE pares_auditoria_block 
                    SET decisao_final = 0
                """)    
    elif user_config.usar_splink:
        con.execute("""
            UPDATE pares_auditoria_block 
            SET decisao_final = splink_decision
        """)
    
    # Deduplicar triplicatas: manter melhor par por (unique_id_triplicado, unique_id_par)
    if tem_idade_no_bloco:
        triplicata_dupes = con.execute("""
            SELECT COUNT(*) FROM (
                SELECT unique_id_l, unique_id_r, COUNT(*) as cnt
                FROM pares_auditoria_block
                WHERE decisao_final = 1 AND (origem_idade_l = 1 OR origem_idade_r = 1)
                GROUP BY unique_id_l, unique_id_r
                HAVING COUNT(*) > 1
            )
        """).fetchone()[0]
        
        if triplicata_dupes > 0:
            print(f"  Deduplicating triplicates: {triplicata_dupes:,} duplicate pairs found")
            
            # Marcar pares inferiores como decisao_final = 0
            # Critério: maior nome_score_100 vence; empate: ano_exato_idade vence
            con.execute("""
                UPDATE pares_auditoria_block
                SET decisao_final = 0
                WHERE decisao_final = 1
                AND (origem_idade_l = 1 OR origem_idade_r = 1)
                AND rowid NOT IN (
                    SELECT FIRST(rowid) FROM (
                        SELECT rowid, unique_id_l, unique_id_r, nome_score_100,
                                CASE 
                                    WHEN origem_idade_l = 1 AND ano_nascimento_l = ano_exato_idade_l THEN 1
                                    WHEN origem_idade_r = 1 AND ano_nascimento_r = ano_exato_idade_r THEN 1
                                    ELSE 0
                                END AS is_ano_exato
                        FROM pares_auditoria_block
                        WHERE decisao_final = 1
                            AND (origem_idade_l = 1 OR origem_idade_r = 1)
                        ORDER BY unique_id_l, unique_id_r, nome_score_100 DESC, is_ano_exato DESC
                    )
                    GROUP BY unique_id_l, unique_id_r
                )
            """)
            
            remaining = con.execute("""
                SELECT COUNT(*) FROM pares_auditoria_block 
                WHERE decisao_final = 1 AND (origem_idade_l = 1 OR origem_idade_r = 1)
            """).fetchone()[0]
            print(f"  After deduplication: {remaining:,} pairs remaining")

    # 7.5 Filtrar triplicatas: manter melhor par por unique_id_original
    tem_triplicatas = con.execute("""
        SELECT COUNT(*) FROM pares_auditoria_block 
        WHERE decisao_final = 1 
          AND (unique_id_original_l IS NOT NULL OR unique_id_original_r IS NOT NULL)
    """).fetchone()[0] > 0
    
    if tem_triplicatas:
        # Para cada unique_id_original, manter apenas o par com maior nome_score_100
        # Em caso de empate, manter o do ano exato da idade
        
        # Tratar lado L (quando o L é triplicata)
        con.execute("""
            UPDATE pares_auditoria_block
            SET decisao_final = 0
            WHERE decisao_final = 1
              AND unique_id_original_l IS NOT NULL
              AND unique_id_l NOT IN (
                  SELECT unique_id_l FROM (
                      SELECT unique_id_l, unique_id_original_l,
                             ROW_NUMBER() OVER (
                                 PARTITION BY unique_id_original_l
                                 ORDER BY nome_score_100 DESC,
                                          CASE WHEN ano_nascimento_l = ano_exato_idade_l THEN 0 ELSE 1 END ASC
                             ) AS rn
                      FROM pares_auditoria_block
                      WHERE decisao_final = 1 AND unique_id_original_l IS NOT NULL
                  ) ranked
                  WHERE rn = 1
              )
        """)
        
        # Tratar lado R (quando o R é triplicata)
        con.execute("""
            UPDATE pares_auditoria_block
            SET decisao_final = 0
            WHERE decisao_final = 1
              AND unique_id_original_r IS NOT NULL
              AND unique_id_r NOT IN (
                  SELECT unique_id_r FROM (
                      SELECT unique_id_r, unique_id_original_r,
                             ROW_NUMBER() OVER (
                                 PARTITION BY unique_id_original_r
                                 ORDER BY nome_score_100 DESC,
                                          CASE WHEN ano_nascimento_r = ano_exato_idade_r THEN 0 ELSE 1 END ASC
                             ) AS rn
                      FROM pares_auditoria_block
                      WHERE decisao_final = 1 AND unique_id_original_r IS NOT NULL
                  ) ranked
                  WHERE rn = 1
              )
        """)
        
        remaining = con.execute("""
            SELECT COUNT(*) FROM pares_auditoria_block WHERE decisao_final = 1
        """).fetchone()[0]
        print(f"  After triplicata filtering: {remaining:,} pairs remaining")

    # 8. Contar pares aprovados
    num_aprovados = con.execute("SELECT COUNT(*) FROM pares_auditoria_block WHERE decisao_final = 1").fetchone()[0]
    print(f"  Approved pairs: {num_aprovados:,}")
    
    # 9. Fazer append nas tabelas acumuladas
    print(f"  Appending results to accumulated tables...")
    
    # Adicionar coluna ano_bloco se não existir
    ano_bloco_id = min(anos)  # Usar menor ano do grupo como identificador
    con.execute(f"ALTER TABLE pares_auditoria_block ADD COLUMN ano_bloco INTEGER DEFAULT {ano_bloco_id}")
    
    # Garantir que todas as colunas necessárias existem antes do INSERT
    existing_cols = [row[0] for row in con.execute("DESCRIBE pares_auditoria_block").fetchall()]
    
    # Adicionar colunas que podem estar faltando
    optional_cols = {
        'decisao_refinada': 'INTEGER',
        'decision_reason': 'VARCHAR',
        'sobrenome_faltantes_pessoa': 'INTEGER',
        'sobrenome_trocados_pessoa': 'INTEGER',
        'sobrenome_faltantes_mae': 'INTEGER',
        'sobrenome_trocados_mae': 'INTEGER',
        'sobrenome_faltantes_pai': 'INTEGER',
        'sobrenome_trocados_pai': 'INTEGER',
    }
    
    for col, dtype in optional_cols.items():
        if col not in existing_cols:
            con.execute(f"ALTER TABLE pares_auditoria_block ADD COLUMN {col} {dtype} DEFAULT NULL")
    
    # Append pares_auditoria
    con.execute("""
        INSERT INTO pares_auditoria_acumulado 
        SELECT 
            unique_id_l, unique_id_r, fonte_l, fonte_r,
            nome_std_l, nome_std_r, nome_mae_std_l, nome_mae_std_r,
            nome_pai_std_l, nome_pai_std_r,
            primeiro_nome_std_l, primeiro_nome_std_r,
            primeiro_nome_mae_std_l, primeiro_nome_mae_std_r,
            primeiro_nome_pai_std_l, primeiro_nome_pai_std_r,
            data_nascimento_std_l, data_nascimento_std_r,
            ano_nascimento_l, ano_nascimento_r,
            sexo_std_l, sexo_std_r,
            nome_score_100, mae_score_100, pai_score_100, data_score_100,
            primeiro_nome_score_100,
            primeiro_nome_mae_score_100, primeiro_nome_pai_score_100,
            primeiro_nome_grudado_score_100, primeiro_nome_mae_grudado_score_100,
            primeiro_nome_pai_grudado_score_100,
            decisao_refinada, decisao_final,
            decision_reason,
            tamanho_primeiro_nome, tamanho_primeiro_nome_mae, tamanho_primeiro_nome_pai,
            origem_idade_l, origem_idade_r, ano_exato_idade_l, ano_exato_idade_r,
            unique_id_original_l, unique_id_original_r,
            ano_bloco,
            sobrenome_faltantes_pessoa, sobrenome_trocados_pessoa,
            sobrenome_faltantes_mae, sobrenome_trocados_mae,
            sobrenome_faltantes_pai, sobrenome_trocados_pai,
            match_probability
        FROM pares_auditoria_block
    """)

    # 10. Limpar tabelas temporárias do bloco
    print(f"  Cleaning up block tables...")
    con.execute("DROP TABLE IF EXISTS master_dedup_block")
    con.execute("DROP TABLE IF EXISTS temp_predictions_block")
    con.execute("DROP TABLE IF EXISTS all_candidate_pairs_block")
    con.execute("DROP TABLE IF EXISTS pares_auditoria_block")
    
    # Limpar memória Python
    del linker
    del df_predictions
    gc.collect()
    
    available_gb = get_available_memory_gb()
    print(f"  ✓ Group {grupo_str} complete. Available memory: {available_gb:.2f} GB")
    
    monitor_set_pares_aprovados(num_aprovados)
    monitor("05_bloco_finalizado", grupo_str, block_count, num_aprovados, is_final=True)

    return num_aprovados

def _posterior_ao_obito(reg: dict, sim: dict) -> bool:
    """
    True se o registro é comprovadamente posterior ao óbito do SIM.
    Compara por dia quando os dois lados têm data completa; senão, por ano.
    Mesmo dia (ou mesmo ano, na comparação por ano) NÃO é posterior.
    Sem data utilizável em qualquer lado -> False (não gera restrição).
    """
    if reg['nd'] is not None and sim['od'] is not None:
        return reg['nd'] > sim['od']
    if reg['na'] is not None and sim['oa'] is not None:
        return reg['na'] > sim['oa']
    return False


def _particionar_cluster(nos: dict, arestas: dict):
    """
    Particiona um id_global em indivíduos.

    nos:     {unique_id: {'fonte', 'nd', 'na', 'od', 'oa'}}
             nd/na = data/ano de notificação; od/oa = data/ano de óbito
    arestas: {(a, b) com a < b: (score_pri, score_des)}  (pares aprovados)

    Papéis:
      âncora de óbito -> cada SIM (fixa)
      âncora viva     -> registros posteriores a TODOS os óbitos; os que pareiam
                         diretamente entre si formam uma âncora só (fixa)
      restrito        -> posterior a alguns óbitos: não pode ir para esses SIMs
      livre           -> anterior a todos os óbitos, ou sem data

    Retorna (final, tipo_final, pre, posterior_a):
      final       {uid: chave do grupo final}
      tipo_final  {chave: 'obito' | 'vivo' | 'sem_ancora'}
      pre         {uid: chave antes da conferência de conectividade}
      posterior_a {uid: conjunto de SIMs cujo óbito é anterior ao registro}
    """
    grafo = {u: {} for u in nos}
    for (a, b), sc in arestas.items():
        grafo[a][b] = sc
        grafo[b][a] = sc

    sims = sorted(u for u, d in nos.items() if d['fonte'] == 'SIM')

    posterior_a = {}
    for u, d in nos.items():
        if d['fonte'] == 'SIM':
            continue
        posterior_a[u] = {s for s in sims if _posterior_ao_obito(d, nos[s])}

    atrib = {}
    fixos = set()
    tipo = {}

    # Âncoras de óbito
    for s in sims:
        atrib[s] = s
        fixos.add(s)
        tipo[s] = 'obito'

    # Âncoras vivas: posteriores a todos os óbitos, agrupadas por pareamento direto
    vivos = {u for u, p in posterior_a.items() if sims and len(p) == len(sims)}
    visitados = set()
    k = 0
    for v in sorted(vivos):
        if v in visitados:
            continue
        k += 1
        chave = f"VIVO_{k}"
        tipo[chave] = 'vivo'
        pilha = [v]
        visitados.add(v)
        while pilha:
            x = pilha.pop()
            atrib[x] = chave
            fixos.add(x)
            for y in grafo[x]:
                if y in vivos and y not in visitados:
                    visitados.add(y)
                    pilha.append(y)

    def admite(u, chave):
        """Grupo de óbito só aceita quem não é posterior àquele óbito; grupo vivo aceita todos."""
        if tipo.get(chave) == 'obito':
            return chave not in posterior_a.get(u, set())
        return True

    def ancora(u, grupo, excluir):
        """Ligação mais forte de u com os demais membros do grupo (exceto 'excluir')."""
        melhor = (-1, -1)
        for v, sc in grafo[u].items():
            if v != excluir and atrib.get(v) == grupo and sc > melhor:
                melhor = sc
        return melhor

    def forca_ancora(u):
        """Ligação mais forte de u com os nós fixos do próprio grupo."""
        melhor = (-1, -1)
        g = atrib.get(u)
        for v, sc in grafo[u].items():
            if v in fixos and atrib.get(v) == g and sc > melhor:
                melhor = sc
        return melhor

    moveis = sorted(u for u in nos if u not in fixos)

    # 1) Atribuição inicial: ligação direta mais forte com um nó fixo compatível
    for u in moveis:
        melhor_g, melhor_sc = None, (-1, -1)
        for v, sc in grafo[u].items():
            if v in fixos and admite(u, atrib[v]) and sc > melhor_sc:
                melhor_g, melhor_sc = atrib[v], sc
        if melhor_g is not None:
            atrib[u] = melhor_g

    # 2) Propagação: quem ficou sem grupo herda o do vizinho atribuído mais forte e compatível
    mudou = True
    while mudou:
        mudou = False
        for u in moveis:
            if u in atrib:
                continue
            melhor_g, melhor_sc = None, (-1, -1)
            for v, sc in grafo[u].items():
                g = atrib.get(v)
                if g is not None and admite(u, g) and sc > melhor_sc:
                    melhor_g, melhor_sc = g, sc
            if melhor_g is not None:
                atrib[u] = melhor_g
                mudou = True

    # 3) Fronteiras: migra se a ligação de fora supera a âncora no próprio grupo.
    #    Nós fixos nunca migram; a data é respeitada; a cascata parte de quem migrou.
    for _ in range(50):
        estavel = True
        fronteiras = sorted(
            (a, b, sc) for (a, b), sc in arestas.items()
            if atrib.get(a) is not None and atrib.get(b) is not None and atrib[a] != atrib[b]
        )
        if not fronteiras:
            break
        for a, b, sc in fronteiras:
            ga, gb = atrib.get(a), atrib.get(b)
            if ga is None or gb is None or ga == gb:
                continue
            a_quer = a not in fixos and admite(a, gb) and sc > ancora(a, ga, b)
            b_quer = b not in fixos and admite(b, ga) and sc > ancora(b, gb, a)
            if not (a_quer or b_quer):
                continue
            if a_quer and b_quer:
                # Migra quem está mais fracamente preso à própria âncora
                if forca_ancora(b) >= forca_ancora(a):
                    mover, origem, destino = a, ga, gb
                else:
                    mover, origem, destino = b, gb, ga
            elif a_quer:
                mover, origem, destino = a, ga, gb
            else:
                mover, origem, destino = b, gb, ga

            atrib[mover] = destino
            estavel = False

            # Cascata: vizinhos que dependiam de quem migrou e podem acompanhá-lo
            for v, s_v in grafo[mover].items():
                if v in fixos or atrib.get(v) != origem or not admite(v, destino):
                    continue
                if s_v > ancora(v, origem, mover):
                    atrib[v] = destino
        if estavel:
            break

    pre = {u: atrib.get(u) for u in nos}

    # 4) Conectividade: cada grupo precisa se sustentar por pares aprovados internos.
    #    O componente que contém a âncora fica com ela; os demais viram indivíduos próprios.
    grupos = defaultdict(list)
    for u in nos:
        grupos[atrib.get(u)].append(u)

    final = {}
    tipo_final = {}
    n_solto = 0
    for chave in sorted(grupos, key=lambda c: (c is None, str(c))):
        membros = grupos[chave]
        mset = set(membros)
        vistos = set()
        for inicio in sorted(membros, key=lambda u: (u not in fixos, u)):
            if inicio in vistos:
                continue
            comp = []
            pilha = [inicio]
            vistos.add(inicio)
            while pilha:
                x = pilha.pop()
                comp.append(x)
                for y in grafo[x]:
                    if y in mset and y not in vistos:
                        vistos.add(y)
                        pilha.append(y)
            if chave is not None and any(c in fixos for c in comp):
                nova = chave
                tipo_final[nova] = tipo[chave]
            else:
                n_solto += 1
                nova = f"SOLTO_{n_solto}"
                tipo_final[nova] = 'sem_ancora'
            for x in comp:
                final[x] = nova

    return final, tipo_final, pre, posterior_a

def herdar_cpf_match(con: duckdb.DuckDBPyConnection) -> None:
    """
    Linha do CadÚnico sem CPF válido que pareou diretamente com uma linha de CPF válido na
    passada do CadÚnico passa a ser membro daquele cpf_match (em temp_clusters).
    Se pareou com mais de um CPF, fica com o de ligação mais forte (mesma força da
    desambiguação; empate pelo unique_id). Ponte por outra base não transmite o cpf_match.
    """
    cols_tc = {r[0] for r in con.execute("DESCRIBE temp_clusters").fetchall()}
    if 'cpf_match' not in cols_tc:
        return
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _heranca_cpf AS
        WITH pares AS (
            SELECT p.*,
                   (COALESCE(p.nome_score_100, 0) + COALESCE(p.data_score_100, 0)) / 2.0 AS s_pri,
                   (COALESCE(p.nome_score_100, 0) + COALESCE(p.data_score_100, 0)
                    + COALESCE(p.mae_score_100, 0) + COALESCE(p.pai_score_100, 0)) / 4.0 AS s_des
            FROM pares_auditoria_acumulado p
            WHERE p.decisao_final = 1 AND p.fonte_l = 'CADUNICO' AND p.fonte_r = 'CADUNICO'
        ),
        candidatos AS (
            SELECT a.unique_id AS sem_cpf, b.cpf_match, p.s_pri, p.s_des, b.unique_id AS outro
            FROM pares p
            JOIN temp_clusters a ON a.unique_id = p.unique_id_l AND a.cpf_match IS NULL
            JOIN temp_clusters b ON b.unique_id = p.unique_id_r AND b.cpf_match IS NOT NULL
            UNION ALL
            SELECT a.unique_id, b.cpf_match, p.s_pri, p.s_des, b.unique_id
            FROM pares p
            JOIN temp_clusters a ON a.unique_id = p.unique_id_r AND a.cpf_match IS NULL
            JOIN temp_clusters b ON b.unique_id = p.unique_id_l AND b.cpf_match IS NOT NULL
        )
        SELECT sem_cpf, cpf_match FROM candidatos
        QUALIFY row_number() OVER (PARTITION BY sem_cpf ORDER BY s_pri DESC, s_des DESC, outro) = 1
    """)
    n = con.execute("SELECT COUNT(*) FROM _heranca_cpf").fetchone()[0]
    if n:
        con.execute("""
            UPDATE temp_clusters SET cpf_match = h.cpf_match
            FROM _heranca_cpf h
            WHERE temp_clusters.unique_id = h.sem_cpf
        """)
        print(f"  CPF: {n:,} linhas do CadÚnico sem CPF válido entram no cpf_match de quem parearam")
    con.execute("DROP TABLE IF EXISTS _heranca_cpf")


def _particionar_cluster_cpf(nos: dict, arestas: dict):
    """
    Separa um id_global que tem CPF pela cadeia de força: percorre as ligações aprovadas da
    mais forte para a mais fraca e junta os dois grupos, a menos que a junção viole uma regra:
      (1) registros do mesmo CPF andam juntos (bloco indivisível; dentro dele a regra 1 vence
          as demais e gera warning);
      (2) notificação posterior a um óbito não fica com aquele SIM (por dia, ou por ano quando
          não há dia; mesmo dia/ano não conta; sem data nunca bloqueia);
      (3) dois CPFs diferentes não ficam juntos;
      (4) dois SIM não ficam juntos.
    Empate de força: ordem do unique_id. Quem não se juntou a ninguém fica sozinho
    (SIM sem par, ou vivo).

    nos:     {unique_id: {'fonte', 'nd', 'na', 'od', 'oa', 'cpf'}}
    arestas: {(a, b): (s_pri, s_des)}  (pares aprovados)
    Retorna (final {uid: chave}, tipo {chave: 'obito' | 'vivo'},
             motivo_corte {(a, b): 'dois_sim' | 'dois_cpf' | 'restricao_temporal'},
             avisos {uid: warning_cpf})
    """
    # Unidade de cada registro: o bloco do CPF ou o próprio registro
    unidade = {u: ('CPF:' + d['cpf']) if d.get('cpf') else u for u, d in nos.items()}
    membros = defaultdict(list)
    for u, k in unidade.items():
        membros[k].append(u)
    rep = {k: min(ms) for k, ms in membros.items()}

    # Warnings: conflitos dentro do bloco que o CPF venceu
    avisos = {}
    for k, ms in membros.items():
        if not k.startswith('CPF:'):
            continue
        sims = [u for u in ms if nos[u]['fonte'] == 'SIM']
        tipos = []
        if len(sims) >= 2:
            tipos.append('sim_duplicado_mesmo_cpf')
        if any(_posterior_ao_obito(nos[u], nos[s]) for u in ms if nos[u]['fonte'] != 'SIM' for s in sims):
            tipos.append('notificacao_pos_obito_mesmo_cpf')
        if tipos:
            for u in ms:
                avisos[u] = ';'.join(tipos)

    # Estado de cada grupo: SIMs, notificações e CPFs que ele contém
    pai = {k: k for k in membros}
    estado = {
        k: {'sims': [nos[u] for u in ms if nos[u]['fonte'] == 'SIM'],
            'notifs': [nos[u] for u in ms if nos[u]['fonte'] != 'SIM'],
            'cpf': k.startswith('CPF:')}
        for k, ms in membros.items()
    }

    def raiz(k):
        while pai[k] != k:
            pai[k] = pai[pai[k]]
            k = pai[k]
        return k

    def conflito(e1, e2):
        if e1['sims'] and e2['sims']:
            return 'dois_sim'
        if e1['cpf'] and e2['cpf']:
            return 'dois_cpf'
        for a, b in ((e1, e2), (e2, e1)):
            if any(_posterior_ao_obito(n, s) for n in a['notifs'] for s in b['sims']):
                return 'restricao_temporal'
        return None

    # Ligações entre unidades (a mais forte de cada par de unidades), da mais forte para a mais fraca
    lig = {}
    for (a, b), sc in arestas.items():
        ka, kb = unidade[a], unidade[b]
        if ka == kb:
            continue
        chave = (ka, kb) if rep[ka] < rep[kb] else (kb, ka)
        if chave not in lig or sc > lig[chave]:
            lig[chave] = sc
    ordem = sorted(lig.items(), key=lambda it: (-it[1][0], -it[1][1], rep[it[0][0]], rep[it[0][1]]))

    motivo_unidade = {}
    for (ka, kb), _sc in ordem:
        ra, rb = raiz(ka), raiz(kb)
        if ra == rb:
            continue
        m = conflito(estado[ra], estado[rb])
        if m:
            motivo_unidade[(ka, kb)] = m
            continue
        if rep[rb] < rep[ra]:
            ra, rb = rb, ra
        pai[rb] = ra
        estado[ra] = {'sims': estado[ra]['sims'] + estado[rb]['sims'],
                      'notifs': estado[ra]['notifs'] + estado[rb]['notifs'],
                      'cpf': estado[ra]['cpf'] or estado[rb]['cpf']}
        del estado[rb]

    final = {u: raiz(unidade[u]) for u in nos}
    tipo = {r: ('obito' if estado[r]['sims'] else 'vivo') for r in set(final.values())}
    motivo_corte = {}
    for (a, b) in arestas:
        if final[a] != final[b]:
            ka, kb = unidade[a], unidade[b]
            chave = (ka, kb) if rep[ka] < rep[kb] else (kb, ka)
            motivo_corte[(a, b)] = motivo_unidade.get(chave, 'conectividade')
    return final, tipo, motivo_corte, avisos


def desambiguar_clusters(user_config: UserConfig, con: duckdb.DuckDBPyConnection) -> None:
    """
    Divide id_global que representam mais de um indivíduo:
      - 2 ou mais registros do SIM (ninguém morre duas vezes), e/ou
      - registro com data de notificação posterior a um óbito do grupo
        (tolerância zero: mesmo dia não dispara; comparação por ano quando
        não há dia válido; sem data não dispara), e/ou
      - 2 ou mais CPFs diferentes (cpf_match) no mesmo id_global.
    id_global sem CPF: algoritmo de âncoras de sempre (_particionar_cluster).
    id_global com CPF: cadeia de força (_particionar_cluster_cpf), com os registros do mesmo
    CPF indivisíveis; conflitos dentro do bloco do CPF viram warning_cpf.
    Atualiza temp_clusters (id_global, SUB_PAR_SIM, motivo_divisao, warning_cpf)
    e pares_auditoria_acumulado (cortado_desambiguacao_sim, motivo_corte).
    """
    print("\nChecking id_global for multiple SIM records, post-death records and multiple CPFs...")

    con.execute("ALTER TABLE pares_auditoria_acumulado ADD COLUMN IF NOT EXISTS cortado_desambiguacao_sim INTEGER DEFAULT 0")
    con.execute("ALTER TABLE pares_auditoria_acumulado ADD COLUMN IF NOT EXISTS motivo_corte VARCHAR")
    con.execute("ALTER TABLE temp_clusters ADD COLUMN IF NOT EXISTS motivo_divisao VARCHAR")
    con.execute("ALTER TABLE temp_clusters ADD COLUMN IF NOT EXISTS warning_cpf VARCHAR")

    # Re-consolidação: zera marcas de corte de execuções anteriores
    con.execute("""
        UPDATE pares_auditoria_acumulado
        SET cortado_desambiguacao_sim = 0, motivo_corte = NULL
        WHERE cortado_desambiguacao_sim = 1 OR motivo_corte IS NOT NULL
    """)

    cols_tc = [r[0] for r in con.execute("DESCRIBE temp_clusters").fetchall()]
    tem_datas = 'dtnotific_std' in cols_tc and 'dtobito_std' in cols_tc
    col_notif = "t.dtnotific_std" if tem_datas else "CAST(NULL AS VARCHAR)"
    col_obito = "t.dtobito_std" if tem_datas else "CAST(NULL AS VARCHAR)"
    col_cpf = "t.cpf_match" if 'cpf_match' in cols_tc else "CAST(NULL AS VARCHAR)"
    if not tem_datas:
        print("  ⚠ temp_clusters sem colunas de data: apenas a regra de múltiplos SIM será aplicada")

    # Nós dos clusters que contêm ao menos um SIM ou 2+ CPFs, com datas convertidas
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _desamb_nos AS
        SELECT
            t.id_global,
            t.unique_id,
            t.fonte,
            CASE WHEN length({col_notif}) = 8
                 THEN CAST(try_strptime({col_notif}, '%d%m%Y') AS DATE) END AS n_data,
            TRY_CAST(right({col_notif}, 4) AS INTEGER) AS n_ano,
            CASE WHEN length({col_obito}) = 8
                 THEN CAST(try_strptime({col_obito}, '%d%m%Y') AS DATE) END AS o_data,
            TRY_CAST(right({col_obito}, 4) AS INTEGER) AS o_ano,
            {col_cpf} AS cpf_match
        FROM temp_clusters t
        WHERE t.id_global IS NOT NULL
          AND (t.id_global IN (
                   SELECT id_global FROM temp_clusters
                   WHERE fonte = 'SIM' AND id_global IS NOT NULL
               )
               OR t.id_global IN (
                   SELECT t2.id_global FROM temp_clusters t2
                   WHERE t2.id_global IS NOT NULL AND {col_cpf.replace('t.', 't2.')} IS NOT NULL
                   GROUP BY t2.id_global HAVING COUNT(DISTINCT {col_cpf.replace('t.', 't2.')}) >= 2
               ))
    """)

    # Gatilhos: 2+ SIM, notificação pós-óbito (mesma regra de _posterior_ao_obito), 2+ CPFs
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _desamb_alvo AS
        WITH sims AS (SELECT * FROM _desamb_nos WHERE fonte = 'SIM'),
             regs AS (SELECT * FROM _desamb_nos WHERE fonte <> 'SIM'),
             multi AS (
                 SELECT id_global FROM sims GROUP BY id_global HAVING COUNT(*) >= 2
             ),
             pos AS (
                 SELECT DISTINCT r.id_global
                 FROM regs r
                 JOIN sims s ON s.id_global = r.id_global
                 WHERE (r.n_data IS NOT NULL AND s.o_data IS NOT NULL AND r.n_data > s.o_data)
                    OR (NOT (r.n_data IS NOT NULL AND s.o_data IS NOT NULL)
                        AND r.n_ano IS NOT NULL AND s.o_ano IS NOT NULL
                        AND r.n_ano > s.o_ano)
             ),
             cpfs AS (
                 SELECT id_global FROM _desamb_nos WHERE cpf_match IS NOT NULL
                 GROUP BY id_global HAVING COUNT(DISTINCT cpf_match) >= 2
             )
        SELECT id_global,
               id_global IN (SELECT id_global FROM multi) AS tem_multi,
               id_global IN (SELECT id_global FROM pos)   AS tem_pos,
               id_global IN (SELECT id_global FROM cpfs)  AS tem_cpfs
        FROM (SELECT id_global FROM multi UNION SELECT id_global FROM pos UNION SELECT id_global FROM cpfs)
    """)

    n_alvo, n_multi_so, n_pos_so, n_ambos, n_cpfs = con.execute("""
        SELECT COUNT(*),
               COUNT(*) FILTER (WHERE tem_multi AND NOT tem_pos),
               COUNT(*) FILTER (WHERE tem_pos AND NOT tem_multi),
               COUNT(*) FILTER (WHERE tem_multi AND tem_pos),
               COUNT(*) FILTER (WHERE tem_cpfs)
        FROM _desamb_alvo
    """).fetchone()
    print(f"  id_global acionados: {n_alvo:,} "
          f"(multi_sim: {n_multi_so:,} | pos_obito: {n_pos_so:,} | ambos: {n_ambos:,} | "
          f"com 2+ CPFs: {n_cpfs:,})")

    if n_alvo == 0:
        con.execute("DROP TABLE IF EXISTS _desamb_nos")
        con.execute("DROP TABLE IF EXISTS _desamb_alvo")
        print("  ✓ Nenhum id_global a dividir")
        return

    con.execute("""
        CREATE OR REPLACE TEMP TABLE _desamb_nos_alvo AS
        SELECT n.* FROM _desamb_nos n
        JOIN _desamb_alvo a ON a.id_global = n.id_global
    """)

    motivos_alvo = {
        id_g: (bool(tm), bool(tp), bool(tc))
        for id_g, tm, tp, tc in con.execute(
            "SELECT id_global, tem_multi, tem_pos, tem_cpfs FROM _desamb_alvo").fetchall()
    }

    nos_por_cluster = defaultdict(dict)
    # ORDER BY: a ordem de nós e arestas decide desempates (scores iguais) na partição.
    # Sem ela, o DuckDB pode devolver as linhas em ordem diferente a cada execução.
    for id_g, uid, fonte, nd, na, od, oa, cpf in con.execute("""
        SELECT id_global, unique_id, fonte, n_data, n_ano, o_data, o_ano, cpf_match FROM _desamb_nos_alvo
        ORDER BY id_global, unique_id
    """).fetchall():
        nos_por_cluster[id_g][uid] = {'fonte': fonte, 'nd': nd, 'na': na, 'od': od, 'oa': oa, 'cpf': cpf}

    # Arestas aprovadas entre nós do mesmo cluster-alvo (maior força se o par se repetir)
    arestas_por_cluster = defaultdict(dict)
    for id_g, uid_l, uid_r, s_pri, s_des in con.execute("""
        SELECT nl.id_global, p.unique_id_l, p.unique_id_r,
               (COALESCE(p.nome_score_100, 0) + COALESCE(p.data_score_100, 0)) / 2.0 AS s_pri,
               (COALESCE(p.nome_score_100, 0) + COALESCE(p.data_score_100, 0)
                + COALESCE(p.mae_score_100, 0) + COALESCE(p.pai_score_100, 0)) / 4.0 AS s_des
        FROM pares_auditoria_acumulado p
        JOIN _desamb_nos_alvo nl ON nl.unique_id = p.unique_id_l
        JOIN _desamb_nos_alvo nr ON nr.unique_id = p.unique_id_r AND nr.id_global = nl.id_global
        WHERE p.decisao_final = 1
        ORDER BY nl.id_global, p.unique_id_l, p.unique_id_r, s_pri, s_des
    """).fetchall():
        chave = (uid_l, uid_r) if uid_l < uid_r else (uid_r, uid_l)
        sc = (s_pri, s_des)
        if chave not in arestas_por_cluster[id_g] or sc > arestas_por_cluster[id_g][chave]:
            arestas_por_cluster[id_g][chave] = sc

    updates = []   # (unique_id, novo_id_global, motivo_divisao)
    cortes = []    # (uid_a, uid_b, motivo_corte)
    avisos_cpf = {}  # unique_id -> warning_cpf
    n_divididos = 0
    n_divididos_cpf = 0
    cont_grupos = {'obito': 0, 'vivo': 0, 'sem_ancora': 0}
    cont_cortes = {'ancora_sim': 0, 'restricao_temporal': 0, 'conectividade': 0, 'dois_sim': 0, 'dois_cpf': 0}
    ordem_tipo = {'obito': 0, 'vivo': 1, 'sem_ancora': 2}

    for id_glob in sorted(nos_por_cluster):
        nos = nos_por_cluster[id_glob]
        arestas = arestas_por_cluster.get(id_glob, {})
        com_cpf = any(d['cpf'] for d in nos.values())
        if com_cpf:
            final, tipo_final, motivo_corte_cpf, avisos = _particionar_cluster_cpf(nos, arestas)
            avisos_cpf.update(avisos)
        else:
            final, tipo_final, pre, posterior_a = _particionar_cluster(nos, arestas)

        chaves = set(final.values())
        if len(chaves) <= 1:
            continue
        n_divididos += 1
        n_divididos_cpf += int(com_cpf)

        membros_por_chave = defaultdict(list)
        for u, c in final.items():
            membros_por_chave[c].append(u)
        chaves_ord = sorted(chaves, key=lambda c: (ordem_tipo[tipo_final[c]], min(membros_por_chave[c])))
        novo_id = {c: f"{id_glob}_{i:02d}" for i, c in enumerate(chaves_ord, start=1)}
        for c in chaves:
            cont_grupos[tipo_final[c]] += 1

        tem_multi, tem_pos, tem_cpfs = motivos_alvo[id_glob]
        if com_cpf:
            motivo = ';'.join(m for m, ok in (('multi_cpf', tem_cpfs), ('multi_sim', tem_multi),
                                              ('pos_obito', tem_pos)) if ok)
        else:
            motivo = 'ambos' if (tem_multi and tem_pos) else ('multi_sim' if tem_multi else 'pos_obito')
        for u, c in final.items():
            updates.append((u, novo_id[c], motivo))

        for (a, b) in arestas:
            ga, gb = final[a], final[b]
            if ga == gb:
                continue
            if com_cpf:
                mc = motivo_corte_cpf[(a, b)]
            elif (tipo_final.get(gb) == 'obito' and gb in posterior_a.get(a, set())) or \
                 (tipo_final.get(ga) == 'obito' and ga in posterior_a.get(b, set())):
                mc = 'restricao_temporal'
            elif pre.get(a) is not None and pre.get(a) == pre.get(b):
                mc = 'conectividade'
            else:
                mc = 'ancora_sim'
            cortes.append((a, b, mc))
            cont_cortes[mc] += 1

    # Gravação em lote
    if updates:
        df_upd = pl.DataFrame({
            'unique_id': [u[0] for u in updates],
            'novo_id_global': [u[1] for u in updates],
            'motivo_divisao': [u[2] for u in updates],
        })
        con.register('_desamb_updates', df_upd.to_arrow())
        con.execute("""
            UPDATE temp_clusters
            SET id_global = upd.novo_id_global,
                SUB_PAR_SIM = 1,
                motivo_divisao = upd.motivo_divisao
            FROM _desamb_updates upd
            WHERE temp_clusters.unique_id = upd.unique_id
        """)
        con.unregister('_desamb_updates')

    if avisos_cpf:
        df_av = pl.DataFrame({'unique_id': list(avisos_cpf.keys()), 'warning_cpf': list(avisos_cpf.values())})
        con.register('_desamb_avisos', df_av.to_arrow())
        con.execute("""
            UPDATE temp_clusters SET warning_cpf = av.warning_cpf
            FROM _desamb_avisos av
            WHERE temp_clusters.unique_id = av.unique_id
        """)
        con.unregister('_desamb_avisos')

    if cortes:
        df_cortes = pl.DataFrame({
            'uid_a': [c[0] for c in cortes],
            'uid_b': [c[1] for c in cortes],
            'motivo': [c[2] for c in cortes],
        })
        con.register('_desamb_cortes', df_cortes.to_arrow())
        for lado_l, lado_r in (('uid_a', 'uid_b'), ('uid_b', 'uid_a')):
            con.execute(f"""
                UPDATE pares_auditoria_acumulado AS p
                SET cortado_desambiguacao_sim = 1, motivo_corte = c.motivo
                FROM _desamb_cortes c
                WHERE p.decisao_final = 1
                  AND p.unique_id_l = c.{lado_l}
                  AND p.unique_id_r = c.{lado_r}
            """)
        con.unregister('_desamb_cortes')

    con.execute("DROP TABLE IF EXISTS _desamb_nos")
    con.execute("DROP TABLE IF EXISTS _desamb_alvo")
    con.execute("DROP TABLE IF EXISTS _desamb_nos_alvo")

    # Conferência final: nenhum id_global com 2+ SIM de pessoas diferentes
    # (dois SIM com o mesmo CPF ficam juntos pela regra 1 e saem com warning_cpf)
    violacoes = con.execute(f"""
        SELECT COUNT(*) FROM (
            SELECT t.id_global FROM temp_clusters t
            WHERE t.fonte = 'SIM' AND t.id_global IS NOT NULL
            GROUP BY t.id_global HAVING COUNT(DISTINCT COALESCE({col_cpf}, t.unique_id)) >= 2
        )
    """).fetchone()[0]
    if violacoes:
        print(f"  ⚠ ATENÇÃO: {violacoes:,} id_global ainda com 2+ SIM após a desambiguação. Verificar.")

    print(f"  ✓ id_global divididos: {n_divididos:,} ({n_divididos_cpf:,} com CPF) -> "
          f"{sum(cont_grupos.values()):,} novos id_global")
    print(f"    Grupos: óbito {cont_grupos['obito']:,} | vivo {cont_grupos['vivo']:,} | "
          f"sem âncora {cont_grupos['sem_ancora']:,}")
    print(f"    Pares cortados: ancora_sim {cont_cortes['ancora_sim']:,} | "
          f"restricao_temporal {cont_cortes['restricao_temporal']:,} | "
          f"conectividade {cont_cortes['conectividade']:,} | "
          f"dois_sim {cont_cortes['dois_sim']:,} | dois_cpf {cont_cortes['dois_cpf']:,}")
    if avisos_cpf:
        print(f"    warning_cpf: {len(avisos_cpf):,} registros (conflito dentro do bloco de um CPF)")

def consolidate_results(user_config: UserConfig, con: duckdb.DuckDBPyConnection) -> None:
    """
    Consolidate all block results: run Union-Find clustering and generate final outputs.
    """
    print("\n" + "="*60)
    print("CONSOLIDATING RESULTS FROM ALL BLOCKS")
    print("="*60)
    
    results_folder = Path(user_config.results_folder)
    
    # 1. Estatísticas gerais
    total_pares = con.execute("SELECT COUNT(*) FROM pares_auditoria_acumulado").fetchone()[0]
    total_aprovados = con.execute("SELECT COUNT(*) FROM pares_auditoria_acumulado WHERE decisao_final = 1").fetchone()[0]
    
    print(f"\nTotal pairs evaluated: {total_pares:,}")
    print(f"Total approved pairs: {total_aprovados:,}")
    
    if total_aprovados == 0:
        print("\n⚠ WARNING: No approved pairs found!")
        print("  Skipping clustering. Saving empty results...")
        
        # Salvar pares_auditoria vazio ou com o que tem
        audit_path = results_folder / "pares_auditoria.parquet"
        con.execute(f"COPY pares_auditoria_acumulado TO '{audit_path}' (FORMAT PARQUET)")
        print(f"  Saved: {audit_path}")
        return
    
    # 2. Clustering com Union-Find
    print("\nApplying Union-Find clustering...")
    
    pares_aprovados = con.execute("""
        SELECT DISTINCT unique_id_l, unique_id_r
        FROM pares_auditoria_acumulado
        WHERE decisao_final = 1
    """).fetchall()
    
    print(f"  Processing {len(pares_aprovados):,} approved pairs...")
    
    uf = UnionFind()
    for id_l, id_r in pares_aprovados:
        uf.union(id_l, id_r)

    # CPF: registros com o mesmo cpf_match são a mesma pessoa (ligação determinística).
    # No modo idade entra só a variante do ano exato (_t0), para não ligar as triplicatas entre si.
    base_path = results_folder / "base_padronizada_pre_dedup.parquet"
    cols_base = {row[0] for row in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{base_path}')").fetchall()}
    if 'cpf_match' in cols_base:
        ligacoes_cpf = con.execute(f"""
            SELECT cpf_match, unique_id FROM read_parquet('{base_path}')
            WHERE cpf_match IS NOT NULL
              AND (unique_id_original IS NULL OR right(unique_id, 3) = '_t0')
            ORDER BY cpf_match, unique_id
        """).fetchall()
        primeiro = {}
        n_ligacoes = 0
        for cpf_match, uid in ligacoes_cpf:
            if cpf_match in primeiro:
                uf.union(primeiro[cpf_match], uid)
                n_ligacoes += 1
            else:
                primeiro[cpf_match] = uid
        print(f"  CPF: {n_ligacoes:,} ligações determinísticas por cpf_match")
    
    clusters_dict = uf.get_clusters()

    # Representante canônico: o menor unique_id de cada cluster. A raiz do Union-Find
    # depende da ordem em que os pares chegam (que o DuckDB não garante); com o menor
    # unique_id, cluster_id e a numeração de id_global ficam iguais a cada execução.
    menor_por_raiz = {}
    for uid, raiz in clusters_dict.items():
        if raiz not in menor_por_raiz or uid < menor_por_raiz[raiz]:
            menor_por_raiz[raiz] = uid
    clusters_dict = {uid: menor_por_raiz[raiz] for uid, raiz in clusters_dict.items()}
    
    num_clusters = len(set(clusters_dict.values()))
    print(f"  Found {num_clusters:,} unique clusters")
    print(f"  Covering {len(clusters_dict):,} unique IDs")
    
    # 3. Criar tabela de clusters
    df_clusters = pl.DataFrame({
    'unique_id': list(clusters_dict.keys()),
    'cluster_id': list(clusters_dict.values())
    })
    con.register('temp_clusters_pl', df_clusters.to_arrow())
    con.execute("CREATE OR REPLACE TABLE temp_clusters_final AS SELECT * FROM temp_clusters_pl")
    con.unregister('temp_clusters_pl')
    
    # 4. Gerar id_global sequencial único
    print("\nGenerating global IDs...")
    
    num_digits = max(2, len(str(num_clusters)))
    
    con.execute(f"""
        CREATE OR REPLACE TABLE cluster_id_mapping AS
        SELECT 
            cluster_id,
            'cluster_' || LPAD(CAST(ROW_NUMBER() OVER (ORDER BY cluster_id) AS VARCHAR), {num_digits}, '0') AS id_global
        FROM (SELECT DISTINCT cluster_id FROM temp_clusters_final)
    """)
    
    con.execute("""
        ALTER TABLE temp_clusters_final ADD COLUMN id_global VARCHAR;
        
        UPDATE temp_clusters_final
        SET id_global = (
            SELECT m.id_global
            FROM cluster_id_mapping m
            WHERE m.cluster_id = temp_clusters_final.cluster_id
        )
    """)
    
    # 5. Carregar base padronizada para gerar resultado final
    print("\nLoading standardized base for final results...")
    standardized_path = results_folder / "base_padronizada_pre_dedup.parquet"
    
    con.execute(f"""
        CREATE OR REPLACE TABLE master_dedup_final AS
        SELECT * FROM read_parquet('{standardized_path}')
    """)
    
    # 6. Criar temp_clusters com todos os registros
    cols_mdf = [r[0] for r in con.execute("DESCRIBE master_dedup_final").fetchall()]
    sel_notif = "m.dtnotific_std" if 'dtnotific_std' in cols_mdf else "CAST(NULL AS VARCHAR)"
    sel_obito = "m.dtobito_std" if 'dtobito_std' in cols_mdf else "CAST(NULL AS VARCHAR)"
    sel_cpf = "m.cpf_match" if 'cpf_match' in cols_mdf else "CAST(NULL AS VARCHAR)"
    con.execute(f"""
        CREATE OR REPLACE TABLE temp_clusters AS
        SELECT 
            m.unique_id,
            m.unique_id_original,
            m.fonte,
            m.nome_std,
            m.nome_mae_std,
            m.nome_pai_std,
            {sel_notif} AS dtnotific_std,
            {sel_obito} AS dtobito_std,
            {sel_cpf} AS cpf_match,
            c.cluster_id,
            c.id_global,
            0 AS SUB_PAR_SIM,
            CAST(NULL AS VARCHAR) AS motivo_divisao,
            CAST(NULL AS VARCHAR) AS warning_cpf
        FROM master_dedup_final m
        LEFT JOIN temp_clusters_final c ON m.unique_id = c.unique_id
    """)

    # 6.4. CadÚnico sem CPF válido que pareou direto com uma linha de CPF herda o cpf_match
    herdar_cpf_match(con)

    # 6.5. Desambiguação: múltiplos SIM, registros posteriores ao óbito e múltiplos CPFs
    desambiguar_clusters(user_config, con)

    # Registros que ficaram sozinhos no seu id_global após a divisão
    # deixam de contar como "com match"
    con.execute("""
        UPDATE temp_clusters SET cluster_id = NULL
        WHERE id_global IN (
            SELECT id_global FROM temp_clusters
            WHERE id_global IS NOT NULL
            GROUP BY id_global HAVING COUNT(*) = 1
        )
    """)

    # CadÚnico: só conta como "com match" a ligação com outra base. Linha do CadÚnico cujo
    # id_global só tem CadÚnico (mesmo CPF ou par CadÚnico x CadÚnico) fica sem cluster_id,
    # mas mantém o id_global do grupo
    con.execute("""
        UPDATE temp_clusters SET cluster_id = NULL
        WHERE fonte = 'CADUNICO'
          AND cluster_id IS NOT NULL
          AND id_global NOT IN (
              SELECT id_global FROM temp_clusters
              WHERE fonte <> 'CADUNICO' AND id_global IS NOT NULL
          )
    """)

    # 7. Atribuir id_global único para singletons
    print("Assigning unique id_global to singletons...")
    
    num_singletons = con.execute("""
        SELECT COUNT(*) FROM temp_clusters WHERE id_global IS NULL
    """).fetchone()[0]
    
    print(f"  Found {num_singletons:,} singletons")
    
    if num_singletons > 0:
        next_number = con.execute("""
            SELECT COALESCE(MAX(CAST(SPLIT_PART(REPLACE(id_global, 'cluster_', ''), '_', 1) AS INTEGER)), 0) + 1
            FROM temp_clusters
            WHERE id_global IS NOT NULL
        """).fetchone()[0]
        
        num_digits_total = max(num_digits, len(str(next_number + num_singletons)))
        
        con.execute(f"""
            CREATE OR REPLACE TABLE temp_singleton_ids AS
            SELECT 
                unique_id,
                'cluster_' || LPAD(
                    CAST({next_number} + ROW_NUMBER() OVER (ORDER BY unique_id) - 1 AS VARCHAR), 
                    {num_digits_total}, 
                    '0'
                ) AS new_id_global
            FROM temp_clusters
            WHERE id_global IS NULL
        """)
        
        con.execute("""
            UPDATE temp_clusters
            SET id_global = (
                SELECT new_id_global 
                FROM temp_singleton_ids 
                WHERE temp_singleton_ids.unique_id = temp_clusters.unique_id
            )
            WHERE id_global IS NULL
        """)
        
        print(f"  Assigned unique id_global to all singletons")
    
    # 8. Adicionar id_global ao pares_auditoria_acumulado
    print("\nAdding id_global to audit table...")

    con.execute("""
        ALTER TABLE pares_auditoria_acumulado ADD COLUMN IF NOT EXISTS id_global_l VARCHAR;
        ALTER TABLE pares_auditoria_acumulado ADD COLUMN IF NOT EXISTS id_global_r VARCHAR;
        
        UPDATE pares_auditoria_acumulado
        SET 
            id_global_l = (SELECT id_global FROM temp_clusters WHERE unique_id = pares_auditoria_acumulado.unique_id_l),
            id_global_r = (SELECT id_global FROM temp_clusters WHERE unique_id = pares_auditoria_acumulado.unique_id_r)
    """)
    
    # 9. Salvar arquivos finais em Parquet
    print("\nSaving final Parquet files...")
    
    # pares_auditoria.parquet
    audit_path = results_folder / "pares_auditoria.parquet"
    con.execute(f"COPY pares_auditoria_acumulado TO '{audit_path}' (FORMAT PARQUET)")
    print(f"  ✓ Saved: {audit_path}")
    
    # pares_c_match.parquet (apenas registros com cluster_id)
    clusters_path = results_folder / "pares_c_match.parquet"
    con.execute(f"""
        COPY (
            SELECT unique_id, unique_id_original, id_global, fonte, SUB_PAR_SIM, motivo_divisao,
                   cpf_match, warning_cpf
            FROM temp_clusters
            WHERE cluster_id IS NOT NULL
        ) TO '{clusters_path}' (FORMAT PARQUET)
    """)
    print(f"  ✓ Saved: {clusters_path}")
    
    # pares_todos.parquet
    con.execute("""
        CREATE OR REPLACE TABLE resultado_final AS
        SELECT 
            m.unique_id,
            m.unique_id_original,
            m.fonte,
            m.nome_std,
            m.nome_mae_std,
            m.nome_pai_std,
            c.cluster_id,
            c.id_global,
            CASE WHEN c.cluster_id IS NOT NULL THEN 1 ELSE 0 END AS have_match,
            c.SUB_PAR_SIM,
            c.motivo_divisao,
            c.cpf_match,
            c.warning_cpf
        FROM master_dedup_final m
        LEFT JOIN temp_clusters c ON m.unique_id = c.unique_id
        ORDER BY c.id_global NULLS LAST, m.unique_id
    """)
    
    # Adicionar variáveis pareado e pareado_sim
    con.execute("""
        ALTER TABLE resultado_final ADD COLUMN IF NOT EXISTS pareado INTEGER DEFAULT 0;
        ALTER TABLE resultado_final ADD COLUMN IF NOT EXISTS pareado_sim INTEGER DEFAULT 0;
    """)
    con.execute("""
        UPDATE resultado_final
        SET pareado = CASE
            -- CadÚnico: só conta a ligação com outra base (mesmo CPF ou par CadÚnico x CadÚnico não conta)
            WHEN fonte = 'CADUNICO' THEN
                CASE WHEN id_global IN (
                    SELECT id_global FROM resultado_final
                    WHERE fonte <> 'CADUNICO' AND id_global IS NOT NULL
                ) THEN 1 ELSE 0 END
            WHEN id_global IN (
                SELECT id_global FROM resultado_final 
                GROUP BY id_global HAVING COUNT(*) > 1
            ) THEN 1 ELSE 0 END
    """)
    con.execute("""
        UPDATE resultado_final
        SET pareado_sim = CASE 
            WHEN id_global IN (
                SELECT DISTINCT id_global FROM resultado_final 
                WHERE fonte = 'SIM'
            ) THEN 1 ELSE 0 END
    """)

    final_path = results_folder / "pares_todos.parquet"
    con.execute(f"COPY resultado_final TO '{final_path}' (FORMAT PARQUET)")
    print(f"  ✓ Saved: {final_path}")
    
    # 10. Limpar tabelas temporárias
    print("\nCleaning up temporary tables...")
    con.execute("DROP TABLE IF EXISTS temp_clusters_final")
    con.execute("DROP TABLE IF EXISTS temp_clusters")
    con.execute("DROP TABLE IF EXISTS temp_singleton_ids")
    con.execute("DROP TABLE IF EXISTS cluster_id_mapping")
    con.execute("DROP TABLE IF EXISTS resultado_final")
    con.execute("DROP TABLE IF EXISTS master_dedup_final")
    
    gc.collect()
    
    print("\n✓ Consolidation complete!")

def sql_cadunico_pareado_fora() -> str:
    """SQL com os unique_id do CadÚnico que já têm par aprovado com outra base."""
    return """
        SELECT unique_id_l AS unique_id FROM pares_auditoria_acumulado
        WHERE decisao_final = 1 AND fonte_l = 'CADUNICO' AND fonte_r <> 'CADUNICO'
        UNION
        SELECT unique_id_r FROM pares_auditoria_acumulado
        WHERE decisao_final = 1 AND fonte_r = 'CADUNICO' AND fonte_l <> 'CADUNICO'
    """


def anos_pendentes_passada_cadunico(user_config: UserConfig, con: duckdb.DuckDBPyConnection,
                                    standardized_path: Path) -> List[int]:
    """
    Anos que ainda precisam da passada do CadÚnico: anos com linhas do CadÚnico sem CPF válido
    que não parearam com nenhuma outra base nas passadas 1 e 2.
    Vazio se CADUNIC_BASE_FINAL = False ou se a base padronizada não tem CPF.
    """
    if not user_config.CADUNIC_BASE_FINAL:
        return []
    cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{standardized_path}')").fetchall()}
    if 'cpf_match' not in cols:
        return []
    tem_acumulado = con.execute("""
        SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'pares_auditoria_acumulado'
    """).fetchone()[0] > 0
    filtro_par = f"AND unique_id NOT IN ({sql_cadunico_pareado_fora()})" if tem_acumulado else ""
    anos = {r[0] for r in con.execute(f"""
        SELECT DISTINCT ano_nascimento FROM read_parquet('{standardized_path}')
        WHERE fonte = 'CADUNICO' AND origem_idade = 0 AND ano_nascimento IS NOT NULL
          AND cpf_match IS NULL {filtro_par}
    """).fetchall()}
    con.execute("CREATE TABLE IF NOT EXISTS passada_cadunico_anos (ano INTEGER)")
    feitos = {r[0] for r in con.execute("SELECT ano FROM passada_cadunico_anos").fetchall()}
    return sorted(anos - feitos)


def passada_cadunico(user_config: UserConfig, con: duckdb.DuckDBPyConnection, standardized_path: Path) -> int:
    """
    Passada do CadÚnico (só com CADUNIC_BASE_FINAL = True), depois das passadas 1 e 2.
    Linhas do CadÚnico sem CPF válido que não parearam com nenhuma outra base procuram par
    dentro do próprio CadÚnico (com e sem CPF válido), com as mesmas regras de hoje
    (blocagem por ano e sexo, filtro de nome, Splink, F1 a F3). Os pares aprovados entram na
    auditoria como os demais; quem parear com uma linha de CPF válido vai para o id_global dela.
    Retomada: os anos concluídos ficam na tabela passada_cadunico_anos.
    """
    anos = anos_pendentes_passada_cadunico(user_config, con, standardized_path)
    if not anos:
        return 0

    print("\n" + "=" * 60)
    print("PASSADA DO CADÚNICO: LINHAS SEM CPF VÁLIDO E SEM PAR COM OUTRA BASE")
    print("=" * 60)

    estimates = {a: e for a, e in estimate_memory_per_year(con, standardized_path).items() if a in anos}
    grupos = group_years_by_memory(estimates, get_available_memory_gb() * 1024, memory_percentage=0.75)

    total = 0
    processados = 0
    for grupo in grupos:
        try:
            total += process_year_block(user_config, con, grupo, standardized_path, passada=3)
            con.executemany("INSERT INTO passada_cadunico_anos VALUES (?)", [[a] for a in grupo])
            processados += 1
        except Exception as e:
            grupo_str = f"{min(grupo)}-{max(grupo)}" if len(grupo) > 1 else str(grupo[0])
            print(f"\n⚠ ERROR processing CadÚnico group {grupo_str}: {e}")
            print(f"  Continuing with next group...")
            for tabela in ['master_dedup_block', 'temp_predictions_block',
                           'all_candidate_pairs_block', 'pares_auditoria_block']:
                con.execute(f"DROP TABLE IF EXISTS {tabela}")
            gc.collect()

    print(f"\n{'='*60}")
    print("PASSADA DO CADÚNICO SUMMARY")
    print(f"{'='*60}")
    print(f"  Groups processed: {processados}/{len(grupos)}")
    print(f"  Total approved pairs (Passada CadÚnico): {total:,}")
    return total

def part3_deduplicate(user_config: UserConfig, con: duckdb.DuckDBPyConnection) -> None:
    """
    PART 3: Run deduplication using Splink - BLOCK BY BLOCK processing.
    Processes each birth year separately to manage memory usage.
    """
    
    print("\n" + "="*60)
    print("PART 3: DEDUPLICATION (BLOCK-BY-BLOCK PROCESSING)")
    print("="*60)
    
    results_folder = Path(user_config.results_folder)
    standardized_path = results_folder / "base_padronizada_pre_dedup.parquet"
    
    if not standardized_path.exists():
        raise RuntimeError(f"Standardized file not found: {standardized_path}\nRun Part 1 and Part 2 first.")
    
    # 1. Limpar memória antes de começar
    print("\nCleaning memory before deduplication...")
    
    # Dropar tabelas que não precisamos mais. Ficam o master_dedup, a auditoria e as tabelas de
    # controle da retomada (processing_metadata e master_dedup_bases): sem elas, rodar de novo na
    # mesma pasta reinsere todas as bases no master_dedup e duplica os registros.
    # duckdb_tables() lista só tabelas (o SHOW TABLES traz as views junto, e DROP TABLE numa view quebra)
    tables = con.execute("SELECT table_name FROM duckdb_tables()").fetchall()
    for table in tables:
        table_name = table[0]
        if table_name not in ['master_dedup', 'pares_auditoria_acumulado', 'passada_cadunico_anos',
                              'processing_metadata', 'master_dedup_bases']:
            print(f"  Dropping table: {table_name}")
            con.execute(f"DROP TABLE IF EXISTS {table_name}")
    
    # Dropar views também
    views = con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()
    for view in views:
        view_name = view[0]
        print(f"  Dropping view: {view_name}")
        con.execute(f"DROP VIEW IF EXISTS {view_name}")
    
    gc.collect()
    available_gb = get_available_memory_gb()
    print(f"  Available memory: {available_gb:.2f} GB")
    
    # 2. Estimar memória por ano e agrupar
    estimates = estimate_memory_per_year(con, standardized_path)
    
    available_memory_mb = get_available_memory_gb() * 1024
    year_groups = group_years_by_memory(estimates, available_memory_mb, memory_percentage=0.75)
    
    # Verificar anos já processados no DuckDB (para retomada após interrupção)
    anos_ja_processados = set()
    try:
        resultado = con.execute("""
            SELECT DISTINCT ano_nascimento_l 
            FROM pares_auditoria_acumulado
        """).fetchall()
        anos_ja_processados = {row[0] for row in resultado}
        if anos_ja_processados:
            print(f"\n{'='*60}")
            print(f"RETOMADA DETECTADA")
            print(f"{'='*60}")
            print(f"  Anos já processados: {len(anos_ja_processados)}")
            print(f"  Lista: {sorted(anos_ja_processados)}")
    except:
        pass  # Tabela não existe ainda

    # Anos da Passada 2 ja concluidos (mesma logica da P1, filtrando os pares que
    # envolvem registro so-idade: a P1 so gera pares com origem_idade=0 nos dois
    # lados; a P2 sempre tem origem_idade=1 em pelo menos um lado).
    anos_p2_concluidos = set()
    try:
        resultado_p2 = con.execute("""
            SELECT DISTINCT ano_nascimento_l 
            FROM pares_auditoria_acumulado
            WHERE origem_idade_l = 1 OR origem_idade_r = 1
        """).fetchall()
        anos_p2_concluidos = {row[0] for row in resultado_p2}
    except:
        pass  # Tabela não existe ainda

    # Filtrar grupos para remover anos já processados
    if anos_ja_processados:
        year_groups_original = year_groups
        year_groups = []
        for group in year_groups_original:
            anos_pendentes = [ano for ano in group if ano not in anos_ja_processados]
            if anos_pendentes:
                year_groups.append(anos_pendentes)
        
        print(f"  Anos restantes a processar: {sum(len(g) for g in year_groups)}")
        print(f"  Grupos restantes: {len(year_groups)}")
        print(f"{'='*60}")

    # P2 completa = nao ha registros so-idade, ou todos os anos com idade ja estao
    # concluidos na P2. So fazemos a saida antecipada quando P1 E P2 estao completas;
    # caso contrario caimos no fluxo normal (loop da P1 vazio, loop da P2 retoma).
    _anos_com_idade = set()
    try:
        _res_idade = con.execute(f"""
            SELECT DISTINCT ano_nascimento FROM read_parquet('{standardized_path}')
            WHERE origem_idade = 1
        """).fetchall()
        _anos_com_idade = {row[0] for row in _res_idade}
    except:
        pass
    _p2_completa = (not _anos_com_idade) or _anos_com_idade.issubset(anos_p2_concluidos)

    # Se todos os anos já foram processados (P1 e P2), verificar se consolidação já foi feita
    _p3_pendente = bool(anos_pendentes_passada_cadunico(user_config, con, standardized_path))
    if anos_ja_processados and not year_groups and _p2_completa and not _p3_pendente:
        print(f"\n{'='*60}")
        print("TODOS OS BLOCOS JÁ PROCESSADOS!")
        print(f"{'='*60}")
        
        # Verificar se arquivos finais de consolidação já existem
        pares_c_match_path = results_folder / "pares_c_match.parquet"
        pares_todos_path = results_folder / "pares_todos.parquet"
        
        if pares_c_match_path.exists() and pares_todos_path.exists():
            print("  Arquivos de consolidação já existem:")
            print(f"    - {pares_c_match_path}")
            print(f"    - {pares_todos_path}")
            print("  Pulando para criar_bases_finais()...")
            return
        else:
            print("  Arquivos de consolidação NÃO existem. Executando consolidate_results()...")
            consolidate_results(user_config, con)
            return

    total_records = con.execute(f"SELECT COUNT(*) FROM read_parquet('{standardized_path}')").fetchone()[0]
    print(f"\nTotal records to process: {total_records:,}")
    
    # Verificar se existem registros com idade
    tem_registros_idade = con.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{standardized_path}') WHERE origem_idade = 1
    """).fetchone()[0] > 0
    
    # ================================================================
    # PASSADA 1: Deduplicação com nome + data de nascimento
    # ================================================================
    print("\n" + "="*60)
    print("PASSADA 1: DEDUPLICATION WITH BIRTH DATE")
    print("="*60)
    
    # 3. Inicializar tabelas de append
    print("\nInitializing append tables...")
    init_append_tables(con)
    
    # 4. Processar cada grupo de anos (apenas registros com data de nascimento)
    total_aprovados_p1 = 0
    grupos_processados_p1 = 0
    
    for group in year_groups:
        try:
            aprovados = process_year_block(user_config, con, group, standardized_path, passada=1)
            total_aprovados_p1 += aprovados
            grupos_processados_p1 += 1
        except Exception as e:
            grupo_str = f"{min(group)}-{max(group)}" if len(group) > 1 else str(group[0])
            print(f"\n⚠ ERROR processing group {grupo_str}: {e}")
            print(f"  Continuing with next group...")
            con.execute("DROP TABLE IF EXISTS master_dedup_block")
            con.execute("DROP TABLE IF EXISTS temp_predictions_block")
            con.execute("DROP TABLE IF EXISTS all_candidate_pairs_block")
            con.execute("DROP TABLE IF EXISTS pares_auditoria_block")
            gc.collect()
            continue
    
    print(f"\n{'='*60}")
    print(f"PASSADA 1 SUMMARY")
    print(f"{'='*60}")
    print(f"  Groups processed: {grupos_processados_p1}/{len(year_groups)}")
    print(f"  Total approved pairs (Passada 1): {total_aprovados_p1:,}")
    
    # ================================================================
    # PASSADA 2: Incorporação de registros com idade
    # ================================================================
    total_aprovados_p2 = 0
    
    if tem_registros_idade:
        print("\n" + "="*60)
        print("PASSADA 2: DEDUPLICATION WITH AGE-ONLY RECORDS")
        print("="*60)
        
        # Recalcular grupos de anos considerando TODOS os registros (idade inclusa)
        estimates_p2 = estimate_memory_per_year(con, standardized_path)
        available_memory_mb_p2 = get_available_memory_gb() * 1024
        year_groups_p2 = group_years_by_memory(estimates_p2, available_memory_mb_p2, memory_percentage=0.75)
        
        # Filtrar para manter apenas grupos que têm registros com idade
        anos_com_idade = set()
        result = con.execute(f"""
            SELECT DISTINCT ano_nascimento FROM read_parquet('{standardized_path}') WHERE origem_idade = 1
        """).fetchall()
        anos_com_idade = {row[0] for row in result}
        
        year_groups_p2 = [
            [ano for ano in group if ano in anos_com_idade and ano not in anos_p2_concluidos]
            for group in year_groups_p2
        ]
        year_groups_p2 = [g for g in year_groups_p2 if g]  # Remover grupos vazios (e anos ja concluidos na P2)
        
        print(f"\nYear groups with age-only records: {len(year_groups_p2)}")
        
        grupos_processados_p2 = 0
        
        for group in year_groups_p2:
            try:
                aprovados = process_year_block(user_config, con, group, standardized_path, passada=2)
                total_aprovados_p2 += aprovados
                grupos_processados_p2 += 1
            except Exception as e:
                grupo_str = f"{min(group)}-{max(group)}" if len(group) > 1 else str(group[0])
                print(f"\n⚠ ERROR processing group {grupo_str}: {e}")
                print(f"  Continuing with next group...")
                con.execute("DROP TABLE IF EXISTS master_dedup_block")
                con.execute("DROP TABLE IF EXISTS temp_predictions_block")
                con.execute("DROP TABLE IF EXISTS all_candidate_pairs_block")
                con.execute("DROP TABLE IF EXISTS pares_auditoria_block")
                gc.collect()
                continue
        
        print(f"\n{'='*60}")
        print(f"PASSADA 2 SUMMARY")
        print(f"{'='*60}")
        print(f"  Groups processed: {grupos_processados_p2}/{len(year_groups_p2)}")
        print(f"  Total approved pairs (Passada 2): {total_aprovados_p2:,}")
    
    # PASSADA DO CADÚNICO (só com CADUNIC_BASE_FINAL = True)
    total_aprovados_p3 = passada_cadunico(user_config, con, standardized_path)

    print(f"\n{'='*60}")
    print(f"TOTAL SUMMARY")
    print(f"{'='*60}")
    print(f"  Total approved pairs: {total_aprovados_p1 + total_aprovados_p2 + total_aprovados_p3:,}")
    
    # 5. Consolidar resultados
    consolidate_results(user_config, con)
    
    print(f"\n✓ Part 3 complete!")
    print(f"  Results saved in: {user_config.results_folder}/")

# ========================================================================================
# PART 4: TRUE PAIRS DECISION REFINEMENT - Decisions made by Dayan Oliveira manual refinement
# ========================================================================================
# Applies rule-based decision logic to refine Splink predictions, particularly for borderline
# pairs that fall between automatic accept/reject thresholds. Rules were developed through
# manual review of match patterns in Brazilian health databases.
#
# MAIN RESPONSIBILITIES:
# 1. FILTER BORDERLINE PAIRS: Select pairs between predict and cluster thresholds
# 2. APPLY DECISION RULES: Use avaliar_par_refinado() heuristics based on score patterns
# 3. RECLASSIFY PAIRS: Override Splink decisions for specific score combinations
# 4. GENERATE REFINED OUTPUT: Create pares_auditoria_block/pares_auditoria_acumulado with updated decisions

def calcular_sobrenome_overlap(user_config: UserConfig, con: duckdb.DuckDBPyConnection, table_name: str = "pares_auditoria_block") -> None:
    """
    Calcula a proporção de sobrenomes compartilhados entre pares usando DuckDB.
    
    Passo 1: Greedy matching via Levenshtein (tokens length > 1 dos dois lados)
    Passo 2: Tokens que sobraram — abreviações (length = 1) vs primeira letra de nomes completos
    
    Só calcula para pares na faixa 69.6-90 com preenchimento dos dois lados.
    Gera 3 colunas: sobrenome_ratio_pessoa, sobrenome_ratio_mae, sobrenome_ratio_pai
    """
    # Adicionar colunas de resultado
    for col in ['sobrenome_faltantes_pessoa', 'sobrenome_trocados_pessoa',
                'sobrenome_faltantes_mae', 'sobrenome_trocados_mae',
                'sobrenome_faltantes_pai', 'sobrenome_trocados_pai']:
        con.execute(f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {col} INTEGER DEFAULT NULL")
    
    def gerar_sql_sobrenome(campo_l, campo_r, coluna_score, coluna_faltantes, coluna_trocados,
                            max_iteracoes=10):
        """
        Executa cálculo de overlap de sobrenomes com iteração até estabilizar.
        
        Diferente da versão anterior (uma passada gulosa), agora itera até que
        nenhuma rodada produza novos matches, com teto de max_iteracoes (default 10).
        
        Resolve casos onde greedy míope descarta tokens que poderiam casar
        em uma segunda passada. Exemplo: "h d d moura" vs "hugo dias duarte moura":
          - Rodada 1: moura↔moura, h↔hugo, d↔dias (segundo d descartado pelo greedy)
          - Rodada 2: d↔duarte (agora sem disputa)
        """
        # Sufixo único para tabelas temporárias (evita colisão entre campos)
        sufixo = coluna_faltantes.replace("sobrenome_faltantes_", "")
        tt_pares = f"tt_pares_{sufixo}"
        tt_tokens_l = f"tt_tokens_l_{sufixo}"
        tt_tokens_r = f"tt_tokens_r_{sufixo}"
        tt_matches = f"tt_matches_{sufixo}"

        # ===== SETUP: extrai tokens e cria tabelas persistentes =====
        # Pares-alvo (apenas pares na faixa de score elegível)
        con.execute(f"DROP TABLE IF EXISTS {tt_pares}")
        con.execute(f"""
            CREATE TEMP TABLE {tt_pares} AS
            SELECT unique_id_l, unique_id_r,
                   {campo_l} AS nome_l,
                   {campo_r} AS nome_r
            FROM {table_name}
            WHERE {coluna_score} >= {user_config.threshold_nome * 100}
              AND {coluna_score} <= 95
              AND {campo_l} IS NOT NULL
              AND {campo_r} IS NOT NULL
              AND TRIM({campo_l}) != ''
              AND TRIM({campo_r}) != ''
              AND length({campo_l}) - length(replace({campo_l}, ' ', '')) >= 1
              AND length({campo_r}) - length(replace({campo_r}, ' ', '')) >= 1
        """)

        # Tokens L: posição > 1 (exclui primeiro nome), filtra preposições
        con.execute(f"DROP TABLE IF EXISTS {tt_tokens_l}")
        con.execute(f"""
            CREATE TEMP TABLE {tt_tokens_l} AS
            WITH pos AS (
                SELECT p.unique_id_l, p.unique_id_r,
                       unnest(string_split(p.nome_l, ' ')) AS token,
                       unnest(range(1, len(string_split(p.nome_l, ' ')) + 1)) AS pos
                FROM {tt_pares} p
            )
            SELECT unique_id_l, unique_id_r, token AS token_l, pos AS pos_l
            FROM pos
            WHERE pos > 1 AND length(token) > 0
              AND UPPER(token) NOT IN ('DE', 'DA', 'DO', 'DOS', 'DAS')
        """)

        # Tokens R: posição > 1, filtra preposições (espelha tokens_l)
        con.execute(f"DROP TABLE IF EXISTS {tt_tokens_r}")
        con.execute(f"""
            CREATE TEMP TABLE {tt_tokens_r} AS
            WITH pos AS (
                SELECT p.unique_id_l, p.unique_id_r,
                       unnest(string_split(p.nome_r, ' ')) AS token,
                       unnest(range(1, len(string_split(p.nome_r, ' ')) + 1)) AS pos
                FROM {tt_pares} p
            )
            SELECT unique_id_l, unique_id_r, token AS token_r, pos AS pos_r
            FROM pos
            WHERE pos > 1 AND length(token) > 0
              AND UPPER(token) NOT IN ('DE', 'DA', 'DO', 'DOS', 'DAS')
        """)

        # Tabela de matches acumulados (vazia no início; cada rodada adiciona)
        con.execute(f"DROP TABLE IF EXISTS {tt_matches}")
        con.execute(f"""
            CREATE TEMP TABLE {tt_matches} (
                unique_id_l VARCHAR,
                unique_id_r VARCHAR,
                pos_l INTEGER,
                pos_r INTEGER
            )
        """)

        # Contagem de preposições filtradas por lado (para heurística do 'd' órfão)
        tt_prep_l = f"tt_prep_l_{sufixo}"
        tt_prep_r = f"tt_prep_r_{sufixo}"
        con.execute(f"DROP TABLE IF EXISTS {tt_prep_l}")
        con.execute(f"""
            CREATE TEMP TABLE {tt_prep_l} AS
            WITH pos AS (
                SELECT p.unique_id_l, p.unique_id_r,
                       unnest(string_split(p.nome_l, ' ')) AS token,
                       unnest(range(1, len(string_split(p.nome_l, ' ')) + 1)) AS pos
                FROM {tt_pares} p
            )
            SELECT unique_id_l, unique_id_r, COUNT(*) AS n_prep_l
            FROM pos
            WHERE pos > 1 AND length(token) > 0
              AND UPPER(token) IN ('DE', 'DA', 'DO', 'DOS', 'DAS')
            GROUP BY unique_id_l, unique_id_r
        """)
        con.execute(f"DROP TABLE IF EXISTS {tt_prep_r}")
        con.execute(f"""
            CREATE TEMP TABLE {tt_prep_r} AS
            WITH pos AS (
                SELECT p.unique_id_l, p.unique_id_r,
                       unnest(string_split(p.nome_r, ' ')) AS token,
                       unnest(range(1, len(string_split(p.nome_r, ' ')) + 1)) AS pos
                FROM {tt_pares} p
            )
            SELECT unique_id_l, unique_id_r, COUNT(*) AS n_prep_r
            FROM pos
            WHERE pos > 1 AND length(token) > 0
              AND UPPER(token) IN ('DE', 'DA', 'DO', 'DOS', 'DAS')
            GROUP BY unique_id_l, unique_id_r
        """)

        # ===== LOOP: iterar até estabilizar ou atingir max_iteracoes =====
        for iteracao in range(1, max_iteracoes + 1):
            # SQL único que faz Passo 1 (Lev) + Passo 2a + Passo 2b sobre as SOBRAS atuais
            # (tokens ainda não casados em iterações anteriores)
            sql_rodada = f"""
                INSERT INTO {tt_matches} (unique_id_l, unique_id_r, pos_l, pos_r)
                WITH sobras_l AS (
                    SELECT l.unique_id_l, l.unique_id_r, l.token_l, l.pos_l
                    FROM {tt_tokens_l} l
                    LEFT JOIN {tt_matches} m
                      ON l.unique_id_l = m.unique_id_l
                     AND l.unique_id_r = m.unique_id_r
                     AND l.pos_l = m.pos_l
                    WHERE m.pos_l IS NULL
                ),
                sobras_r AS (
                    SELECT r.unique_id_l, r.unique_id_r, r.token_r, r.pos_r
                    FROM {tt_tokens_r} r
                    LEFT JOIN {tt_matches} m
                      ON r.unique_id_l = m.unique_id_l
                     AND r.unique_id_r = m.unique_id_r
                     AND r.pos_r = m.pos_r
                    WHERE m.pos_r IS NULL
                ),
                -- ========== PASSO 1: Lev (tokens len > 1 dos dois lados) ==========
                cross_scores AS (
                    SELECT
                        l.unique_id_l, l.unique_id_r,
                        l.pos_l, r.pos_r,
                        LEAST(length(l.token_l), length(r.token_r)) AS min_len,
                        (1.0 - CAST(levenshtein(l.token_l, r.token_r) AS FLOAT)
                             / GREATEST(length(l.token_l), length(r.token_r))) * 100 AS lev_score
                    FROM sobras_l l
                    JOIN sobras_r r
                      ON l.unique_id_l = r.unique_id_l AND l.unique_id_r = r.unique_id_r
                    WHERE length(l.token_l) > 1 AND length(r.token_r) > 1
                ),
                scores_filtrados AS (
                    SELECT * FROM cross_scores
                    WHERE lev_score >= CASE WHEN min_len <= 3 THEN 65.0 ELSE 60.0 END
                ),
                best_per_l AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY unique_id_l, unique_id_r, pos_l ORDER BY lev_score DESC, pos_r
                    ) AS rn_l
                    FROM scores_filtrados
                ),
                best_greedy AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY unique_id_l, unique_id_r, pos_r ORDER BY lev_score DESC, pos_l
                    ) AS rn_r
                    FROM best_per_l WHERE rn_l = 1
                ),
                matches_lev AS (
                    SELECT unique_id_l, unique_id_r, pos_l, pos_r
                    FROM best_greedy WHERE rn_r = 1
                ),
                -- Sobras após Lev (para abreviação)
                sobras_l_apos_lev AS (
                    SELECT sl.* FROM sobras_l sl
                    LEFT JOIN matches_lev m
                      ON sl.unique_id_l = m.unique_id_l
                     AND sl.unique_id_r = m.unique_id_r
                     AND sl.pos_l = m.pos_l
                    WHERE m.pos_l IS NULL
                ),
                sobras_r_apos_lev AS (
                    SELECT sr.* FROM sobras_r sr
                    LEFT JOIN matches_lev m
                      ON sr.unique_id_l = m.unique_id_l
                     AND sr.unique_id_r = m.unique_id_r
                     AND sr.pos_r = m.pos_r
                    WHERE m.pos_r IS NULL
                ),
                -- ========== PASSO 2a: Abreviação L (len=1) vs R (len>1), mesma inicial ==========
                abrev_l_candidates AS (
                    SELECT sl.unique_id_l, sl.unique_id_r, sl.pos_l, sr.pos_r
                    FROM sobras_l_apos_lev sl
                    JOIN sobras_r_apos_lev sr
                      ON sl.unique_id_l = sr.unique_id_l AND sl.unique_id_r = sr.unique_id_r
                    WHERE length(sl.token_l) = 1 AND length(sr.token_r) > 1
                      AND sl.token_l = left(sr.token_r, 1)
                ),
                abrev_l_greedy1 AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY unique_id_l, unique_id_r, pos_l ORDER BY pos_r
                    ) AS rn_l
                    FROM abrev_l_candidates
                ),
                abrev_l_greedy2 AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY unique_id_l, unique_id_r, pos_r ORDER BY pos_l
                    ) AS rn_r
                    FROM abrev_l_greedy1 WHERE rn_l = 1
                ),
                matches_abrev_lr AS (
                    SELECT unique_id_l, unique_id_r, pos_l, pos_r
                    FROM abrev_l_greedy2 WHERE rn_r = 1
                ),
                -- Sobras após Lev + Abreviação L→R
                sobras_l_apos_abrev_lr AS (
                    SELECT sl.* FROM sobras_l_apos_lev sl
                    LEFT JOIN matches_abrev_lr m
                      ON sl.unique_id_l = m.unique_id_l
                     AND sl.unique_id_r = m.unique_id_r
                     AND sl.pos_l = m.pos_l
                    WHERE m.pos_l IS NULL
                ),
                sobras_r_apos_abrev_lr AS (
                    SELECT sr.* FROM sobras_r_apos_lev sr
                    LEFT JOIN matches_abrev_lr m
                      ON sr.unique_id_l = m.unique_id_l
                     AND sr.unique_id_r = m.unique_id_r
                     AND sr.pos_r = m.pos_r
                    WHERE m.pos_r IS NULL
                ),
                -- ========== PASSO 2b: Abreviação R (len=1) vs L (len>1), mesma inicial ==========
                abrev_r_candidates AS (
                    SELECT sl.unique_id_l, sl.unique_id_r, sl.pos_l, sr.pos_r
                    FROM sobras_r_apos_abrev_lr sr
                    JOIN sobras_l_apos_abrev_lr sl
                      ON sr.unique_id_l = sl.unique_id_l AND sr.unique_id_r = sl.unique_id_r
                    WHERE length(sr.token_r) = 1 AND length(sl.token_l) > 1
                      AND sr.token_r = left(sl.token_l, 1)
                ),
                abrev_r_greedy1 AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY unique_id_l, unique_id_r, pos_r ORDER BY pos_l
                    ) AS rn_r
                    FROM abrev_r_candidates
                ),
                abrev_r_greedy2 AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY unique_id_l, unique_id_r, pos_l ORDER BY pos_r
                    ) AS rn_l
                    FROM abrev_r_greedy1 WHERE rn_r = 1
                ),
                matches_abrev_rl AS (
                    SELECT unique_id_l, unique_id_r, pos_l, pos_r
                    FROM abrev_r_greedy2 WHERE rn_l = 1
                ),
                -- Sobras após Lev + Abreviação L→R + Abreviação R→L
                sobras_l_apos_abrev_rl AS (
                    SELECT sl.* FROM sobras_l_apos_abrev_lr sl
                    LEFT JOIN matches_abrev_rl m
                      ON sl.unique_id_l = m.unique_id_l
                     AND sl.unique_id_r = m.unique_id_r
                     AND sl.pos_l = m.pos_l
                    WHERE m.pos_l IS NULL
                ),
                sobras_r_apos_abrev_rl AS (
                    SELECT sr.* FROM sobras_r_apos_abrev_lr sr
                    LEFT JOIN matches_abrev_rl m
                      ON sr.unique_id_l = m.unique_id_l
                     AND sr.unique_id_r = m.unique_id_r
                     AND sr.pos_r = m.pos_r
                    WHERE m.pos_r IS NULL
                ),
                -- ========== PASSO 2c: Iniciais idênticas (L len=1 vs R len=1, mesmo caractere) ==========
                inicial_candidates AS (
                    SELECT sl.unique_id_l, sl.unique_id_r, sl.pos_l, sr.pos_r
                    FROM sobras_l_apos_abrev_rl sl
                    JOIN sobras_r_apos_abrev_rl sr
                      ON sl.unique_id_l = sr.unique_id_l AND sl.unique_id_r = sr.unique_id_r
                    WHERE length(sl.token_l) = 1 AND length(sr.token_r) = 1
                      AND sl.token_l = sr.token_r
                ),
                inicial_greedy1 AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY unique_id_l, unique_id_r, pos_l ORDER BY pos_r
                    ) AS rn_l
                    FROM inicial_candidates
                ),
                inicial_greedy2 AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY unique_id_l, unique_id_r, pos_r ORDER BY pos_l
                    ) AS rn_r
                    FROM inicial_greedy1 WHERE rn_l = 1
                ),
                matches_inicial AS (
                    SELECT unique_id_l, unique_id_r, pos_l, pos_r
                    FROM inicial_greedy2 WHERE rn_r = 1
                )
                -- Unir os 4 conjuntos de novos matches da rodada
                SELECT unique_id_l, unique_id_r, pos_l, pos_r FROM matches_lev
                UNION ALL
                SELECT unique_id_l, unique_id_r, pos_l, pos_r FROM matches_abrev_lr
                UNION ALL
                SELECT unique_id_l, unique_id_r, pos_l, pos_r FROM matches_abrev_rl
                UNION ALL
                SELECT unique_id_l, unique_id_r, pos_l, pos_r FROM matches_inicial
            """
            antes = con.execute(f"SELECT COUNT(*) FROM {tt_matches}").fetchone()[0]
            con.execute(sql_rodada)
            depois = con.execute(f"SELECT COUNT(*) FROM {tt_matches}").fetchone()[0]
            novos = depois - antes

            if novos == 0:
                # Convergiu: nenhuma rodada nova trouxe match
                break
        else:
            # Atingiu max_iteracoes sem convergir (pouco provável; loga só para auditoria)
            print(f"      [WARN] gerar_sql_sobrenome({sufixo}): atingiu max_iteracoes={max_iteracoes}")

        # ===== UPDATE FINAL: aplica n_faltantes e n_trocados na tabela principal =====
        # Inclui heurística do 'd' órfão: se sobrar token 'd' em um lado e houver
        # preposição (DE/DA/DO/DOS/DAS) filtrada no outro lado, desconta esse 'd'
        # da contagem de sobras (até min(d_orfaos, n_preposicoes_outro_lado)).
        con.execute(f"""
            UPDATE {table_name}
            SET {coluna_faltantes} = sub.n_faltantes,
                {coluna_trocados} = sub.n_trocados
            FROM (
                WITH contagem_tokens_l AS (
                    SELECT unique_id_l, unique_id_r, COUNT(*) AS n_tokens_l
                    FROM {tt_tokens_l} GROUP BY unique_id_l, unique_id_r
                ),
                contagem_tokens_r AS (
                    SELECT unique_id_l, unique_id_r, COUNT(*) AS n_tokens_r
                    FROM {tt_tokens_r} GROUP BY unique_id_l, unique_id_r
                ),
                total_matches AS (
                    SELECT unique_id_l, unique_id_r, COUNT(*) AS n_matches
                    FROM {tt_matches} GROUP BY unique_id_l, unique_id_r
                ),
                -- Tokens 'd' órfãos por lado (sobras de tokens cujo valor é 'd')
                d_orfaos_l AS (
                    SELECT l.unique_id_l, l.unique_id_r, COUNT(*) AS n_d_l
                    FROM {tt_tokens_l} l
                    LEFT JOIN {tt_matches} m
                      ON l.unique_id_l = m.unique_id_l
                     AND l.unique_id_r = m.unique_id_r
                     AND l.pos_l = m.pos_l
                    WHERE m.pos_l IS NULL
                      AND l.token_l = 'd'
                    GROUP BY l.unique_id_l, l.unique_id_r
                ),
                d_orfaos_r AS (
                    SELECT r.unique_id_l, r.unique_id_r, COUNT(*) AS n_d_r
                    FROM {tt_tokens_r} r
                    LEFT JOIN {tt_matches} m
                      ON r.unique_id_l = m.unique_id_l
                     AND r.unique_id_r = m.unique_id_r
                     AND r.pos_r = m.pos_r
                    WHERE m.pos_r IS NULL
                      AND r.token_r = 'd'
                    GROUP BY r.unique_id_l, r.unique_id_r
                ),
                ajustes AS (
                    SELECT cl.unique_id_l, cl.unique_id_r,
                           cl.n_tokens_l - COALESCE(m.n_matches, 0) AS restos_l_raw,
                           cr.n_tokens_r - COALESCE(m.n_matches, 0) AS restos_r_raw,
                           COALESCE(dl.n_d_l, 0) AS n_d_l,
                           COALESCE(dr.n_d_r, 0) AS n_d_r,
                           COALESCE(pl.n_prep_l, 0) AS n_prep_l,
                           COALESCE(pr.n_prep_r, 0) AS n_prep_r
                    FROM contagem_tokens_l cl
                    JOIN contagem_tokens_r cr
                      ON cl.unique_id_l = cr.unique_id_l AND cl.unique_id_r = cr.unique_id_r
                    LEFT JOIN total_matches m
                      ON cl.unique_id_l = m.unique_id_l AND cl.unique_id_r = m.unique_id_r
                    LEFT JOIN d_orfaos_l dl
                      ON cl.unique_id_l = dl.unique_id_l AND cl.unique_id_r = dl.unique_id_r
                    LEFT JOIN d_orfaos_r dr
                      ON cl.unique_id_l = dr.unique_id_l AND cl.unique_id_r = dr.unique_id_r
                    LEFT JOIN {tt_prep_l} pl
                      ON cl.unique_id_l = pl.unique_id_l AND cl.unique_id_r = pl.unique_id_r
                    LEFT JOIN {tt_prep_r} pr
                      ON cl.unique_id_l = pr.unique_id_l AND cl.unique_id_r = pr.unique_id_r
                )
                SELECT unique_id_l, unique_id_r,
                       ABS(
                           (restos_l_raw - LEAST(n_d_l, n_prep_r))
                           -
                           (restos_r_raw - LEAST(n_d_r, n_prep_l))
                       ) AS n_faltantes,
                       LEAST(
                           restos_l_raw - LEAST(n_d_l, n_prep_r),
                           restos_r_raw - LEAST(n_d_r, n_prep_l)
                       ) AS n_trocados
                FROM ajustes
            ) sub
            WHERE {table_name}.unique_id_l = sub.unique_id_l
              AND {table_name}.unique_id_r = sub.unique_id_r
        """)

        # ===== CLEANUP =====
        con.execute(f"DROP TABLE IF EXISTS {tt_pares}")
        con.execute(f"DROP TABLE IF EXISTS {tt_tokens_l}")
        con.execute(f"DROP TABLE IF EXISTS {tt_tokens_r}")
        con.execute(f"DROP TABLE IF EXISTS {tt_matches}")
        con.execute(f"DROP TABLE IF EXISTS {tt_prep_l}")
        con.execute(f"DROP TABLE IF EXISTS {tt_prep_r}")
    
    # Executar para pessoa, mãe e pai
    print("    Calculating surname overlap for nome...")
    gerar_sql_sobrenome('nome_std_l', 'nome_std_r', 'nome_score_100', 'sobrenome_faltantes_pessoa', 'sobrenome_trocados_pessoa')
    
    print("    Calculating surname overlap for mae...")
    gerar_sql_sobrenome('nome_mae_std_l', 'nome_mae_std_r', 'mae_score_100', 'sobrenome_faltantes_mae', 'sobrenome_trocados_mae')
    
    print("    Calculating surname overlap for pai...")
    gerar_sql_sobrenome('nome_pai_std_l', 'nome_pai_std_r', 'pai_score_100', 'sobrenome_faltantes_pai', 'sobrenome_trocados_pai')
    
    # Log
    for col_falt, col_troc, label in [
        ('sobrenome_faltantes_pessoa', 'sobrenome_trocados_pessoa', 'pessoa'),
        ('sobrenome_faltantes_mae', 'sobrenome_trocados_mae', 'mae'),
        ('sobrenome_faltantes_pai', 'sobrenome_trocados_pai', 'pai')
    ]:
        stats = con.execute(f"""
            SELECT COUNT({col_falt}) AS calculados,
                   AVG({col_falt}) AS media_falt,
                   AVG({col_troc}) AS media_troc
            FROM {table_name}
            WHERE {col_falt} IS NOT NULL
        """).fetchone()
        if stats[0] > 0:
            print(f"    Surname overlap {label}: {stats[0]:,} pairs, avg faltantes: {stats[1]:.2f}, avg trocados: {stats[2]:.2f}")


def apply_refinement_block(user_config: UserConfig, con: duckdb.DuckDBPyConnection, 
                           linker: Linker, table_name: str = "pares_auditoria_block") -> None:
    """Apply refinement via sequential filter pipeline (F1 → F2 → F3).
    
    Operates entirely in DuckDB SQL — no data leaves the database.
    Updates pares_auditoria_block with decisao_refinada and decision_reason.
    """
    
    print("  Applying refinement (filter pipeline)...")
    
    # Verificar se há pares
    total_pares = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    if total_pares == 0:
        print("  No pairs to refine")
        return
    
    print(f"  Total pairs entering pipeline: {total_pares:,}")
    
    # Adicionar colunas de trabalho e resultado
    con.execute(f"""
        ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS nome_score FLOAT;
        ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS mae_score FLOAT;
        ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS pai_score FLOAT;
        ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS data_score FLOAT;
        ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS decisao_refinada INTEGER DEFAULT 0;
        ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS decision_reason VARCHAR DEFAULT NULL;
    """)
    
    # Preparar scores de trabalho (equivalente ao fill_null(0))
    con.execute(f"""
        UPDATE {table_name} SET
            nome_score = COALESCE(nome_score_100, 0),
            mae_score = COALESCE(mae_score_100, 0),
            pai_score = COALESCE(pai_score_100, 0),
            data_score = COALESCE(data_score_100, 0)
    """)
    
    # Detectar se existe coluna origem_idade
    colunas = [row[0] for row in con.execute(f"DESCRIBE {table_name}").fetchall()]
    tem_coluna_idade = "origem_idade_l" in colunas
    
    # Condição base para fluxo principal (registros com data de nascimento)
    if tem_coluna_idade:
        filtro_principal = "AND origem_idade_l = 0 AND origem_idade_r = 0"
        filtro_idade = "AND (origem_idade_l = 1 OR origem_idade_r = 1)"
    else:
        filtro_principal = ""
        filtro_idade = ""
    
    # Thresholds do user_config (usados em F2 e F3, ambos fluxos)
    score_faixa_b_min = user_config.threshold_nome_faixa_b_min * 100
    score_faixa_c_min = user_config.threshold_nome_faixa_c_min * 100
    score_abreviacao = user_config.threshold_nome_abreviacao * 100
    
    th_a_3 = user_config.threshold_primnome_faixa_a_tam3
    th_a_5 = user_config.threshold_primnome_faixa_a_tam5
    th_a_8 = user_config.threshold_primnome_faixa_a_tam8
    th_a_max = user_config.threshold_primnome_faixa_a_tammax
    th_bc_3 = user_config.threshold_primnome_faixa_bc_tam3
    th_bc_5 = user_config.threshold_primnome_faixa_bc_tam5
    th_bc_8 = user_config.threshold_primnome_faixa_bc_tam8
    th_bc_max = user_config.threshold_primnome_faixa_bc_tammax
    
    max_sob_falt_pessoa = user_config.max_sobrenome_faltante_pessoa
    max_sob_troc_pessoa = user_config.max_sobrenome_trocado_pessoa
    max_sob_falt_pais = user_config.max_sobrenome_faltante_pais
    max_sob_troc_pais = user_config.max_sobrenome_trocado_pais
    th_grudado = user_config.threshold_sobrenome_grudado_total

    # Repescagem F3 (entidade-a-entidade): nome completo sem espaços, Levenshtein normalizado *100 >= th_grudado.
    # Guarda contra NULL e divisao por zero. So flipa reprovado->aprovado; nunca o contrario.
    def _resc_grudado(campo_l, campo_r):
        return (
            f"({campo_l} IS NOT NULL AND {campo_r} IS NOT NULL "
            f"AND length(replace(CAST({campo_l} AS VARCHAR),' ','')) > 0 "
            f"AND length(replace(CAST({campo_r} AS VARCHAR),' ','')) > 0 "
            f"AND (1.0 - CAST(levenshtein(replace(CAST({campo_l} AS VARCHAR),' ',''), replace(CAST({campo_r} AS VARCHAR),' ','')) AS FLOAT) "
            f"/ CAST(GREATEST(length(replace(CAST({campo_l} AS VARCHAR),' ','')), length(replace(CAST({campo_r} AS VARCHAR),' ',''))) AS FLOAT)) * 100 >= {th_grudado})"
        )
    resc_pessoa = _resc_grudado('nome_std_l', 'nome_std_r')
    resc_mae = _resc_grudado('nome_mae_std_l', 'nome_mae_std_r')
    resc_pai = _resc_grudado('nome_pai_std_l', 'nome_pai_std_r')
    
    # ================================================================
    # FLUXO PRINCIPAL (com data de nascimento)
    # ================================================================
    count_principal = con.execute(f"""
        SELECT COUNT(*) FROM {table_name} WHERE 1=1 {filtro_principal}
    """).fetchone()[0]
    
    if count_principal > 0:
        print(f"    Fluxo principal: {count_principal:,} pairs")
        
        # --- F1: Nome × Data × Pais ---
        # Marcar aprovados F1
        con.execute(f"""
            UPDATE {table_name}
            SET decisao_refinada = 1, decision_reason = 'Aprovado F1'
            WHERE decisao_refinada = 0 {filtro_principal}
            AND (
                -- Condição 1: nome∈[50,85), pais nulos ou <15, data==100
                (
                    nome_score >= 50 AND nome_score < 85
                    AND (mae_score IS NULL OR mae_score < 15)
                    AND (pai_score IS NULL OR pai_score < 15)
                    AND data_score = 100
                )
                OR
                -- Condição 2: nome∈[50,85), algum pai≥50, data≥85
                (
                    nome_score >= 50 AND nome_score < 85
                    AND (mae_score >= 50 OR pai_score >= 50)
                    AND data_score >= 85
                )
                OR
                -- Condição 3: nome≥85, data≥85
                (
                    nome_score >= 85 AND data_score >= 85
                )
            )
            -- Pré-requisito: mãe e pai NÃO podem estar em [15,50)
            AND NOT (mae_score IS NOT NULL AND mae_score >= 15 AND mae_score < 50)
            AND NOT (pai_score IS NOT NULL AND pai_score >= 15 AND pai_score < 50)
        """)
        
        # Marcar motivos de drop para quem NÃO passou F1
        con.execute(f"""
            UPDATE {table_name}
            SET decision_reason = CASE
                WHEN mae_score IS NOT NULL AND mae_score >= 15 AND mae_score < 50
                    THEN 'F1: mae_score>=15 e <50'
                WHEN pai_score IS NOT NULL AND pai_score >= 15 AND pai_score < 50
                    THEN 'F1: pai_score>=15 e <50'
                WHEN nome_score < 50
                    THEN 'F1: nome_score<50'
                WHEN nome_score >= 50 AND nome_score < 85
                    AND (mae_score IS NULL OR mae_score < 15)
                    AND (pai_score IS NULL OR pai_score < 15)
                    AND data_score < 100
                    THEN 'F1: nome em [50,85) e pais nulos/missing e data!=100'
                WHEN nome_score >= 50 AND nome_score < 85
                    AND (mae_score >= 50 OR pai_score >= 50)
                    AND data_score < 85
                    THEN 'F1: nome em [50,85) e pai/mae>=50 e data<85'
                WHEN nome_score >= 85 AND data_score < 85
                    THEN 'F1: nome>=85 e data<85'
                ELSE 'F1: motivo nao classificado'
            END
            WHERE decisao_refinada = 0 {filtro_principal}
            AND decision_reason IS NULL
        """)
        
        kept_f1 = con.execute(f"""
            SELECT COUNT(*) FROM {table_name} WHERE decisao_refinada = 1 {filtro_principal}
        """).fetchone()[0]
        dropped_f1 = count_principal - kept_f1
        print(f"    F1: {kept_f1:,} kept, {dropped_f1:,} dropped")
        
        # --- F2: Primeiro nome (pessoa, mãe, pai) ---
        if kept_f1 > 0:
            # Calcular sobrenome overlap para aprovados F1
            con.execute(f"""
                CREATE OR REPLACE TABLE temp_sobrenome_input AS
                SELECT t.* FROM {table_name} t
                WHERE t.decisao_refinada = 1 {filtro_principal}
            """)
            
            calcular_sobrenome_overlap(user_config, con, "temp_sobrenome_input")
            
            # Garantir que colunas de sobrenome existem na tabela principal
            for col_sob in ['sobrenome_faltantes_pessoa', 'sobrenome_trocados_pessoa',
                            'sobrenome_faltantes_mae', 'sobrenome_trocados_mae',
                            'sobrenome_faltantes_pai', 'sobrenome_trocados_pai']:
                con.execute(f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {col_sob} INTEGER DEFAULT NULL")
            
            # Trazer sobrenome de volta para tabela principal
            con.execute(f"""
                UPDATE {table_name}
                SET 
                    sobrenome_faltantes_pessoa = s.sobrenome_faltantes_pessoa,
                    sobrenome_trocados_pessoa = s.sobrenome_trocados_pessoa,
                    sobrenome_faltantes_mae = s.sobrenome_faltantes_mae,
                    sobrenome_trocados_mae = s.sobrenome_trocados_mae,
                    sobrenome_faltantes_pai = s.sobrenome_faltantes_pai,
                    sobrenome_trocados_pai = s.sobrenome_trocados_pai
                FROM temp_sobrenome_input s
                WHERE {table_name}.unique_id_l = s.unique_id_l
                AND {table_name}.unique_id_r = s.unique_id_r
            """)
            con.execute("DROP TABLE IF EXISTS temp_sobrenome_input")
                      
            # F2: Rejeitar por primeiro nome
            # Um par é rejeitado se qualquer campo (pessoa, mae, pai) tem primeiro nome
            # abaixo do threshold dinâmico e não é caso de abreviação
            con.execute(f"""
                UPDATE {table_name}
                SET decisao_refinada = 0,
                    decision_reason = CASE
                        -- Rejeita pessoa
                        WHEN (
                            COALESCE(tamanho_primeiro_nome, 0) > 0
                            AND COALESCE(primeiro_nome_score_100, -1) >= 0
                            AND COALESCE(primeiro_nome_score_100, -1) < (
                                CASE 
                                    WHEN nome_score < {score_faixa_b_min} THEN -- Faixa A
                                        CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_a_3}
                                             WHEN tamanho_primeiro_nome <= 5 THEN {th_a_5}
                                             WHEN tamanho_primeiro_nome <= 8 THEN {th_a_8}
                                             ELSE {th_a_max} END
                                    ELSE -- Faixa B/C
                                        CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_bc_3}
                                             WHEN tamanho_primeiro_nome <= 5 THEN {th_bc_5}
                                             WHEN tamanho_primeiro_nome <= 8 THEN {th_bc_8}
                                             ELSE {th_bc_max} END
                                END
                            )
                            AND COALESCE(primeiro_nome_grudado_score_100, -1) < (
                                CASE 
                                    WHEN nome_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_a_3}
                                             WHEN tamanho_primeiro_nome <= 5 THEN {th_a_5}
                                             WHEN tamanho_primeiro_nome <= 8 THEN {th_a_8}
                                             ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_bc_3}
                                             WHEN tamanho_primeiro_nome <= 5 THEN {th_bc_5}
                                             WHEN tamanho_primeiro_nome <= 8 THEN {th_bc_8}
                                             ELSE {th_bc_max} END
                                END
                            )
                            AND NOT (
                                nome_score >= {score_abreviacao}
                                AND (
                                    (length(COALESCE(primeiro_nome_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_std_r,'')) > 1 AND COALESCE(primeiro_nome_std_l,'') = left(COALESCE(primeiro_nome_std_r,''), 1))
                                    OR (length(COALESCE(primeiro_nome_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_std_l,'')) > 1 AND COALESCE(primeiro_nome_std_r,'') = left(COALESCE(primeiro_nome_std_l,''), 1))
                                )
                            )
                        ) THEN 'F2: primeiro nome pessoa abaixo do threshold'
                        -- Rejeita mae
                        WHEN (
                            mae_score >= 15
                            AND COALESCE(tamanho_primeiro_nome_mae, 0) > 0
                            AND COALESCE(primeiro_nome_mae_score_100, -1) >= 0
                            AND COALESCE(primeiro_nome_mae_score_100, -1) < (
                                CASE 
                                    WHEN mae_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_a_3}
                                             WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_a_5}
                                             WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_a_8}
                                             ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_bc_3}
                                             WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_bc_5}
                                             WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_bc_8}
                                             ELSE {th_bc_max} END
                                END
                            )
                            AND COALESCE(primeiro_nome_mae_grudado_score_100, -1) < (
                                CASE 
                                    WHEN mae_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_a_3}
                                             WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_a_5}
                                             WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_a_8}
                                             ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_bc_3}
                                             WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_bc_5}
                                             WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_bc_8}
                                             ELSE {th_bc_max} END
                                END
                            )
                            AND NOT (
                                mae_score >= {score_abreviacao}
                                AND (
                                    (length(COALESCE(primeiro_nome_mae_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_mae_std_r,'')) > 1 AND COALESCE(primeiro_nome_mae_std_l,'') = left(COALESCE(primeiro_nome_mae_std_r,''), 1))
                                    OR (length(COALESCE(primeiro_nome_mae_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_mae_std_l,'')) > 1 AND COALESCE(primeiro_nome_mae_std_r,'') = left(COALESCE(primeiro_nome_mae_std_l,''), 1))
                                )
                            )
                        ) THEN 'F2: primeiro nome mae abaixo do threshold'
                        -- Rejeita pai
                        WHEN (
                            pai_score >= 15
                            AND COALESCE(tamanho_primeiro_nome_pai, 0) > 0
                            AND COALESCE(primeiro_nome_pai_score_100, -1) >= 0
                            AND COALESCE(primeiro_nome_pai_score_100, -1) < (
                                CASE 
                                    WHEN pai_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_a_3}
                                             WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_a_5}
                                             WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_a_8}
                                             ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_bc_3}
                                             WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_bc_5}
                                             WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_bc_8}
                                             ELSE {th_bc_max} END
                                END
                            )
                            AND COALESCE(primeiro_nome_pai_grudado_score_100, -1) < (
                                CASE 
                                    WHEN pai_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_a_3}
                                             WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_a_5}
                                             WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_a_8}
                                             ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_bc_3}
                                             WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_bc_5}
                                             WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_bc_8}
                                             ELSE {th_bc_max} END
                                END
                            )
                            AND NOT (
                                pai_score >= {score_abreviacao}
                                AND (
                                    (length(COALESCE(primeiro_nome_pai_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_pai_std_r,'')) > 1 AND COALESCE(primeiro_nome_pai_std_l,'') = left(COALESCE(primeiro_nome_pai_std_r,''), 1))
                                    OR (length(COALESCE(primeiro_nome_pai_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_pai_std_l,'')) > 1 AND COALESCE(primeiro_nome_pai_std_r,'') = left(COALESCE(primeiro_nome_pai_std_l,''), 1))
                                )
                            )
                        ) THEN 'F2: primeiro nome pai abaixo do threshold'
                        ELSE NULL
                    END
                WHERE decisao_refinada = 1 {filtro_principal}
                AND (
                    -- Pessoa
                    (
                        COALESCE(tamanho_primeiro_nome, 0) > 0
                        AND COALESCE(primeiro_nome_score_100, -1) >= 0
                        AND COALESCE(primeiro_nome_score_100, -1) < (
                            CASE 
                                WHEN nome_score < {score_faixa_b_min} THEN
                                    CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_a_3}
                                         WHEN tamanho_primeiro_nome <= 5 THEN {th_a_5}
                                         WHEN tamanho_primeiro_nome <= 8 THEN {th_a_8}
                                         ELSE {th_a_max} END
                                ELSE
                                    CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_bc_3}
                                         WHEN tamanho_primeiro_nome <= 5 THEN {th_bc_5}
                                         WHEN tamanho_primeiro_nome <= 8 THEN {th_bc_8}
                                         ELSE {th_bc_max} END
                            END
                        )
                        AND COALESCE(primeiro_nome_grudado_score_100, -1) < (
                            CASE 
                                WHEN nome_score < {score_faixa_b_min} THEN
                                    CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_a_3}
                                         WHEN tamanho_primeiro_nome <= 5 THEN {th_a_5}
                                         WHEN tamanho_primeiro_nome <= 8 THEN {th_a_8}
                                         ELSE {th_a_max} END
                                ELSE
                                    CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_bc_3}
                                         WHEN tamanho_primeiro_nome <= 5 THEN {th_bc_5}
                                         WHEN tamanho_primeiro_nome <= 8 THEN {th_bc_8}
                                         ELSE {th_bc_max} END
                            END
                        )
                        AND NOT (
                            nome_score >= {score_abreviacao}
                            AND (
                                (length(COALESCE(primeiro_nome_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_std_r,'')) > 1 AND COALESCE(primeiro_nome_std_l,'') = left(COALESCE(primeiro_nome_std_r,''), 1))
                                OR (length(COALESCE(primeiro_nome_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_std_l,'')) > 1 AND COALESCE(primeiro_nome_std_r,'') = left(COALESCE(primeiro_nome_std_l,''), 1))
                            )
                        )
                    )
                    OR
                    -- Mae
                    (
                        mae_score >= 15
                        AND COALESCE(tamanho_primeiro_nome_mae, 0) > 0
                        AND COALESCE(primeiro_nome_mae_score_100, -1) >= 0
                        AND COALESCE(primeiro_nome_mae_score_100, -1) < (
                            CASE 
                                WHEN mae_score < {score_faixa_b_min} THEN
                                    CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_a_3}
                                         WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_a_5}
                                         WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_a_8}
                                         ELSE {th_a_max} END
                                ELSE
                                    CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_bc_3}
                                         WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_bc_5}
                                         WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_bc_8}
                                         ELSE {th_bc_max} END
                            END
                        )
                        AND COALESCE(primeiro_nome_mae_grudado_score_100, -1) < (
                            CASE 
                                WHEN mae_score < {score_faixa_b_min} THEN
                                    CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_a_3}
                                         WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_a_5}
                                         WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_a_8}
                                         ELSE {th_a_max} END
                                ELSE
                                    CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_bc_3}
                                         WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_bc_5}
                                         WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_bc_8}
                                         ELSE {th_bc_max} END
                            END
                        )
                        AND NOT (
                            mae_score >= {score_abreviacao}
                            AND (
                                (length(COALESCE(primeiro_nome_mae_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_mae_std_r,'')) > 1 AND COALESCE(primeiro_nome_mae_std_l,'') = left(COALESCE(primeiro_nome_mae_std_r,''), 1))
                                OR (length(COALESCE(primeiro_nome_mae_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_mae_std_l,'')) > 1 AND COALESCE(primeiro_nome_mae_std_r,'') = left(COALESCE(primeiro_nome_mae_std_l,''), 1))
                            )
                        )
                    )
                    OR
                    -- Pai
                    (
                        pai_score >= 15
                        AND COALESCE(tamanho_primeiro_nome_pai, 0) > 0
                        AND COALESCE(primeiro_nome_pai_score_100, -1) >= 0
                        AND COALESCE(primeiro_nome_pai_score_100, -1) < (
                            CASE 
                                WHEN pai_score < {score_faixa_b_min} THEN
                                    CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_a_3}
                                         WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_a_5}
                                         WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_a_8}
                                         ELSE {th_a_max} END
                                ELSE
                                    CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_bc_3}
                                         WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_bc_5}
                                         WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_bc_8}
                                         ELSE {th_bc_max} END
                            END
                        )
                        AND COALESCE(primeiro_nome_pai_grudado_score_100, -1) < (
                            CASE 
                                WHEN pai_score < {score_faixa_b_min} THEN
                                    CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_a_3}
                                         WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_a_5}
                                         WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_a_8}
                                         ELSE {th_a_max} END
                                ELSE
                                    CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_bc_3}
                                         WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_bc_5}
                                         WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_bc_8}
                                         ELSE {th_bc_max} END
                            END
                        )
                        AND NOT (
                            pai_score >= {score_abreviacao}
                            AND (
                                (length(COALESCE(primeiro_nome_pai_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_pai_std_r,'')) > 1 AND COALESCE(primeiro_nome_pai_std_l,'') = left(COALESCE(primeiro_nome_pai_std_r,''), 1))
                                OR (length(COALESCE(primeiro_nome_pai_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_pai_std_l,'')) > 1 AND COALESCE(primeiro_nome_pai_std_r,'') = left(COALESCE(primeiro_nome_pai_std_l,''), 1))
                            )
                        )
                    )
                )
            """)
            
            kept_f2 = con.execute(f"""
                SELECT COUNT(*) FROM {table_name} WHERE decisao_refinada = 1 {filtro_principal}
            """).fetchone()[0]
            dropped_f2 = kept_f1 - kept_f2
            print(f"    F2: {kept_f2:,} kept, {dropped_f2:,} dropped")
        
        # --- F3: Sobrenomes ---
        kept_after_f2 = con.execute(f"""
            SELECT COUNT(*) FROM {table_name} WHERE decisao_refinada = 1 {filtro_principal}
        """).fetchone()[0]
        
        if kept_after_f2 > 0:  
            con.execute(f"""
                UPDATE {table_name}
                SET decisao_refinada = 0,
                    decision_reason = CASE
                        -- Pessoa
                        WHEN sobrenome_faltantes_pessoa IS NOT NULL AND NOT {resc_pessoa} AND (
                            (nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_pessoa > 0 OR sobrenome_trocados_pessoa > 0))
                            OR
                            (nome_score >= {score_faixa_b_min} AND nome_score < {score_faixa_c_min} AND (sobrenome_faltantes_pessoa > {max_sob_falt_pessoa} OR sobrenome_trocados_pessoa > {max_sob_troc_pessoa}))
                        ) THEN 'F3: sobrenome pessoa insuficiente'
                        -- Mae
                        WHEN sobrenome_faltantes_mae IS NOT NULL AND NOT {resc_mae} AND (
                            (mae_score >= 50 AND mae_score < {score_faixa_b_min} AND nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_mae > 0 OR sobrenome_trocados_mae > 0))
                            OR
                            (mae_score >= 50 AND mae_score < {score_faixa_b_min} AND nome_score >= {score_faixa_b_min} AND (sobrenome_faltantes_mae > {max_sob_falt_pais} OR sobrenome_trocados_mae > {max_sob_troc_pais} OR (sobrenome_faltantes_mae > 0 AND sobrenome_trocados_mae > 0)))
                            OR
                            (mae_score >= {score_faixa_b_min} AND mae_score < {score_faixa_c_min} AND (sobrenome_faltantes_mae > {max_sob_falt_pais} OR sobrenome_trocados_mae > {max_sob_troc_pais} OR (sobrenome_faltantes_mae > 0 AND sobrenome_trocados_mae > 0)))
                        ) THEN 'F3: sobrenome mae insuficiente'
                        -- Pai
                        WHEN sobrenome_faltantes_pai IS NOT NULL AND NOT {resc_pai} AND (
                            (pai_score >= 50 AND pai_score < {score_faixa_b_min} AND nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_pai > 0 OR sobrenome_trocados_pai > 0))
                            OR
                            (pai_score >= 50 AND pai_score < {score_faixa_b_min} AND nome_score >= {score_faixa_b_min} AND (sobrenome_faltantes_pai > {max_sob_falt_pais} OR sobrenome_trocados_pai > {max_sob_troc_pais} OR (sobrenome_faltantes_pai > 0 AND sobrenome_trocados_pai > 0)))
                            OR
                            (pai_score >= {score_faixa_b_min} AND pai_score < {score_faixa_c_min} AND (sobrenome_faltantes_pai > {max_sob_falt_pais} OR sobrenome_trocados_pai > {max_sob_troc_pais} OR (sobrenome_faltantes_pai > 0 AND sobrenome_trocados_pai > 0)))
                        ) THEN 'F3: sobrenome pai insuficiente'
                        ELSE NULL
                    END
                WHERE decisao_refinada = 1 {filtro_principal}
                AND (
                    -- Pessoa insuficiente
                    (sobrenome_faltantes_pessoa IS NOT NULL AND NOT {resc_pessoa} AND (
                        (nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_pessoa > 0 OR sobrenome_trocados_pessoa > 0))
                        OR (nome_score >= {score_faixa_b_min} AND nome_score < {score_faixa_c_min} AND (sobrenome_faltantes_pessoa > {max_sob_falt_pessoa} OR sobrenome_trocados_pessoa > {max_sob_troc_pessoa}))
                    ))
                    OR
                    -- Mae insuficiente
                    (sobrenome_faltantes_mae IS NOT NULL AND NOT {resc_mae} AND (
                        (mae_score >= 50 AND mae_score < {score_faixa_b_min} AND nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_mae > 0 OR sobrenome_trocados_mae > 0))
                        OR (mae_score >= 50 AND mae_score < {score_faixa_b_min} AND nome_score >= {score_faixa_b_min} AND (sobrenome_faltantes_mae > {max_sob_falt_pais} OR sobrenome_trocados_mae > {max_sob_troc_pais} OR (sobrenome_faltantes_mae > 0 AND sobrenome_trocados_mae > 0)))
                        OR (mae_score >= {score_faixa_b_min} AND mae_score < {score_faixa_c_min} AND (sobrenome_faltantes_mae > {max_sob_falt_pais} OR sobrenome_trocados_mae > {max_sob_troc_pais} OR (sobrenome_faltantes_mae > 0 AND sobrenome_trocados_mae > 0)))
                    ))
                    OR
                    -- Pai insuficiente
                    (sobrenome_faltantes_pai IS NOT NULL AND NOT {resc_pai} AND (
                        (pai_score >= 50 AND pai_score < {score_faixa_b_min} AND nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_pai > 0 OR sobrenome_trocados_pai > 0))
                        OR (pai_score >= 50 AND pai_score < {score_faixa_b_min} AND nome_score >= {score_faixa_b_min} AND (sobrenome_faltantes_pai > {max_sob_falt_pais} OR sobrenome_trocados_pai > {max_sob_troc_pais} OR (sobrenome_faltantes_pai > 0 AND sobrenome_trocados_pai > 0)))
                        OR (pai_score >= {score_faixa_b_min} AND pai_score < {score_faixa_c_min} AND (sobrenome_faltantes_pai > {max_sob_falt_pais} OR sobrenome_trocados_pai > {max_sob_troc_pais} OR (sobrenome_faltantes_pai > 0 AND sobrenome_trocados_pai > 0)))
                    ))
                )
            """)
            
            kept_f3 = con.execute(f"""
                SELECT COUNT(*) FROM {table_name} WHERE decisao_refinada = 1 {filtro_principal}
            """).fetchone()[0]
            dropped_f3 = kept_after_f2 - kept_f3
            print(f"    F3: {kept_f3:,} kept, {dropped_f3:,} dropped")
    
    # ================================================================
    # FLUXO IDADE MODE (sem data de nascimento)
    # ================================================================
    if tem_coluna_idade:
        count_idade = con.execute(f"""
            SELECT COUNT(*) FROM {table_name} WHERE 1=1 {filtro_idade}
        """).fetchone()[0]
        
        if count_idade > 0:
            print(f"    Fluxo IDADE MODE: {count_idade:,} pairs")
            
            # --- F1-ID: Nome × Pais (sem data) ---
            con.execute(f"""
                UPDATE {table_name}
                SET decisao_refinada = 1, decision_reason = 'Aprovado F1-ID'
                WHERE decisao_refinada = 0 {filtro_idade}
                AND (
                    -- Condição 1: nome∈[50,85), algum pai≥50
                    (
                        nome_score >= 50 AND nome_score < 85
                        AND (mae_score >= 50 OR pai_score >= 50)
                    )
                    OR
                    -- Condição 2: nome≥85, pais nulos ou <15
                    (
                        nome_score >= 85
                        AND (mae_score IS NULL OR mae_score < 15)
                        AND (pai_score IS NULL OR pai_score < 15)
                    )
                    OR
                    -- Condição 3: nome≥85, algum pai≥50
                    (
                        nome_score >= 85
                        AND (mae_score >= 50 OR pai_score >= 50)
                    )
                )
                AND NOT (mae_score IS NOT NULL AND mae_score >= 15 AND mae_score < 50)
                AND NOT (pai_score IS NOT NULL AND pai_score >= 15 AND pai_score < 50)
            """)
            
            # Motivos de drop F1-ID
            con.execute(f"""
                UPDATE {table_name}
                SET decision_reason = CASE
                    WHEN mae_score IS NOT NULL AND mae_score >= 15 AND mae_score < 50
                        THEN 'F1-ID: mae_score>=15 e <50'
                    WHEN pai_score IS NOT NULL AND pai_score >= 15 AND pai_score < 50
                        THEN 'F1-ID: pai_score>=15 e <50'
                    WHEN nome_score < 50
                        THEN 'F1-ID: nome_score<50'
                    WHEN nome_score >= 50 AND nome_score < 85
                        AND (mae_score IS NULL OR mae_score < 15)
                        AND (pai_score IS NULL OR pai_score < 15)
                        THEN 'F1-ID: nome em [50,85) e pais nulos/missing'
                    ELSE 'F1-ID: motivo nao classificado'
                END
                WHERE decisao_refinada = 0 {filtro_idade}
                AND decision_reason IS NULL
            """)
            
            kept_f1id = con.execute(f"""
                SELECT COUNT(*) FROM {table_name} WHERE decisao_refinada = 1 {filtro_idade}
            """).fetchone()[0]
            dropped_f1id = count_idade - kept_f1id
            print(f"    F1-ID: {kept_f1id:,} kept, {dropped_f1id:,} dropped")
            
            # --- F2-ID e F3-ID: mesma lógica do fluxo principal ---
            if kept_f1id > 0:
                con.execute(f"""
                    CREATE OR REPLACE TABLE temp_sobrenome_input_id AS
                    SELECT t.* FROM {table_name} t
                    WHERE t.decisao_refinada = 1 {filtro_idade}
                """)
                
                calcular_sobrenome_overlap(user_config, con, "temp_sobrenome_input_id")
                
                # Garantir que colunas de sobrenome existem na tabela principal
                for col_sob in ['sobrenome_faltantes_pessoa', 'sobrenome_trocados_pessoa',
                                'sobrenome_faltantes_mae', 'sobrenome_trocados_mae',
                                'sobrenome_faltantes_pai', 'sobrenome_trocados_pai']:
                    con.execute(f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {col_sob} INTEGER DEFAULT NULL")
                
                con.execute(f"""
                    UPDATE {table_name}
                    SET 
                        sobrenome_faltantes_pessoa = s.sobrenome_faltantes_pessoa,
                        sobrenome_trocados_pessoa = s.sobrenome_trocados_pessoa,
                        sobrenome_faltantes_mae = s.sobrenome_faltantes_mae,
                        sobrenome_trocados_mae = s.sobrenome_trocados_mae,
                        sobrenome_faltantes_pai = s.sobrenome_faltantes_pai,
                        sobrenome_trocados_pai = s.sobrenome_trocados_pai
                    FROM temp_sobrenome_input_id s
                    WHERE {table_name}.unique_id_l = s.unique_id_l
                    AND {table_name}.unique_id_r = s.unique_id_r
                """)
                con.execute("DROP TABLE IF EXISTS temp_sobrenome_input_id")
                
                # F2-ID (mesmos thresholds já definidos acima)
                con.execute(f"""
                    UPDATE {table_name}
                    SET decisao_refinada = 0,
                        decision_reason = CASE
                            WHEN (
                                COALESCE(tamanho_primeiro_nome, 0) > 0
                                AND COALESCE(primeiro_nome_score_100, -1) >= 0
                                AND COALESCE(primeiro_nome_score_100, -1) < (
                                    CASE WHEN nome_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome <= 8 THEN {th_a_8} ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome <= 8 THEN {th_bc_8} ELSE {th_bc_max} END
                                    END)
                                AND COALESCE(primeiro_nome_grudado_score_100, -1) < (
                                    CASE WHEN nome_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome <= 8 THEN {th_a_8} ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome <= 8 THEN {th_bc_8} ELSE {th_bc_max} END
                                    END)
                                AND NOT (nome_score >= {score_abreviacao} AND (
                                    (length(COALESCE(primeiro_nome_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_std_r,'')) > 1 AND COALESCE(primeiro_nome_std_l,'') = left(COALESCE(primeiro_nome_std_r,''), 1))
                                    OR (length(COALESCE(primeiro_nome_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_std_l,'')) > 1 AND COALESCE(primeiro_nome_std_r,'') = left(COALESCE(primeiro_nome_std_l,''), 1))))
                            ) THEN 'F2-ID: primeiro nome pessoa abaixo do threshold'
                            WHEN (
                                mae_score >= 15 AND COALESCE(tamanho_primeiro_nome_mae, 0) > 0
                                AND COALESCE(primeiro_nome_mae_score_100, -1) >= 0
                                AND COALESCE(primeiro_nome_mae_score_100, -1) < (
                                    CASE WHEN mae_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_a_8} ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_bc_8} ELSE {th_bc_max} END
                                    END)
                                AND COALESCE(primeiro_nome_mae_grudado_score_100, -1) < (
                                    CASE WHEN mae_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_a_8} ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_bc_8} ELSE {th_bc_max} END
                                    END)
                                AND NOT (mae_score >= {score_abreviacao} AND (
                                    (length(COALESCE(primeiro_nome_mae_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_mae_std_r,'')) > 1 AND COALESCE(primeiro_nome_mae_std_l,'') = left(COALESCE(primeiro_nome_mae_std_r,''), 1))
                                    OR (length(COALESCE(primeiro_nome_mae_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_mae_std_l,'')) > 1 AND COALESCE(primeiro_nome_mae_std_r,'') = left(COALESCE(primeiro_nome_mae_std_l,''), 1))))
                            ) THEN 'F2-ID: primeiro nome mae abaixo do threshold'
                            WHEN (
                                pai_score >= 15 AND COALESCE(tamanho_primeiro_nome_pai, 0) > 0
                                AND COALESCE(primeiro_nome_pai_score_100, -1) >= 0
                                AND COALESCE(primeiro_nome_pai_score_100, -1) < (
                                    CASE WHEN pai_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_a_8} ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_bc_8} ELSE {th_bc_max} END
                                    END)
                                AND COALESCE(primeiro_nome_pai_grudado_score_100, -1) < (
                                    CASE WHEN pai_score < {score_faixa_b_min} THEN
                                        CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_a_8} ELSE {th_a_max} END
                                    ELSE
                                        CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_bc_8} ELSE {th_bc_max} END
                                    END)
                                AND NOT (pai_score >= {score_abreviacao} AND (
                                    (length(COALESCE(primeiro_nome_pai_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_pai_std_r,'')) > 1 AND COALESCE(primeiro_nome_pai_std_l,'') = left(COALESCE(primeiro_nome_pai_std_r,''), 1))
                                    OR (length(COALESCE(primeiro_nome_pai_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_pai_std_l,'')) > 1 AND COALESCE(primeiro_nome_pai_std_r,'') = left(COALESCE(primeiro_nome_pai_std_l,''), 1))))
                            ) THEN 'F2-ID: primeiro nome pai abaixo do threshold'
                            ELSE NULL
                        END
                    WHERE decisao_refinada = 1 {filtro_idade}
                    AND (
                        (COALESCE(tamanho_primeiro_nome, 0) > 0 AND COALESCE(primeiro_nome_score_100, -1) >= 0
                         AND COALESCE(primeiro_nome_score_100, -1) < (CASE WHEN nome_score < {score_faixa_b_min} THEN CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome <= 8 THEN {th_a_8} ELSE {th_a_max} END ELSE CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome <= 8 THEN {th_bc_8} ELSE {th_bc_max} END END)
                         AND COALESCE(primeiro_nome_grudado_score_100, -1) < (CASE WHEN nome_score < {score_faixa_b_min} THEN CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome <= 8 THEN {th_a_8} ELSE {th_a_max} END ELSE CASE WHEN tamanho_primeiro_nome <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome <= 8 THEN {th_bc_8} ELSE {th_bc_max} END END)
                         AND NOT (nome_score >= {score_abreviacao} AND ((length(COALESCE(primeiro_nome_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_std_r,'')) > 1 AND COALESCE(primeiro_nome_std_l,'') = left(COALESCE(primeiro_nome_std_r,''), 1)) OR (length(COALESCE(primeiro_nome_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_std_l,'')) > 1 AND COALESCE(primeiro_nome_std_r,'') = left(COALESCE(primeiro_nome_std_l,''), 1)))))
                        OR (mae_score >= 15 AND COALESCE(tamanho_primeiro_nome_mae, 0) > 0 AND COALESCE(primeiro_nome_mae_score_100, -1) >= 0
                         AND COALESCE(primeiro_nome_mae_score_100, -1) < (CASE WHEN mae_score < {score_faixa_b_min} THEN CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_a_8} ELSE {th_a_max} END ELSE CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_bc_8} ELSE {th_bc_max} END END)
                         AND COALESCE(primeiro_nome_mae_grudado_score_100, -1) < (CASE WHEN mae_score < {score_faixa_b_min} THEN CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_a_8} ELSE {th_a_max} END ELSE CASE WHEN tamanho_primeiro_nome_mae <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome_mae <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome_mae <= 8 THEN {th_bc_8} ELSE {th_bc_max} END END)
                         AND NOT (mae_score >= {score_abreviacao} AND ((length(COALESCE(primeiro_nome_mae_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_mae_std_r,'')) > 1 AND COALESCE(primeiro_nome_mae_std_l,'') = left(COALESCE(primeiro_nome_mae_std_r,''), 1)) OR (length(COALESCE(primeiro_nome_mae_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_mae_std_l,'')) > 1 AND COALESCE(primeiro_nome_mae_std_r,'') = left(COALESCE(primeiro_nome_mae_std_l,''), 1)))))
                        OR (pai_score >= 15 AND COALESCE(tamanho_primeiro_nome_pai, 0) > 0 AND COALESCE(primeiro_nome_pai_score_100, -1) >= 0
                         AND COALESCE(primeiro_nome_pai_score_100, -1) < (CASE WHEN pai_score < {score_faixa_b_min} THEN CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_a_8} ELSE {th_a_max} END ELSE CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_bc_8} ELSE {th_bc_max} END END)
                         AND COALESCE(primeiro_nome_pai_grudado_score_100, -1) < (CASE WHEN pai_score < {score_faixa_b_min} THEN CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_a_3} WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_a_5} WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_a_8} ELSE {th_a_max} END ELSE CASE WHEN tamanho_primeiro_nome_pai <= 3 THEN {th_bc_3} WHEN tamanho_primeiro_nome_pai <= 5 THEN {th_bc_5} WHEN tamanho_primeiro_nome_pai <= 8 THEN {th_bc_8} ELSE {th_bc_max} END END)
                         AND NOT (pai_score >= {score_abreviacao} AND ((length(COALESCE(primeiro_nome_pai_std_l,'')) = 1 AND length(COALESCE(primeiro_nome_pai_std_r,'')) > 1 AND COALESCE(primeiro_nome_pai_std_l,'') = left(COALESCE(primeiro_nome_pai_std_r,''), 1)) OR (length(COALESCE(primeiro_nome_pai_std_r,'')) = 1 AND length(COALESCE(primeiro_nome_pai_std_l,'')) > 1 AND COALESCE(primeiro_nome_pai_std_r,'') = left(COALESCE(primeiro_nome_pai_std_l,''), 1)))))
                    )
                """)
                
                kept_f2id = con.execute(f"""
                    SELECT COUNT(*) FROM {table_name} WHERE decisao_refinada = 1 {filtro_idade}
                """).fetchone()[0]
                dropped_f2id = kept_f1id - kept_f2id
                print(f"    F2-ID: {kept_f2id:,} kept, {dropped_f2id:,} dropped")
                
                # F3-ID: Sobrenomes (mesma lógica F3)
                if kept_f2id > 0:
                    con.execute(f"""
                        UPDATE {table_name}
                        SET decisao_refinada = 0,
                            decision_reason = CASE
                                WHEN sobrenome_faltantes_pessoa IS NOT NULL AND NOT {resc_pessoa} AND (
                                    (nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_pessoa > 0 OR sobrenome_trocados_pessoa > 0))
                                    OR (nome_score >= {score_faixa_b_min} AND nome_score < {score_faixa_c_min} AND (sobrenome_faltantes_pessoa > {max_sob_falt_pessoa} OR sobrenome_trocados_pessoa > {max_sob_troc_pessoa}))
                                ) THEN 'F3-ID: sobrenome pessoa insuficiente'
                                WHEN sobrenome_faltantes_mae IS NOT NULL AND NOT {resc_mae} AND (
                                    (mae_score >= 50 AND mae_score < {score_faixa_b_min} AND nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_mae > 0 OR sobrenome_trocados_mae > 0))
                                    OR (mae_score >= 50 AND mae_score < {score_faixa_b_min} AND nome_score >= {score_faixa_b_min} AND (sobrenome_faltantes_mae > {max_sob_falt_pais} OR sobrenome_trocados_mae > {max_sob_troc_pais} OR (sobrenome_faltantes_mae > 0 AND sobrenome_trocados_mae > 0)))
                                    OR (mae_score >= {score_faixa_b_min} AND mae_score < {score_faixa_c_min} AND (sobrenome_faltantes_mae > {max_sob_falt_pais} OR sobrenome_trocados_mae > {max_sob_troc_pais} OR (sobrenome_faltantes_mae > 0 AND sobrenome_trocados_mae > 0)))
                                ) THEN 'F3-ID: sobrenome mae insuficiente'
                                WHEN sobrenome_faltantes_pai IS NOT NULL AND NOT {resc_pai} AND (
                                    (pai_score >= 50 AND pai_score < {score_faixa_b_min} AND nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_pai > 0 OR sobrenome_trocados_pai > 0))
                                    OR (pai_score >= 50 AND pai_score < {score_faixa_b_min} AND nome_score >= {score_faixa_b_min} AND (sobrenome_faltantes_pai > {max_sob_falt_pais} OR sobrenome_trocados_pai > {max_sob_troc_pais} OR (sobrenome_faltantes_pai > 0 AND sobrenome_trocados_pai > 0)))
                                    OR (pai_score >= {score_faixa_b_min} AND pai_score < {score_faixa_c_min} AND (sobrenome_faltantes_pai > {max_sob_falt_pais} OR sobrenome_trocados_pai > {max_sob_troc_pais} OR (sobrenome_faltantes_pai > 0 AND sobrenome_trocados_pai > 0)))
                                ) THEN 'F3-ID: sobrenome pai insuficiente'
                                ELSE NULL
                            END
                        WHERE decisao_refinada = 1 {filtro_idade}
                        AND (
                            (sobrenome_faltantes_pessoa IS NOT NULL AND NOT {resc_pessoa} AND (
                                (nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_pessoa > 0 OR sobrenome_trocados_pessoa > 0))
                                OR (nome_score >= {score_faixa_b_min} AND nome_score < {score_faixa_c_min} AND (sobrenome_faltantes_pessoa > {max_sob_falt_pessoa} OR sobrenome_trocados_pessoa > {max_sob_troc_pessoa}))))
                            OR (sobrenome_faltantes_mae IS NOT NULL AND NOT {resc_mae} AND (
                                (mae_score >= 50 AND mae_score < {score_faixa_b_min} AND nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_mae > 0 OR sobrenome_trocados_mae > 0))
                                OR (mae_score >= 50 AND mae_score < {score_faixa_b_min} AND nome_score >= {score_faixa_b_min} AND (sobrenome_faltantes_mae > {max_sob_falt_pais} OR sobrenome_trocados_mae > {max_sob_troc_pais} OR (sobrenome_faltantes_mae > 0 AND sobrenome_trocados_mae > 0)))
                                OR (mae_score >= {score_faixa_b_min} AND mae_score < {score_faixa_c_min} AND (sobrenome_faltantes_mae > {max_sob_falt_pais} OR sobrenome_trocados_mae > {max_sob_troc_pais} OR (sobrenome_faltantes_mae > 0 AND sobrenome_trocados_mae > 0)))))
                            OR (sobrenome_faltantes_pai IS NOT NULL AND NOT {resc_pai} AND (
                                (pai_score >= 50 AND pai_score < {score_faixa_b_min} AND nome_score >= 50 AND nome_score < {score_faixa_b_min} AND (sobrenome_faltantes_pai > 0 OR sobrenome_trocados_pai > 0))
                                OR (pai_score >= 50 AND pai_score < {score_faixa_b_min} AND nome_score >= {score_faixa_b_min} AND (sobrenome_faltantes_pai > {max_sob_falt_pais} OR sobrenome_trocados_pai > {max_sob_troc_pais} OR (sobrenome_faltantes_pai > 0 AND sobrenome_trocados_pai > 0)))
                                OR (pai_score >= {score_faixa_b_min} AND pai_score < {score_faixa_c_min} AND (sobrenome_faltantes_pai > {max_sob_falt_pais} OR sobrenome_trocados_pai > {max_sob_troc_pais} OR (sobrenome_faltantes_pai > 0 AND sobrenome_trocados_pai > 0)))))
                        )
                    """)
                    
                    kept_f3id = con.execute(f"""
                        SELECT COUNT(*) FROM {table_name} WHERE decisao_refinada = 1 {filtro_idade}
                    """).fetchone()[0]
                    dropped_f3id = kept_f2id - kept_f3id
                    print(f"    F3-ID: {kept_f3id:,} kept, {dropped_f3id:,} dropped")
    
    # ================================================================
    # RESUMO FINAL
    # ================================================================
    total_aprovados = con.execute(f"SELECT COUNT(*) FROM {table_name} WHERE decisao_refinada = 1").fetchone()[0]
    total_dropados = con.execute(f"SELECT COUNT(*) FROM {table_name} WHERE decisao_refinada = 0").fetchone()[0]
    
    # Limpar colunas de trabalho temporárias
    con.execute(f"ALTER TABLE {table_name} DROP COLUMN IF EXISTS nome_score")
    con.execute(f"ALTER TABLE {table_name} DROP COLUMN IF EXISTS mae_score")
    con.execute(f"ALTER TABLE {table_name} DROP COLUMN IF EXISTS pai_score")
    con.execute(f"ALTER TABLE {table_name} DROP COLUMN IF EXISTS data_score")
    
    print(f"  ✓ Pipeline complete: {total_aprovados:,} approved, {total_dropados:,} dropped")


#Identifying true matches from refinement to set id_global 
class UnionFind:
    """
    Union-Find (Disjoint Set Union) data structure for clustering.
    Implements path compression and union by rank for efficiency.
    """
    def __init__(self):
        self.parent = {}
        self.rank = {}
    
    def find(self, x):
        """Find root of x with path compression"""
        if x not in self.parent:
            self.parent[x] = x
            self.rank[x] = 0
            return x
        
        if self.parent[x] != x:
            self.parent[x] = self.find(self.parent[x])  # Path compression
        
        return self.parent[x]
    
    def union(self, x, y):
        """Unite sets containing x and y using union by rank"""
        root_x = self.find(x)
        root_y = self.find(y)
        
        if root_x == root_y:
            return  # Already in same set
        
        # Union by rank
        if self.rank[root_x] < self.rank[root_y]:
            self.parent[root_x] = root_y
        elif self.rank[root_x] > self.rank[root_y]:
            self.parent[root_y] = root_x
        else:
            self.parent[root_y] = root_x
            self.rank[root_x] += 1
    
    def get_clusters(self):
        """
        Return dictionary mapping each element to its cluster root.
        Also consolidates all elements to point directly to root.
        """
        clusters = {}
        for element in list(self.parent.keys()):
            root = self.find(element)
            clusters[element] = root
        return clusters


# ========================================================================================
# GENERATE FINAL DATAFRAMES WITH ALL ORIGINAL VARIABLES AND IDENTIFYING INDIVIDUAL CLUSTERS
# ========================================================================================
def criar_bases_finais(user_config: UserConfig, con: duckdb.DuckDBPyConnection):
    """
    Cria bases finais com dados originais usando DuckDB (sem carregar na RAM):
    - final_matches*.parquet: apenas registros com match
    - final_todos*.parquet: todos os registros

    Utiliza UNION ALL BY NAME para concatenar bases originais e LEFT JOIN com pares,
    tudo dentro do DuckDB com spill to disk. Exporta em chunks sequenciais se necessário.
    """
    print("\n" + "=" * 60)
    print("CREATING FINAL DATABASES WITH ORIGINAL DATA (DuckDB mode)")
    print("=" * 60)

    results_folder = Path(user_config.results_folder)
    complete_folder = Path(user_config.complete_files_folder)

    # -------------------------------------------------------------------------
    # 1. Registrar view das bases originais concatenadas via DuckDB
    # -------------------------------------------------------------------------
    arquivos_parquet = list(complete_folder.glob("*.parquet"))

    if not arquivos_parquet:
        print("  ⚠ No parquet files found in complete_files_folder. Skipping.")
        return

    print(f"\nFound {len(arquivos_parquet)} original databases in {complete_folder}")

    # Bases-referência (SIM/CADUNICO) com flag desligado no UserConfig: seus
    # registros NÃO-PAREADOS não entram nas bases finais. Identificadas pelo
    # nome do arquivo, com a mesma regra de get_normalized_source.
    fontes_apenas_pares = set()
    if not user_config.SIM_BASE_FINAL:
        fontes_apenas_pares.add("SIM")
    if not user_config.CADUNIC_BASE_FINAL:
        fontes_apenas_pares.add("CADUNICO")
    arquivos_apenas_pares = [
        a.stem for a in arquivos_parquet
        if get_normalized_source(a.stem) in fontes_apenas_pares
    ]
    if arquivos_apenas_pares:
        print(f"  ℹ Bases apenas-pares (ids não-pareados serão descartados das bases finais): {arquivos_apenas_pares}")

   # Log contagem de cada base
    for arquivo in arquivos_parquet:
        count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{arquivo}')").fetchone()[0]
        print(f"  {arquivo.stem}: {count:,} records")

    # Usar glob nativo do DuckDB com union_by_name (evita conflito de tipos e nomes internos)
    glob_path = str(complete_folder / "*.parquet").replace("\\", "/")
    
    # Ler todas as bases com union por nome de coluna + coluna de origem
    con.execute(f"""
        CREATE OR REPLACE VIEW bases_originais_raw AS
        SELECT * FROM read_parquet('{glob_path}', union_by_name=true, filename=true)
    """)
    
    # Obter colunas e cast tudo pra VARCHAR + criar fonte_base a partir do filename
    raw_cols = [row[0] for row in con.execute("DESCRIBE bases_originais_raw").fetchall()]
    
    cast_parts = []
    for col in raw_cols:
        if col == "filename":
            continue
        cast_parts.append(f'CAST("{col}" AS VARCHAR) AS "{col}"')
    
    # Adicionar fonte_base derivado do filename (nome do arquivo sem extensão)
    if "fonte_base" not in raw_cols:
        cast_parts.append("REGEXP_REPLACE(REGEXP_REPLACE(filename, '.*[/\\\\]', ''), '\\.parquet$', '') AS fonte_base")
    
    cast_sql = ", ".join(cast_parts)
    
    con.execute(f"""
        CREATE OR REPLACE VIEW bases_originais_view AS
        SELECT {cast_sql} FROM bases_originais_raw
    """)

    total_original = con.execute("SELECT COUNT(*) FROM bases_originais_view").fetchone()[0]
    num_cols_original = \
    con.execute("SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'bases_originais_view'").fetchone()[
        0]
    print(f"\nTotal original records: {total_original:,}")
    print(f"Total columns (union): {num_cols_original}")

    # -------------------------------------------------------------------------
    # 2. Carregar pares no DuckDB
    # -------------------------------------------------------------------------
    pares_c_match_path = results_folder / "pares_c_match.parquet"
    pares_todos_path = results_folder / "pares_todos.parquet"

    con.execute(f"""
        CREATE OR REPLACE VIEW pares_c_match_view AS
        SELECT * FROM read_parquet('{pares_c_match_path}')
    """)
    con.execute(f"""
        CREATE OR REPLACE VIEW pares_todos_view AS
        SELECT * FROM read_parquet('{pares_todos_path}')
    """)

    pares_c_match_count = con.execute("SELECT COUNT(*) FROM pares_c_match_view").fetchone()[0]
    pares_todos_count = con.execute("SELECT COUNT(*) FROM pares_todos_view").fetchone()[0]
    print(f"\nLoaded pares_c_match: {pares_c_match_count:,} records")
    print(f"Loaded pares_todos: {pares_todos_count:,} records")

    # -------------------------------------------------------------------------
    # 3. Função interna: des-triplicar, fazer join, exportar em chunks
    # -------------------------------------------------------------------------

    # Colunas de controle dos pares
    colunas_pares_base = ["unique_id", "cluster_id", "id_global", "fonte", "have_match", "pareado", "pareado_sim",
                          "SUB_PAR_SIM", "motivo_divisao", "cpf_match", "warning_cpf"]

    def exportar_base_final(view_pares: str, nome_saida: str, total_registros: int, is_todos: bool):
        """
        Gera final_matches ou final_todos em chunks via DuckDB.

        view_pares: nome da view dos pares (pares_c_match_view ou pares_todos_view)
        nome_saida: prefixo do arquivo (ex: "final_matches", "final_todos")
        total_registros: número total de registros esperados na saída
        is_todos: True para final_todos (bases LEFT JOIN pares), False para final_matches (pares LEFT JOIN bases)
        """
        print(f"\nCreating {nome_saida}...")

        # --- Des-triplicar: verificar se unique_id_original existe nos pares ---
        cols_pares = [row[0] for row in con.execute(
            f"SELECT column_name FROM information_schema.columns WHERE table_name = '{view_pares}'").fetchall()]

        colunas_select = [c for c in colunas_pares_base if c in cols_pares]
        colunas_select_sql = ", ".join([f'p."{c}"' for c in colunas_select])

        # Criar view des-triplicada dos pares
        if "unique_id_original" in cols_pares:
            # Ao colapsar as 3 variantes de volta ao original, manter a que REALMENTE
            # pareou (a que tem cluster_id / have_match), não a primeira por ordem
            # alfabética — senão o original herdaria um id_global de singleton vazio.
            if "cluster_id" in cols_pares:
                prioridade = '(p."cluster_id" IS NOT NULL) DESC, '
            elif "have_match" in cols_pares:
                prioridade = 'p."have_match" DESC, '
            else:
                prioridade = ''
            con.execute(f"""
                CREATE OR REPLACE VIEW pares_dedup_view AS
                SELECT {colunas_select_sql.replace('p."unique_id"',
                                                   'COALESCE(p."unique_id_original", p."unique_id") AS "unique_id"')}
                FROM {view_pares} p
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY COALESCE(p."unique_id_original", p."unique_id") 
                    ORDER BY {prioridade}p."unique_id"
                ) = 1
            """)
            antes = con.execute(f"SELECT COUNT(*) FROM {view_pares}").fetchone()[0]
            depois = con.execute("SELECT COUNT(*) FROM pares_dedup_view").fetchone()[0]
            if antes != depois:
                print(f"  Des-triplicated: {antes:,} → {depois:,} records")
        else:
            colunas_select_sql_direct = ", ".join([f'"{c}"' for c in colunas_select])
            con.execute(f"""
                CREATE OR REPLACE VIEW pares_dedup_view AS
                SELECT {colunas_select_sql_direct} FROM {view_pares}
            """)

        # --- Construir a query do join final ---
        # Projetar apenas as colunas de controle que REALMENTE existem na view
        # (espelha a lógica Polars de 21: só traz o que existe, sem nomear ausentes)
        ctrl_cols = [c for c in colunas_select if c not in ("unique_id", "fonte")]
        ctrl_sql = ", ".join([f'p."{c}"' for c in ctrl_cols])

        if is_todos:
            # Filtro bases-referência: descarta os registros NÃO-PAREADOS das
            # bases SIM/CADUNICO marcadas como False (identificadas pelo nome do
            # arquivo em fonte_base). pareado NULL = registros que nunca entraram
            # na dedup (descartados na limpeza) -> contam como não-pareados.
            # Os registros dessas bases que PAREARAM (pareado=1) permanecem.
            if arquivos_apenas_pares:
                _lista_ap = ", ".join([f"'{s}'" for s in arquivos_apenas_pares])
                filtro_apenas_pares = (
                    f'WHERE NOT (b.fonte_base IN ({_lista_ap}) '
                    f'AND COALESCE(p."pareado", 0) = 0)'
                )
            else:
                filtro_apenas_pares = ""
            # final_todos: bases_originais LEFT JOIN pares (todos os registros originais)
            join_sql = f"""
                SELECT b.*,
                       {ctrl_sql}
                FROM bases_originais_view b
                LEFT JOIN pares_dedup_view p ON b.unique_id = p.unique_id
                {filtro_apenas_pares}
            """
        else:
            # final_matches: pares LEFT JOIN bases (só quem pareou)
            join_sql = f"""
                SELECT {ctrl_sql},
                       b.*
                FROM pares_dedup_view p
                LEFT JOIN bases_originais_view b ON p.unique_id = b.unique_id
            """

        # Criar view do resultado final
        con.execute(f"""
            CREATE OR REPLACE VIEW resultado_join_view AS
            {join_sql}
        """)

        # --- Para final_todos: atribuir id_global aos registros sem par ---
        if is_todos:
            n_sem_id = con.execute("SELECT COUNT(*) FROM resultado_join_view WHERE id_global IS NULL").fetchone()[0]

            if n_sem_id > 0:
                print(f"  Found {n_sem_id:,} original records not in dedup pipeline. Assigning unique id_global...")

                # Obter max id_global existente
                max_existing = con.execute("""
                    SELECT COALESCE(MAX(CAST(SPLIT_PART(REPLACE(id_global, 'cluster_', ''), '_', 1) AS INTEGER)), 0)
                    FROM resultado_join_view
                    WHERE id_global IS NOT NULL
                """).fetchone()[0]

                next_id = max_existing + 1
                num_digits = len(str(next_id + n_sem_id))

                # Atribuir id_global sequencial aos nulos.
                # DuckDB nao aceita window function em UPDATE, entao recriamos a tabela
                # com ROW_NUMBER no SELECT. REPLACE mantem a posicao original da coluna.
                con.execute(f"""
                    CREATE OR REPLACE TABLE resultado_final_table AS
                    SELECT * REPLACE (
                        CASE
                            WHEN id_global IS NULL THEN 'cluster_' || LPAD(
                                CAST({next_id} + ROW_NUMBER() OVER (
                                    PARTITION BY (id_global IS NULL) ORDER BY unique_id
                                ) - 1 AS VARCHAR),
                                {num_digits}, '0'
                            )
                            ELSE id_global
                        END AS id_global
                    )
                    FROM resultado_join_view
                """)

                # Preencher colunas de controle
                con.execute("""
                    UPDATE resultado_final_table
                    SET have_match = 0, pareado = 0, pareado_sim = 0, SUB_PAR_SIM = 0
                    WHERE have_match IS NULL
                """)

                print(f"  Assigned {n_sem_id:,} unique id_global to records from original bases")

                # Trocar a view pela tabela materializada
                con.execute("DROP VIEW IF EXISTS resultado_join_view")
                source_name = "resultado_final_table"
            else:
                source_name = "resultado_join_view"
        else:
            source_name = "resultado_join_view"

        # --- Garantir have_match ---
        # Verificar se have_match existe no resultado
        result_cols = [row[0] for row in con.execute(f"""
            SELECT column_name FROM information_schema.columns 
            WHERE table_name = '{source_name}'
        """).fetchall()]

        if "have_match" not in result_cols:
            if source_name.endswith("_table"):
                # É tabela, pode fazer ALTER + UPDATE
                con.execute(f"ALTER TABLE {source_name} ADD COLUMN IF NOT EXISTS have_match INTEGER DEFAULT 0")
                if "cluster_id" in result_cols:
                    con.execute(f"""
                        UPDATE {source_name} 
                        SET have_match = CASE WHEN cluster_id IS NOT NULL THEN 1 ELSE 0 END
                    """)

        # --- Calcular chunks e exportar ---
        total_saida = con.execute(f"SELECT COUNT(*) FROM {source_name}").fetchone()[0]
        num_cols_saida = len(result_cols) if result_cols else \
        con.execute(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_name = '{source_name}'").fetchone()[0]

        # Estimativa de memória: bytes médios por célula (strings curtas ~30 bytes em média)
        AVG_BYTES_PER_CELL = 30
        estimated_total_bytes = total_saida * num_cols_saida * AVG_BYTES_PER_CELL
        estimated_total_mb = estimated_total_bytes / (1024 * 1024)

        available_mb = get_available_memory_gb() * 1024
        limit_mb = available_mb * 0.75

        if estimated_total_mb > limit_mb and limit_mb > 0:
            n_chunks = max(1, math.ceil(estimated_total_mb / limit_mb))
        else:
            n_chunks = 1

        rows_per_chunk = math.ceil(total_saida / n_chunks)

        print(f"  Total records: {total_saida:,}")
        print(f"  Estimated size: {estimated_total_mb:,.0f} MB | RAM limit (75%): {limit_mb:,.0f} MB")
        print(f"  Chunks: {n_chunks}")

        arquivos_gerados = []
        for i in range(n_chunks):
            offset = i * rows_per_chunk

            if n_chunks == 1:
                arquivo_saida = results_folder / f"{nome_saida}.parquet"
            else:
                arquivo_saida = results_folder / f"{nome_saida}_{str(i + 1).zfill(2)}.parquet"

            con.execute(f"""
                COPY (
                    SELECT * FROM {source_name}
                    LIMIT {rows_per_chunk} OFFSET {offset}
                ) TO '{arquivo_saida}' (FORMAT PARQUET)
            """)

            chunk_count = min(rows_per_chunk, total_saida - offset)
            print(f"  ✓ Saved: {arquivo_saida.name} ({chunk_count:,} records)")
            arquivos_gerados.append(arquivo_saida)

        # Para final_todos: materializar a versão ENXUTA (só ids + flags) que
        # será salva como pares_todos.parquet. Materializa em TABELA para soltar
        # a dependência do arquivo pares_todos.parquet (que será sobrescrito
        # depois). fonte é derivada do nome do arquivo, igual get_normalized_source.
        if is_todos:
            cols_source = [r[0] for r in con.execute(f"DESCRIBE {source_name}").fetchall()]
            sel_cpf_todos = ", ".join(c if c in cols_source else f"CAST(NULL AS VARCHAR) AS {c}"
                                      for c in ("cpf_match", "warning_cpf"))
            sel_motivo_todos = ("motivo_divisao" if "motivo_divisao" in cols_source
                                else "CAST(NULL AS VARCHAR) AS motivo_divisao")
            con.execute(f"""
                CREATE OR REPLACE TABLE pares_todos_lean AS
                SELECT
                    unique_id,
                    id_global,
                    CASE
                        WHEN UPPER(fonte_base) LIKE '%SINASC%' THEN 'SINASC'
                        WHEN UPPER(fonte_base) LIKE '%CADUNICO%' THEN 'CADUNICO'
                        WHEN UPPER(fonte_base) LIKE '%SIM%' THEN 'SIM'
                        ELSE fonte_base
                    END AS fonte,
                    have_match,
                    pareado,
                    pareado_sim,
                    SUB_PAR_SIM,
                    {sel_motivo_todos},
                    {sel_cpf_todos}
                FROM {source_name}
            """)

        # Para final_matches: materializar a versão ENXUTA e COLAPSADA (id original,
        # sem sufixo de variante) que será salva como pares_c_match.parquet. Sai da
        # pares_dedup_view, que já está des-triplicada (uma linha por registro original).
        if not is_todos:
            sel_cpf_cm = ", ".join(c if c in colunas_select else f"CAST(NULL AS VARCHAR) AS {c}"
                                   for c in ("cpf_match", "warning_cpf"))
            sel_motivo_cm = ("motivo_divisao" if "motivo_divisao" in colunas_select
                             else "CAST(NULL AS VARCHAR) AS motivo_divisao")
            con.execute(f"""
                CREATE OR REPLACE TABLE pares_c_match_lean AS
                SELECT unique_id, id_global, fonte, SUB_PAR_SIM, {sel_motivo_cm}, {sel_cpf_cm}
                FROM pares_dedup_view
            """)

        # Limpar
        con.execute("DROP VIEW IF EXISTS pares_dedup_view")
        con.execute("DROP VIEW IF EXISTS resultado_join_view")
        con.execute("DROP TABLE IF EXISTS resultado_final_table")

        return total_saida, num_cols_saida, arquivos_gerados

    # -------------------------------------------------------------------------
    # 4. Gerar as duas bases finais
    # -------------------------------------------------------------------------
    matches_total, matches_cols, matches_files = exportar_base_final(
        "pares_c_match_view", "final_matches", pares_c_match_count, is_todos=False
    )

    todos_total, todos_cols, todos_files = exportar_base_final(
        "pares_todos_view", "final_todos", pares_todos_count, is_todos=True
    )

    # Limpar views
    con.execute("DROP VIEW IF EXISTS bases_originais_view")
    con.execute("DROP VIEW IF EXISTS pares_c_match_view")
    con.execute("DROP VIEW IF EXISTS pares_todos_view")

    # Sobrescrever pares_todos.parquet com a versão final ENXUTA e COMPLETA:
    # apenas ids + id_global + flags, cobrindo TODOS os registros das bases
    # originais (inclusive os que foram descartados antes da dedup), já com o
    # filtro de bases-referência aplicado. Só agora, depois de soltar a view
    # pares_todos_view que ainda apontava para o arquivo antigo.
    con.execute(f"COPY pares_c_match_lean TO '{pares_c_match_path}' (FORMAT PARQUET)")
    con.execute("DROP TABLE IF EXISTS pares_c_match_lean")
    pares_c_match_lean_count = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{pares_c_match_path}')"
    ).fetchone()[0]
    print(f"  ✓ Overwrote {pares_c_match_path.name} (índice colapsado de ids): {pares_c_match_lean_count:,} records")
    con.execute(f"COPY pares_todos_lean TO '{pares_todos_path}' (FORMAT PARQUET)")
    con.execute("DROP TABLE IF EXISTS pares_todos_lean")
    pares_todos_lean_count = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{pares_todos_path}')"
    ).fetchone()[0]
    print(f"  ✓ Overwrote {pares_todos_path.name} (índice enxuto de ids): {pares_todos_lean_count:,} records")

    print("\n" + "=" * 60)
    print("✓ FINAL DATABASES CREATED!")
    print("=" * 60)

    for f in matches_files:
        count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{f}')").fetchone()[0]
        print(f"  {f.name}: {count:,} records with {matches_cols} columns")
    for f in todos_files:
        count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{f}')").fetchone()[0]
        print(f"  {f.name}: {count:,} records with {todos_cols} columns")


import numpy as np

def salvar_html_gtsummary(df, arquivo_html):

    html = (
        df.style

        .format({
            "n_registros_total_fonte_a": "{:,.0f}",
            "n_registros_deduplicados_fonte_a": "{:,.0f}",
            "n_regs_deduplicados_fonte_b": "{:,.0f}",
            "n_pares_fontes_a_b": "{:,.0f}",
            "n_pares_verdadeiros_fontes_a_b": "{:,.0f}",
            "n_regs_unicos_verdadeiros_fonte_a_b": "{:,.0f}",

            "perc_registros_deduplicados_fonte_a":
                "{:.1f}%",

            "perc_pares_verd_fonte_a":
                "{:.1f}%",
            "perc_pares_verd_fonte_b":
                "{:.1f}%"
        })

        .hide(axis="index")

        .set_caption(
            "Resumo Geral do Pareamento"
        )

        .set_table_styles([

            {
                "selector": "caption",
                "props": [
                    ("font-size", "18px"),
                    ("font-weight", "bold"),
                    ("text-align", "left"),
                    ("padding", "10px")
                ]
            },

            {
                "selector": "th",
                "props": [
                    ("background-color", "#1f4e79"),
                    ("color", "white"),
                    ("font-weight", "bold"),
                    ("text-align", "center")
                ]
            },

            {
                "selector": "td",
                "props": [
                    ("padding", "6px")
                ]
            }

        ])

        .background_gradient(
            subset=[
                "perc_pares_verd_fonte_a",
                "perc_pares_verd_fonte_b"
            ],
            cmap="Greens"
        )

        .to_html()
    )

    with open(
        arquivo_html,
        "w",
        encoding="utf-8"
    ) as f:

        f.write(html)

def normalizar_fonte_relatorio(nome):

    if pd.isna(nome):
        return nome

    nome = str(nome).strip()
    upper = nome.upper()

    if "SIM" in upper:
        return "SIM"

    if "SINASC" in upper:
        return "SINASC"

    return nome


def gerar_relatorios_pareamento(user_config):

    from pathlib import Path
    import pandas as pd
    import numpy as np

    results = Path(user_config.results_folder)
    complete = Path(user_config.complete_files_folder)

    pares = pd.read_parquet(
        results / "pares_auditoria.parquet"
    )

    pares["fonte_l"] = pares["fonte_l"].apply(
        normalizar_fonte_relatorio
    )

    pares["fonte_r"] = pares["fonte_r"].apply(
        normalizar_fonte_relatorio
    )

    print(f"\nTotal de pares: {len(pares):,}")

    # =====================================================
    # RESUMO DAS FONTES
    # =====================================================

    totais = []

    for arq in complete.glob("*"):

        try:

            if arq.suffix.lower() == ".parquet":

                n = len(
                    pd.read_parquet(
                        arq,
                        columns=["unique_id"]
                    )
                )

            elif arq.suffix.lower() == ".csv":

                n = len(
                    pd.read_csv(
                        arq,
                        usecols=["unique_id"]
                    )
                )

            else:
                continue

            totais.append(
                [
                    normalizar_fonte_relatorio(
                        arq.stem
                    ),
                    n
                ]
            )

        except Exception as e:

            print(
                f"Erro lendo {arq.name}: {e}"
            )

    resumo = (
        pd.DataFrame(
            totais,
            columns=[
                "fonte",
                "n_total_registros"
            ]
        )
        .groupby(
            "fonte",
            as_index=False
        )
        .sum()
    )

    # =====================================================
    # IDS DEDUPLICADOS
    # =====================================================

    ids = pd.concat(
        [
            pares[
                ["fonte_l", "unique_id_l"]
            ].rename(
                columns={
                    "fonte_l": "fonte",
                    "unique_id_l": "unique_id"
                }
            ),

            pares[
                ["fonte_r", "unique_id_r"]
            ].rename(
                columns={
                    "fonte_r": "fonte",
                    "unique_id_r": "unique_id"
                }
            ),
        ],
        ignore_index=True
    )

    dedup = (
        ids
        .drop_duplicates(
            ["fonte", "unique_id"]
        )
        .groupby("fonte")
        ["unique_id"]
        .nunique()
        .reset_index(
            name="n_registros_deduplicados"
        )
    )

    resumo = resumo.merge(
        dedup,
        on="fonte",
        how="left"
    )

    resumo[
        "n_registros_deduplicados"
    ] = (
        resumo[
            "n_registros_deduplicados"
        ]
        .fillna(0)
        .astype(int)
    )

    resumo[
        "perc_registros_deduplicados"
    ] = (
        100
        * resumo[
            "n_registros_deduplicados"
        ]
        / resumo[
            "n_total_registros"
        ]
    ).round(2)

    # =====================================================
    # MATRIZ DE PAREAMENTO
    # =====================================================

    pares["fonte_a"] = pares[
        ["fonte_l", "fonte_r"]
    ].min(axis=1)

    pares["fonte_b"] = pares[
        ["fonte_l", "fonte_r"]
    ].max(axis=1)

    matriz = (
        pares
        .groupby(
            [
                "fonte_a",
                "fonte_b"
            ]
        )
        .size()
        .reset_index(
            name="n_pares_fontes_a_b"
        )
    )

    # =====================================================
    # PARES VERDADEIROS
    # =====================================================

    valores_true = {
        "TRUE",
        "VERDADEIRO",
        "MATCH",
        "SIM",
        "1",
        "KEEP",
        "ACEITO"
    }

    pares_true = pares[
        pares["decisao_final"]
        .astype(str)
        .str.upper()
        .str.strip()
        .isin(valores_true)
    ]

    print(
        f"Pares verdadeiros: "
        f"{len(pares_true):,}"
    )

    verdadeiros = (
        pares_true
        .groupby(
            [
                "fonte_a",
                "fonte_b"
            ]
        )
        .size()
        .reset_index(
            name="n_pares_verdadeiros_fontes_a_b"
        )
    )

    # =====================================================
    # IDS ÚNICOS VERDADEIROS
    # =====================================================

    unicos = (
        pares_true[
            [
                "fonte_a",
                "fonte_b",
                "unique_id_l"
            ]
        ]
        .drop_duplicates()
        .groupby(
            [
                "fonte_a",
                "fonte_b"
            ]
        )
        ["unique_id_l"]
        .nunique()
        .reset_index(
            name="n_regs_unicos_verdadeiros_fonte_a_b"
        )
    )

    matriz = (
        matriz
        .merge(
            verdadeiros,
            on=[
                "fonte_a",
                "fonte_b"
            ],
            how="left"
        )
        .merge(
            unicos,
            on=[
                "fonte_a",
                "fonte_b"
            ],
            how="left"
        )
        .fillna(0)
    )

    # =====================================================
    # ESTATÍSTICAS FONTE A
    # =====================================================

    stats_a = resumo.rename(
        columns={
            "fonte":
                "fonte_a",

            "n_total_registros":
                "n_registros_total_fonte_a",

            "n_registros_deduplicados":
                "n_registros_deduplicados_fonte_a",

            "perc_registros_deduplicados":
                "perc_registros_deduplicados_fonte_a"
        }
    )

    # =====================================================
    # ESTATÍSTICAS FONTE B
    # =====================================================

    stats_b = resumo[
        [
            "fonte",
            "n_registros_deduplicados"
        ]
    ].rename(
        columns={
            "fonte":
                "fonte_b",

            "n_registros_deduplicados":
                "n_regs_deduplicados_fonte_b"
        }
    )

    # =====================================================
    # RESUMO FINAL
    # =====================================================

    resumo_final = (
        matriz
        .merge(
            stats_a,
            on="fonte_a",
            how="left"
        )
        .merge(
            stats_b,
            on="fonte_b",
            how="left"
        )
    )

    resumo_final["perc_pares_verd_fonte_a"] = (
        100
        * resumo_final[
            "n_regs_unicos_verdadeiros_fonte_a_b"
        ]
        / resumo_final[
            "n_registros_deduplicados_fonte_a"
        ].replace(0, pd.NA)
    ).fillna(0)

    resumo_final[
        "perc_pares_verd_fonte_a"
    ] = resumo_final[
        "perc_pares_verd_fonte_a"
    ].round(2)

    resumo_final["perc_pares_verd_fonte_b"] = (
        100
        * resumo_final[
            "n_regs_unicos_verdadeiros_fonte_a_b"
        ]
        / resumo_final[
            "n_regs_deduplicados_fonte_b"
        ].replace(0, pd.NA)
    ).fillna(0)

    resumo_final[
        "perc_pares_verd_fonte_b"
    ] = resumo_final[
        "perc_pares_verd_fonte_b"
    ].round(2)

    resumo_final = resumo_final[
        [
            "fonte_a",
            "fonte_b",
            "n_registros_total_fonte_a",
            "n_registros_deduplicados_fonte_a",
            "perc_registros_deduplicados_fonte_a",
            "n_regs_deduplicados_fonte_b",
            "n_pares_fontes_a_b",
            "n_pares_verdadeiros_fontes_a_b",
            "n_regs_unicos_verdadeiros_fonte_a_b",
            "perc_pares_verd_fonte_a",
            "perc_pares_verd_fonte_b"
        ]
    ]

    resumo_final = resumo_final.sort_values(
        [
            "fonte_a",
            "perc_pares_verd_fonte_a"
        ],
        ascending=[
            True,
            False
        ]
    )

    resumo_final.to_csv(
        results / "resumo_geral_pareamento.csv",
        sep=";",
        index=False,
        encoding="utf-8-sig"
    )

    salvar_html_gtsummary(

        resumo_final,

        results /
        "resumo_geral_pareamento.html"
    )

    print(
        "\n✓ resumo_geral_pareamento.csv"
    )

    print(
        "✓ resumo_geral_pareamento.html"
    )

    return resumo_final

# ========================================================================================
# MAIN EXECUTION
# ========================================================================================

user_config = get_user_config()

Path(user_config.complete_files_folder).mkdir(parents=True, exist_ok=True)
Path(user_config.results_folder).mkdir(parents=True, exist_ok=True)

con = duckdb.connect(database=user_config.database_file)
threads_disponiveis = max(1, os.cpu_count() - 2)
con.execute(f"SET threads TO {threads_disponiveis}")
print(f"DuckDB configurado com {threads_disponiveis} threads (de {os.cpu_count()} disponíveis)")

memory_config = configure_duckdb_memory(con, memory_percentage=0.75)
print("\n" + "="*60)
print(memory_config)
print("="*60 + "\n")

# Start timer
start_time = time.time()

# Verificar se já existe base pré-processada
standardized_file = Path(user_config.results_folder) / "base_padronizada_pre_dedup.parquet"

if standardized_file.exists():
    print("="*60)
    print("CACHE ENCONTRADO - PULANDO PRÉ-PROCESSAMENTO")
    print("="*60)
    print(f"Arquivo encontrado: {standardized_file}")
    
    # Carregar contagem de registros para informação
    count_query = f"SELECT COUNT(*) FROM read_parquet('{standardized_file}')"
    total_records = con.execute(count_query).fetchone()[0]
    print(f"Registros pré-processados: {total_records:,}")
    print("Pulando Part 1 (leitura) e Part 2 (padronização)...")
    print("="*60 + "\n")
    
else:
    print("="*60)
    print("INICIANDO PRÉ-PROCESSAMENTO")
    print("="*60)
    print("Arquivo pré-processado não encontrado.")
    print("Executando Part 1 e Part 2...")
    print("="*60 + "\n")
    
    # PART 1: Read files
    file_metadata = part1_read_files(user_config, con)

    # PART 2: Standardize data (includes memory cleanup at the end)
    part2_standardize_data(user_config, con)

# Garante dtnotific_std e dtobito_std na base padronizada (pula se já existirem).
# Em projetos já processados, lê as datas de COMPLETE_WITH_ID sem refazer Part 1/2 nem o Splink.
complementar_datas_base_padronizada(user_config, con)

# Checkpoint: re-consolidação a partir de auditoria editada
results_folder = Path(user_config.results_folder)
audit_parquet = results_folder / "pares_auditoria.parquet"
pares_c_match_path = results_folder / "pares_c_match.parquet"
pares_todos_path = results_folder / "pares_todos.parquet"
final_matches_existem = list(results_folder.glob("final_matches*.parquet"))
final_todos_existem = list(results_folder.glob("final_todos*.parquet"))

bases_finais_completas = (
    pares_c_match_path.exists() and pares_todos_path.exists()
    and len(final_matches_existem) > 0 and len(final_todos_existem) > 0
)

if audit_parquet.exists() and not bases_finais_completas:
    print("="*60)
    print("RE-CONSOLIDACAO A PARTIR DE AUDITORIA EDITADA")
    print("="*60)
    print(f"Arquivo encontrado: {audit_parquet}")
    print("Bases finais ausentes — sincronizando decisoes e regenerando...")
    
    # 1. Ler parquet editado para DuckDB
    con.execute(f"""
        CREATE TEMP TABLE auditoria_editada AS 
        SELECT unique_id_l, unique_id_r, decisao_final 
        FROM read_parquet('{audit_parquet}')
    """)
    
    # 2. Verificar se pares_auditoria_acumulado existe no DuckDB
    tabela_existe = con.execute("""
        SELECT COUNT(*) FROM information_schema.tables 
        WHERE table_name = 'pares_auditoria_acumulado'
    """).fetchone()[0] > 0
    
    if tabela_existe:
        # Atualizar decisao_final no DuckDB com valores do parquet editado
        atualizado = con.execute("""
            UPDATE pares_auditoria_acumulado a
            SET decisao_final = e.decisao_final
            FROM auditoria_editada e
            WHERE a.unique_id_l = e.unique_id_l 
            AND a.unique_id_r = e.unique_id_r
        """).fetchone()
        print(f"  Decisoes sincronizadas com parquet editado")
    else:
        # Se o DuckDB não tem a tabela (raro), recriar a partir do parquet
        print("  Tabela pares_auditoria_acumulado não encontrada no DuckDB.")
        print("  Recriando a partir do parquet...")
        con.execute(f"""
            CREATE TABLE pares_auditoria_acumulado AS 
            SELECT * FROM read_parquet('{audit_parquet}')
        """)
    
    con.execute("DROP TABLE IF EXISTS auditoria_editada")

    # 3. Remover bases intermediárias para forçar re-geração
    for p in [pares_c_match_path, pares_todos_path]:
        if p.exists():
            p.unlink()
            print(f"  Removido: {p.name}")
    # Remover chunks de bases finais (podem ser múltiplos arquivos)
    for pattern in ["final_matches*.parquet", "final_todos*.parquet"]:
        for p in results_folder.glob(pattern):
            p.unlink()
            print(f"  Removido: {p.name}")
    
    # 4. Executar consolidação e bases finais
    consolidate_results(user_config, con)
    criar_bases_finais(user_config, con)
    gerar_relatorios_pareamento(user_config)
    
    print("="*60)
    print("RE-CONSOLIDACAO COMPLETA")
    print("="*60)

else:
    # Fluxo normal
    # PART 3: Deduplication
    part3_deduplicate(user_config, con)

    # CRIAR BASES FINAIS
    criar_bases_finais(user_config, con)

    # calcular resultados do pareamento
    gerar_relatorios_pareamento(user_config)

# Calculate execution time
elapsed_time = time.time() - start_time
hours = int(elapsed_time // 3600)
minutes = int((elapsed_time % 3600) // 60)
seconds = int(elapsed_time % 60)

# Format time string
if hours > 0:
    time_str = f"{hours}h {minutes}m {seconds}s"
elif minutes > 0:
    time_str = f"{minutes}m {seconds}s"
else:
    time_str = f"{seconds}s"

print("\n" + "="*60)
print("✓ ALL PROCESSING COMPLETE!")
print("="*60)
print(f"Results saved in: {user_config.results_folder}/")
print(f"Total execution time: {time_str}")

con.close()