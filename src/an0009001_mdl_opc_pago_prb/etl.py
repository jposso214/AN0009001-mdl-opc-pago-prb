# -*- coding: utf-8 -*-

"""
-----------------------------------------------------------------------------
-----------------------------------------------------------------------------
-- Equipo VSPC SERVICIOS PARA LOS CLIENTES
-----------------------------------------------------------------------------
-- Fecha Creación: 20260318
-- Última Fecha Modificación: 20260318
-- Autores: jposso
-- Últimos Autores: jposso
-- Descripción: Script de ejecución de los ETLs
-----------------------------------------------------------------------------
-----------------------------------------------------------------------------
"""
# -*- coding: utf-8 -*-
"""
ETL orquestado:
- Carga CSV -> Impala (Sparky)
- Ejecuta SQL (pyodbc)
- Corre el modelo (modelo_opc_pago_v2.py)

Se ajusta a tu config.json que inicia con "global" y define secciones de tareas como "ExtractTransformLoad".
"""

import json
import logging
import subprocess
import sys
from pathlib import Path
from typing import Dict, Any, Callable, List

import pandas as pd
import pyodbc
from sparky_bc import Sparky

# ========== Logging ==========
def setup_logger(level: str = "INFO"):
    level_map = {"DEBUG": logging.DEBUG, "INFO": logging.INFO, "WARNING": logging.WARNING, "ERROR": logging.ERROR}
    logging.basicConfig(
        level=level_map.get(level.upper(), logging.INFO),
        format='[%(levelname)s] %(asctime)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    return logging.getLogger("op_pago_orq")


def milestone(msg: str):
    # Mensajes cortos y visibles aunque el nivel global sea WARNING
    logging.getLogger("op_pago_orq").log(logging.WARNING, f"⚑ {msg}")


log = setup_logger("INFO")

# ========== Config ==========
def load_config(cfg_path: str) -> Dict[str, Any]:
    p = Path(cfg_path).resolve()
    if not p.exists():
        raise FileNotFoundError(f"No se encontró config.json en: {p}")
    with open(p, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    if "global" not in cfg:
        raise KeyError("El config.json no contiene la clave 'global'.")

    # Ajustar logger según config
    glb = cfg["global"]
    pz = glb.get("parametros_lz", {})
    rl = pz.get("log_level", "INFO")
    global log
    log = setup_logger(rl)

    log.info(f"Usando config.json: {p}")
    return cfg


def _resolve(cfg: Dict[str, Any], relative_path: str) -> Path:
    """
    Resuelve rutas relativas con base en global.parametros_lz.project_root.
    """
    rp = Path(relative_path)
    if rp.is_absolute():
        return rp
    root = Path(cfg["global"]["parametros_lz"]["project_root"])
    return (root / rp).resolve()


# ========== Helpers SQL ==========
def crear_conexion_odbc(dsn: str):
    try:
        conn = pyodbc.connect(dsn, autocommit=True)
        log.info(f"Conexión ODBC establecida con {dsn}.")
        return conn
    except Exception as e:
        log.error(f"Error al crear la conexión ODBC: {e}")
        return None

# --- Pegar en etl.py (junto a las demás tareas) ---
def borrar_tablas(cfg: dict, **kwargs):
    """
    Borra un conjunto de tablas antes del proceso (control de limpieza).
    Usa ODBC (DSN=IMPALA_PROD) y ejecuta DROP TABLE IF EXISTS ... PURGE.
    Si alguna tabla no existe o falla el drop, registra el error y continúa.
    """
    glb = cfg["global"]
    pz  = glb.get("parametros_lz", {})
    dsn_odbc = pz.get("impala_dsn_odbc", "DSN=IMPALA_PROD")

    # Lista de tablas a borrar. Puedes sobreescribir pasando kwargs={"tablas":[...]} en config.json.
    tablas_por_defecto = [
        "proceso.base_label_tr",
        "proceso.oot_ids_202401",
        "proceso.scores_cobr_hist",
        "proceso.mdm_cliente_hist",
        "proceso.pagos_hist",
        "proceso_vspc_canales.oot_202401_fx_202312",
        "proceso_vspc_canales.train_fx_t_label_t1"
    ]
    tablas = kwargs.get("tablas", tablas_por_defecto)

    conn = crear_conexion_odbc(dsn_odbc)
    if conn is None:
        raise RuntimeError("No se pudo abrir conexión ODBC para borrar tablas.")

    ok, fail = [], []
    try:
        cur = conn.cursor()
        for full_name in tablas:
            stmt = f"DROP TABLE IF EXISTS {full_name} PURGE"
            try:
                cur.execute(stmt)
                ok.append(full_name)
            except Exception as ex:
                # No detiene el flujo; registra y sigue
                log.warning(f"[DROP] Falló {full_name}: {ex}")
                fail.append((full_name, str(ex)))
        try:
            cur.close()
        except Exception:
            pass
    finally:
        try:
            conn.close()
            log.info("Conexión ODBC cerrada (borrar_tablas).")
        except Exception:
            pass

    # Resumen compacto
    log.warning(f"⚑ Tablas borradas OK: {len(ok)} | Fallidas: {len(fail)}")
    if len(ok):
        log.info("OK: " + ", ".join(ok))
    if len(fail):
        for tn, err in fail:
            log.info(f"FAIL: {tn} -> {err}")


def ejecutar_sql_file(conn, sql_path: Path):
    with open(sql_path, "r", encoding="utf-8") as f:
        query = f.read()
    cur = conn.cursor()
    cur.execute(query)
    cur.close()

# ========== Tareas ==========
def cargar_insumos(cfg: Dict[str, Any], **kwargs):
    """Lee CSV y sube a Impala con Sparky"""
    glb = cfg["global"]
    pz = glb.get("parametros_lz", {})
    enc = pz.get("encoding", "utf-8")
    sep = pz.get("sep", ",")

    user = pz.get("sparky_user")
    dsn_sparky = pz.get("sparky_dsn")  # sin "DSN="
    sp = Sparky(user, dsn_sparky)

    for item in glb.get("inputs", []):
        src = _resolve(cfg, item["path"])
        tgt = item["target_table"]
        if not src.exists():
            raise FileNotFoundError(f"CSV no encontrado: {src}")
        log.info(f"Cargando CSV: {src}")
        with open(src, "rb") as fh:
            df = pd.read_csv(fh, sep=sep, encoding=enc)
        log.info(f"Subiendo DF a {tgt} (filas={len(df)}, cols={len(df.columns)})")
        sp.subir_df(df, tgt)

    log.info("Carga de insumos completada.")


def ejecutar_sqls(cfg: Dict[str, Any], **kwargs):
    """Ejecuta los .sql definidos en global.sql_files (en orden)"""
    glb = cfg["global"]
    pz = glb.get("parametros_lz", {})
    dsn_odbc = pz.get("impala_dsn_odbc", "DSN=IMPALA_PROD")
    conn = crear_conexion_odbc(dsn_odbc)
    if conn is None:
        raise RuntimeError("No se pudo abrir conexión ODBC.")
    names = []
    try:
        for sql_rel in glb.get("sql_files", []):
            p = _resolve(cfg, sql_rel)
            ejecutar_sql_file(conn, p)
            names.append(p.name)
    finally:
        try: conn.close()
        except: pass
    milestone(f"ETL SQL ejecutada: {', '.join(names)}")



def ejecutar_modelo(cfg: Dict[str, Any], **kwargs):
    """Ejecuta el script Python del modelo (modelo_opc_pago_v2.py)"""
    glb = cfg["global"]
    pz = glb.get("parametros_lz", {})
    model_cfg = glb.get("model", {})

    if not model_cfg.get("run", True):
        log.warning("model.run=false -> se omite ejecución del modelo.")
        return

    model_script = _resolve(cfg, pz.get("model_script"))
    if not model_script.exists():
        raise FileNotFoundError(f"No se encontró el script del modelo: {model_script}")

    py_exec = model_cfg.get("python_exec", "").strip()
    if not py_exec:
        py_exec = sys.executable
    args = [str(a) for a in model_cfg.get("args", [])]

    cmd = [py_exec, str(model_script)] + args
    log.info(f"Ejecución del modelo: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(_resolve(cfg, pz.get("project_root"))))
    if result.returncode != 0:
        raise RuntimeError(f"Falló la ejecución del modelo. returncode={result.returncode}")
    log.info("Modelo ejecutado exitosamente.")


# ========== Orquestación (ejecuta tareas listadas en la sección) ==========
_TASKS_REGISTRY: Dict[str, Callable] = {
    "borrar_tablas": borrar_tablas,      # <--- NUEVA
    "cargar_insumos": cargar_insumos,
    "ejecutar_sqls": ejecutar_sqls,
    "ejecutar_modelo": ejecutar_modelo,
}


def run_section(cfg: Dict[str, Any], section_name: str):
    """Ejecuta en orden las tareas declaradas en cfg[section_name]['tareas']"""
    if section_name not in cfg:
        log.warning(f"No existe la sección '{section_name}' en config.json. Nada que ejecutar.")
        return

    glb = cfg["global"]
    pz = glb.get("parametros_lz", {})
    fail_fast = bool(pz.get("fail_fast", True))  # <<< FIX: definido aquí

    tareas: List[Dict[str, Any]] = cfg[section_name].get("tareas", [])
    if not tareas:
        log.info(f"Sección '{section_name}' sin tareas.")
        return

    for t in tareas:
        nombre = t.get("nombre")
        kwargs = t.get("kwargs", {}) or {}
        if nombre not in _TASKS_REGISTRY:
            raise KeyError(f"Tarea '{nombre}' no está registrada. Registry: {list(_TASKS_REGISTRY)}")
        fn = _TASKS_REGISTRY[nombre]
        log.info(f"=== INICIO tarea: {section_name}.{nombre} ===")
        try:
            fn(cfg, **kwargs if isinstance(kwargs, dict) else {})
            log.info(f"=== FIN tarea: {section_name}.{nombre} ===")
        except Exception as ex:
            log.error(f"[ERROR en {section_name}.{nombre}] {ex}")
            if fail_fast:
                raise
            else:
                log.warning("fail_fast=false: continúo con la siguiente tarea.")


def run_all(cfg_path: str, section: str = "ExtractTransformLoad"):
    cfg = load_config(cfg_path)
    run_section(cfg, section)