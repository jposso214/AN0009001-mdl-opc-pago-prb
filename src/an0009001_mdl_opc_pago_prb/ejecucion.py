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
-- Descripción: Script de ejecución de la rutina
-----------------------------------------------------------------------------
-----------------------------------------------------------------------------
"""
"""
Script de orquestación:
1) Carga CSVs -> Impala (Sparky)
2) Ejecuta SQL TR & OOT (pyodbc)
3) Corre el modelo (modelo_opc_pago_v2.py)
"""
"""
Orquestación: ejecuta la sección 'ExtractTransformLoad' del config.json.
"""

import argparse
from pathlib import Path
from etl import run_all, setup_logger

def main():
    here = Path(__file__).resolve().parent  # .../src/an0009001_mdl_opc_pago_prb
    default_cfg = (here / "static" / "config.json").resolve()

    parser = argparse.ArgumentParser(description="Orquestación mdl opc pago")
    parser.add_argument("--config", "-c", default=str(default_cfg), help="Ruta a config.json")
    parser.add_argument("--section", "-s", default="ExtractTransformLoad", help="Sección del config a ejecutar")
    args = parser.parse_args()

    setup_logger("INFO")
    cfg_abs = str(Path(args.config).resolve())

    # Diagnóstico mínimo
    print("[DEBUG] CONFIG:", cfg_abs, "Exists?", Path(cfg_abs).exists())
    run_all(cfg_abs, section=args.section)

if __name__ == "__main__":
    main()