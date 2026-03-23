# -*- coding: utf-8 -*-
"""
Propensión Aceptación Opción de Pago - Entrenamiento y Scoring OOT (Impala ODBC)
- Carga train y OOT desde Impala (DSN ODBC)
- QA + Correlaciones + Screening (missingness, baja varianza, colinealidad)
- PSI (numéricas y categóricas) entre train y OOT
- Entrenamiento (CatBoost -> fallback LightGBM) con early stopping
- Selección opcional por importancia (2 etapas)
- Umbral óptimo por F1 en validación temporal
- Scoring OOT y export resultado_prueba.csv (ID,var_rpta_alt,Prob_uno)
"""

import os
import json
import math
import time
import warnings
warnings.filterwarnings("ignore")

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from scipy.stats import chi2_contingency

from sklearn.metrics import f1_score, precision_recall_curve, confusion_matrix, classification_report
from sklearn.preprocessing import LabelEncoder
from sklearn.utils import class_weight

# ===== Intento CatBoost / LightGBM =====
CB_OK = False
LGB_OK = False
try:
    from catboost import CatBoostClassifier, Pool
    CB_OK = True
except Exception:
    pass

try:
    from lightgbm import LGBMClassifier, early_stopping
    LGB_OK = True
except Exception:
    pass

# =========================
# CONFIG
# =========================
DSN = "DSN=IMPALA_PROD"

consulta_tabla_1 = "SELECT * FROM proceso_vspc_canales.train_fx_t_label_t1"
consulta_tabla_2 = "SELECT * FROM proceso_vspc_canales.oot_202401_fx_202312"

# Salidas
RESULT_CSV = "resultado_prueba.csv"
REPORT_DIR = "reportes_modelo"
MODEL_DIR = "artefactos_modelo"

PREFERRED_MODEL = "catboost"   # "catboost" | "lightgbm"
RANDOM_STATE = 2024

# Umbrales de screening (ajustados)
MISSING_MAX = 0.85        # antes 0.40  -> RELAJADO
VAR_MIN = 1e-8
CORR_MAX = 0.95
PSI_MAX = 0.50            # antes 0.30  -> RELAJADO
CATEG_MAX_UNIQUE = 50

# Guardrails
MIN_FEAT_KEEP = 25        # mínimo de columnas tras screening

# Señales clave que NO deben caer en screening (si existen en datos)
HARD_WHITELIST = [
    "porc_pago_m3","porc_pago_trend_3m","meses_desde_ultimo_pago","ratio_pago_cuota",
    "meses_desde_rpc","meses_desde_gestion","meses_desde_promesa_cumplida",
    "dias_mora_fin","vlr_obligacion","vlr_vencido","saldo_capital","endeudamiento",
    "ratio_vencido_saldo","ratio_saldo_oblig",
    "bucket_mora","bucket_endeudamiento",
    "prob_propension","log_vlr_oblig","log_vlr_vencido","log_saldo_capital",
    "total_ing","ratio_pasivo_activo","edad_cli","region_of","segm"
]

# Selección por importancia
ENABLE_TWO_STAGE = True
STAGE1_ITERS = 400
TOP_K_FEATURES = 40


# Columnas clave/tiempo/label
KEY_COLS    = ["nit_enmascarado", "num_oblig_enmascarado", "num_oblig_orig_enmascarado"]
ID_COL      = "id"
LABEL_COL   = "var_rpta_alt"

TRAIN_TIME_COL_T   = "fecha_features_t"  # t
TRAIN_TIME_COL_T1  = "fecha_label_t1"    # t+1
TRAIN_DATE_CHECK   = "fecha_corte"       # control anti-leakage

OOT_TIME_COL_T1    = "fecha_t1"          # meta OOT
OOT_TIME_COL_T     = "feat_fecha_corte"  # t de features en OOT

EXCLUDE_COLS = set(KEY_COLS + [ID_COL, LABEL_COL,
                               TRAIN_TIME_COL_T, TRAIN_TIME_COL_T1, TRAIN_DATE_CHECK,
                               OOT_TIME_COL_T, OOT_TIME_COL_T1, "feat_fecha_corte"])

MISSING_TOKEN = "__MISSING__"

# =========================
# LOGGING / UTILS
# =========================
def ensure_dir(path):
    if not os.path.isdir(path):
        os.makedirs(path, exist_ok=True)

def log_message(msg, level="INFO"):
    print(f"[{level}] {time.strftime('%Y-%m-%d %H:%M:%S')} - {msg}")

def is_number_dtype(s: pd.Series) -> bool:
    return pd.api.types.is_numeric_dtype(s)

def cramers_v(x, y):
    """Cramér's V para dos variables categóricas (o discretizadas)."""
    confusion = pd.crosstab(x, y)
    if confusion.size == 0:
        return np.nan
    chi2, p, dof, ex = chi2_contingency(confusion)
    n = confusion.sum().sum()
    if n == 0:
        return np.nan
    return float(np.sqrt((chi2 / n) / (min(confusion.shape) - 1)))

def best_f1_threshold(y_true, y_prob, plot=False, outpath=None):
    precisions, recalls, thresholds = precision_recall_curve(y_true, y_prob)
    f1s = 2 * (precisions * recalls) / (precisions + recalls + 1e-12)
    f1s_thr = f1s[:-1]  # alinear con thresholds
    idx = np.nanargmax(f1s_thr)
    thr = thresholds[idx]
    best_f1 = f1s_thr[idx]
    if plot and outpath:
        plt.figure(figsize=(6,4))
        plt.plot(thresholds, f1s_thr, label='F1')
        plt.axvline(thr, color='r', linestyle='--', label=f'best={thr:.3f}')
        plt.xlabel('Threshold'); plt.ylabel('F1'); plt.legend(); plt.tight_layout()
        plt.savefig(outpath, dpi=150); plt.close()
    return float(thr), float(best_f1)

def infer_feature_types(df: pd.DataFrame, exclude: set, max_unique=CATEG_MAX_UNIQUE):
    num_cols, cat_cols = [], []
    for c in df.columns:
        if c in exclude: 
            continue
        s = df[c]
        if is_number_dtype(s):
            num_cols.append(c)
        else:
            nun = s.nunique(dropna=True)
            cat_cols.append(c if nun <= max_unique else c)  # tratamos object como categórica
    return num_cols, cat_cols

# ===== PSI =====
def psi_numeric(train_s: pd.Series, oot_s: pd.Series, bins=20) -> float:
    a = pd.to_numeric(train_s, errors='coerce')
    b = pd.to_numeric(oot_s, errors='coerce')
    a = a.replace([np.inf, -np.inf], np.nan)
    b = b.replace([np.inf, -np.inf], np.nan)
    a = a.dropna()
    if a.shape[0] == 0:
        return np.nan
    # cortes por quantiles en train
    try:
        qa = pd.qcut(a, q=bins, duplicates='drop')
        cuts = qa.cat.categories
        edges = [cuts[0].left] + [c.right for c in cuts]
        binned_a = pd.cut(train_s, bins=edges, include_lowest=True)
        binned_b = pd.cut(oot_s, bins=edges, include_lowest=True)
        pa = binned_a.value_counts(normalize=True, sort=False).fillna(0) + 1e-6
        pb = binned_b.value_counts(normalize=True, sort=False).fillna(0) + 1e-6
        return float(np.sum((pa - pb) * np.log(pa / pb)))
    except Exception:
        return np.nan

def psi_categorical(train_s: pd.Series, oot_s: pd.Series) -> float:
    # universo de categorías en train
    a = train_s.fillna(MISSING_TOKEN).astype(str)
    b = oot_s.fillna(MISSING_TOKEN).astype(str)
    cats = a.value_counts().index.tolist()
    pa = (a.value_counts(normalize=True) + 1e-6).reindex(cats, fill_value=1e-6)
    pb = (b.value_counts(normalize=True) + 1e-6).reindex(cats, fill_value=1e-6)
    # Nota: categorías nuevas en OOT no penalizan fuerte porque no estaban en train; si quieres, añade un bucket "__OTHER__"
    return float(np.sum((pa - pb) * np.log(pa / pb)))

def corr_reports(df: pd.DataFrame, y_name: str, num_cols: list, cat_cols: list, outdir: str, prefix: str):
    ensure_dir(outdir)
    # Pearson para numéricas
    if len(num_cols) > 1:
        corr = df[num_cols].corr(method="pearson")
        plt.figure(figsize=(min(12, 0.4*len(num_cols)+4), min(10, 0.4*len(num_cols)+4)))
        sns.heatmap(corr, cmap="coolwarm", center=0)
        plt.title(f"Correlación Pearson - {prefix}")
        plt.tight_layout()
        plt.savefig(os.path.join(outdir, f"corr_pearson_{prefix}.png"), dpi=150)
        plt.close()
    # Cramér V categórica vs Y
    if y_name in df.columns:
        y = df[y_name]
        rows = []
        for c in cat_cols:
            try:
                v = cramers_v(df[c].astype(str), y.astype(str))
                rows.append((c, v))
            except Exception:
                rows.append((c, np.nan))
        if rows:
            cv = pd.DataFrame(rows, columns=["col", "cramers_v"]).sort_values("cramers_v", ascending=False)
            cv.to_csv(os.path.join(outdir, f"cramersv_{prefix}.csv"), index=False, encoding="utf-8")

def describe_basic(df: pd.DataFrame, name: str, outdir: str):
    ensure_dir(outdir)
    path_txt = os.path.join(outdir, f"qa_{name}.txt")
    with open(path_txt, "w", encoding="utf-8") as f:
        f.write(f"=== QA: {name} ===\n")
        f.write(f"shape: {df.shape}\n\n")
        nulls = df.isna().sum().sort_values(ascending=False)
        f.write("Top nulos:\n")
        f.write(nulls.head(30).to_string())
        f.write("\n\n")
        if ID_COL in df.columns:
            dup = df[ID_COL].duplicated().sum()
            f.write(f"Duplicados en {ID_COL}: {dup}\n")

# =========================
# CONEXIÓN ODBC (IMPALA)
# =========================
import pyodbc

def crear_conexion_odbc(nombre_dsn=DSN):
    try:
        conn = pyodbc.connect(nombre_dsn, autocommit=True)
        log_message(f"Conexión ODBC establecida con {nombre_dsn}.")
        return conn
    except Exception as e:
        log_message(f"Error al crear la conexión ODBC: {e}", level="ERROR")
        return None

def ejecutar_consulta(consulta, conn):
    try:
        df = pd.read_sql(consulta, conn)
        return df
    except Exception as e:
        log_message(f"Error al ejecutar la consulta: {e}", level="ERROR")
        return None

# =========================
# CARGA DE DATOS
# =========================
log_message("Cargando datos desde Impala ODBC...")
conn = crear_conexion_odbc(DSN)
if conn is None:
    raise RuntimeError("No se pudo abrir conexión ODBC. Revisa DSN/credenciales.")

try:
    train = ejecutar_consulta(consulta_tabla_1, conn)
    oot   = ejecutar_consulta(consulta_tabla_2, conn)
finally:
    try:
        conn.close()
        log_message("Conexión ODBC cerrada.")
    except Exception:
        pass

if train is None or oot is None:
    raise RuntimeError("Fallo cargando train u OOT por ODBC.")
log_message(f"train shape: {train.shape}; oot shape: {oot.shape}")

# =========================
# QA BÁSICA e INTEGRIDAD
# =========================
ensure_dir(REPORT_DIR); ensure_dir(MODEL_DIR)
describe_basic(train, "train", REPORT_DIR)
describe_basic(oot, "oot", REPORT_DIR)

# Anti‑leakage (sanity): fecha_corte debe coincidir con fecha_features_t
if TRAIN_DATE_CHECK in train.columns and TRAIN_TIME_COL_T in train.columns:
    mismatch = (train[TRAIN_DATE_CHECK] != train[TRAIN_TIME_COL_T]).sum()
    log_message(f"[Check] filas con fecha_corte != fecha_features_t: {mismatch}")

# =========================
# SPLIT TEMPORAL: train/valid
# =========================
last_t1 = train[TRAIN_TIME_COL_T1].max()
train_mask = train[TRAIN_TIME_COL_T1] < last_t1
valid_mask = train[TRAIN_TIME_COL_T1] == last_t1

train_df = train.loc[train_mask].copy()
valid_df = train.loc[valid_mask].copy()

log_message(f"Mes validación (t+1) = {last_t1} | train={train_df.shape} | valid={valid_df.shape}")

# =========================
# FEATURES / TARGET
# =========================
all_cols = [c for c in train_df.columns if c not in EXCLUDE_COLS]
features = [c for c in all_cols if c != LABEL_COL]

num_cols, cat_cols = infer_feature_types(train_df[features], exclude=set(), max_unique=CATEG_MAX_UNIQUE)
log_message(f"Inicial: Numéricas={len(num_cols)} | Categóricas={len(cat_cols)} | Total features={len(features)}")

# =========================
# CORRELACIONES (train)
# =========================
corr_reports(train_df, LABEL_COL, num_cols, cat_cols, REPORT_DIR, prefix="train")

# =========================
# SCREENING RÁPIDO
# =========================
screen_rows = []

# 1) Missingness
miss = train_df[features].isna().mean()
drop_miss = list(miss[miss > MISSING_MAX].index)
for c in drop_miss:
    screen_rows.append((c, "drop_missing", float(miss[c])))

# 2) Baja varianza (numéricas)
var = train_df[num_cols].var().fillna(0)
drop_const = list(var[var < VAR_MIN].index)
for c in drop_const:
    screen_rows.append((c, "drop_low_variance", float(var[c])))

# 3) Colinealidad (numéricas)
drop_corr = []
if len(num_cols) > 1:
    corr_abs = train_df[num_cols].corr().abs()
    upper = corr_abs.where(np.triu(np.ones(corr_abs.shape), k=1).astype(bool))
    for col in upper.columns:
        if any(upper[col] > CORR_MAX):
            drop_corr.append(col)
            screen_rows.append((col, "drop_high_corr", float(upper[col].max())))

# 4) PSI vs OOT
psi_num_rows = []
psi_cat_rows = []

# numéricas
psi_num = {}
for c in num_cols:
    if c in oot.columns:
        try:
            v = psi_numeric(train_df[c], oot[c], bins=20)
        except Exception:
            v = np.nan
        psi_num[c] = v
        psi_num_rows.append((c, float(v) if v is not None and not np.isnan(v) else np.nan))
psi_num_df = pd.DataFrame(psi_num_rows, columns=["col", "psi"]).sort_values("psi", ascending=False)
psi_num_df.to_csv(os.path.join(REPORT_DIR, "psi_report_num.csv"), index=False, encoding="utf-8")

psi_drop_num = [k for k,v in psi_num.items() if v is not None and not np.isnan(v) and v >= PSI_MAX]
for c in psi_drop_num:
    screen_rows.append((c, "drop_drift_psi", float(psi_num[c])))

# categóricas
psi_cat = {}
for c in cat_cols:
    if c in oot.columns:
        try:
            v = psi_categorical(train_df[c], oot[c])
        except Exception:
            v = np.nan
        psi_cat[c] = v
        psi_cat_rows.append((c, float(v) if v is not None and not np.isnan(v) else np.nan))
psi_cat_df = pd.DataFrame(psi_cat_rows, columns=["col", "psi"]).sort_values("psi", ascending=False)
psi_cat_df.to_csv(os.path.join(REPORT_DIR, "psi_report_cat.csv"), index=False, encoding="utf-8")

psi_drop_cat = [k for k,v in psi_cat.items() if v is not None and not np.isnan(v) and v >= PSI_MAX]
for c in psi_drop_cat:
    screen_rows.append((c, "drop_drift_psi", float(psi_cat[c])))

# Consolidar drops
DROP_COLS = set(drop_miss) | set(drop_const) | set(drop_corr) | set(psi_drop_num) | set(psi_drop_cat)
features = [c for c in features if c not in DROP_COLS]
num_cols = [c for c in num_cols if c in features]
cat_cols = [c for c in cat_cols if c in features]

# Guardar detalle de screening
screen_df = pd.DataFrame(screen_rows, columns=["feature", "reason", "value"]).sort_values(["reason","feature"])
screen_df.to_csv(os.path.join(REPORT_DIR, "feature_screening.csv"), index=False, encoding="utf-8")

log_message(f"[Screening] drops: miss={len(drop_miss)}, lowvar={len(drop_const)}, corr={len(drop_corr)}, psi_num={len(psi_drop_num)}, psi_cat={len(psi_drop_cat)} -> keep={len(features)}")

# =========================
# PREP DATASETS
# =========================
y_tr = train_df[LABEL_COL].astype(int).values
y_va = valid_df[LABEL_COL].astype(int).values

X_tr = train_df[features].copy()
X_va = valid_df[features].copy()

# Normalizar None -> NaN
X_tr = X_tr.replace({None: np.nan})
X_va = X_va.replace({None: np.nan})

# Tipos: num -> float, cat -> string con token missing
for c in num_cols:
    if c in X_tr: X_tr[c] = pd.to_numeric(X_tr[c], errors="coerce").replace([np.inf, -np.inf], np.nan)
    if c in X_va: X_va[c] = pd.to_numeric(X_va[c], errors="coerce").replace([np.inf, -np.inf], np.nan)

for c in cat_cols:
    if c in X_tr:
        X_tr[c] = X_tr[c].astype("object")
        X_tr.loc[X_tr[c].isna(), c] = MISSING_TOKEN
        X_tr[c] = X_tr[c].astype("string")
    if c in X_va:
        X_va[c] = X_va[c].astype("object")
        X_va.loc[X_va[c].isna(), c] = MISSING_TOKEN
        X_va[c] = X_va[c].astype("string")

train_df[ID_COL] = train_df[ID_COL].astype(str)
valid_df[ID_COL] = valid_df[ID_COL].astype(str)

# Índices categóricos (posiciones)
cat_idx = [features.index(c) for c in cat_cols if c in features]

# =========================
# ENTRENAMIENTO (CatBoost preferente)
# =========================
use_catboost = (PREFERRED_MODEL == "catboost" and CB_OK)
use_lightgbm = (not use_catboost) and LGB_OK

if use_catboost:
    log_message("Modelo: CatBoostClassifier")

    # (opcional) Etapa 1: entrenamiento corto para seleccionar TOP K por importancia
    feat_stage = features.copy()
    if ENABLE_TWO_STAGE and len(features) > TOP_K_FEATURES:
        log_message(f"[Stage-1] Entrenamiento corto para seleccionar TOP {TOP_K_FEATURES} features")
        stage1_model = CatBoostClassifier(
            iterations=STAGE1_ITERS,
            learning_rate=0.05,
            depth=6,
            l2_leaf_reg=6,
            loss_function="Logloss",
            eval_metric="F1",
            random_seed=RANDOM_STATE,
            od_type="Iter",
            od_wait=80,
            verbose=False
        )
        stage1_pool_tr = Pool(X_tr, label=y_tr, cat_features=cat_idx)
        stage1_pool_va = Pool(X_va, label=y_va, cat_features=cat_idx)
        stage1_model.fit(stage1_pool_tr, eval_set=stage1_pool_va, verbose=False)
        imp_vals = stage1_model.get_feature_importance(type="FeatureImportance", data=stage1_pool_tr)
        imp_df = pd.DataFrame({"feature": features, "importance": imp_vals}).sort_values("importance", ascending=False)
        topk = imp_df.head(TOP_K_FEATURES)["feature"].tolist()
        feat_stage = topk
        # Reducir matrices y cat_idx para Stage-2
        X_tr = X_tr[feat_stage].copy()
        X_va = X_va[feat_stage].copy()
        cat_idx = [feat_stage.index(c) for c in cat_cols if c in feat_stage]
        # Guardar selección
        with open(os.path.join(MODEL_DIR, "selected_features.json"), "w", encoding="utf-8") as f:
            json.dump({"selected_features": feat_stage, "top_k": TOP_K_FEATURES,
                       "screening_thresholds": {"missing_max": MISSING_MAX, "var_min": VAR_MIN, "corr_max": CORR_MAX, "psi_max": PSI_MAX}},
                      f, ensure_ascii=False, indent=2)
        log_message(f"[Stage-1] Seleccionadas {len(feat_stage)} features")

    # Stage-2 (final)
    train_pool = Pool(X_tr, label=y_tr, cat_features=cat_idx)
    valid_pool = Pool(X_va, label=y_va, cat_features=cat_idx)

    model = CatBoostClassifier(
        iterations=1000,
        learning_rate=0.03,
        depth=6,
        l2_leaf_reg=8,
        loss_function="Logloss",
        eval_metric="F1",
        random_seed=RANDOM_STATE,
        od_type="Iter",
        od_wait=100
        # task_type="GPU", devices='0'   # descomenta si tienes GPU
        # auto_class_weights="Balanced"  # activa si la clase 1 es muy minoritaria
    )
    model.fit(train_pool, eval_set=valid_pool, verbose=200)
    va_prob = model.predict_proba(valid_pool)[:, 1]

elif use_lightgbm:
    log_message("Modelo: LightGBM (fallback)")
    # Label encoding para categóricas (que ahora son string)
    encoders = {}
    for c in cat_cols:
        le = LabelEncoder()
        X_tr[c] = le.fit_transform(X_tr[c].astype(str))
        X_va[c] = X_va[c].astype(str).map(lambda z: z if z in le.classes_ else MISSING_TOKEN)
        if MISSING_TOKEN not in le.classes_:
            le.classes_ = np.append(le.classes_, MISSING_TOKEN)
        X_va[c] = le.transform(X_va[c])
        encoders[c] = le

    cw = class_weight.compute_class_weight(class_weight='balanced', classes=np.unique(y_tr), y=y_tr)
    class_weight_dict = {i: cw[i] for i in range(len(cw))}

    model = LGBMClassifier(
        n_estimators=2000,
        learning_rate=0.03,
        max_depth=-1,
        subsample=0.8,
        colsample_bytree=0.8,
        random_state=RANDOM_STATE,
        class_weight=class_weight_dict
    )
    model.fit(X_tr, y_tr,
              eval_set=[(X_va, y_va)],
              eval_metric="logloss",
              callbacks=[early_stopping(stopping_rounds=100, verbose=True)])
    va_prob = model.predict_proba(X_va)[:, 1]
else:
    raise RuntimeError("No hay CatBoost ni LightGBM disponibles. Instala uno de los dos para continuar.")

# =========================
# UMBRAL ÓPTIMO POR F1
# =========================
ensure_dir(REPORT_DIR); ensure_dir(MODEL_DIR)
thr, best_f1 = best_f1_threshold(y_va, va_prob, plot=True,
                                 outpath=os.path.join(REPORT_DIR, "f1_vs_threshold.png"))
va_pred = (va_prob >= thr).astype(int)

log_message(f"Umbral F1* = {thr:.4f} | F1(valid)={f1_score(y_va, va_pred):.4f}")
log_message(f"Matriz de confusión (valid):\n{confusion_matrix(y_va, va_pred)}")
log_message(f"\n{classification_report(y_va, va_pred, digits=4)}")

# Guardar métricas y umbral
with open(os.path.join(REPORT_DIR, "metrics_valid.txt"), "w", encoding="utf-8") as f:
    f.write(f"best_threshold={thr}\n")
    f.write(f"F1_valid={f1_score(y_va, va_pred):.6f}\n")
    f.write(str(confusion_matrix(y_va, va_pred)))
    f.write("\n")
    f.write(classification_report(y_va, va_pred, digits=4))

with open(os.path.join(MODEL_DIR, "best_threshold.txt"), "w", encoding="utf-8") as f:
    f.write(str(thr))

# Importancia de variables
try:
    if CB_OK and use_catboost:
        imp = pd.DataFrame({
            "feature": X_tr.columns,
            "importance": model.get_feature_importance(type="FeatureImportance", data=train_pool)
        }).sort_values("importance", ascending=False)
    elif LGB_OK and use_lightgbm:
        imp = pd.DataFrame({
            "feature": X_tr.columns,
            "importance": model.feature_importances_
        }).sort_values("importance", ascending=False)
    else:
        imp = None
    if imp is not None:
        imp.to_csv(os.path.join(REPORT_DIR, "feature_importance.csv"), index=False, encoding="utf-8")
except Exception as ex:
    log_message(f"(warn) No se pudo exportar importancia de variables: {ex}", level="WARN")

# =========================
# SCORING OOT (mismo tipado y subset de features)
# =========================
oot = oot.copy()
oot[ID_COL] = oot[ID_COL].astype(str)

# Si hubo Stage-1, usamos feat_stage; de lo contrario, 'features'
feat_final = list(X_tr.columns)

X_oot = oot[feat_final].copy()

# None -> NaN
X_oot = X_oot.replace({None: np.nan})

# num -> float; cat -> string + token missing
num_cols_final = [c for c in feat_final if c in num_cols]
cat_cols_final = [c for c in feat_final if c in cat_cols]

for c in num_cols_final:
    X_oot[c] = pd.to_numeric(X_oot[c], errors="coerce").replace([np.inf, -np.inf], np.nan)

for c in cat_cols_final:
    X_oot[c] = X_oot[c].astype("object")
    X_oot.loc[X_oot[c].isna(), c] = MISSING_TOKEN
    X_oot[c] = X_oot[c].astype("string")

if use_catboost:
    oot_pool = Pool(X_oot, cat_features=[feat_final.index(c) for c in cat_cols_final])
    oot_prob = model.predict_proba(oot_pool)[:, 1]
else:
    # aplicar encoders del fallback
    for c in cat_cols_final:
        le = encoders.get(c, None)
        if le is None:
            univ = list(X_tr[c].astype(str).unique()) + list(X_va[c].astype(str).unique())
            if MISSING_TOKEN not in univ:
                univ.append(MISSING_TOKEN)
            le = LabelEncoder().fit(univ)
        X_oot[c] = X_oot[c].astype(str).map(lambda z: z if z in le.classes_ else MISSING_TOKEN)
        if MISSING_TOKEN not in le.classes_:
            le.classes_ = np.append(le.classes_, MISSING_TOKEN)
        X_oot[c] = le.transform(X_oot[c])
    oot_prob = model.predict_proba(X_oot)[:, 1]

oot_pred = (oot_prob >= thr).astype(int)

# =========================
# EXPORT RESULTADO
# =========================
out = pd.DataFrame({
    "ID": oot[ID_COL].values,
    "var_rpta_alt": oot_pred,
    "Prob_uno": oot_prob
})[["ID", "var_rpta_alt", "Prob_uno"]]

out.to_csv(RESULT_CSV, index=False, encoding="utf-8")
log_message(f"Archivo generado: {RESULT_CSV}", level="INFO")

log_message("FIN OK", level="INFO")
