-----------------------------------------------------------------------------
-----------------------------------------------------------------------------
-- Equipo VSPC SERVICIOS PARA LOS CLIENTES
-----------------------------------------------------------------------------
-- Fecha Creación: 20260318
-- Última Fecha Modificación: 20260318
-- Autores: jposso
-- Últimos Autores: jposso
-- Descripción: Depuración de las tablas temporales asociadas al paso
--              o a toda la rutina según aplique.
-----------------------------------------------------------------------------
-- ============================================
-- OOT: features en t=202312 -> score en 202401
-- Esquema: proceso_vspc_canales
-- Convenciones: aliases 1 letra y sin SELECT *
-- ============================================

--drop table if exists proceso_vspc_canales.oot_202401_fx_202312 purge

--;
create table proceso_vspc_canales.oot_202401_fx_202312 stored as parquet as

WITH
-- Parámetros (si deseas parametrizar por orquestador)
x AS (
  SELECT CAST(202401 AS BIGINT) AS m_oot, CAST(202312 AS BIGINT) AS m_feat
),

-- IDs a predecir (enero/2024)
o AS (
  SELECT
    CAST(nit_enmascarado            AS BIGINT) AS nit_enmascarado,
    CAST(num_oblig_orig_enmascarado AS BIGINT) AS num_oblig_orig_enmascarado,
    CAST(num_oblig_enmascarado      AS BIGINT) AS num_oblig_enmascarado,
    CAST(fecha_var_rpta_alt         AS BIGINT) AS fecha_t1
  FROM proceso.oot_ids_202401
),

-- ===================== PAGOS =====================
pr AS ( -- pagos_raw
  SELECT
    CAST(nit_enmascarado AS BIGINT)       AS nit_enmascarado,
    CAST(num_oblig_enmascarado AS BIGINT) AS num_oblig_enmascarado,
    CAST(fecha_corte AS BIGINT)           AS fecha_corte,
    CAST(valor_cuota_mes AS DOUBLE)       AS valor_cuota_mes,
    CAST(pago_total AS DOUBLE)            AS pago_total,
    LEAST(GREATEST(CAST(porc_pago AS DOUBLE), 0.0), 1.5) AS porc_pago_w,
    CASE WHEN CAST(pago_total AS DOUBLE) > 0.0 THEN 1 ELSE 0 END AS flag_pago_mes
  FROM proceso.pagos_hist
),
q AS ( -- pagos_roll
  SELECT
    r.nit_enmascarado,
    r.num_oblig_enmascarado,
    r.fecha_corte,
    r.valor_cuota_mes,
    r.pago_total,
    r.porc_pago_w,
    r.flag_pago_mes,
    AVG(r.porc_pago_w) OVER (PARTITION BY r.nit_enmascarado, r.num_oblig_enmascarado
                             ORDER BY r.fecha_corte
                             ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS porc_pago_m3,
    AVG(r.porc_pago_w) OVER (PARTITION BY r.nit_enmascarado, r.num_oblig_enmascarado
                             ORDER BY r.fecha_corte
                             ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS porc_pago_m6,
    SUM(r.flag_pago_mes) OVER (PARTITION BY r.nit_enmascarado, r.num_oblig_enmascarado
                               ORDER BY r.fecha_corte
                               ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS cnt_mes_con_pago_m3,
    SUM(r.flag_pago_mes) OVER (PARTITION BY r.nit_enmascarado, r.num_oblig_enmascarado
                               ORDER BY r.fecha_corte
                               ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS cnt_mes_con_pago_m6,
    (r.porc_pago_w - LAG(r.porc_pago_w, 2) OVER (
       PARTITION BY r.nit_enmascarado, r.num_oblig_enmascarado ORDER BY r.fecha_corte
     )) / 2.0 AS porc_pago_trend_3m,
    LEAST(GREATEST(CASE WHEN r.valor_cuota_mes > 0.0 THEN r.pago_total / r.valor_cuota_mes END, 0.0), 2.0) AS ratio_pago_cuota,
    MAX(CASE WHEN r.flag_pago_mes = 1 THEN r.fecha_corte END) OVER (
      PARTITION BY r.nit_enmascarado, r.num_oblig_enmascarado
      ORDER BY r.fecha_corte
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS last_pago_yyyymm
  FROM pr r
),
p AS ( -- pagos_feats
  SELECT
    q.nit_enmascarado,
    q.num_oblig_enmascarado,
    q.fecha_corte,
    q.porc_pago_m3,
    q.porc_pago_m6,
    q.cnt_mes_con_pago_m3,
    q.cnt_mes_con_pago_m6,
    q.porc_pago_trend_3m,
    q.ratio_pago_cuota,
    CASE
      WHEN q.last_pago_yyyymm IS NULL THEN NULL
      ELSE
        (CAST(SUBSTR(CAST(q.fecha_corte AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(q.last_pago_yyyymm AS STRING),1,4) AS INT)) * 12
      + (CAST(SUBSTR(CAST(q.fecha_corte AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(q.last_pago_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_ultimo_pago
  FROM q
),

-- ===================== GESTIÓN (recencias) =====================
gh AS ( -- gestion_hist
  SELECT
    CAST(nit_enmascarado AS BIGINT)       AS nit_enmascarado,
    CAST(num_oblig_enmascarado AS BIGINT) AS num_oblig_enmascarado,
    CAST(fecha_var_rpta_alt AS BIGINT)    AS fecha_corte,
    CAST(cant_gestiones AS BIGINT)        AS cant_gestiones,
    CAST(rpc AS BIGINT)                   AS rpc,
    CAST(cant_promesas_cumplidas_binario AS BIGINT) AS promesa_cumplida_bin,
    CAST(cant_acuerdo_binario AS BIGINT)            AS acuerdo_bin
  FROM proceso.base_label_tr
),
gr AS ( -- gestion_roll
  SELECT
    h.nit_enmascarado,
    h.num_oblig_enmascarado,
    h.fecha_corte,
    h.cant_gestiones,
    h.rpc,
    h.promesa_cumplida_bin,
    h.acuerdo_bin,
    MAX(CASE WHEN h.rpc  > 0 THEN h.fecha_corte END) OVER (PARTITION BY h.nit_enmascarado, h.num_oblig_enmascarado
                                                           ORDER BY h.fecha_corte ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_rpc_yyyymm,
    MAX(CASE WHEN h.cant_gestiones > 0 THEN h.fecha_corte END) OVER (PARTITION BY h.nit_enmascarado, h.num_oblig_enmascarado
                                                                     ORDER BY h.fecha_corte ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_gestion_yyyymm,
    MAX(CASE WHEN h.promesa_cumplida_bin > 0 THEN h.fecha_corte END) OVER (PARTITION BY h.nit_enmascarado, h.num_oblig_enmascarado
                                                                           ORDER BY h.fecha_corte ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_promesa_yyyymm,
    MAX(CASE WHEN h.acuerdo_bin > 0 THEN h.fecha_corte END) OVER (PARTITION BY h.nit_enmascarado, h.num_oblig_enmascarado
                                                                  ORDER BY h.fecha_corte ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_acuerdo_yyyymm
  FROM gh h
),
g AS ( -- gestion_feats
  SELECT
    gr.nit_enmascarado,
    gr.num_oblig_enmascarado,
    gr.fecha_corte,
    CASE WHEN gr.last_rpc_yyyymm IS NULL THEN NULL ELSE
      (CAST(SUBSTR(CAST(gr.fecha_corte AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(gr.last_rpc_yyyymm AS STRING),1,4) AS INT)) * 12
    + (CAST(SUBSTR(CAST(gr.fecha_corte AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(gr.last_rpc_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_rpc,
    CASE WHEN gr.last_gestion_yyyymm IS NULL THEN NULL ELSE
      (CAST(SUBSTR(CAST(gr.fecha_corte AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(gr.last_gestion_yyyymm AS STRING),1,4) AS INT)) * 12
    + (CAST(SUBSTR(CAST(gr.fecha_corte AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(gr.last_gestion_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_gestion,
    CASE WHEN gr.last_promesa_yyyymm IS NULL THEN NULL ELSE
      (CAST(SUBSTR(CAST(gr.fecha_corte AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(gr.last_promesa_yyyymm AS STRING),1,4) AS INT)) * 12
    + (CAST(SUBSTR(CAST(gr.fecha_corte AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(gr.last_promesa_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_promesa_cumplida,
    CASE WHEN gr.last_acuerdo_yyyymm IS NULL THEN NULL ELSE
      (CAST(SUBSTR(CAST(gr.fecha_corte AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(gr.last_acuerdo_yyyymm AS STRING),1,4) AS INT)) * 12
    + (CAST(SUBSTR(CAST(gr.fecha_corte AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(gr.last_acuerdo_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_acuerdo
  FROM gr
),

-- ===================== SCORES LEGADOS =====================
s AS (
  SELECT
    CAST(nit_enmascarado AS BIGINT)       AS nit_enmascarado,
    CAST(num_oblig_enmascarado AS BIGINT) AS num_oblig_enmascarado,
    CAST(fecha_corte AS BIGINT)           AS fecha_corte,
    LEAST(GREATEST(CAST(prob_propension    AS DOUBLE), 0.0), 1.0) AS prob_propension,
    LEAST(GREATEST(CAST(prob_auto_cura     AS DOUBLE), 0.0), 1.0) AS prob_auto_cura,
    LEAST(GREATEST(CAST(prob_alrt_temprana AS DOUBLE), 0.0), 1.0) AS prob_alrt_temprana
  FROM proceso.scores_cobr_hist
),

-- ===================== MDM =====================
m AS (
  SELECT
    CAST(nit_enmascarado AS BIGINT)           AS nit_enmascarado,
    CAST(year * 100 + month AS BIGINT)        AS fecha_corte,
    CAST(edad_cli AS BIGINT)                  AS edad_cli,
    CAST(estado_civil AS STRING)              AS estado_civil,
    CAST(nivel_academico AS STRING)           AS nivel_academico,
    CAST(ocup AS STRING)                      AS ocup,
    CAST(total_ing AS DOUBLE)                 AS total_ing,
    CAST(tot_activos AS DOUBLE)               AS tot_activos,
    CAST(tot_pasivos AS DOUBLE)               AS tot_pasivos,
    CAST(region_of AS STRING)                 AS region_of,
    CAST(segm AS STRING)                      AS segm,
    CAST(subsegm AS STRING)                   AS subsegm,
    CASE WHEN CAST(tot_activos AS DOUBLE) > 0.0
         THEN CAST(tot_pasivos AS DOUBLE) / CAST(tot_activos AS DOUBLE) END AS ratio_pasivo_activo,
    LN(1.0 + COALESCE(CAST(total_ing AS DOUBLE), 0.0)) AS log_ingresos
  FROM proceso.mdm_cliente_hist
),

-- ===================== SNAPSHOT t (estado de la obligación) =====================
b AS (
  SELECT
    CAST(nit_enmascarado AS BIGINT)            AS nit_enmascarado,
    CAST(num_oblig_enmascarado AS BIGINT)      AS num_oblig_enmascarado,
    CAST(num_oblig_orig_enmascarado AS BIGINT) AS num_oblig_orig_enmascarado,
    CAST(fecha_var_rpta_alt AS BIGINT)         AS fecha_corte,
    CAST(banca AS STRING)         AS banca,
    CAST(segmento AS STRING)      AS segmento,
    CAST(producto AS STRING)      AS producto,
    CAST(producto_cons AS STRING) AS producto_cons,
    CAST(aplicativo AS STRING)    AS aplicativo,
    CAST(min_mora AS BIGINT)      AS min_mora,
    CAST(max_mora AS BIGINT)      AS max_mora,
    CAST(dias_mora_fin AS BIGINT) AS dias_mora_fin,
    CAST(rango_mora AS STRING)    AS rango_mora,
    CAST(vlr_obligacion AS DOUBLE) AS vlr_obligacion,
    CAST(vlr_vencido AS DOUBLE)    AS vlr_vencido,
    CAST(saldo_capital AS DOUBLE)  AS saldo_capital,
    CAST(endeudamiento AS DOUBLE)  AS endeudamiento,
    CAST(cant_alter_posibles AS BIGINT) AS cant_alter_posibles,
    CAST(desc_alternativa1 AS STRING) AS desc_alternativa1,
    CAST(desc_alternativa2 AS STRING) AS desc_alternativa2,
    CAST(desc_alternativa3 AS STRING) AS desc_alternativa3,
    CAST(cant_gestiones AS BIGINT) AS cant_gestiones_t,
    CAST(rpc AS BIGINT)            AS rpc_t,
    CAST(cant_promesas_cumplidas_binario AS BIGINT) AS promesa_cumplida_bin_t,
    CAST(cant_acuerdo_binario AS BIGINT)            AS acuerdo_bin_t
  FROM proceso.base_label_tr
),

-- ===================== FEATURES en t =====================
ftr AS (
  SELECT
    b.nit_enmascarado,
    b.num_oblig_enmascarado,
    b.num_oblig_orig_enmascarado,
    b.fecha_corte,

    -- pagos
    CAST(p.porc_pago_m3 AS DOUBLE)           AS porc_pago_m3,
    CAST(p.porc_pago_m6 AS DOUBLE)           AS porc_pago_m6,
    CAST(p.cnt_mes_con_pago_m3 AS BIGINT)    AS cnt_mes_con_pago_m3,
    CAST(p.cnt_mes_con_pago_m6 AS BIGINT)    AS cnt_mes_con_pago_m6,
    CAST(p.porc_pago_trend_3m AS DOUBLE)     AS porc_pago_trend_3m,
    CAST(p.ratio_pago_cuota AS DOUBLE)       AS ratio_pago_cuota,
    CAST(p.meses_desde_ultimo_pago AS BIGINT) AS meses_desde_ultimo_pago,

    -- gestión (recencias)
    CAST(g.meses_desde_rpc AS BIGINT)               AS meses_desde_rpc,
    CAST(g.meses_desde_gestion AS BIGINT)           AS meses_desde_gestion,
    CAST(g.meses_desde_promesa_cumplida AS BIGINT)  AS meses_desde_promesa_cumplida,
    CAST(g.meses_desde_acuerdo AS BIGINT)           AS meses_desde_acuerdo,

    -- scores legados
    s.prob_propension,
    s.prob_auto_cura,
    s.prob_alrt_temprana,

    -- mdm
    m.edad_cli,
    m.estado_civil,
    m.nivel_academico,
    m.ocup,
    m.total_ing,
    m.tot_activos,
    m.tot_pasivos,
    m.region_of,
    m.segm,
    m.subsegm,
    m.ratio_pasivo_activo,
    m.log_ingresos,

    -- snap obligación/mora/oferta (t)
    b.banca,
    b.segmento,
    b.producto,
    b.producto_cons,
    b.aplicativo,
    b.min_mora,
    b.max_mora,
    b.dias_mora_fin,
    b.rango_mora,
    b.vlr_obligacion,
    b.vlr_vencido,
    b.saldo_capital,
    b.endeudamiento,
    b.cant_alter_posibles,
    b.desc_alternativa1,
    b.desc_alternativa2,
    b.desc_alternativa3,
    b.cant_gestiones_t,
    b.rpc_t,
    b.promesa_cumplida_bin_t,
    b.acuerdo_bin_t,

    -- derivadas
    CASE WHEN b.saldo_capital  > 0.0 THEN b.vlr_vencido / b.saldo_capital END AS ratio_vencido_saldo,
    CASE WHEN b.vlr_obligacion > 0.0 THEN b.saldo_capital / b.vlr_obligacion END AS ratio_saldo_oblig,
    LN(1.0 + b.vlr_obligacion) AS log_vlr_oblig,
    LN(1.0 + b.vlr_vencido)    AS log_vlr_vencido,
    LN(1.0 + b.saldo_capital)  AS log_saldo_capital,

    CASE
      WHEN b.dias_mora_fin <  1  THEN 'mora_0'
      WHEN b.dias_mora_fin < 31  THEN 'mora_1_30'
      WHEN b.dias_mora_fin < 61  THEN 'mora_31_60'
      WHEN b.dias_mora_fin < 91  THEN 'mora_61_90'
      ELSE 'mora_90plus'
    END AS bucket_mora,

    CASE
      WHEN b.endeudamiento IS NULL THEN 'unk'
      WHEN b.endeudamiento < 0.3   THEN 'end_low'
      WHEN b.endeudamiento < 0.6   THEN 'end_mid'
      WHEN b.endeudamiento < 0.9   THEN 'end_high'
      ELSE 'end_very_high'
    END AS bucket_endeudamiento,

    CASE WHEN b.vlr_vencido < 0.0 OR b.saldo_capital < 0.0 OR b.vlr_obligacion < 0.0 THEN 1 ELSE 0 END AS flag_valor_negativo,
    CASE WHEN b.vlr_vencido > b.saldo_capital * 1.1 THEN 1 ELSE 0 END AS flag_vencido_gt_saldo

  FROM b
  LEFT JOIN p  ON p.nit_enmascarado  = b.nit_enmascarado
              AND p.num_oblig_enmascarado = b.num_oblig_enmascarado
              AND p.fecha_corte           = b.fecha_corte
  LEFT JOIN g  ON g.nit_enmascarado  = b.nit_enmascarado
              AND g.num_oblig_enmascarado = b.num_oblig_enmascarado
              AND g.fecha_corte           = b.fecha_corte
  LEFT JOIN s  ON s.nit_enmascarado  = b.nit_enmascarado
              AND s.num_oblig_enmascarado = b.num_oblig_enmascarado
              AND s.fecha_corte           = b.fecha_corte
  LEFT JOIN m  ON m.nit_enmascarado  = b.nit_enmascarado
              AND m.fecha_corte           = b.fecha_corte
),

-- Filtrar a t = 202312
ft AS (
  SELECT
    ftr.nit_enmascarado,
    ftr.num_oblig_enmascarado,
    ftr.num_oblig_orig_enmascarado,
    ftr.fecha_corte,
    ftr.porc_pago_m3,
    ftr.porc_pago_m6,
    ftr.cnt_mes_con_pago_m3,
    ftr.cnt_mes_con_pago_m6,
    ftr.porc_pago_trend_3m,
    ftr.ratio_pago_cuota,
    ftr.meses_desde_ultimo_pago,
    ftr.meses_desde_rpc,
    ftr.meses_desde_gestion,
    ftr.meses_desde_promesa_cumplida,
    ftr.meses_desde_acuerdo,
    ftr.prob_propension,
    ftr.prob_auto_cura,
    ftr.prob_alrt_temprana,
    ftr.edad_cli,
    ftr.estado_civil,
    ftr.nivel_academico,
    ftr.ocup,
    ftr.total_ing,
    ftr.tot_activos,
    ftr.tot_pasivos,
    ftr.region_of,
    ftr.segm,
    ftr.subsegm,
    ftr.ratio_pasivo_activo,
    ftr.log_ingresos,
    ftr.banca,
    ftr.segmento,
    ftr.producto,
    ftr.producto_cons,
    ftr.aplicativo,
    ftr.min_mora,
    ftr.max_mora,
    ftr.dias_mora_fin,
    ftr.rango_mora,
    ftr.vlr_obligacion,
    ftr.vlr_vencido,
    ftr.saldo_capital,
    ftr.endeudamiento,
    ftr.cant_alter_posibles,
    ftr.desc_alternativa1,
    ftr.desc_alternativa2,
    ftr.desc_alternativa3,
    ftr.cant_gestiones_t,
    ftr.rpc_t,
    ftr.promesa_cumplida_bin_t,
    ftr.acuerdo_bin_t,
    ftr.ratio_vencido_saldo,
    ftr.ratio_saldo_oblig,
    ftr.log_vlr_oblig,
    ftr.log_vlr_vencido,
    ftr.log_saldo_capital,
    ftr.bucket_mora,
    ftr.bucket_endeudamiento,
    ftr.flag_valor_negativo,
    ftr.flag_vencido_gt_saldo
  FROM ftr
  WHERE ftr.fecha_corte = (SELECT m_feat FROM x)
),

-- Ensamble final OOT (IDs + features t)
j AS (
  SELECT
    o.nit_enmascarado,
    o.num_oblig_enmascarado,
    o.num_oblig_orig_enmascarado,
    o.fecha_t1,
    CONCAT(CAST(o.nit_enmascarado AS STRING),'#',
           CAST(o.num_oblig_orig_enmascarado AS STRING),'#',
           CAST(o.num_oblig_enmascarado AS STRING)) AS ID,
    f.fecha_corte AS feat_fecha_corte,
    -- (todas las features en t)
    f.porc_pago_m3,
    f.porc_pago_m6,
    f.cnt_mes_con_pago_m3,
    f.cnt_mes_con_pago_m6,
    f.porc_pago_trend_3m,
    f.ratio_pago_cuota,
    f.meses_desde_ultimo_pago,
    f.meses_desde_rpc,
    f.meses_desde_gestion,
    f.meses_desde_promesa_cumplida,
    f.meses_desde_acuerdo,
    f.prob_propension,
    f.prob_auto_cura,
    f.prob_alrt_temprana,
    f.edad_cli,
    f.estado_civil,
    f.nivel_academico,
    f.ocup,
    f.total_ing,
    f.tot_activos,
    f.tot_pasivos,
    f.region_of,
    f.segm,
    f.subsegm,
    f.ratio_pasivo_activo,
    f.log_ingresos,
    f.banca,
    f.segmento,
    f.producto,
    f.producto_cons,
    f.aplicativo,
    f.min_mora,
    f.max_mora,
    f.dias_mora_fin,
    f.rango_mora,
    f.vlr_obligacion,
    f.vlr_vencido,
    f.saldo_capital,
    f.endeudamiento,
    f.cant_alter_posibles,
    f.desc_alternativa1,
    f.desc_alternativa2,
    f.desc_alternativa3,
    f.cant_gestiones_t,
    f.rpc_t,
    f.promesa_cumplida_bin_t,
    f.acuerdo_bin_t,
    f.ratio_vencido_saldo,
    f.ratio_saldo_oblig,
    f.log_vlr_oblig,
    f.log_vlr_vencido,
    f.log_saldo_capital,
    f.bucket_mora,
    f.bucket_endeudamiento,
    f.flag_valor_negativo,
    f.flag_vencido_gt_saldo

  FROM o
  LEFT JOIN ft f
    ON f.nit_enmascarado            = o.nit_enmascarado
   AND f.num_oblig_enmascarado      = o.num_oblig_enmascarado
   AND f.num_oblig_orig_enmascarado = o.num_oblig_orig_enmascarado
)

-- === SELECT final con alias corto 'f' en el FROM, columnas con sus nombres originales ===
SELECT
  f.nit_enmascarado,
  f.num_oblig_enmascarado,
  f.num_oblig_orig_enmascarado,
  f.fecha_t1,
  f.ID,
  f.feat_fecha_corte,
  f.porc_pago_m3,
  f.porc_pago_m6,
  f.cnt_mes_con_pago_m3,
  f.cnt_mes_con_pago_m6,
  f.porc_pago_trend_3m,
  f.ratio_pago_cuota,
  f.meses_desde_ultimo_pago,
  f.meses_desde_rpc,
  f.meses_desde_gestion,
  f.meses_desde_promesa_cumplida,
  f.meses_desde_acuerdo,
  f.prob_propension,
  f.prob_auto_cura,
  f.prob_alrt_temprana,
  f.edad_cli,
  f.estado_civil,
  f.nivel_academico,
  f.ocup,
  f.total_ing,
  f.tot_activos,
  f.tot_pasivos,
  f.region_of,
  f.segm,
  f.subsegm,
  f.ratio_pasivo_activo,
  f.log_ingresos,
  f.banca,
  f.segmento,
  f.producto,
  f.producto_cons,
  f.aplicativo,
  f.min_mora,
  f.max_mora,
  f.dias_mora_fin,
  f.rango_mora,
  f.vlr_obligacion,
  f.vlr_vencido,
  f.saldo_capital,
  f.endeudamiento,
  f.cant_alter_posibles,
  f.desc_alternativa1,
  f.desc_alternativa2,
  f.desc_alternativa3,
  f.cant_gestiones_t,
  f.rpc_t,
  f.promesa_cumplida_bin_t,
  f.acuerdo_bin_t,
  f.ratio_vencido_saldo,
  f.ratio_saldo_oblig,
  f.log_vlr_oblig,
  f.log_vlr_vencido,
  f.log_saldo_capital,
  f.bucket_mora,
  f.bucket_endeudamiento,
  f.flag_valor_negativo,
  f.flag_vencido_gt_saldo
FROM j f;