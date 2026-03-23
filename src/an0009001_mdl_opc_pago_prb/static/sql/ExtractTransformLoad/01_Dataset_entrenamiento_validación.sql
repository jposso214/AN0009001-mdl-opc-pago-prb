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

-- =====================================================================
-- DATASET_TR: features en t, etiqueta en t+1 (anti-leakage, temporal)
-- Esquema origen: proceso_vspc_canales
-- =====================================================================

-- =====================
-- 0) Parámetros (ajústalos según tu calendario de validación)
-- =====================

--drop table if exists proceso_vspc_canales.train_fx_t_label_t1 purge;

create table proceso_vspc_canales.train_fx_t_label_t1 stored as parquet as

WITH pagos_raw AS (
  SELECT
    CAST(nit_enmascarado        AS BIGINT)                        AS nit_enmascarado,
    CAST(num_oblig_enmascarado  AS BIGINT)                        AS num_oblig_enmascarado,
    CAST(fecha_corte            AS BIGINT)                        AS fecha_corte,
    CAST(valor_cuota_mes        AS DOUBLE)                        AS valor_cuota_mes,
    CAST(pago_total             AS DOUBLE)                        AS pago_total,
    LEAST(
      GREATEST(CAST(porc_pago AS DOUBLE), 0.0),
      1.5
    ) AS porc_pago_w,
    CASE WHEN CAST(pago_total AS DOUBLE) > 0.0 THEN 1 ELSE 0 END  AS flag_pago_mes
  FROM proceso.pagos_hist
),

pagos_roll AS (
  SELECT
    pr.*,
    AVG(porc_pago_w) OVER (PARTITION BY nit_enmascarado, num_oblig_enmascarado
                           ORDER BY fecha_corte
                           ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)     AS porc_pago_m3,
    AVG(porc_pago_w) OVER (PARTITION BY nit_enmascarado, num_oblig_enmascarado
                           ORDER BY fecha_corte
                           ROWS BETWEEN 5 PRECEDING AND CURRENT ROW)     AS porc_pago_m6,

    SUM(flag_pago_mes) OVER (PARTITION BY nit_enmascarado, num_oblig_enmascarado
                             ORDER BY fecha_corte
                             ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)   AS cnt_mes_con_pago_m3,
    SUM(flag_pago_mes) OVER (PARTITION BY nit_enmascarado, num_oblig_enmascarado
                             ORDER BY fecha_corte
                             ROWS BETWEEN 5 PRECEDING AND CURRENT ROW)   AS cnt_mes_con_pago_m6,

    -- pendiente aprox 3M
    (porc_pago_w - LAG(porc_pago_w, 2) OVER (
       PARTITION BY nit_enmascarado, num_oblig_enmascarado ORDER BY fecha_corte
     )) / 2.0                                                             AS porc_pago_trend_3m,

    -- ratio pago/cuota (winsor a [0,2]) evitando /0
    LEAST(
      GREATEST(
        CASE WHEN valor_cuota_mes > 0.0 THEN pago_total / valor_cuota_mes END,
        0.0
      ),
      2.0
    )                                                                     AS ratio_pago_cuota,

    -- último mes con pago (hasta t)
    MAX(CASE WHEN flag_pago_mes = 1 THEN fecha_corte END) OVER (
      PARTITION BY nit_enmascarado, num_oblig_enmascarado
      ORDER BY fecha_corte
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )                                                                     AS last_pago_yyyymm
  FROM pagos_raw pr
),

pagos_feats AS (
  SELECT
    nit_enmascarado,
    num_oblig_enmascarado,
    fecha_corte,
    porc_pago_m3,
    porc_pago_m6,
    cnt_mes_con_pago_m3,
    cnt_mes_con_pago_m6,
    porc_pago_trend_3m,
    ratio_pago_cuota,
    CASE
      WHEN last_pago_yyyymm IS NULL THEN NULL
      ELSE
        (CAST(SUBSTR(CAST(fecha_corte     AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(last_pago_yyyymm AS STRING),1,4) AS INT)) * 12
        + (CAST(SUBSTR(CAST(fecha_corte     AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(last_pago_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_ultimo_pago
  FROM pagos_roll
),

-- =====================
-- 2) Gestión (recencias a partir de la base pivote histórica)
-- =====================
gestion_hist AS (
  SELECT
    CAST(nit_enmascarado       AS BIGINT) AS nit_enmascarado,
    CAST(num_oblig_enmascarado AS BIGINT) AS num_oblig_enmascarado,
    CAST(fecha_var_rpta_alt    AS BIGINT) AS fecha_corte,
    CAST(cant_gestiones                    AS BIGINT)  AS cant_gestiones,
    CAST(rpc                               AS BIGINT)  AS rpc,
    CAST(cant_promesas_cumplidas_binario   AS BIGINT)  AS promesa_cumplida_bin,
    CAST(cant_acuerdo_binario              AS BIGINT)  AS acuerdo_bin
  FROM proceso.base_label_tr
),

gestion_roll AS (
  SELECT
    g.*,
    MAX(CASE WHEN rpc                  > 0 THEN fecha_corte END) OVER (PARTITION BY nit_enmascarado, num_oblig_enmascarado
                                                                       ORDER BY fecha_corte
                                                                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_rpc_yyyymm,
    MAX(CASE WHEN cant_gestiones       > 0 THEN fecha_corte END) OVER (PARTITION BY nit_enmascarado, num_oblig_enmascarado
                                                                       ORDER BY fecha_corte
                                                                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_gestion_yyyymm,
    MAX(CASE WHEN promesa_cumplida_bin > 0 THEN fecha_corte END) OVER (PARTITION BY nit_enmascarado, num_oblig_enmascarado
                                                                       ORDER BY fecha_corte
                                                                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_promesa_yyyymm,
    MAX(CASE WHEN acuerdo_bin          > 0 THEN fecha_corte END) OVER (PARTITION BY nit_enmascarado, num_oblig_enmascarado
                                                                       ORDER BY fecha_corte
                                                                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_acuerdo_yyyymm
  FROM gestion_hist g
),

gestion_feats AS (
  SELECT
    nit_enmascarado,
    num_oblig_enmascarado,
    fecha_corte,
    CASE WHEN last_rpc_yyyymm IS NULL THEN NULL ELSE
      (CAST(SUBSTR(CAST(fecha_corte AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(last_rpc_yyyymm AS STRING),1,4) AS INT)) * 12
      + (CAST(SUBSTR(CAST(fecha_corte AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(last_rpc_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_rpc,
    CASE WHEN last_gestion_yyyymm IS NULL THEN NULL ELSE
      (CAST(SUBSTR(CAST(fecha_corte AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(last_gestion_yyyymm AS STRING),1,4) AS INT)) * 12
      + (CAST(SUBSTR(CAST(fecha_corte AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(last_gestion_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_gestion,
    CASE WHEN last_promesa_yyyymm IS NULL THEN NULL ELSE
      (CAST(SUBSTR(CAST(fecha_corte AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(last_promesa_yyyymm AS STRING),1,4) AS INT)) * 12
      + (CAST(SUBSTR(CAST(fecha_corte AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(last_promesa_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_promesa_cumplida,
    CASE WHEN last_acuerdo_yyyymm IS NULL THEN NULL ELSE
      (CAST(SUBSTR(CAST(fecha_corte AS STRING),1,4) AS INT) - CAST(SUBSTR(CAST(last_acuerdo_yyyymm AS STRING),1,4) AS INT)) * 12
      + (CAST(SUBSTR(CAST(fecha_corte AS STRING),5,2) AS INT) - CAST(SUBSTR(CAST(last_acuerdo_yyyymm AS STRING),5,2) AS INT))
    END AS meses_desde_acuerdo
  FROM gestion_roll
),

-- =====================
-- 3) Scores legados (tipados a DOUBLE)
-- =====================
scores_t AS (
  SELECT
    CAST(nit_enmascarado       AS BIGINT) AS nit_enmascarado,
    CAST(num_oblig_enmascarado AS BIGINT) AS num_oblig_enmascarado,
    CAST(fecha_corte           AS BIGINT) AS fecha_corte,
    LEAST(GREATEST(CAST(prob_propension    AS DOUBLE), 0.0), 1.0) AS prob_propension,
    LEAST(GREATEST(CAST(prob_auto_cura     AS DOUBLE), 0.0), 1.0) AS prob_auto_cura,
    LEAST(GREATEST(CAST(prob_alrt_temprana AS DOUBLE), 0.0), 1.0) AS prob_alrt_temprana
  FROM proceso.scores_cobr_hist
),

-- =====================
-- 4) MDM cliente (tipado + ratios)
-- =====================
mdm_t AS (
  SELECT
    CAST(nit_enmascarado AS BIGINT)                                    AS nit_enmascarado,
    CAST(year * 100 + month AS BIGINT)                                 AS fecha_corte,
    CAST(edad_cli       AS BIGINT)                                     AS edad_cli,
    CAST(estado_civil   AS STRING)                                     AS estado_civil,
    CAST(nivel_academico AS STRING)                                    AS nivel_academico,
    CAST(ocup           AS STRING)                                     AS ocup,
    CAST(total_ing      AS DOUBLE)                                     AS total_ing,
    CAST(tot_activos    AS DOUBLE)                                     AS tot_activos,
    CAST(tot_pasivos    AS DOUBLE)                                     AS tot_pasivos,
    CAST(region_of      AS STRING)                                     AS region_of,
    CAST(segm           AS STRING)                                     AS segm,
    CAST(subsegm        AS STRING)                                     AS subsegm,
    CASE WHEN CAST(tot_activos AS DOUBLE) > 0.0
         THEN CAST(tot_pasivos AS DOUBLE) / CAST(tot_activos AS DOUBLE) END        AS ratio_pasivo_activo,
    LN(1.0 + COALESCE(CAST(total_ing AS DOUBLE), 0.0))                              AS log_ingresos
  FROM proceso.mdm_cliente_hist
),

-- =====================
-- 5) Snap de obligación/mora/oferta en t (tipado)
-- =====================
snap_t AS (
  SELECT
    CAST(nit_enmascarado          AS BIGINT)   AS nit_enmascarado,
    CAST(num_oblig_enmascarado    AS BIGINT)   AS num_oblig_enmascarado,
    CAST(num_oblig_orig_enmascarado AS BIGINT) AS num_oblig_orig_enmascarado,
    CAST(fecha_var_rpta_alt       AS BIGINT)   AS fecha_corte,  -- t
    CAST(banca        AS STRING)  AS banca,
    CAST(segmento     AS STRING)  AS segmento,
    CAST(producto     AS STRING)  AS producto,
    CAST(producto_cons AS STRING) AS producto_cons,
    CAST(aplicativo   AS STRING)  AS aplicativo,
    CAST(min_mora     AS BIGINT)  AS min_mora,
    CAST(max_mora     AS BIGINT)  AS max_mora,
    CAST(dias_mora_fin AS BIGINT) AS dias_mora_fin,
    CAST(rango_mora   AS STRING)  AS rango_mora,
    CAST(vlr_obligacion AS DOUBLE) AS vlr_obligacion,
    CAST(vlr_vencido    AS DOUBLE) AS vlr_vencido,
    CAST(saldo_capital  AS DOUBLE) AS saldo_capital,
    CAST(endeudamiento  AS DOUBLE) AS endeudamiento,
    CAST(cant_alter_posibles AS BIGINT) AS cant_alter_posibles,
    CAST(desc_alternativa1 AS STRING) AS desc_alternativa1,
    CAST(desc_alternativa2 AS STRING) AS desc_alternativa2,
    CAST(desc_alternativa3 AS STRING) AS desc_alternativa3,
    CAST(cant_gestiones AS BIGINT)    AS cant_gestiones_t,
    CAST(rpc            AS BIGINT)    AS rpc_t,
    CAST(cant_promesas_cumplidas_binario AS BIGINT) AS promesa_cumplida_bin_t,
    CAST(cant_acuerdo_binario          AS BIGINT)   AS acuerdo_bin_t
  FROM proceso.base_label_tr
),

-- =====================
-- 6) Etiqueta t+1 y alineación a t
-- =====================
label_t1 AS (
  SELECT
    CAST(nit_enmascarado          AS BIGINT)   AS nit_enmascarado,
    CAST(num_oblig_enmascarado    AS BIGINT)   AS num_oblig_enmascarado,
    CAST(num_oblig_orig_enmascarado AS BIGINT) AS num_oblig_orig_enmascarado,
    CAST(fecha_var_rpta_alt       AS BIGINT)   AS fecha_t1,     -- t+1
    CAST(var_rpta_alt             AS TINYINT)  AS var_rpta_alt
  FROM proceso.base_label_tr
),

label_aligned AS (
  SELECT
    l.*,
    CAST(
      CASE WHEN MOD(l.fecha_t1,100) = 1
           THEN ( (l.fecha_t1/100 - 1) * 100 + 12 )
           ELSE ( l.fecha_t1 - 1 )
      END AS BIGINT
    ) AS fecha_t
  FROM label_t1 l
),

-- =====================
-- 7) Unión de features en t
-- =====================
features_t AS (
  SELECT
    base.nit_enmascarado,
    base.num_oblig_enmascarado,
    base.num_oblig_orig_enmascarado,
    base.fecha_corte,

    -- (A) Pagos
    CAST(pf.porc_pago_m3            AS DOUBLE) AS porc_pago_m3,
    CAST(pf.porc_pago_m6            AS DOUBLE) AS porc_pago_m6,
    CAST(pf.cnt_mes_con_pago_m3     AS BIGINT) AS cnt_mes_con_pago_m3,
    CAST(pf.cnt_mes_con_pago_m6     AS BIGINT) AS cnt_mes_con_pago_m6,
    CAST(pf.porc_pago_trend_3m      AS DOUBLE) AS porc_pago_trend_3m,
    CAST(pf.ratio_pago_cuota        AS DOUBLE) AS ratio_pago_cuota,
    CAST(pf.meses_desde_ultimo_pago AS BIGINT) AS meses_desde_ultimo_pago,

    -- (B) Gestión (recencias)
    CAST(gf.meses_desde_rpc               AS BIGINT) AS meses_desde_rpc,
    CAST(gf.meses_desde_gestion           AS BIGINT) AS meses_desde_gestion,
    CAST(gf.meses_desde_promesa_cumplida  AS BIGINT) AS meses_desde_promesa_cumplida,
    CAST(gf.meses_desde_acuerdo           AS BIGINT) AS meses_desde_acuerdo,

    -- (C) Scores legados
    sc.prob_propension,
    sc.prob_auto_cura,
    sc.prob_alrt_temprana,

    -- (D) MDM
    mdm.edad_cli,
    mdm.estado_civil,
    mdm.nivel_academico,
    mdm.ocup,
    mdm.total_ing,
    mdm.tot_activos,
    mdm.tot_pasivos,
    mdm.region_of,
    mdm.segm,
    mdm.subsegm,
    mdm.ratio_pasivo_activo,
    mdm.log_ingresos,

    -- (E) Estado obligación / mora / oferta
    base.banca, base.segmento, base.producto, base.producto_cons, base.aplicativo,
    base.min_mora, base.max_mora, base.dias_mora_fin, base.rango_mora,
    base.vlr_obligacion, base.vlr_vencido, base.saldo_capital, base.endeudamiento,
    base.cant_alter_posibles, base.desc_alternativa1, base.desc_alternativa2, base.desc_alternativa3,
    base.cant_gestiones_t, base.rpc_t, base.promesa_cumplida_bin_t, base.acuerdo_bin_t,

    -- (F) Derivadas (ratios/buckets/flags)
    CASE WHEN base.saldo_capital   > 0.0 THEN base.vlr_vencido   / base.saldo_capital   END AS ratio_vencido_saldo,
    CASE WHEN base.vlr_obligacion  > 0.0 THEN base.saldo_capital / base.vlr_obligacion  END AS ratio_saldo_oblig,
    LN(1.0 + base.vlr_obligacion)  AS log_vlr_oblig,
    LN(1.0 + base.vlr_vencido)     AS log_vlr_vencido,
    LN(1.0 + base.saldo_capital)   AS log_saldo_capital,

    CASE
      WHEN base.dias_mora_fin <  1  THEN 'mora_0'
      WHEN base.dias_mora_fin < 31  THEN 'mora_1_30'
      WHEN base.dias_mora_fin < 61  THEN 'mora_31_60'
      WHEN base.dias_mora_fin < 91  THEN 'mora_61_90'
      ELSE 'mora_90plus'
    END AS bucket_mora,

    CASE
      WHEN base.endeudamiento IS NULL THEN 'unk'
      WHEN base.endeudamiento < 0.3   THEN 'end_low'
      WHEN base.endeudamiento < 0.6   THEN 'end_mid'
      WHEN base.endeudamiento < 0.9   THEN 'end_high'
      ELSE 'end_very_high'
    END AS bucket_endeudamiento,

    CASE WHEN base.vlr_vencido < 0.0 OR base.saldo_capital < 0.0 OR base.vlr_obligacion < 0.0 THEN 1 ELSE 0 END AS flag_valor_negativo,
    CASE WHEN base.vlr_vencido > base.saldo_capital * 1.1 THEN 1 ELSE 0 END AS flag_vencido_gt_saldo

  FROM snap_t base
  LEFT JOIN pagos_feats  pf
    ON pf.nit_enmascarado = base.nit_enmascarado
   AND pf.num_oblig_enmascarado = base.num_oblig_enmascarado
   AND pf.fecha_corte = base.fecha_corte
  LEFT JOIN gestion_feats gf
    ON gf.nit_enmascarado = base.nit_enmascarado
   AND gf.num_oblig_enmascarado = base.num_oblig_enmascarado
   AND gf.fecha_corte = base.fecha_corte
  LEFT JOIN scores_t sc
    ON sc.nit_enmascarado = base.nit_enmascarado
   AND sc.num_oblig_enmascarado = base.num_oblig_enmascarado
   AND sc.fecha_corte = base.fecha_corte
  LEFT JOIN mdm_t mdm
    ON mdm.nit_enmascarado = base.nit_enmascarado
   AND mdm.fecha_corte = base.fecha_corte
),

-- =====================
-- 8) Ensamble final (Y(t+1) unido con features de t)
-- =====================
dataset_tr AS (
  SELECT
    la.nit_enmascarado as nit_enmascarado1,
    la.num_oblig_enmascarado as num_oblig_enmascarado1,
    la.num_oblig_orig_enmascarado as num_oblig_orig_enmascarado1,
    la.fecha_t  AS fecha_features_t,   -- t
    la.fecha_t1 AS fecha_label_t1,     -- t+1
    la.var_rpta_alt,
    CONCAT(CAST(la.nit_enmascarado AS STRING),'#',
           CAST(la.num_oblig_orig_enmascarado AS STRING),'#',
           CAST(la.num_oblig_enmascarado AS STRING))       AS ID,
    f.nit_enmascarado,
    f.num_oblig_enmascarado,
    f.num_oblig_orig_enmascarado,
    f.fecha_corte,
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

  FROM label_aligned la
  LEFT JOIN features_t f
    ON f.nit_enmascarado            = la.nit_enmascarado
   AND f.num_oblig_enmascarado      = la.num_oblig_enmascarado
   AND f.num_oblig_orig_enmascarado = la.num_oblig_orig_enmascarado
   AND f.fecha_corte                = la.fecha_t
)

SELECT f.nit_enmascarado,
    f.num_oblig_enmascarado,
    f.num_oblig_orig_enmascarado,
    f.fecha_features_t,   -- t
    f.fecha_label_t1, -- t+1
    f.var_rpta_alt,
    f.ID,
    f.fecha_corte,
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
    f.flag_vencido_gt_saldo FROM dataset_tr f;
