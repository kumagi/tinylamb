-- Representative real-SQL suite for check_jit_ir_gate.py and
-- check_rule_reachability.py (plan §7.1–7.3, Phase 0 slice 0-G).
--
-- Format:
--   -- @setup
--   <DDL / DML / ANALYZE statements, semicolon-terminated>
--   -- @query <name> [tags=t1,t2,...]
--   <single SELECT/WITH statement, semicolon-terminated>
--
-- Note: `t` has 20,000 rows (enough to trigger R4b JIT promotion and TLCS/PAX
-- compaction while running in a few seconds on 1T–4T).

-- @setup
CREATE TABLE dim (
  k INT64 NOT NULL PRIMARY KEY,
  cat STRING NOT NULL,
  w INT64 NOT NULL,
  region INT64 NOT NULL
);

CREATE TABLE dim2 (
  r INT64 NOT NULL PRIMARY KEY,
  label STRING NOT NULL
);

CREATE TABLE t (
  id INT64 NOT NULL PRIMARY KEY,
  k INT64 NOT NULL,
  r INT64 NOT NULL,
  g INT64,
  a INT64 NOT NULL,
  b INT64,
  d DATE NOT NULL,
  ts TIMESTAMP NOT NULL,
  p DOUBLE NOT NULL,
  disc DOUBLE NOT NULL,
  amt NUMERIC NOT NULL,
  tax NUMERIC,
  s STRING NOT NULL
);

CREATE TABLE t_fk (
  id INT64 NOT NULL PRIMARY KEY,
  k INT64 NOT NULL REFERENCES dim(k),
  v INT64 NOT NULL
);

CREATE INDEX idx_t_a_b ON t (a, b);
CREATE INDEX idx_t_k ON t (k);
CREATE INDEX idx_t_d ON t (d);
CREATE INDEX idx_dim_region ON dim (region);

INSERT INTO dim2
SELECT x, CONCAT('REG_', CAST(x AS STRING))
FROM UNNEST(GENERATE_ARRAY(0, 19)) AS x;

INSERT INTO dim
SELECT
  x,
  CASE MOD(x, 4) WHEN 0 THEN 'ALPHA' WHEN 1 THEN 'BETA' WHEN 2 THEN 'GAMMA' ELSE 'DELTA' END,
  x * 3,
  MOD(x, 20)
FROM UNNEST(GENERATE_ARRAY(0, 999)) AS x;

INSERT INTO t
SELECT
  i * 1000 + j AS id,
  MOD(i * 1000 + j, 1000) AS k,
  MOD(i * 7 + j, 20) AS r,
  CASE WHEN MOD(j, 17) = 0 THEN NULL ELSE MOD(j, 8) END AS g,
  MOD(i * 37 + j * 13, 1000) AS a,
  CASE WHEN MOD(j, 23) = 0 THEN NULL ELSE MOD(j * 7, 500) END AS b,
  DATE_FROM_UNIX_DATE(8766 + MOD(i * 11 + j, 365)) AS d,
  CAST(CONCAT(
    '2024-01-',
    CASE WHEN MOD(i + j, 15) + 1 < 10 THEN '0' ELSE '' END,
    CAST(MOD(i + j, 15) + 1 AS STRING),
    ' ',
    CASE WHEN MOD(j, 24) < 10 THEN '0' ELSE '' END,
    CAST(MOD(j, 24) AS STRING),
    ':00:00 UTC'
  ) AS TIMESTAMP) AS ts,
  CAST(100 + MOD(j, 900) AS DOUBLE) AS p,
  CAST(MOD(j, 10) AS DOUBLE) * 0.01 AS disc,
  CAST(100 + MOD(j, 900) AS NUMERIC) * NUMERIC '1.25' AS amt,
  CASE WHEN MOD(j, 19) = 0 THEN NULL ELSE CAST(MOD(j, 10) AS NUMERIC) * NUMERIC '0.05' END AS tax,
  CASE MOD(j, 5)
    WHEN 0 THEN 'PROMO_A'
    WHEN 1 THEN 'PROMO_B'
    WHEN 2 THEN 'STD_C'
    WHEN 3 THEN 'STD_D'
    ELSE 'OTHER_E'
  END AS s
FROM UNNEST(GENERATE_ARRAY(0, 19)) AS i, UNNEST(GENERATE_ARRAY(0, 999)) AS j;

INSERT INTO t_fk
SELECT x, MOD(x, 1000), MOD(x * 11, 500)
FROM UNNEST(GENERATE_ARRAY(0, 999)) AS x;

ANALYZE TABLE dim;
ANALYZE TABLE dim2;
ANALYZE TABLE t;
ANALYZE TABLE t_fk;

-- ===========================================================================
-- Report L2 core Q1-Q6 (JIT IR & SIMD focus)
-- ===========================================================================

-- @query q1_scan_filter_agg tags=core,jit,filter,agg
SELECT SUM(p * (1.0 - disc))
FROM t
WHERE d >= DATE '1994-02-01' AND d < DATE '1994-08-01'
  AND disc >= 0.02 AND disc <= 0.07 AND a < 500;

-- @query q2_low_ndv_group_agg tags=core,jit,agg
SELECT g, COUNT(*), SUM(a), AVG(a), SUM(p * (1.0 - disc)), MIN(b), MAX(b)
FROM t
WHERE a >= 100 AND a <= 800
GROUP BY g;

-- @query q3_arith_const_div_case tags=core,jit,filter,const_div
SELECT id, a * 3 + 1, DIV(a, 7),
       CASE MOD(a, 4) WHEN 0 THEN 10 WHEN 1 THEN 20 WHEN 2 THEN 30 ELSE 40 END
FROM t
WHERE (a >= 250 AND b < 200) OR k = 42;

-- @query q4_join_group_agg tags=core,jit,join,agg
SELECT dim.cat, SUM(t.p * (1.0 - t.disc)), COUNT(*)
FROM t JOIN dim ON t.k = dim.k
WHERE t.a < 400 AND dim.w < 1500
GROUP BY dim.cat;

-- @query q5_like_conditional_agg tags=core,jit,like,agg
SELECT SUM(CASE WHEN s LIKE 'PROMO%' THEN p * (1.0 - disc) ELSE 0.0 END),
       SUM(p * (1.0 - disc))
FROM t
WHERE d >= DATE '1994-03-01';

-- @query q6_in_list_groupby_topn tags=core,jit,in,agg,topn
SELECT k, SUM(a)
FROM t
WHERE a IN (10, 20, 30, 40, 50, 60)
GROUP BY k
ORDER BY 2 DESC
LIMIT 10;

-- @query q3b_pow2_div_mod tags=jit,const_div
SELECT id, DIV(a, 8), MOD(a, 16), DIV(a, 100), MOD(a, 7)
FROM t
WHERE a >= 0;

-- @query filter_bench_shape tags=jit,filter
SELECT id
FROM t
WHERE (a >= 250 AND b < 200) OR k = 42;

-- ===========================================================================
-- NUMERIC & TIMESTAMP / temporal
-- ===========================================================================

-- @query numeric_arith_agg tags=jit,numeric,agg
SELECT g, SUM(amt * (NUMERIC '1.0' - COALESCE(tax, NUMERIC '0.0'))), AVG(amt), COUNT(tax)
FROM t
WHERE amt >= NUMERIC '200.00' AND amt <= NUMERIC '900.00'
GROUP BY g;

-- @query numeric_filter_project tags=jit,numeric,filter
SELECT id, amt + NUMERIC '10.50', amt - COALESCE(tax, NUMERIC '0.00')
FROM t
WHERE amt > NUMERIC '500.00' AND tax IS NOT NULL
LIMIT 100;

-- @query timestamp_extract_range tags=jit,timestamp,agg
SELECT EXTRACT(DAY FROM ts) AS dy, COUNT(*), MIN(ts), MAX(ts)
FROM t
WHERE ts >= TIMESTAMP '2024-01-02 00:00:00 UTC'
  AND ts < TIMESTAMP '2024-01-10 00:00:00 UTC'
GROUP BY dy
ORDER BY dy;

-- @query date_extract_filter tags=jit,timestamp,filter
SELECT COUNT(*)
FROM t
WHERE EXTRACT(YEAR FROM d) = 1994 AND EXTRACT(MONTH FROM d) IN (3, 4, 5);

-- ===========================================================================
-- Window, Sort, TopN & Wave F R8a / R8b
-- ===========================================================================

-- @query window_topn_rank tags=window,topn
SELECT id, g, a
FROM (
  SELECT id, g, a, ROW_NUMBER() OVER (PARTITION BY g ORDER BY a DESC, id ASC) AS rn
  FROM t
)
WHERE rn <= 3;

-- @query wavef_r8a_window_sort_share tags=window,wavef,r8a
SELECT id,
       SUM(a) OVER (PARTITION BY r ORDER BY k, id),
       COUNT(*) OVER (PARTITION BY r ORDER BY k),
       ROW_NUMBER() OVER (PARTITION BY r ORDER BY k, id)
FROM t
WHERE a < 200;

-- @query wavef_r8b_distinct_on_top1 tags=window,wavef,r8b
SELECT DISTINCT ON (r) r, id, a
FROM t
ORDER BY r, a DESC, id ASC;

-- ===========================================================================
-- Joins (star, outer, semi, anti, join elim, R11 disjunctive, RPT)
-- ===========================================================================

-- @query join_star_3way tags=join,rpt
SELECT t.id, dim.cat, dim2.label
FROM t
JOIN dim ON t.k = dim.k
JOIN dim2 ON t.r = dim2.r
WHERE dim.region = 3 AND dim2.r < 5;

-- @query join_left_elim tags=join,rbo
SELECT t.id, t.a FROM t LEFT JOIN dim ON t.k = dim.k WHERE t.a < 50;

-- @query join_fk_inner_elim tags=join,rbo
SELECT f.id, f.v FROM t_fk f JOIN dim d ON f.k = d.k;

-- @query join_self_pk_elim tags=join,rbo
SELECT d1.k, d2.cat FROM dim d1 JOIN dim d2 ON d1.k = d2.k WHERE d1.region = 2;

-- @query join_left_to_inner tags=join,rbo
SELECT t.id, dim.cat FROM t LEFT JOIN dim ON t.k = dim.k WHERE dim.region = 1;

-- @query join_left_to_anti tags=join,rbo
SELECT t.id FROM t LEFT JOIN dim ON t.k = dim.k WHERE dim.k IS NULL;

-- @query join_right_and_full tags=join,cbo
SELECT d.k, d2.label
FROM dim d RIGHT JOIN dim2 d2 ON d.region = d2.r
WHERE d2.r < 3;

-- @query join_full_outer tags=join,cbo
SELECT d.k, d2.r
FROM (SELECT k, region FROM dim WHERE k < 10) d
FULL OUTER JOIN (SELECT r FROM dim2 WHERE r < 5) d2 ON d.region = d2.r;

-- @query join_disjunctive_r11 tags=join,r11
SELECT COUNT(*)
FROM t JOIN dim ON t.k = dim.k
WHERE (t.a < 100 AND dim.cat = 'ALPHA')
   OR (t.a >= 800 AND dim.cat = 'BETA');

-- @query join_in_large_20 tags=join,in,cbo
SELECT COUNT(*)
FROM t JOIN dim ON t.k = dim.k JOIN dim2 ON t.r = dim2.r
WHERE dim.k IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20);

-- ===========================================================================
-- SetOp & ROLLUP / GROUPING SETS
-- ===========================================================================

-- @query setop_union_all_ord_lim tags=setop,topn
SELECT id, a FROM t WHERE r = 0
UNION ALL
SELECT id, a FROM t WHERE r = 1
ORDER BY id
LIMIT 10;

-- @query setop_union_distinct tags=setop
SELECT k FROM t WHERE a < 20
UNION DISTINCT
SELECT k FROM dim WHERE region = 0;

-- @query setop_intersect_distinct tags=setop
SELECT k FROM t WHERE a < 50
INTERSECT DISTINCT
SELECT k FROM dim WHERE region = 1;

-- @query setop_except_distinct tags=setop
SELECT k FROM dim WHERE region < 5
EXCEPT DISTINCT
SELECT k FROM t WHERE a < 10;

-- @query rollup_sum_count tags=rollup,agg
SELECT r, g, SUM(a), COUNT(*)
FROM t
WHERE r < 4
GROUP BY ROLLUP(r, g);

-- ===========================================================================
-- Subqueries, LIKE, IN, simplification
-- ===========================================================================

-- @query subq_corr_exists tags=subquery,join
SELECT d.k
FROM dim d
WHERE EXISTS (SELECT 1 FROM t WHERE t.k = d.k AND t.a > 950);

-- @query subq_not_in_nullable tags=subquery,join
SELECT d.k
FROM dim d
WHERE d.k < 50 AND d.k NOT IN (SELECT b FROM t WHERE a < 200);

-- @query subq_in_groupby_having tags=subquery,agg
SELECT d.k
FROM dim d
WHERE d.k IN (SELECT k FROM t GROUP BY k HAVING SUM(a) > 10000);

-- @query subq_corr_avg tags=subquery,agg
SELECT COUNT(*)
FROM t
WHERE t.a > (SELECT AVG(t2.a) FROM t t2 WHERE t2.r = t.r);

-- @query like_shapes tags=jit,like,filter
SELECT COUNT(*)
FROM t
WHERE s LIKE 'PROMO%' OR s LIKE '%_C' OR s LIKE '%TD_%';

-- @query in_order_by_desc tags=in,index
SELECT a FROM t WHERE a IN (1, 2, 3) ORDER BY a DESC LIMIT 6;

-- @query filter_contradiction_and_limit0 tags=rbo,wavef
SELECT id FROM t WHERE a > 500 AND a < 100;

-- @query limit_zero tags=wavef
SELECT id, a FROM t WHERE a > 10 ORDER BY a LIMIT 0;

-- ===========================================================================
-- Wave F features: K8, K11, L12, C3-C5, R4a, PartialAggMode (EagerAgg)
-- ===========================================================================

-- @query wavef_k8_surrogate_dim_noncompact tags=wavef,k8,agg
-- Non-compact aggregate (COUNT DISTINCT) so 59ca58dc does not exclude K8.
SELECT dim.cat, dim2.label, COUNT(DISTINCT t.a)
FROM t
JOIN dim ON t.k = dim.k
JOIN dim2 ON t.r = dim2.r
GROUP BY dim.cat, dim2.label;

-- @query wavef_k11_group_join_int tags=wavef,k11,join,agg
-- Exact unique build-side key (dim.k PK), no DOUBLE, no residual predicate.
SELECT dim.k, SUM(t.a), COUNT(*)
FROM t JOIN dim ON t.k = dim.k
GROUP BY dim.k;

-- @query wavef_l12_partition_chain tags=wavef,l12,join,agg
SELECT t.k, SUM(t.a), COUNT(*)
FROM t JOIN t_fk f ON t.k = f.k
GROUP BY t.k;

-- @query wavef_c3_c4_c5_pax_pred_minmax tags=wavef,codec,c3,c4,c5
SELECT MIN(a), MAX(a), COUNT(*)
FROM t
WHERE a >= 10 AND a <= 900 AND s = 'PROMO_A';

-- @query wavef_r4a_singleton_reduce tags=wavef,r4a,agg
SELECT k, SUM(a), COUNT(*)
FROM (SELECT k, a FROM t WHERE id = 1 LIMIT 1)
GROUP BY k;

-- @query wavef_eager_agg_over_join tags=wavef,agg,join
SELECT dim.cat, SUM(t.a), AVG(t.a), COUNT(*)
FROM t JOIN dim ON t.k = dim.k
GROUP BY dim.cat;

-- @query groupby_limit_r7d tags=agg,topn
SELECT k, COUNT(*)
FROM t
GROUP BY k
LIMIT 5;

-- @query cte_shared_multi_use tags=cte,agg
WITH c AS (SELECT r, SUM(a) AS sa FROM t GROUP BY r)
SELECT c1.r, c1.sa, c2.sa
FROM c c1 JOIN c c2 ON c1.r = c2.r
WHERE c1.r = 2 AND c2.r = 2;

-- ===========================================================================
-- Phase 1 additive coverage (all 46 G0 queries above remain unchanged for
-- baseline comparability; new queries carry tag `p1`).
-- ===========================================================================

-- @query r7b_derived_order_limit tags=p1,r7b,topn
-- Sort on unindexed `p` (not indexed `a`) so an explicit kOrder/kTopN exists.
SELECT id, p
FROM (SELECT id, p FROM t ORDER BY p DESC) u
LIMIT 5;

-- @query r7b_union_all_branch_limit tags=p1,r7b,setop,topn
SELECT id, p FROM (SELECT id, p FROM t WHERE r = 0 ORDER BY p DESC LIMIT 50)
UNION ALL
SELECT id, p FROM (SELECT id, p FROM t WHERE r = 1 ORDER BY p DESC LIMIT 50)
LIMIT 5;

-- @query r7b_derived_limit_offset tags=p1,r7b,topn
SELECT id, p
FROM (SELECT id, p FROM t WHERE r = 0 ORDER BY p DESC LIMIT 50) u
LIMIT 5 OFFSET 3;

-- @query rollup_lattice_sum_avg_numeric tags=p1,rollup,agg,numeric
SELECT r, g,
       SUM(a), AVG(a),
       SUM(p), AVG(p),
       SUM(amt), AVG(amt),
       COUNT(*)
FROM t
WHERE r < 4
GROUP BY ROLLUP(r, g);

-- @query rollup_3col_join tags=p1,rollup,agg,join
SELECT dim.cat, dim2.label, t.g, SUM(t.a), AVG(t.p), COUNT(*)
FROM t
JOIN dim ON t.k = dim.k
JOIN dim2 ON t.r = dim2.r
WHERE t.r < 3
GROUP BY ROLLUP(dim.cat, dim2.label, t.g);

-- @query k8_surrogate_dim_compact tags=p1,k8,join,agg
SELECT dim.cat, dim2.label, SUM(t.a), COUNT(*)
FROM t
JOIN dim ON t.k = dim.k
JOIN dim2 ON t.r = dim2.r
GROUP BY dim.cat, dim2.label;

-- @query k11_group_join_left_outer tags=p1,k11,join,agg
SELECT dim.k, SUM(t.a), COUNT(t.b)
FROM t LEFT JOIN dim ON t.k = dim.k
WHERE t.a < 500
GROUP BY dim.k;

-- @query numeric_case_round_setop tags=p1,jit,numeric,setop
SELECT g, SUM(ROUND(amt, 1)), MIN(amt), MAX(COALESCE(tax, NUMERIC '0.00'))
FROM (
  SELECT g, amt, tax FROM t WHERE r = 0
  UNION ALL
  SELECT g, amt * NUMERIC '2.0', tax FROM t WHERE r = 1
) u
GROUP BY g;

-- @query timestamp_interval_arith tags=p1,jit,timestamp,interval,filter
SELECT EXTRACT(HOUR FROM ts) AS hr,
       COUNT(*),
       SUM(TIMESTAMP_DIFF(TIMESTAMP_ADD(ts, INTERVAL 2 HOUR), ts, HOUR))
FROM t
WHERE ts >= TIMESTAMP_ADD(TIMESTAMP '2024-01-01 00:00:00 UTC', INTERVAL 1 DAY)
  AND ts < TIMESTAMP '2024-01-08 00:00:00 UTC'
  AND d >= DATE_ADD(DATE '1994-01-01', INTERVAL 30 DAY)
GROUP BY hr
ORDER BY hr;

-- @query window_sliding_frame_and_lag tags=p1,window
SELECT id, r,
       SUM(a) OVER (PARTITION BY r ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
       LAG(a, 1, 0) OVER (PARTITION BY r ORDER BY id),
       DENSE_RANK() OVER (PARTITION BY r ORDER BY a DESC)
FROM t
WHERE r < 2 AND a < 100;

-- @query setop_union_all_outer_filter tags=p1,setop,filter
SELECT id
FROM (
  SELECT id, r FROM t WHERE a < 100
  UNION ALL
  SELECT id, r FROM t WHERE a > 900
) u
WHERE u.r = 0;

-- @query like_escape_and_prefix_suffix tags=p1,jit,like,filter
SELECT COUNT(*)
FROM t
WHERE (s LIKE 'PROMO\\_%' AND s NOT LIKE 'OTHER%')
   OR (STARTS_WITH(s, 'STD') AND ENDS_WITH(s, '_D'));

-- @query in_string_and_dense_int_nullable tags=p1,jit,in,filter
SELECT COUNT(*)
FROM t
WHERE s IN ('PROMO_A', 'STD_C', 'OTHER_E')
  AND b IN (0, 7, 14, 21, 28, 35, 42, 49);

-- ===========================================================================
-- Phase 2-5 additive coverage (XC-07b: original G0/P1 queries unchanged for
-- baseline comparability; new queries carry tag `p5`).
-- ===========================================================================

-- @query p5_freejoin_triangle_self tags=p5,join,freejoin
SELECT COUNT(*)
FROM dim d1
JOIN dim d2 ON d1.region = d2.region
JOIN dim d3 ON d2.region = d3.region AND d3.k = d1.k
WHERE d1.region < 2 AND d1.k < 40;

-- @query p5_dhj_diamond_shape tags=p5,join,dhj
SELECT COUNT(*), COALESCE(SUM(b.a + c.a + d.r), 0)
FROM dim a
JOIN t b ON b.k = a.k
JOIN t c ON c.k = a.k
JOIN dim2 d ON d.r = b.r AND d.r = c.r
WHERE a.region = 1 AND d.r < 5 AND b.a < 50 AND c.a < 50;

-- @query p5_parachute_fk_inner tags=p5,join,parachute
SELECT COUNT(*), SUM(f.v)
FROM t_fk f
JOIN dim d ON f.k = d.k
WHERE d.region = 2;

-- @query p5_numeric_collate_und_ci tags=p5,numeric,collate,agg
SELECT LOWER(k1), COUNT(*), SUM(amt)
FROM (SELECT COLLATE(s, 'und:ci') AS k1, amt FROM t WHERE amt >= NUMERIC '100.00')
GROUP BY k1;

-- @query p5_lateral_top1 tags=p5,subquery,lateral
SELECT d.k, l.max_a
FROM dim d,
LATERAL (SELECT t.a AS max_a FROM t WHERE t.k = d.k ORDER BY t.a DESC LIMIT 1) l
WHERE d.region = 0 AND d.k < 40;

-- @query p5_cube_grouping_sets tags=p5,agg,cube
SELECT r, g, GROUPING(r), GROUPING(g), SUM(a), COUNT(*)
FROM t
WHERE r < 3
GROUP BY CUBE (r, g);

-- @query p5_grouping_sets_numeric tags=p5,agg,numeric
SELECT s, g, SUM(amt), COUNT(*)
FROM t
WHERE r < 4
GROUP BY GROUPING SETS ((s), (g), ());

-- @query p5_qualify_window_rank tags=p5,window,qualify
SELECT id, r, a
FROM t
WHERE r < 3
QUALIFY DENSE_RANK() OVER (PARTITION BY r ORDER BY a DESC, id) <= 2;

-- @query p5_setop_intersect_all tags=p5,setop
SELECT k FROM t WHERE a < 30
INTERSECT ALL
SELECT k FROM t WHERE a < 60 AND r < 10;

-- @query p5_setop_except_all tags=p5,setop
SELECT k FROM dim WHERE region < 3
EXCEPT ALL
SELECT k FROM t_fk WHERE v < 50;

-- @query p5_with_recursive_counter tags=p5,cte,recursive
WITH RECURSIVE cnt AS (
  SELECT 1 AS n
  UNION ALL
  SELECT n + 1 FROM cnt WHERE n < 10
)
SELECT COUNT(*), SUM(n) FROM cnt;

-- @query p5_corr_not_exists tags=p5,subquery,anti
SELECT d.k
FROM dim d
WHERE d.region = 0
  AND NOT EXISTS (SELECT 1 FROM t WHERE t.k = d.k AND t.a > 990);

-- @query p5_high_card_count_distinct tags=p5,agg,distinct
SELECT r, COUNT(DISTINCT k), COUNT(DISTINCT b), SUM(a)
FROM t
GROUP BY r;

-- ===========================================================================
-- sarg-ineq: DIV sargability and inequality closure (expression rewrites)
-- ===========================================================================

-- @query sarg_ineq_div_range tags=sarg,expr
SELECT COUNT(*), SUM(b)
FROM t
WHERE DIV(a, 10) = 42;

-- @query sarg_ineq_closure_bound tags=sarg,expr
SELECT COUNT(*)
FROM t
WHERE b < a AND a <= 100;

-- ===========================================================================
-- cascades-rules: cost-based Cascades logical alternatives (each query
-- makes one W3-A rule fire on real SQL)
-- ===========================================================================

-- @query cr_join_disjunction_union_all tags=cascades,join,or
SELECT COUNT(*), SUM(t_fk.v)
FROM dim JOIN t_fk ON dim.k = t_fk.k OR dim.w = t_fk.v;

-- @query cr_eager_distinct_agg_below_join tags=cascades,join,agg,distinct
SELECT dim.region, COUNT(DISTINCT t.a), MAX(t.b)
FROM t JOIN dim ON t.k = dim.k
WHERE dim.w < 600
GROUP BY dim.region;

-- @query cr_split_multi_distinct_global tags=cascades,agg,distinct
SELECT COUNT(DISTINCT g), COUNT(DISTINCT b), COUNT(*)
FROM t
WHERE a < 100;

-- @query cr_lazy_agg_over_unique_join tags=cascades,join,agg
SELECT dim.cat, x.total, x.n
FROM (SELECT k, SUM(a) AS total, COUNT(*) AS n FROM t GROUP BY k) x
JOIN dim ON x.k = dim.k
WHERE dim.region = 3 AND dim.cat = 'BETA';
