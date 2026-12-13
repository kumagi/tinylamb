# overfit.md 実装レビュー　2026-12-13

**判定は差し戻し。** 改名への耐性、複合統計、実行時フィルタの採否記録に進展がある。一方、既定で有効な集約経路が SQL の成功とエラーを変える。独立評価の前にこの経路を修正または無効化し、一般経路との一致を確認する必要がある。

対象は HEAD `30b221b6` に未コミット変更を含む作業ツリー。評価基準は [overfit.md §9](overfit.md#roadmap) と追記された [§8.4](overfit.md#guardrails)。調査時点の変更を誰が作ったか、旧バイナリとの違いがどの変更だけに由来するかは確定していない。

## 1. 採用を止める二つの SQL 反例

次の共通準備と A または B の片方を一つのファイルにし、毎回空の DB で実行する。現行 Debug の CLI で確認した。両方ともトレース上の選択候補は `modular_sorted_threshold_agg`。

```sql
CREATE TABLE demand(grp INT64, part_k INT64, cap INT64);
CREATE TABLE supply(part_k INT64, qty INT64);
INSERT INTO demand VALUES (0, 1, 2), (1, 1, 2);
INSERT INTO supply VALUES
  (1, 1), (1, 9223372036854775807), (1, 9223372036854775807);
ANALYZE;
```

### A. 結合に参加しない行で SUM が失敗する

```sql
SELECT demand.grp, COUNT(*), SUM(supply.qty)
FROM demand JOIN supply
  ON demand.part_k = supply.part_k AND supply.qty < demand.cap
GROUP BY demand.grp ORDER BY demand.grp;
```

- 既定では `IsInfinity: integer overflow in SUM`。無効時は `[0,1,1]` と `[1,1,1]` を返す。各グループで条件を満たす値は 1 のみ。
- [区間集計の準備](executor/detail/modular_agg_joins.cpp#L1038) でパーティション全体のどこかの累積和が INT64 を超えたと記録し、[採用区間の計算](executor/detail/modular_agg_joins.cpp#L1155) で区間外の危険まで一律にエラーにしている。
- まず安全性を証明できない入力は出力前に一般経路へ戻す。単にチェックを外すと集計順序による中間オーバーフローを見落とし得る。採用範囲内で実際にあふれる例も対にする。

### B. 元の式で起きる加算エラーが消える

```sql
SELECT demand.grp, COUNT(*)
FROM demand JOIN supply
  ON demand.part_k = supply.part_k
 AND supply.qty < (demand.cap + 9223372036854775807) - 9223372036854775807
GROUP BY demand.grp ORDER BY demand.grp;
```

- 既定では `[0,1]` と `[1,1]` を返す。無効時は `IsInfinity: integer overflow on '+'`。最初の加算は INT64 の範囲を超える。
- [しきい値式の認識](executor/detail/modular_agg_joins.cpp#L203) が中間の加減算を相殺し、[実行時](executor/detail/modular_agg_joins.cpp#L1118) は最終的な係数でしか検査しない。元の AST と同じ演算順で境界値を求めるか、各段の安全性を証明できる式に限定する。

```bash
# case.sql に共通準備と検査対象の SELECT を一つだけ保存して実行
d=$(mktemp -d)
env -u TINYLAMB_DISABLE_MODULAR_AGG_JOINS TINYLAMB_PLAN_TRACE=1 \
  ./build/tinylamb "$d/on" < case.sql
TINYLAMB_DISABLE_MODULAR_AGG_JOINS=1 TINYLAMB_PLAN_TRACE=1 \
  ./build/tinylamb "$d/off" < case.sql
```

二例とも [SQL 経由の差分試験](query/sql_overfit_guard_test.cpp) に加える。現状の [RunTracedSelect](query/overfit_witness_test.hpp#L296) は成功を前提にするため、準備時と反復終了時の Status も比較できるようにする。回避用の環境変数はモジュール全体に効くため、恒久修正では安全な多重度集約に影響しないようにする。

## 2. 評価結果を信用できなくする問題

### 評価用の書き換えで結果が変わる

[scripts/bench_gate.py](scripts/bench_gate.py#L96) の `perturb_sql(sql, 1)` に次の入力を渡し、変換前後を別の DB で実行した。

```sql
CREATE TABLE t(a INT64, b INT64, c INT64);
INSERT INTO t VALUES (1,0,0);
SELECT COUNT(*) FROM t WHERE a = 1 OR b = 2 AND c = 3;
```

改名を元に戻して表記すると変換後は `c = 3 AND a = 1 OR b = 2` となり、件数は **1 → 0**。括弧の深さだけで AND を区切ると OR との優先順位が変わる。構文木上で同じ AND ノードの安全な子だけを並べ替える。それまでは混在条件を変換対象から外す。変換前後の結果照合に失敗した入力を性能評価に含めない。

また [摂動結果の照合](scripts/bench_gate.py#L459) は、基準値100、新値50、明示した `--perturbed-results` が空の JSON オブジェクトでも PASS になった。比較対象のキー集合を先に決め、欠測は「判定不能」として終了値に反映する。摂動側の基準値を通常側から流用できる条件も明示する。

### 結合推定の改善が上位まで伝わらない

[§2.1 の二分布](overfit.md#replay) を各表10,000行で作成し、ANALYZE 後に `EXPLAIN SELECT aa.aax FROM aa JOIN bb ON aa.aax=bb.bbx AND aa.aay=bb.bby` を実行した。両表とも列は INT64 の二列。独立は 0〜99 の直積、完全相関は各対角要素を100回ずつ挿入した。

| 分布 | 正解行数 | hash_join | selection | projection と EXPLAIN |
|---|---:|---:|---:|---:|
| 独立 | 10,000 | 10,006 | 1 | 1 |
| 完全相関 | 1,000,000 | 1,000,000 | 100 | 100 |

結合では `composite_stats` が選ばれた。両例とも最初の大幅な縮小は Selection。適用済み等値条件の再計上を調べる。[既存試験](query/sql_overfit_guard_test.cpp#L661) は二表の決定を順に上書きして最後の値を採る。採用木の JOIN・Selection・最上位を個別に検証する必要がある。

### トレースから実行内容を確定できない場合がある

- CLI の `TINYLAMB_PLAN_TRACE=1` で二表の LEFT JOIN 多重度集約を実行すると、同じ invocation に `relational_fallback` と `ModularAggJoin` がともに selected、`work` は空だった。[入口](executor/relational.cpp#L2414) と [後段の選択](executor/relational.cpp#L4987) を区別する必要がある。Q72 試験の末尾判定もこの影響を受ける。
- [自動捕捉](executor/relational.cpp#L2201) は ExecuteQuery の終了で閉じ、[実作業の記録](executor/relational.cpp#L6112) はその後に走る。テストが外側で明示的に捕捉する場合とは寿命が異なる。問い合わせ終了まで捕捉し、親子 ID と実際の最終経路を対応させる。
- [証人試験](query/overfit_witness_test.hpp#L315) は部分問題の勝者も列挙する。最終採用木に含まれない候補も発火扱いになり得る。[仕事量の急増試験](query/sql_overfit_guard_test.cpp#L1121) は scan_rows が欠測なら比率を検査しない。[pipeline](executor/detail/pipeline/pipeline_ir.cpp#L857) はこの項目を未計測としている。

## 3. ロードマップの判定

| 項目 | 判定 | 確認した範囲と残件 |
|---|---|---|
| 1 トレースと計画ファザー | 達成 | ビルド、固定入力、探索不完全の検出、同一版での再生試験あり。実行段への対応付けは 2b の課題 |
| 1b 静的検査 | おおむね達成 | [verify_all](scripts/verify_all.sh#L26) から実行。4分類の検出試験あり。既存285件を67枠で許可。[上限の検査](scripts/check_overfit_invariants.py#L335) は 0 件・ファイル消滅を検出するが、3件から2件などの減少を固定しない |
| 2a 改名と条件順 | 対象例は達成 | [解決済みスロット順と要求順の候補](plan/implementation_rules.cpp#L4059) が入り、固定入力・SQL 試験とも通過。全候補を ID 型だけにする §8.4 の要件は残る |
| 2b 実行時フィルタの追跡 | 部分達成 | 構築、見送り、動的な停止・再開を記録。実行全体の対応、ワーカー、計数欠落を要改善 |
| 3 発火と敗北の証人 | 部分達成 | [4表上限](query/overfit_witness_test.hpp#L235) と複数の SQL 試験あり。登録は任意。一般経路との比較も任意で、[ORDER BY を外す例](query/sql_overfit_guard_test.cpp#L390) や [適用不能にする例](query/sql_overfit_guard_test.cpp#L493) では同じ構造での費用負けを証明できない |
| 4a フィルタ費用 | 部分達成 | [純利益の計算](executor/detail/runtime_filter_cost_model.cpp) を導入。[本番呼び出し](executor/detail/build_input.cpp#L4919) は復号前を仮定し実効並列度は既定1。[MinMax 付きは再評価で赤字でも通り得る](executor/detail/build_input.cpp#L5045)。係数の独立校正は未確認 |
| 4b 複合統計 | 部分達成 | 複合統計と推定根拠は機能した。上位の過小推定は上記のとおり。単列しかないときは [従来の強相関仮定](plan/implementation_rules.cpp#L2131) が残る |
| 5 頑健な計画選択 | 試作 | [三シナリオ再採点](plan/cascades_search.cpp#L2187) はある。[既定は無効](plan/optimizer.hpp#L53) で、有効化を確認したのは [直接 Optimizer を呼ぶ試験](query/sql_overfit_guard_test.cpp#L754)。子費用は固定で、旧勝者の保持、独立評価、実際の損失低減の証拠は未確認 |
| 6 多重度・しきい値 | 差し戻し | 二表と四表で動く部品はあるが、上記 A・B で不一致。[従来の11表経路](executor/relational_return_counts.cpp#L85) が先に動き、[新経路](executor/detail/modular_agg_joins.cpp#L398) は複数 INNER 入力を受け付けない。元の Q72 の移行は未完 |
| 7 実行時再判断 | 部分達成 | [フィルタの停止・再開](common/runtime_filter.cpp#L562) と [偏り反転・早期 close 試験](executor/rpt_dynamic_execution_test.cpp#L316) がある。旧分岐の撤去、予算縮小・失敗注入までの一貫した検証は未確認 |

§8.4 では静的検査・証人・SQL 摂動・費用係数管理の一部が実装された。[内部名依存](query/select_rewrites.cpp#L488) は残る。`sizeof` と係数個数の一致は校正の証明にはならない。開発者が使っていない SQL 族による評価、全ルールの証人登録強制、形式証明との自動照合を示す成果物は今回の確認範囲では見つからなかった。

## 4. 検証記録

現行の `build` は Debug。関連ターゲットを Ninja で更新した。比較用の `build-rel` は既存の RelWithDebInfo バイナリ。両者でビルド条件が異なるため時間を比較せず、個々の変更への因果帰属も行っていない。

| 同一の合成入力1,000件 | 旧 build-rel | 現行 build |
|---|---:|---:|
| 改名または条件順で drift > 1 | 243 | 0 |
| q-error ≥ 10 | 428 | 428 |
| 最初の結合が最小の連結候補の10倍超 | 31 | 31 |

`--seed 1 --iterations 1000 --jsonl` の case ID は全件一致。`--case 0662000000000000 --max-drift 1` は旧版で終了値1、現行で0。ここでは単列統計だけを与えている。改名依存の低減を確認できるが、実行時間や複合統計の改善率を示す試験ではない。

C++ は重複を除いた519件中515件が成功。新設の SqlOverfitGuardTest は13件とも成功。次の4件は現行で再試行しても失敗し、旧バイナリでは4件とも成功した。Python の静的検査・ベンチマーク検査の単体試験12件と、層依存・OOC・過適合の静的検査は通過した。

| 失敗したテスト | 観察 |
|---|---|
| [MergeJoinRuleDeclinesMixedCaseInsensitiveAndPlainJoinKeys](plan/optimizer_test_part2.cpp#L1705) | 物理探索で found=false、予算打ち切りなし。テスト側の Status アサートでプロセス終了。類似の通常 SQL は関係評価へ退避できた。SQL サーバーの異常終了とは区別する |
| [MixedDirectionTopNUsesStreamingOrderedPrefix](plan/optimizer_test_part3.cpp#L1826) | IncrementalSort を期待したが TopN と FullScan。旧候補消失か費用逆転かを切り分ける |
| [DynamicFilterMarkerEngagesOnAProbeHeavyShape](plan/optimizer_test_part1.cpp#L1825) | 40,000 対 5 の向きでマーカーなしを期待したが右 build を示す false。対称化した判定と旧試験の意図を照合する |
| [PromoReturnThresholdCountsMatchesCanonical](executor/relational_regression_test_part8.cpp#L1003) | 最終記録が ModularAggJoin declined。比較した行の不一致は報告されていない |

```bash
ctest --test-dir build -j12 -LE scale --output-on-failure \
  -R '^(PlanDecisionTraceTest|PlanQualityFuzzerTest|RuntimeFilterCostModelTest|SqlOverfitGuardTest)\.|[Cc]omposite[Ss]tat|DecisionTrace|[Mm]odular[Aa]gg|PromoReturnThreshold|BoundedRegret'
ctest --test-dir build -j12 -LE scale --output-on-failure \
  -R '^(RptDynamicExecutionTest|TableStatistics[^.]*|CascadesTest|OptimizerTest)\.|RelationalRegressionTest.(PromoReturnThresholdCountsMatchesCanonical|DecisionTraceRecordsRelationalFallback)'
python3 -m unittest scripts.check_overfit_invariants_test scripts.bench_gate_test
```

全 CTest、長時間ファザー、TPC-DS の実時間、独立評価は今回実施していない。次の受け入れ条件は A・B の両方で結果と Status が一致し、4件の失敗原因を解消し、摂動評価の意味保存と欠測検出を確認できること。その後に仕事量と実時間を独立評価する。
