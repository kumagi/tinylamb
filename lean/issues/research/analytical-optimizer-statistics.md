# 分析クエリの統計と実行方式を選ぶための15命題

[Lean の提出型](../../TinylambOpt/ResearchGoals/AnalyticalOptimizerStatistics.lean)はすべて `TinylambOpt.ResearchGoals.AnalyticalOptimizerStatistics.<名前>.Goal`。2026-11-29 の登録時点では全件未証明。出発点は [Optimizer と統計の実装調査、SF10 入力の実数と SQL](../../../docs/review/analytical_optimizer_statistics.md)。

### 基数推定と結合順

| 命題名 | 実装での用途 | 最初に試す入力・判断 |
| --- | --- | --- |
| `IntervalFromEndpointRanks` | 同じ列の二つの不等式を一つの区間にまとめ、単列の累積件数の差で選択率を求める。型は完全な順位情報を与えた場合の基準値。 | 1〜100 の整数の 50〜51、同値の端点が繰り返す列、逆転区間、NULL を含む列で開閉4通りを比較する。 |
| `JointOccupancyAmbiguity` | 単列の**頻度表全体**が等しくても、複合 GROUP BY の組数には任意に大きな倍率差があり得る。組 NDV を集める必要性を検討する。 | 各列に n 種類を置き、従属する組と全組み合わせを比較する。H2/H4 の約4万組を指数バックオフが約4千組と見積もる事例の対照。 |
| `CompositeMatchFloorGap` | 単独では各 n 件一致する二つの等値条件を組み合わせると 0 件にもなるか。複合結合コストの単一キー下限がどこまで外れるかを問う。 | 片側の第2キーの対応をずらし、両入力の複合キーが一意でも下限から外れるか調べる。 |
| `ConditionalDimensionRangeMass` | J3 の種別と年の相関を、選択された次元キーごとの年の順位差として見積もる。重複する次元キーは結合多重度として重みづけする。 | JOB の 1970〜2010 と 2001〜2010 を対にする。空の種別、年の NULL、次元キーの重複も含め、行展開と比較する。 |
| `DownstreamFanoutError` | フィルタ後のキー頻度の誤差を「そのキーが次の結合で何行に増えるか」で重みづけし、次段の基数誤差を上から押さえる。 | C2/C3 の別名ごとに、同じ1件の誤差を高頻度キーと低頻度キーに置く。上界に使う次段の次数は実数とする。 |
| `UnseenJoinMass` | 通過行が標本で0件でも、未調査行が作れる結合対を区間で残す。残余行数と認証済みの次数上限から探索の優先度を決める。 | 未調査の最後の1行だけが人気キーを持つケース。上限が 0 の場合と、標本でたまたま 0 件だった場合を比較する。 |

実装の照合先は [一般の述語推定と統計の縮約](../../../table/table_statistics.cpp)、[複合等値結合の基数と候補のコスト](../../../plan/implementation_rules.cpp)。完全頻度や正確な次数を前提にした上界を、標本から得た点推定だけで枝刈りに使うことはできない。

### 集約の配置と表現

| 命題名 | 実装での用途 | 最初に試す入力・判断 |
| --- | --- | --- |
| `BudgetedForumGrouping` | L2 で同じサイズの先行集約枠を最大 k 個使えるとき、展開で生じる行数から先行集約の仕事量を引き、節約の大きい forum にだけ枠を割り当てる。 | k=0、全 forum が赤字、会員数とメッセージ数の双方が偏るケース。SF10 では1 forum が論理結合対の62.8%を占める。 |
| `ParallelGroupStateReplication` | H2/H4 の並列 hash 集約で、全体の組 NDV からは見えない worker ローカル状態の増加を、各組を持つ worker 数で数える。 | 同じ4万組をキーごとに分配する場合と各 worker に散らす場合。ローカル表が同時に生きる区間のメモリを測る。 |
| `PregroupExpressionAverage` | Public BI の CASE 等を細かいキーの事前集約後に評価する。異なるキーが同じラベルへ落ちる場合も、行数・非NULL件数・正確な合計を再集約できるかを問う。 | NULL ラベル、全値 NULL、合計がちょうど 0 のグループ。SUM/AVG の実装では丸めとオーバーフローを別途検証する。 |
| `ExpressionRegroupBreakEven` | 文字列ごとに評価費用が異なる場合に、評価の節約が増設する lookup と merge の費用を上回る境界を求める。 | 同じ組 NDV で、長い文字列だけが重複する配置と短い文字列だけが重複する配置を比較する。 |

L2 の乗算による集約結果や suffix CASE の COUNT には既存の提出型がある。今回はそのモデルを踏まえ、**どこに適用すれば得か**、および nullable AVG まで使える条件を切り出した。[既存の forum 集約](../../TinylambOpt/ResearchGoals/AnalyticsWorkloads/SocialGraphJoinWeights.lean)・[既存の suffix CASE](../../TinylambOpt/ResearchGoals/CloudBI/PublicBI.lean)・[結合実行の経路選択](../../../executor/detail/build_input.cpp)・[式の事前集約](../../../query/select_grouped_rewrites.cpp)

### 物理コスト・観測・探索

| 命題名 | 実装での用途 | 最初に試す入力・判断 |
| --- | --- | --- |
| `LayoutReversesScanChoice` | 同じ行の多重集合、選択率、チャンク寸法でも、配置だけで圧縮 scan と索引の優劣が逆転する入力族を与える。 | 通過行を1チャンクに集める配置と各チャンクに散らす配置。読み飛ばしは正確、通過チャンクは全体を読むモデル。 |
| `ProjectedBuildReversesCost` | hash join の build 側を選ぶとき、行数が半分でも保持幅の差でスピルし、逆向きのほうが安くなる境界を作る。 | 広い側を n 行、狭い側を 2n 行とし、予算・射影幅を変える。小さい側だけがスピルする例でコストの順位を確認する。 |
| `FusedRegionRowAccounting` | EXPLAIN で融合した物理演算群の正味流量を、境界カウンタと演算別の入出力差の双方で復元する。 | 分岐、合流、同一辺の複数 batch、領域外の source/sink。融合内部の各演算の行数推定には別途計測点が要る。 |
| `SpillThresholdDominance` | 同じ物理性質を満たす2候補について、入力基数の不確実な範囲全体で一方が劣るかを判定し、memo の候補を減らす。 | 両端では同順位でも、異なるスピル境界の間で逆転する候補。一段階のスピルを仮定し、両端と両方の折れ点を検査する。 |
| `CheapestEdgeSearchRegret` | 4表の鎖で最小の結合辺だけを残す左深木探索が、正確な辺の基数を知っていても中間行数で任意倍率負けるかを問う。 | B–C が膨張し D が大きく削る入力。最終結果が非空であることを要求し、最初の2つの中間結果の合計を比較する。 |

費用命題が数える行アクセスやスピル超過分はモデル上の単位。実機での候補選択には、圧縮バイト、復号行、実際のスピル入出力、計画時間、全行受信時間を同じ入力で計測する。[fragment の費用内訳](../../../table/fragment/fragment.hpp)・[実行時の計測](../../../query/sql_engine_statements.cpp)・[Cascades の探索](../../../plan/cascades_search.cpp)
