# 分析クエリで次に改善したい統計とプラン選択

2026-11-28。調査対象は `cdd83d91` を HEAD とする作業ツリー。速度の出典は 11 月 27 日 JST に保存された SF10 の派生分析ベンチマークである。以下の件数はその入力 CSV を独立に数え直したもの。実測時間、SQL から決まる論理的な行数、実行時に確認したい仮説を区別して記載する。

## 現在のルールにどの情報が届いているか

| 判断 | すでに使えるもの | 選択を難しくしている箇所 |
| --- | --- | --- |
| スキャンと述語 | 述語のスキャンへの移動、推移的述語、範囲・被覆・bitmap・skip scan。列ごとの NULL 数、NDV（異なる値の数）、最大 16 バケットのヒストグラム、頻出値と上下端値、物理順との相関 | 別列の AND は原則として選択率の積。同じ列の不等式同士も一般の AND 推定では小さい方を採る。索引の上下限を組み立てる経路と一般推定で同じ範囲の評価が異なり得る。[統計収集・述語推定](../../table/table_statistics.cpp)・[アクセスパスの生成](../../plan/implementation_rules.cpp) |
| 結合順・方式 | 結合列の頻出値を左右で照合し、残りを NDV で見積もる。結合列挙、hash・merge・index join、semi/anti join、実行時フィルタがある | フィルタ後の一般統計は全列を同じ割合で縮める。`ProductPlan` の出力などが使う `ScaleCardinality` は列ごとのヒストグラムと頻出値を落とす。最初の結合では見える偏りが、次の結合では見えにくい。[結合推定](../../plan/implementation_rules.cpp)・[結合後の統計](../../plan/product_plan.cpp)・[統計の縮約](../../table/table_statistics.cpp) |
| 集約・順序 | eager aggregation、集約の UNION 越し移動、DISTINCT の除去、順序を利用する集約・incremental sort・Top-N。実行器には有界整数キーの直接配列もある | 複数列のグループ数は単列 NDV の指数バックオフ。SQL 書き換え、Cascades の物理候補、実行時の専用カーネルにはそれぞれ別の適用条件がある。[集約ルール](../../plan/cascades_aggregate_rules.cpp)・[グループ数推定](../../table/table_statistics.cpp)・[パイプライン集約カーネル](../../executor/detail/pipeline/ooc_group_agg_sink.cpp)（注: 当時の `executor/detail/typed_stream_aggregate_direct.cpp` / `executor/detail/typed_stream_aggregate_partitioned.cpp` は Waves 7–8 で削除済み） |
| 実行量・メモリ | in-memory/hybrid hash、外部ソート、メモリ予算、OOC のスピル計測。ストレージ層は読み取りバイト、復号行数、残余述語を見積もれる | 通常の full scan 候補の基礎費用は `16 + AccessRowCount()`。hash build は推定行数 × 128 B、sort と集約の予算換算には 64 B の定数がある。射影幅、可変長、集約状態、圧縮の違いで候補の順位が逆転し得る。[物理コスト](../../plan/implementation_rules.cpp)・[hash](../../executor/detail/hash_join_mode.hpp)・[sort](../../plan/sort_plan.hpp)・[集約](../../plan/aggregation_plan.hpp) |

## 改善順

### 1. 選んだプランと実際に動いた演算を対応づける

`EXPLAIN ANALYZE` は計画時間、実行時間、最終行数、メモリ、クエリのスピル量と実行器のダンプをすでに返す。一方、grouped SQL の一経路では `core_plan` から pipeline graph を作り、別に最適化した `explain_target` を表示できる。表示上の集約方式だけから、遅かったカーネルや誤った推定を特定することは難しい。[grouped SQL の経路](../../query/sql_engine.cpp)・[EXPLAIN の出力](../../query/sql_engine_statements.cpp)

最初の計測対象は後述の L2、H2、H4、J3。スキャン・結合・集約に対応 ID を持たせ、推定行数、実入力・出力行数、選んだカーネル、build 行数・バイト、実グループ数、スピル量を対応させる。複数演算を融合した箇所は一つのカーネルにどの論理演算が含まれたかを示す。計画・サーバー実行・全行受信を別々に測る。特に L2 は最終結果だけでも 260,688 行あるため、出力転送が支配的なら結合推定を直しただけで総時間が大きく改善するとは限らない。

### 2. LDBC L2 では結合キーごとの増幅を使い、集約の位置を選ぶ

L2 は条件に合う会員とメッセージを forum で結び、forum・年ごとに COUNT と SUM を返す。入力 CSV では条件通過後の会員レコードが 144,470 件、メッセージが 600,000 件。各 forum の「会員件数 × メッセージ件数」を足した論理結合は **48,945,486 行**であり、forum 1 だけで **30,727,764 行（62.8%）**を占める。これは中間結果を展開する実装が負う仕事量の目安で、実際にそれだけの行を生成したという測定ではない。

候補は、会員側を forum ごとの件数（28,138 キー）、メッセージ側を forum・年ごとの状態（274,085 組）に縮めてから結合する形。出力の COUNT は両側の件数の積、SUM はメッセージ側の合計に会員件数を掛ける。会員レコードの重複は意味を持つ。全件 NULL の SUM と整数の中間精度・オーバーフローも元の SQL に合わせる。

保存済みの同一 SF10 データベースを DuckDB 2.0.0 で読み、次の SQL と元の L2 を双方向の `EXCEPT ALL` で照合した。両方とも 260,688 行、片側だけにある行は両方向とも 0 件だった。これはこの入力での値・重複の確認である。Tinylamb での速度改善は A/B の対象となる。

```sql
WITH members AS (
  SELECT f.id AS fid, COUNT(*) AS mult
  FROM forum f JOIN forum_member fm ON f.id = fm.forum_id
  JOIN person p ON fm.person_id = p.id
  WHERE fm.join_yr >= 2010 AND p.age BETWEEN 20 AND 50
  GROUP BY f.id
), messages AS (
  SELECT forum AS fid, creation_yr, COUNT(*) AS n, SUM(score) AS s
  FROM message GROUP BY forum, creation_yr
)
SELECT members.fid, messages.creation_yr,
       members.mult * messages.n AS n, members.mult * messages.s AS s
FROM members JOIN messages USING (fid)
ORDER BY n DESC
```

既存の factorized join には、文字列キーのエンコード費を避けるため、3〜16 表の明示的な INNER JOIN 対象（`non_absorbed_count >= 3 && non_absorbed_count <= 16`）のうち 6 表未満では GROUP BY キー数 2 以下（`non_absorbed_count >= 6 || group_keys.size() <= 2`）に制限する分岐があり、コメントに L2 と B3 が挙がっている。ここで条件を一律に緩めると、もともと型付き実行が安い B3 まで遅くなり得る。フィルタ後の頻出キーごとの積、先行集約後の組数、キー表現の費用で両経路を比較する。最初の A/B は L2 と B3 を対にし、展開した組数・エンコードバイト・ソート時間を記録する。[実行器の分岐](../../executor/detail/build_input.cpp)・[既存の先行集約ルール](../../plan/cascades_aggregate_rules.cpp)

### 3. H2O H2・H4 では複合 NDV を集約方式の選択へ渡す

| 入力 CSV を全数集計 | 対象行 | id1 の NDV | id2 の NDV | 実際の組数 |
| --- | ---: | ---: | ---: | ---: |
| H2 の全行 | 2,000,000 | 400 | 100 | 40,000 |
| H4 の `id3 < 4` 通過後 | 798,780 | 400 | 100 | 39,997 |

正しい単列 NDV を現行の `EstimateDistinctRows` の式に渡しても `400 × √100 = 4,000`。両クエリでほぼ 10 倍過小となる。これは推定式単体の比較で、当該実行が 4,000 を採用したという観測ではない。他方、`id2` が `id1` に従属する表なら、同じ単列 NDV でも組数は 400 にできる。単純な積への置き換えも不十分である。[推定式](../../table/table_statistics.cpp)

まずワークロードで反復するキー組に限定して組 NDV と NULL パターンを採る。H4 では述語通過後の組数も小さい行標本で見積もる。直接配列の費用には整数キーの値域の積、hash の費用には占有組数、並列時には worker ごとの状態と最終マージを計上する。H2 向けの直接配列と COUNT 順の処理はすでにあり、その入口には一般フィルタの制限もある。H4 でフィルタ付き直接配列を候補にする場合、採否は実カーネルと比較する。密な本番 fixture、同じ NDV で値域だけ広い fixture、関数従属の fixture で勝者が切り替わるか検証する。[パイプライン集約カーネル](../../executor/detail/pipeline/ooc_group_agg_sink.cpp)（注: 当時参照していた `executor/detail/typed_stream_aggregate_direct.cpp` / `executor/detail/typed_stream_aggregate_partitioned.cpp` は Waves 7–8 で削除済み）

### 4. JOB・CEB ではフィルタ後の結合キー分布を伝える

J3 の `title` 600,000 行について、`kind='movie'` に対応するキーは 327,765 行、1970〜2010 年は 378,186 行。単列の割合を掛けると両方を満たす行は **206,594 行**、実際は **142,977 行**。年だけを 2001〜2010 に変えた対照では独立仮定が **50,617 行**、実際は **0 行**になる。kind の制約は SQL 上は別表から結合で届くため、title のヒストグラムだけを細かくしても十分ではない。[J3 とデータ生成](../../benchmark/comparison/analytics_bench.py)

優先する統計は `(kind_id, production_year)` のような「離散値ごとの条件付き範囲分布」と、フィルタを通った行についての「次の結合キーの頻出値・残余 NDV」。対象列の組を指定できる共同行標本を一度取り、フィルタや等値結合を通過したキーだけ遅延導出すれば、memo の全候補へのヒストグラム複製を避けられる。J3 は title 側から cast_info に入る行数、C3 は二つの posts 別名に接続する postlinks の各辺、C2 は users の別名ごとの build/probe 行数で検証する。統計で 0 件と推定しても EmptyPlan の根拠にはしない。

複合等値結合も同じ統計を利用できる。現行の `JoinCardinality` は指数バックオフの後で「最も選択的な単一キーの選択率」を下限に置く。例えば二つのキーが独立で一致率が各 1/100 なら実際の同時一致率は 1/10,000 だが、この下限は 1/100。同じ行数で独立キーと完全従属キーを用意し、組 NDV・組頻出値の有無で build 側と結合順が改善するかを確かめる。[複合結合の下限](../../plan/implementation_rules.cpp)・[指数バックオフ](../../plan/cascades_search.cpp)

この系列で最小の変更は、単列の上下限を合成して既存の `EstimateRange` を使うこと。例えば 1〜100 の一様な整数に対する `x >= 50 AND x <= 51` は 2%だが、各片側が正確でも小さい方を採る一般の AND 推定は 51% になる。片側だけの範囲、開区間、逆転した範囲、NULL、同じ述語の繰り返しを含め、scan と上位の selection が同じ区間を見積もるか確認する。[一般の AND 推定と範囲推定](../../table/table_statistics.cpp)

### 5. 圧縮スキャンとスピルを、実際に触るバイト数で比較する

同じ 1% 選択率でも、一つの連続区間だけを読む列と、ほぼ全チャンクを復号する列とでは I/O も CPU も異なる。ストレージスキャンの `CostReport`（`bytes_touched`、`rows_decoded`、未処理の述語）を、通常の scan・索引・遅延実体化の比較に使う。全チャンクを計画ごとに歩くと計画時間が増えるため、まず列・レイアウト世代単位の要約で絞り、僅差の候補だけ詳細に見積もる。更新で要約が陳腐化したときは費用の精度を落として扱う。読み飛ばしの可否は現在のデータに対するストレージ側の判定に従う。[通常 scan のコスト](../../plan/implementation_rules.cpp)（注: 当時参照していた `table/fragment/fragment.hpp` はその後削除済み）

hash・sort・aggregate には、読み出す圧縮バイトとメモリに保持する展開後バイトを別々に渡す。build のキー・payload、可変長の平均幅、グループごとの COUNT/SUM/AVG 状態、worker 数を反映する。同じ行数で INT だけの射影と長い文字列を含む射影、物理順だけをシャッフルした表、スピル境界前後の予算を対にする。読み取り・復号バイト、peak、spill、各候補の実時間を突き合わせ、費用の単位を校正する。

### 6. Public BI の高価な式は、評価回数をどこまで減らせるかで選ぶ

過去の MLB 比較では、186,593 行に suffix CASE を評価した SQL が 44.376 ms、先に 144 個の入力キー組へまとめた等価 SQL が 0.624 ms だった。現行ツリーには既に `PreGroupBeforeExpressionGroupBy` があり、単表・高価な文字列式・限られた COUNT 形などを認識する。次の対象は「式の入力キーの組 NDV × 評価単価」と追加集約・マージ費用の比較、および SUM/AVG など分解可能な状態への適用範囲である。低 NDV とほぼ全行ユニークの両端で、生の SQL に対する自動選択を比較する。揮発式、エラー評価順、照合順序、NULL、浮動小数の再集約は個別の適用条件にする。[手書き SQL の比較](../../benchmark/comparison/reports/cloud-bi/README.md)・[SQL 正規化](../../query/sql_normalizer.cpp)（注: 当時参照していた `query/select_grouped_rewrites.cpp` / `query/select_rewrites.cpp` は Waves 7–9a で整理・削除済み）

### 7. 多数表の探索予算は、選択率を改善した後に調整する

現行には連結部分グラフを使う結合列挙と、大きなグラフを分割する greedy 経路がある。列挙の関係数上限は 16 で、探索にはステップ上限もある。J3 は 4 表なので、この上限を上げてもフィルタ後の誤差は解けない。まず各クエリで候補生成数・打ち切り理由・計画時間を記録する。探索が律速になったケースでだけ、同じ時間予算の下で、中間結果が膨らみにくい連結部分プランから優先して展開する案を試す。鎖・星・閉路で形を変え、最良の既知プランまでの実行時間差と計画時間の合計で評価する。[結合列挙と分割](../../plan/cascades.cpp)・[探索の停止条件](../../plan/cascades_search.cpp)

## 比較に使うクエリと判定方法

表は 2026-11-27 JST、SF10、seed 20261123、8 スレッド、ウォームアップ 1 回、計時 3 回の中央値（ms）。Tinylamb は Extended Query の binary 転送、DuckDB は組み込み API。各行の回答照合は一致した。Simple Query を使った別測定でも下記の大小関係は同じ。時間差には計画・転送も含まれる。[主測定の SQL・結果](testdata/analytical_optimizer_statistics/analytics/results.jsonl)・[設定](testdata/analytical_optimizer_statistics/analytics/environment.json)・[再測定](testdata/analytical_optimizer_statistics/analytics-rerun/results.jsonl)

| クエリ | Tinylamb | DuckDB | 最初に確認する量 |
| --- | ---: | ---: | --- |
| LDBC L2 | 245.18 | 215.76 | forum ごとの増幅、ソート・全行受信時間 |
| H2O H2 / H4 | 19.16 / 18.60 | 13.95 / 11.41 | 選択した集約、占有スロット数、マージ・出力時間 |
| JOB J3 | 17.77 | 8.77 | kind と年を適用した後の title 行数、cast_info へのプローブ |
| CEB C2 / C3 | 33.25 / 20.02 | 23.52 / 7.81 | 各別名での推定と実数、最初に誤差が拡大する結合 |
| BigBench B3 | 16.10 | 5.48 | 結合融合・型付き集約の選択、圧縮列の読出量 |
| JOB J4 / CEB C4 | 5.50 / 4.89 | 20.19 / 73.64 | 現在速い側の回帰対照 |

採否は三段階で判断する。まず同じ SQL・入力・スナップショットで結果の多重集合と要求された順序を照合する。次に、同じ統計で候補だけを切り替え、同じ候補で統計だけを切り替えて、「速い候補がない」「候補の順位を誤る」「選んだ候補が実行経路に届かない」を切り分ける。最後に統計収集・保存・計画の増分も計上し、複数 seed とメモリ予算で得失を測る。基数の倍率誤差は双方が正のノードで比較し、推定ゼロ・実数非ゼロとその逆は別に件数を出す。優先すべきなのは、誤差の改善が実際にプランを変え、同一結果を返す時間を短縮した箇所である。
