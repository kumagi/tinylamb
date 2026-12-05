# SF=100 で DuckDB を上回るための性能改善計画

2026-12-03 に EVO-X2 で再測定した。**TPC-DS は全 99 問正答で 79.182 秒。DuckDB の 63.601 秒を下回るには、同じ条件で 15.5812 秒を超える短縮が必要**。最初に Q44 の HAVING と、旧版より遅くなった Q7・Q36 を直す。次に Q75・Q23・Q78 の大きな結合入力を減らす。

**BigBench はデータの読み込み方と結果を取り出す経路で状況が違う。** EVO-X2 の圧縮済みテーブルでは、PostgreSQL プロトコルで全行取得しても 5 問合計 1.347 秒で DuckDB の 1.560 秒を上回った。同じ版・同じデータを通常の INSERT でロードすると 2.918 秒対 1.538 秒で、全 5 問で負けた。こちらは 1.3804 秒以上の短縮が必要で、そのうち B2 の差が 0.8011 秒を占める。圧縮済みでも B4、B3、B5 の順に差が残る。[全クエリの個別サンプル・SQL 指紋・実験記録](benchmark/comparison/reports/sf100/measurements.jsonl)

## 判定に使う測定

各クエリを 1 回ウォームアップして 3 回実行し、中央値をクエリ間で足した。以下はすべて秒。比は Tinylamb / DuckDB で、小さい方が速い。

| SF=100 の対象・測定経路 | Tinylamb | DuckDB 2.0.0 | 比 | Tinylamb が速い問数 |
|---|---:|---:|---:|---:|
| EVO-X2、12/03、TPC-DS 全問、埋め込み | 79.182 | 63.601 | 1.245 | 35/99 |
| EVO-X2、12/03、BigBench 通常 INSERT、クライアント全行取得 | 2.918 | 1.538 | 1.898 | 0/5 |
| EVO-X2、同じ INSERT 済み DB を再度開いた後、Tinylamb 埋め込み | 2.548 | 1.538 | 1.657 | 1/5 |
| EVO-X2、12/03、BigBench 圧縮済み、クライアント全行取得 | 1.347 | 1.560 | 0.863 | 2/5 |
| EVO-X2、同じ BigBench 入力、Tinylamb 埋め込み | 1.273 | 1.560 | 0.816 | 2/5 |
| Thunder、EVO-X2 と同一のサーバー、圧縮済み、クライアント全行取得 | 1.342 | 1.340 | 1.002 | 2/5 |
| Thunder、手元の旧サーバー、同じ入力、クライアント全行取得 | 2.598 | 1.340 | 1.939 | 1/5 |
| Thunder、同じ BigBench 入力、Tinylamb 埋め込み | 1.184 | 1.340 | 0.884 | 2/5 |
| EVO-X2、12/01、BigBench 既存ハーネス、INSERT 後に全行取得 | 2.743 | 1.570 | 1.747 | 0/5 |

- TPC-DS は DuckDB `dsdgen` の同一入力を使う 24 表・959,037,925 行。`store_sales` は 287,997,024 行、`catalog_sales` は 143,997,065 行、`web_sales` は 72,001,237 行、`inventory` は 399,330,000 行。両側とも DECIMAL を binary64 に移し、固定パラメータの SQL 99 本を使う。コンパクション後の記録は Tinylamb 37.23 GB、DuckDB 46.73 GB。ディスク容量の優位が実行時間の優位につながるかは、実際の読み込み量とデコード量で調べる。[比較ハーネス](benchmark/comparison/tpcds.py)・[測定仕様](benchmark/comparison/README-tpcds.md)
- BigBench は `analytics_bench.py` の `bigbench` ファミリー B1–B5。seed `20261123`、6 表、`uservisits` 1,500 万行、`store_sales` 1,800 万行。12/01 と今回で生成 CSV の SHA-256 が一致した。今回の 2 台には同じ圧縮済み DB を置いた。今回の通常経路では、元ハーネスのロード関数で Tinylamb に 100 行ずつ INSERT し、DuckDB に同じ CSV を COPY した。PG はロード直後、埋め込みは同じ DB を再オープン後に測った。圧縮経路は ID 順にロードして `--load-compact`、ANALYZE・チェックポイントを経たもの。12/01 の容量測定とクエリ時間測定は別工程。[生成・ロード・クエリ定義](benchmark/comparison/analytics_bench.py)
- EVO-X2 は Ryzen AI MAX+ 395、物理メモリ 30 GiB。Thunder は Ryzen 9 9950X3D。今回の計測は 8 スレッド、論理 CPU 0–7、UTC、エンジンのメモリ設定 24 GiB。Tinylamb 埋め込みは `Execute + Collect`、PG はループバックの psycopg2 で `execute + fetchall`、DuckDB は Python の `execute + fetchall`。埋め込み Tinylamb の JSON 変換・転送は計時外。Thunder では手元の旧サーバーと、EVO-X2 と同一指紋のサーバー・パーサー・mimalloc の両方で測った。コード精読の基準は `4cda462b6804`、実測したバイナリの識別には記録内の SHA-256 を使う。[埋め込み計時区間](benchmark/tpcds_compare.cpp#L291)・[測定記録](benchmark/comparison/reports/sf100/measurements.jsonl)
- 12/03 の既存 `summary_12suites_sf_v2.json` は TPC-DS を 3 エンジン共通の 98 問で集計し、78.843 秒対 60.703 秒。Q72 は ClickHouse のみが 600 秒でタイムアウトした。同じ既存値を 2 エンジン全 99 問で集計すると 80.288 秒対 61.211 秒。ここでは Tinylamb の速度専用再走と、以前の DuckDB の中央値が組み合わされている。今回の 79.182 秒対 63.601 秒は両側を新たに実行して全行を照合した値。BigBench の既存 SF=100 は 12/01 の結果を再利用していた。
- 規模を変えると優先順位も変わる。既存 EVO-X2 の TPC-DS は SF=10 で 5.371 対 6.947 秒、SF=30 で 19.317 対 18.067 秒。BigBench は SF=10 で 0.159 対 0.148 秒、SF=30 で 0.529 対 0.435 秒。小規模で選ばれた結合・集約方式を SF=100 に固定する根拠にはならない。

## P0　差を帰属できる状態を作る

- [ ] 同じソース・コンパイラ・フラグで測定器とサーバーをビルドし、実行ファイルと動的ライブラリ、SQL、データ生成器、DB レイアウトの指紋を残す。新しい符号化の TLCS を 12/01 の旧サーバーで開くと一部列が読めなかった。過去版との比較には両方が読める形式か同じ CSV から再作成した DB を使う。同一ホストで通常 INSERT／圧縮＋ANALYZE の差を再現した。次は同じ INSERT 済み DB のコピーから「統計のみ」「圧縮のみ」「両方」を作り、候補選択と時間を比較し、ロード・保守時間・容量も記録する。Thunder の同一入力・同一クライアントでサーバーを EVO-X2 版にすると B1 は 1,749.1 → 440.3 ms、全 5 問は 2.598 → 1.342 秒。実行ファイルとその依存物の差を、PG 自体の固定費として計上しない。
- [ ] 各クエリで両側の演算子の推定行数・実行行数、物理方式、各ワーカーの時間を記録する。Tinylamb では `BuildInput` が融合演算を実行して戻る時間も `planning_ms` に入る。Q7 の診断 1 回では prepare 14.8 ms、planning 3,147.6 ms、build_input 3,147.8 ms。Q36 はそれぞれ 10.1、1,330.2、1,330.3 ms。プラン列挙、辞書・フィルタ構築、fact スキャン、状態のマージを排他的に計時し、入れ子の時間を足さない。DuckDB 側にも同じパラメータで `EXPLAIN ANALYZE` を採る。プロファイラを有効にした試行は採点から外す。[BuildInput の融合経路](executor/detail/build_input.cpp#L5029)・[計時する戻り口](executor/detail/build_input.cpp#L8210)・[DuckDB のプロファイラ](https://duckdb.org/docs/2.0/dev/profiling)
- [ ] 診断にブロック総数・除外数、列別の読取／展開バイト、選択行数、辞書評価回数、build 側の行数・異なるキー数・最大重複数、probe ヒット数、論理的な結合行数と実際に生成した行数、ハッシュ表ピーク、spill の読書き量を加える。B1 はサーバー計算、エンコード、送受信、クライアント行生成も測る。プロファイルに出ない融合内の fact スキャンを「0 バイト」と扱うと Q7 の比較を誤る。

## P1　TPC-DS の差が大きいクエリ

再測定での順位。単位は ms、差は Tinylamb − DuckDB。先頭 5 問の差は 13.318 秒、先頭 10 問は 18.356 秒。全 64 敗の差は 30.977 秒、35 勝で得ている時間は 15.395 秒。各行の差は現在の差額であり、実装で回収できる時間は A/B で決める。

| 問 | Tinylamb | DuckDB | 差 | 最初に確かめること |
|---|---:|---:|---:|---|
| Q44 | 5,409.5 | 248.6 | +5,160.9 | HAVING の共通閾値を束縛した後に型付き集約を選べるか |
| Q75 | 3,541.7 | 1,041.6 | +2,500.0 | 必要な 2 年と Books を各チャネルへ押し、完全な行で重複を消せるか |
| Q23 | 10,856.7 | 8,711.9 | +2,144.8 | 日別頻出判定と顧客売上を、共有できる最小の状態にできるか |
| Q7 | 2,272.6 | 258.9 | +2,013.6 | 旧版からのスター結合・集約の後退を切り分ける |
| Q78 | 6,926.7 | 5,427.8 | +1,498.9 | 年・返品・キーの条件で 3 チャネルの走査と集約をどこまで減らせるか |
| Q80 | 1,568.7 | 379.8 | +1,188.8 | 返品の重複を保って各枝で集約し、ROLLUP へ渡す状態を小さくする |
| Q36 | 1,460.5 | 281.1 | +1,179.4 | 旧版と ROLLUP 手前の入力生成を比較する |
| Q68 | 1,278.3 | 303.0 | +975.3 | 伝票単位の集約後に顧客・住所の列を読む |
| Q77 | 1,138.1 | 278.3 | +859.9 | チャネル別の売上・返品の集約と再利用を測る |
| Q81 | 972.1 | 137.7 | +834.5 | 返品総額を先に集約し、州ごとの閾値を共有する |

### 実装順と検証

1. **Q44 の共通スカラーを、最初に必要になった時点で束縛する。** 同じスナップショットで `store=4 AND addr IS NULL` の AVG を単独実行すると −820.8564854356944、中央値 412.1 ms。元 SQL の 2 か所をその値で置き換えると 139.7 ms。閾値取得を含む診断値は 551.8 ms、元 SQL は 5,444.5 ms、10 行一致。対して単一 SQL の共有 CTE・条件付き SUM/COUNT・窓への変更は 5,026.9 ms。元／定数版の最後の試行の scan は 5,295／121 ms、window は 13.6／12.3 ms だった。DuckDB の実計画は商品集約用の scan 出力が 1,364,773 行、閾値側が 32,449 行で、二つの RANK に渡るのは各 97,851 行。まず走査と集約経路を直し、その後に順位計算の共有を評価する。実装は非相関・決定的で型と外側の束縛が一致する式を文内で共有し、その値を型付き GROUP/HAVING に渡す。0 グループ、空のスカラー、複数行のエラー、別トランザクション、volatile 式をテストする。既存キャッシュのヒット数 0 だけからグループごとの再実行回数は決められない。スカラーの評価回数と型付き経路の採否を直接測り、まず元 SQL で 1.4 秒以下を目指す。[スカラーの実行・キャッシュ](executor/detail/subquery_runtime.cpp#L5459)・[既存の共通部分抽出](query/select_set_and_join_rewrites.cpp#L3343)・[型付き集約](executor/detail/columnar_tlcs_fast_path.cpp)・[閾値共有の証明](lean/TinylambOpt/ResearchProofs/QueryRewrites/SalesAndReturns/SharedHavingThreshold.lean)
2. **Q7・Q36 の回帰を同一入力で直す。** EVO-X2 の 12/01 版と 12/03 版で個別に 1+3 回。Q7 は 712.2 → 2,206.1 ms、Q36 は 309.8 → 1,449.3 ms、全回正答。まず各版の同じクエリで直接 TLCS スター集約と汎用融合を個別に選び、ワーカー、辞書の構築回数、ブロック当たりヒット数、JIT 生成／実行時間を比較する。`BuildInput` の候補条件には 3–6 表、fact ≥65,536 行、dimension ≤25 万行（絞り込み付きで 250 万行）かつ fact の 1/4 以下という閾値がある。直接経路はグループが全て dimension 起源で、密な状態が最大 131,072 組という制約も持つ。候補選択を実際のキー域、選択率、使う列、並列構築コストで決め、旧版並みの Q7 ≤850 ms、Q36 ≤400 ms を第一関門とする。[候補選択](executor/detail/build_input.cpp#L1992)・[圧縮ブロック上のスター集約](executor/detail/analytics_factorized_join.cpp#L7323)
3. **Q75・Q80・Q77 はチャネル内で仕事を減らす。** Q75 は 2001/2002 年・商品カテゴリのキー集合を一度作り、各売上枝で早く使う。返品は注文／伝票と商品を両方照合する。返品が 0 件の左行、複数返品の寄与、`COALESCE` を保持する。Q75 の `UNION DISTINCT` のキーは数量差・金額差を含む投影**全列**。DuckDB の実計画でも distinct に 19,303,146 行入り、19,091,111 行残る。落ちるのは約 1.1% なので局所 distinct 表の追加は選択率を見て決める。必要な全体 distinct の後は年・ブランド等の 19,582 グループになる。日付・カテゴリを押した上で、この中間表を前年と照合する。Q77/Q80 は枝ごとの SQL の結合種別と集約粒度を保持し、ROLLUP に必要な小計を運ぶ。A/B で各枝の通過行数、distinct 前後の行数・バイト、返品ファンアウト、スキャン回数を記録する。[集合演算・共有 CTE の書き換え](query/select_set_and_join_rewrites.cpp)・[チャネル内重複除去の既存証明](lean/TinylambOpt/ResearchProofs/QueryRewrites/SalesAndReturns/ChannelLocalDedupBeforeUnionDistinct.lean)
4. **Q23 は頻出商品と高額顧客を別々の条件で縮約する。** `HAVING COUNT(*) > 4` の入力を完全なグループキーで分割し、ワーカーのカウンタを 5 で飽和させ、同じキーでマージしてから商品集合へ射影する。DuckDB ではこの COUNT に 165,588,915 行が入り、79,157,153 グループができる。飽和だけではキー数は減らないため、日付・数値商品キーのパック、局所表とそのマージの実バイトも比較する。`itemdesc` が商品キーで一意と証明できるときだけキーを短縮する。一方、上限を作る顧客売上は 2000–2003 年、閾値と比較する顧客売上は全期間、最後の catalog/web は 2000 年 2 月。期間ごとの状態を保ち、両枝で共有できる会員集合を一度だけ作る。下流の `UNION ALL` と氏名単位の重複度を保存する。ハッシュ表の実バイト数とスキャンの再利用を測り、同一商品が複数日・複数ワーカーに分かれる例で検証する。[入力の構築](executor/detail/build_input.cpp)・[並列カウントの証明](lean/TinylambOpt/ResearchProofs/QueryRewrites/SalesAndReturns/CappedGroupMembership.lean)
5. **Q78 は年を絞ってから返品の anti join とチャネル集約を行う。** 診断 1 回で scan 入力 427,816,252 行、出力 97,116,451 行、デコード値 291,271,957 個、融合 4 回、relation spill 0 回。DuckDB の実計画は store/web/catalog の 3 枝すべてで 2 列の RIGHT_ANTI を使い、出力はそれぞれ 49,764,497、13,014,050、25,794,208 行だった。既に `RewriteDisjunctiveLeftJoinCteKeyDomain` がある。各枝の計画で適用位置を確かめ、2000 年の date key と候補の (注文／伝票, 商品) で返品 build を縮める。必要なら (年, 商品, 顧客) を分割して nullable な数量・金額の部分状態をマージする。LEFT JOIN の NULL 補完、`COALESCE(ws_qty,0)>0 OR COALESCE(cs_qty,0)>0`、両チャネルに一致する行を保つ。スキャンバイト、構築キー数とワーカー最大所要時間が減るかを測る。[既存のキー範囲書き換え](query/tpch_select_rewrites.cpp#L6203)・[候補限定 anti join の既存証明](lean/TinylambOpt/ResearchProofs/QueryRewrites/SalesAndReturns/CandidateRestrictedNullAwareReturnAntijoin.lean)
6. **Q68・Q81・Q72 まで広げる。** Q68 系は伝票で先に集約し、絞った後で顧客と住所を結び直す。過去住所／現住所の別名と重複度を維持する。Q81 系は州・顧客ごとの返品額の一時表に索引を作り、閾値側で再利用する。Q72 は Q81 と 1.3 ms 差で、Tinylamb 1,344.9、DuckDB 511.7 ms。catalog_sales と 3.99 億行の inventory に商品・週を共通キーとして使い、倉庫別の数量帯で候補を絞って `inv_quantity_on_hand < cs_quantity` と発送日の条件を再評価する。promotion／returns の外部結合で生じる NULL 行・重複も含めて比較する。[入力の結合](executor/detail/build_input_joins.cpp)・[統計の選択率](table/table_statistics.cpp)

### 残りの問を含む作業割り当て

以下は再走で負けた 64 問を一度ずつ割り当てたもの。秒数は同じ組の正の差の総和で、P1 の数値を含む。方式を追加する前に、そのグループで最も差が大きい SQL と実行計画で仮説を確かめる。

| 主な作業 | 該当 Q | 差の計 (秒) | 追う量・意味論 |
|---|---|---:|---|
| 売上／返品の閾値を共有 | 44, 81, 30, 24, 1 | 6.302 | 集約の再実行、相関キー、空集合と NULL |
| 頻出グループの存在判定 | 23 | 2.145 | 完全なキーごとの部分状態と高額顧客集合 |
| チャネル・売上・返品の集約 | 75, 80, 77, 33, 58, 5, 4, 29, 71, 31, 54, 83, 60, 66, 56, 25, 17, 40, 93 | 8.171 | 共通日付・商品フィルタ、返品多重度、枝ごとの DISTINCT/ALL・部分集約 |
| スター集約と選択列のデコード | 7, 36, 27, 18, 26, 19, 15, 43, 45, 96, 62, 99, 41, 91, 84, 61 | 5.150 | fact の読取列・ブロックと辞書、ROLLUP の実 NULL と小計 |
| 存在／不在・候補キーの共有 | 78, 35, 69, 16, 94 | 2.375 | semi/anti build の個数、複合キー、NULL キーの不一致 |
| チケット集約後の属性取得 | 68, 46, 79, 34, 73 | 2.684 | 伝票粒度、住所／世帯の別名、同姓・同住所 |
| 在庫の週・日・数量帯 | 72, 39, 21 | 0.972 | 週境界、比較残差、分散の部分状態 |
| OR 条件の選択マスク | 13, 48, 85 | 1.546 | 共通条件を先に評価、重複ヒットは 1 行、UNKNOWN |
| 窓・順位のソート共有 | 49, 63, 89, 53, 20, 12 | 1.118 | partition/order の共有、フレーム、同順位と LIMIT 境界 |
| 複数回参照する自己結合 | 64 | 0.515 | 同じ中間表の再構築、別名ごとの述語、重複度 |

全 35 勝も毎回再走する。特に Q67（6.470 秒先行）、Q51（3.018 秒）、Q88（0.978 秒）、Q22（0.842 秒）の専用経路が汎用化で遅くなると、今回の改善を相殺する。全問の勝敗・時間・結果行数と、主要 6 問の DuckDB の演算子別実測は個別記録から追える。[99 問の明細](benchmark/comparison/reports/sf100/measurements.jsonl)

## P1　BigBench の 5 問

単位は ms。4 つの時間列はすべて 12/03 の EVO-X2。PG と DuckDB は全行を取得した。通常 INSERT 条件と圧縮条件の両方で、全試行の結果が一致し、指定された順序を満たした。括弧内は結果行数。

| 問 | 圧縮 Tinylamb 埋め込み | 圧縮 Tinylamb PG | 圧縮 DuckDB | 通常ロード Tinylamb PG / DuckDB |
|---|---:|---:|---:|---:|
| B1　URL 別売上を全件ソート（1,964,520） | 360.7 | 442.7 | 910.5 | 1,020.5 / 903.0 |
| B2　URL の重複を含む結合と国別集約（5） | 332.2 | 326.0 | 571.4 | 1,359.2 / 558.1 |
| B3　顧客・店舗・商品を結ぶ年別売上（120） | 197.3 | 202.8 | 36.7 | 265.9 / 36.0 |
| B4　検索語または国で絞る件数・売上（1） | 309.5 | 302.7 | 21.7 | 195.4 / 21.4 |
| B5　価格条件を満たす商品の年別売上（10） | 73.5 | 72.6 | 19.6 | 77.1 / 19.2 |

通常ロードでの差を閉じる順番は B2（+801.1 ms）、B3（+229.9）、B4（+174.0）、B1（+117.5）、B5（+57.9）。**B2 と B1 は格納形式を変えると勝敗が逆転する**。同じ EVO-X2 版の PG で B2 は 1,359.2 → 326.0 ms、B1 は 1,020.5 → 442.7 ms。反対に B4 は 195.4 → 302.7 ms へ遅くなった。手動コンパクションだけで全演算を改善することはできない。通常ロード直後の B1 は最初の 1 回が 23.90 秒だった。列キャッシュ構築、統計作成、I/O を個別に取り、ウォーム値と初回値の両方で効果を判定する。

B2 の実行器を同じバイナリで切り替えた結果もある。下表は EVO-X2 の埋め込み実行、各欄は中央値 ms。切り替え実験の各プロセスは独立に暖機した。全方式で 5 行の内容が一致した。

| B2 の方式 | Tinylamb 通常 INSERT | Tinylamb 圧縮済み | DuckDB 圧縮済み |
|---|---:|---:|---:|
| 元の SQL、既定の実行器 | 1,131.0 | 326.9 | 571.4 |
| 元の SQL、`TINYLAMB_DISABLE_COLLAPSED_RIGHT_JOIN=1` | 3,094.7 | 2,225.7 | — |
| rankings を SQL で事前集約してから結合 | 未測定 | 1,517.8 | 140.2 |

- [ ] **通常 INSERT 後の解析を高速にする。** 既存の自動 TLCS 変換が発火する条件、変換されたブロックの比率、増分更新・削除・再オープン時の列キャッシュを観測する。B1/B2 は行ストアからも細い列チャンクを直接消費できるか、変換コストを繰り返しクエリで何回で回収できるかを測る。行／圧縮混在テーブルでも同じ述語・キー照合を使い、書き込み時間、メモリ上限、スナップショット整合性を比較する。[コンパクションと ANALYZE の適用条件](database/database.cpp#L3279)・[列キャッシュと TLCS の接続](table/lstable_bridge.cpp#L3110)
- [ ] **B2 は既に速い圧縮経路を保ち、通常ロードと偏った URL に対応する。** `page_rank > 40` は 1,180,491 行、718,099 URL、最大 4,511 重。8,568,739 訪問に 409,921,364 件の論理的一致がある。全ヒットを重み 1 回で反映するモデルでは 401,352,625 回分の寄与をまとめられる。EVO-X2 の Tinylamb は両レイアウトとも融合 1 回、`peak_intermediate_rows=5`、論理結合件数も同一だが、融合を含む build_input は通常 1,171.5 ms、圧縮 321.5 ms。DuckDB の HASH_JOIN は元 SQL で 409,921,364 行、重み付き SQL で 8,568,739 行を実際に出力した。上表の通り、重複側を圧縮する既存の結合を無効にすると両レイアウトで遅くなる。SQL での事前集約は Thunder でも Tinylamb が 270.6 → 918.4 ms、DuckDB が 452.1 → 92.2 ms。既存融合を保ちながら、行ストア上の URL 比較・コピーと build/probe を計測し、入力の選択後 NDV・上位頻度・辞書変換コストで単純な照合と重複数ヒストグラムを選ぶ。ブロックやテーブルをまたぐ辞書コードの一致や URL の数値接尾辞を仮定しない。SQL の等価性とハッシュ衝突を確認して一般の文字列経路へ戻れるようにする。通常ロードでも B2 の時間差を回収できるかを試す。[重複側を畳み込む既存経路](executor/detail/analytics_factorized_join.cpp#L1187)・[文字列キーの適用条件](executor/detail/analytics_factorized_join.hpp#L53)・[重み付き結合の証明](lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/AdaptiveFanout.lean)
- [ ] **B3 は fact の年と dimension の属性を同じ集約に載せる。** 1,800 万の売上に `since_yr <= 2012` と `yr BETWEEN 2011 AND 2016`。出力は 4 地域 × 5 カテゴリ × 6 年。現行の直接 TLCS スター集約は fact 起源の GROUP BY キーを拒否し、別の融合経路が 120 グループを作った。選択済み customer ID と store/item ID → 小さなグループ番号を作り、fact の 6 年を第 3 キーにしてワーカー内で加算する。キーの欠落・NULL・重複、次元の一意性、状態サイズを確認し、疎な領域では既存のハッシュ集約を選ぶ。途中の 500 万行超の受け渡しとラベル文字列のデコードが減るかを計測する。[グループキーの制約](executor/detail/analytics_factorized_join.cpp#L7498)・[ラベルを遅延する既存証明](lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/DictionaryJoinsAndLateLabels.lean#L1274)
- [ ] **B4 を 1 回の辞書評価と選択マスクで集約する。** 1,500 万行に語は 2,000 種、国は 5 種。`LIKE '%data%' OR country_code='US'` の結果は 6,003,324 行、売上 435,236,422。Thunder の走査では型付き述語が拒否され、3 列・4,500 万値をデコードしていた。EVO-X2 で重なりを除いた `UNION ALL` に分けると同じ結果でも 301.9 → 2,725.1 ms（両方 profile 付き）。同じ走査の中で辞書エントリごとに LIKE を評価し、国と語の TRUE マスクの和集合・可視行マスクを作る。選択行だけで count／nullable sum を更新する。辞書 ID の有効範囲、照合順序、エスケープ、NULL、両方に一致、全件／0 件、辞書化されないブロックを検証する。辞書評価回数、実ロードした金額列のバイト数と経過時間を比較する。[スキャンの述語](executor/detail/scan_filter.cpp)・[圧縮上の集約](expression/pax_jit.cpp)・[辞書判定の既存証明](lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/DictionaryJoinsAndLateLabels.lean#L1033)
- [ ] **B1 は 196 万行を最後まで返す経路を守る。** 圧縮キーの並列集約・集約値によるソート・出力の既存経路を起点に、キーと合計のソート後に URL を復元し、チャンクから PG DataRow へ直接エンコードする経路の適用条件を測る。比較指標は group 数、ソート幅、出力バイト、実際のコピー回数、最終行を受け取るまでの時間。`LIMIT` のないクエリであり、全 1,964,520 行の重複度、合計降順、同点を含む内容の一致を確認する。[高基数の並列出力](executor/detail/typed_stream_aggregate_partitioned.cpp#L6461)・[チャンクからの PG 出力](server/postgres_protocol.cpp#L1192)・[サーバー](server/postgres_server.cpp)
- [ ] **B5 は絞った item を直接 probe する。** `price > 100` で結合に残る売上は 14,527,040 行。item ID の一意性が確認できれば会員ビットマップで選択し、年・金額の 2 列から 10 状態に加算する。重複 ID がある一般入力では正確な一致数を重みとして保持する。NULL キー、金額が全て NULL の年、価格条件がほぼ全件／極端に選択的な場合も比較する。[融合する結合](executor/detail/fused_grouped_join.cpp)・[価格フィルタの既存証明](lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/DictionaryJoinsAndLateLabels.lean#L1364)

## P2　共通の実行器・ストレージに反映する

| 作業 | 実装と検証 |
|---|---|
| 統計とプラン選択 | `ANALYZE` に選択後の NDV、NULL 率、頻出キー、結合キーと日付・商品の相関、射影後の行幅を反映する。`BuildInput` と memo が想定する入力順・結合方式を実計画と突き合わせる。build の実バイト、展開後のファンアウト、使うキャッシュ、メモリ残量、worker 数から融合・ハッシュ・半結合・密配列・疎配列を比較する。統計が古い／未知／偏った場合と SF=10,30,100 の方式の切替点を A/B で残す。[統計](table/table_statistics.cpp)・[物理プランのコスト](plan/implementation_rules.cpp)・[結合木の融合](executor/detail/analytics_factorized_join.cpp#L2945) |
| 読み取り・デコード | zone map → 辞書／整数コード → 選択ビットマップ → 選択行の値取得の順に評価する。ブロックで異なる符号化・辞書と可視性を尊重し、コード空間をまたぐ比較では正規化する。範囲が全件を通すため先頭の述語を除いた `COUNT(*)` では、残った述語のマスクにブロックの正しい行数を渡す。全述語を除ける場合も可視行数を保つ。空・端数ブロック、NULL・削除行、混合エンコーディング、フォールバックと突き合わせる。[zone map](table/tlcs_file.cpp#L3401)・[圧縮 JIT](expression/pax_jit.cpp) |
| 集約・窓・ソート | 整数 SUM はオーバーフローを検出できる幅、AVG は和と非 NULL 件数、ROLLUP は値と grouping 情報を分ける。上限のあるキー域のみ密配列にし、ワーカーの部分状態を一括マージする。同じ partition/順序を持つ窓でソートを共有し、Q44 は HAVING 後の非 NULL スコアで同点グループの先頭と幅から逆順 RANK も得る。等順位同士の結合を保つ。Top-N は最後のタイと全 ORDER BY キーが確定する位置に置く。[窓処理](executor/detail/window_eval_columnar.cpp)・[逆順順位の証明](lean/TinylambOpt/ResearchProofs/QueryRewrites/SalesAndReturns/OppositePeerRanks.lean) |
| 並列化・メモリ・spill | スレッドごとに似た大きさのブロックを動的に割り当て、局所ハッシュ表の重複・最大キーへの集中・同期時間を記録する。24 GiB 枠に build、部分集約、辞書、ソート、結果転送のバッファも計上する。枠を越える場合は分割したまま結合・集約し、偏ったキーの再分割、再読込、常駐キャッシュとの競合を測る。Q78 の現測は relation spill 0。制約を狭めたテストで初めて出る退避と、通常条件のボトルネックを個別に評価する。[メモリ予算](common/memory_budget.cpp)・[分割](executor/detail/ooc/recursive_partitioner.cpp)・[外部メモリ用 sink](executor/detail/pipeline/ooc_sinks.hpp) |

## 証明から引ける実装条件

以下の 8 定理は今回追加し、通常の `TinylambOpt` から import した。証明は SQL のどの意味を保てるか、どの演算を省けるかを与える。CPU 時間、浮動小数点の再結合誤差、C++ の整数幅、スナップショット境界は実装と実測で検証する。[Lean のルート](lean/TinylambOpt.lean)

| 適用箇所 | 定理と導けること | C++ で確認する前提 |
|---|---|---|
| Q44 の HAVING | `bindThresholdOnDemand` は閾値の初回束縛とグループごとの評価で、返す行列・重複・エラーが等しいことを示す。空入力ではエラーを発生させず、UNKNOWN は行を通さない。[証明](lean/TinylambOpt/ResearchProofs/QueryRewrites/SalesAndReturns/SharedHavingThreshold.lean) | 非相関、同一スナップショット内で決定的、比較は全域。他の式のエラーや volatile な関数をまたいで前倒ししない。 |
| Q44 の二つの RANK | `peerPartition` と `ranksFromOneOrdering` により、件数 `N`、同点より小さい行数 `p`、同点幅 `w` から昇順 `p+1`、降順 `N−p−w+1` が得られる。[証明](lean/TinylambOpt/ResearchProofs/QueryRewrites/SalesAndReturns/OppositePeerRanks.lean) | HAVING 後の非 NULL スコアについて浮動小数点の特殊値を含め、SQL の比較・同順位と同じ全順序を用いる。同点が 10 位をまたぐ例、左右に複数の同順位行がある例を比較する。 |
| Q23 の部分カウント | `mergeSaturated` と `frequentItemAfterMerge` は、局所カウント／マージを `閾値+1` で飽和させても、ある日に閾値を超える商品の集合が保存されることを示す。[証明](lean/TinylambOpt/ResearchProofs/QueryRewrites/SalesAndReturns/CappedGroupMembership.lean) | パーティションをまたいで同じ完全キーを先にマージする。射影できるキー、日付との結合、NULL の扱いを実スキーマで確認する。 |
| B2 の重複を含む等値結合 | `histogramFanout` は、条件を通った非 NULL URL で構築した実際のハッシュ表の参照値が一致件数に等しいことを示す。`countryJoin` はその表を使い、国ごとに元の結合と (行数, 非 NULL 件数, 和) が一致することを示す。`adaptiveFanout` は選んだキーだけ重み付きにしても同じ状態が得られ、省く論理更新数がそのヒットの `Σ(重複数−1)` に等しいことを示す。[証明](lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/AdaptiveFanout.lean) | NULL の URL は照合せず、正確な一致数を使う。ヒット 0 の国を出さず、全金額 NULL の国では SUM は NULL。整数演算の幅と照合順序を確認する。 |

`lean/` で `lake build` が成功し、追加した全 8 定理を `#print axioms` で確認した。依存公理は Lean 標準の `propext`、`Classical.choice`、`Quot.sound` の範囲内。全体の `lean/scripts/verify_lean_goals.sh` には `PaxChunk` の未登録ゴール 299 件が残る。追加前のルートでも同じ 299 件で、禁止公理と証明の競合はともに 0 件だった。[検証スクリプト](lean/scripts/verify_lean_goals.sh)

## 到達判定と再現手順

- [x] 2026-12-03 の基線を保存した。TPC-DS は各エンジン 99×4 回で同じ行の多重集合を確認した。BigBench は B1 を全行のダイジェストと売上の降順、B2–B5 を全行と指定された順序で確認した。Q44 の 3 方式、Q7/Q36 の新旧版、B2 の重み付き SQL、B4 の OR 分割も個別に照合した。[各回の時間・行数・指紋・診断 SQL](benchmark/comparison/reports/sf100/measurements.jsonl)
- [ ] **TPC-DS の終了条件**は SF=100 全 99 問の合計で同時期の DuckDB を下回ること。現在の差は 15.5812 秒。運用上 5% の余裕を取る目安は現基線で 60.421 秒、必要な短縮は 18.761 秒。まず Q44/Q7/Q36 の上記目標で約 6.5 秒を回収し、次の測定で Q75/Q23/Q78 と残りの差を並べ直す。上位 10 問を全て同着にしても 5% の余裕には届かない。
- [ ] **BigBench の終了条件**は SF=100 の B1–B5 を完走し、通常ロード・PG 全行取得で同時期の DuckDB より合計が短いこと。現基線 2.9181 秒から DuckDB の 1.5377 秒を下回るまで短縮する。5% の余裕を取る目安は 1.4608 秒。圧縮済み側でも今回の優位を再現する。B3/B4/B5 の PG の不利は EVO-X2 で合計 500.0 ms。各問での逆転まで求める場合はこの 3 問と、TPC-DS の上表 64 問の勝敗を一つずつ閉じる。各スイートの達成状況を個別に判定する。
- [ ] 採点は同じ 8 CPU・24 GiB・同一ディスク条件で行う。各試行の出力と各問の中央値を保存し、新規プロセスでエンジンの先行順を交替した完全な測定を最低 3 組行う。3 組とも `合計比 < 1` を確認し、比の範囲、勝敗数、最大の後退も示す。今回の TPC-DS は Tinylamb → DuckDB の固定順 1 組。ウォームアップ 1 回目は制御されたコールド I/O 測定と区別する。別枠でプロセス再起動・キャッシュ条件、1/8/16 スレッド、低メモリ時のピーク RSS・spill を記録する。
- [ ] 書き換えと物理方式の適用条件は SQL の形、制約、型、統計から導く。別の年・店舗・seed、辞書順の異なるロードでも同じ条件で選択・棄却できることを確認する。差分検証では整数・件数・NULL・重複度は厳密、binary64 の許容誤差は既存ハーネスの相対 `1e−9`／絶対 `1e−7` とする。浮動小数の境界が WHERE/HAVING/RANK/LIMIT の結果集合を変えた場合は失敗とする。TPC-DS の再走は行の多重集合まで照合したので、最終判定には ORDER BY の単調性、同点、LIMIT 境界の検査も加える。エラー、タイムアウト、未実行、結果不一致を分母から外さない。高速経路と汎用経路を SF 小・100 の双方および前述の境界入力で比較する。

再現には `benchmark/comparison/requirements-tpcds.txt` の DuckDB 2.0.0 を使う。TPC-DS は同じ `dsdgen(sf=100)` 入力から両方を生成し、Tinylamb は `--load-compact`、DuckDB はチェックポイント後に読み取り専用で開く。測定時は 1 プロセスに 1 つの私有カタログ・WAL を割り当てる。EVO-X2 にある元 DB・移植 SQL の相対パス、照合方法、99 問分の両 SQL の SHA-256 は測定記録の `tpcds_method` と各行にある。下の例では、私有コピーの DB プレフィックスを `$fixture`、Tinylamb 用 SQL のディレクトリを `$queries` に指定すると、全 99 問を今回と同じ順で実行できる。DuckDB 側は同じ番号の DuckDB 方言で `threads=8`、`TimeZone='UTC'`、`memory_limit='24GiB'` を設定して `execute + fetchall` を 4 回計時する。

```sh
for q in $(seq 1 99); do
  printf 'q%s.sql\n' "$q" "$q" "$q" "$q"
done | env TZ=UTC TINYLAMB_MEMORY_LIMIT_BYTES=25769803776 \
  TINYLAMB_COLUMNAR_CACHE_BYTES=25769803776 taskset -c 0-7 \
  "$tinylamb_compare" "$fixture" --serve "$queries" 8 > "$native_results"
```

BigBench の通常ロードには次の比較ツールを使用できる。出力パスは未使用のディレクトリを指定する。DuckDB アダプターの既定設定はスレッド数のみ。今回の制御実験では接続時に上記のメモリ枠も設定した。[比較ツール](benchmark/comparison/analytics_bench.py)

```sh
env TZ=UTC TINYLAMB_MEMORY_LIMIT_BYTES=25769803776 taskset -c 0-7 \
  python3 benchmark/comparison/analytics_bench.py \
  --output "$run_dir" --scale 100 --seed 20261123 --families bigbench \
  --engines tinylamb duckdb --threads 8 --read-workers 8 --warmup 1 --repeats 3 \
  --timeout 180 --server "$tinylamb_server"
```

測定ファイルは JSON Lines で、今回の配列は先頭がウォームアップ、後ろ 3 個が計測値。例えば全 99 問の秒数を再計算できる。

```sh
jq -s 'map(select(.kind == "tpcds")) |
  {queries:length, matched:map(select(.answer_matches))|length,
   tinylamb_s:(map(.tl_ms[1:] | sort | .[1])|add/1000),
   duckdb_s:(map(.duck_ms[1:] | sort | .[1])|add/1000)}' \
  benchmark/comparison/reports/sf100/measurements.jsonl
```

**BigBench 全 30 問へ広げる場合**は、構造化 SQL のほか、Web ログのセッション化、レビューのテキスト処理、UDF・機械学習を含む入力と参照出力を用意する。データ生成器・分割・モデル・ライブラリを固定し、両 DB で同じ外部計算を含め、ロード、単一ストリーム、並列ストリームを測る。既存 B1–B5 の結果がカバーする範囲は上記の 5 本である。TPCx-BB v1.7.0 の正式な性能測定用の最小 SF は 1000 で、SF=100 の比較は開発用の測定として扱う。[TPCx-BB の対象](https://www.tpc.org/tpcx-bb/)・[仕様 4.1.1](https://www.tpc.org/TPC_Documents_Current_Versions/pdf/TPCX-BB_v1.7.0.pdf#page=35)
