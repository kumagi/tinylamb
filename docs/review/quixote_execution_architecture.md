# TinyLamb と Quixote の実行構造を比較する

対象は TinyLamb `f3cb81b48afb2c3f6087f050c5c48af185b198db` と [Quixote 1c91c98](https://github.com/kenn-io/quixote/tree/1c91c98072e07932882e57e5f60553c4664ec02a)。主キー、一意性の仮定、過去の計測値、特定の SQL に依存しない。以下の順位はコードから分かる余分な仕事の量、発生範囲、並列性への影響による仮説であり、実時間の寄与率は未測定。

## 結論

TinyLamb ではデータの流れが演算子の実装に閉じている。例えば結合が決めるのは一致行だけでなく、どの列を復元し、どこでコピーし、どの機能と並列化を併用できるかまで含む。そのため個々の演算子が高速でも、組み合わせると余計な仕事が発生する。

最優先は **各段で必要な列と行を計画全体から求め、そのまま実行器に渡すこと**。メモリを超える領域で最優先になるのは **データの置き場が変わっても、絞り込み・バッチ処理・並列性を維持すること**。どちらも演算子ごとの分岐追加では解消しにくい。

| 条件 | 第一に疑う箇所 | 増える仕事 |
|---|---|---|
| 常駐、複数の結合、下流で少数の列を使用 | 中間出力の幅 | 各辺の出力行数 × 最終使用後にも運ぶ列幅 |
| 常駐、大きな複合キー結合 | 索引生成時の全列復元と直列処理 | build 行数 × 保持列幅、直列の索引挿入 |
| 非常駐、メモリ競合 | spill 遷移で複数の能力が同時に失われる | 行変換、余分な probe、再分配、直列待ち |
| スキャン・集約中心 | 選択と列形式の寿命が短い | 不要値の展開、選択の詰め直し、行の再構成 |

## 1. 列の最終使用位置が結合出力に反映されない

Quixote は [共有部分計画を含めた列の削減](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/shared_subplan.cc#L462)を実行する。[JoinInputNeeds と PruneChild](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/column_pruning.cc#L423-L478) は、結合条件が読む列と親が受け取る列を分ける。残余条件の評価用スキーマを別に保ち、[Gather](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/join.cc#L1724-L1755) が出力列の対応表を使う。Quixote も一般の結合結果はコピーする。差はコピーに入る列をいつ決めるかにある。

TinyLamb の [RulePushProjThroughJoin](../../plan/cascades.cpp#L2632) も子の列を削る。しかし結合条件を判定する列は子に残る。[BuildEquiHashJoinSpec](../../executor/pipeline_lowering.cpp#L1745) と [OocHashJoinSpec](../../executor/detail/pipeline/ooc_sinks.hpp#L776) は左右の入力とキー、残余条件を持ち、一般の内部結合に対する独立した出力列マップを持たない。[AppendJoinedGather](../../expression/data_chunk.cpp#L2026) は左右の列数の和を出力幅にする。[ProbeTupleBatch](../../executor/detail/pipeline/ooc_hash_join_sink.cpp#L852) も通常の内部結合では両側を集める。さらに [OocFusedHashProbeAggSink](../../executor/detail/pipeline/ooc_hash_join_sink.cpp#L6864) でも一部の直接更新を除き joined_scratch を組み立てる。演算子を一つにまとめても中間値が消えるとは限らない。

**重複を許す例**。A(k,x) と B(k,y) を k で内部結合し、x と y のみを次段へ渡す。4列とも非 NULL の64ビットで、通常の全列 gather を通ると、一致1組ごとに32バイトを出力し、次段で必要なのは16バイト。1億組ならキーだけで1.6 GBの論理的な書き込みになる。これは累積量で、RSS や実際の DRAM 転送量ではない。結合を多対多にしても成立する。k は比較が済むまで必要で、比較後は不要になる。

**構造変更**。物理計画の確定後、実行オブジェクトを生成する前に、全辺に安定した列 ID を割り当て、親から使用列を逆伝播する。共有入力は全消費者の要求の和集合にする。読み出し、状態に保持、条件評価、出力の各列集合を別に導出する。ORDER BY、同順位、行位置、相関、照合順序、評価が必要な式の例外も依存に含める。列が0本でも行数と多重度を保持する。列削減による幅の変化は段階的にコスト見積もりにも戻す。

## 2. 一つの結合で表現と機能が互いを無効化する

直近の `21471ac3` で TupleDataCollection への直接構築が入った。残る問題は次の通り。

1. [CanUseDirectTupleBuild と CanUseColumnarBuild](../../executor/detail/pipeline/ooc_hash_join_sink.cpp#L1858) を合わせて読むと、通常の単一符号付き整数キーは列形式の対象だが、複合キーは対象外。さらに dynamic_filter があると直接 tuple 構築も対象外になる。残余条件も両方を制限する。例えば複合整数キーで動的フィルタを要求すると [ConsumeWorker](../../executor/detail/pipeline/ooc_hash_join_sink.cpp#L3400) の両方の直接構築を使えない。これはフィルタ自体の選択率とは無関係に生じる。
2. 直接 tuple 構築に成功しても [Finalize](../../executor/detail/pipeline/ooc_hash_join_sink.cpp#L4235) で [BuildTupleJoinIndexFromCollection](../../executor/detail/pipeline/ooc_hash_join_sink.cpp#L578) が全行へのポインタ配列を作り、各ブロックを [ScatterBlockToChunk → GatherRowsToChunk](../../executor/detail/ooc/tuple_row_layout.cpp#L335) で全列復元してからキーだけをハッシュする。列ごとの一時配列も作る。この関数内のブロック走査と bucket への挿入は直列。単一整数向けの BuildInt64Parallel とは区別する。
3. 64ビット環境で N 行なら、この tuple 索引の配列要素だけで概ね `14N + 4 × bit_ceil(2N)` バイト。内訳はポインタ8、next 4、salt 2、heads は1枠4バイト。N=1,000万で約262 MiB。tuple 本体、可変長領域、作業領域は別。幅が狭くても索引だけで常駐可否を左右する。

Quixote の [JoinState](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/join.cc#L2876-L2955) にはキー抽出、分割した索引構築、フィルタ初期化・挿入をタスクとして配る仕組みがある。全型で常に並列になるという意味ではない。

**構造変更**。入力バッチからキーの正規化、ハッシュ、NULL マスクを一度作り、同じ結果を分配・索引・フィルタで共有する。状態はキーと必要な payload を区別し、索引からは安定したブロック番号と位置で参照する。索引のために payload を読み直さない。状態のレイアウト、フィルタの有無、並列度、保存先を独立に決める。異なる比較意味論でのハッシュ再利用は禁止する。位置参照のサイズとランダムアクセス費用は現状のポインタ配列と比較する。

## 3. メモリ境界で処理量と並列度が同時に悪化する

TinyLamb の通常のハッシュ結合では、次の連鎖がコード上で起こり得る。

- [TransitionWorkerToSpill](../../executor/detail/pipeline/ooc_hash_join_sink.cpp#L3343) で tuple や列形式を Row に戻して bucket に入れる。最終的な spill codec 自体はチャンクを扱える。
- [build が spill した場合](../../executor/detail/pipeline/ooc_hash_join_sink.cpp#L4226)、この join の動的フィルタは skipped=build_spilled。既に独立に公開された他のフィルタまで消えるわけではない。
- [SupportsParallelPull](../../executor/detail/pipeline/ooc_hash_join_sink.cpp#L5951) は spill で false。さらに親の probe が子の SupportsParallelPull に依存するため、連鎖した probe に波及し得る。[ステージ実行](../../executor/detail/pipeline/pipeline_ir.cpp#L928) は複数 worker がいても非並列ソースの NextBatch をロックで直列化する。下流の全計算が直列になるとは限らない。

Quixote の [GraceJoin](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/join.cc#L2014-L2120) は frame と行番号で分配し、予算が許せば replay でも分割 build と probe を実行できる。[spill 後のフィルタ公開](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/join.cc#L3432-L3451) も条件付きで維持する。利用できない binding は全通過にする。待機中は [runtime](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/runtime.cc#L461-L505) に制御を戻す。小予算での直列化や同期は Quixote にもある。

**構造変更**。常駐時から領域を分割し、同じ分割単位で grant を取得・返却し、退避・再読込・索引構築・probe を行う。入力を Row に戻して状態を作り直さない。絞り込み用の要約は全 build 入力を観測し、完全性を確認してから公開する。分割ごとの必要メモリを予約できた仕事だけを既存 worker pool に出し、待ちが他の分割を止めないようにする。極端な偏り、巨大な単一値、順序制約、キャンセル、再帰分割の進捗保証を同じ状態遷移で扱う。

## 4. 選択・型・所有権が演算子を越えて残る範囲が狭い

TinyLamb は [UnifiedVectorFormat](../../expression/data_chunk.hpp#L145) と SelectionVector を既に持つ。[ApplyOperatorChain](../../executor/detail/pipeline/pipeline_ir.cpp#L229) は各演算子が選択を扱えなければ実体化し、通常の結合 gather も実体化を要求する。[CanUseLSTableFastPath](../../executor/detail/pipeline/pipeline_ops.cpp#L1815) は block-lazy、複合フィルタ、符号なし列などで対象外になる。別のスキャン処理にも遅延読み出しはあるが、[FillTypedBatch](../../executor/detail/pipeline/pipeline_ops.cpp#L2062) では TypedCellBatch から列を再格納する。[集約](../../executor/detail/pipeline/ooc_group_agg_sink.cpp#L5720) は compact 更新、単一整数、一般処理でデータの扱いが変わり、一般処理では RowAt に戻る。

Quixote の [scan と消費側](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/pipeline.cc#L1031-L1080) は選択を渡して残りの列を読み、詰めた場合と借用した場合を区別する。処理しきれない末尾は次の scan 呼び出しまで保持する。[集約](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/kernels_group.cc#L171-L325) はグループ ID の列を生成し、集約引数ごとに選択と有効性を参照しながら更新できる。

**構造変更**。既存の列ビューを拡張し、物理バッファ、行の対応、NULL、有効期間、課金先を表す。列ごとに入力元が異なる結合結果には左右の行対応を持たせる。疎な選択、連続範囲、重複を含む対応を区別する。保持元が大き過ぎる場合、間接参照が深い場合、永続化・外部出力時は必要列だけを詰める。MVCC の可視性確定、世代、pin の寿命を型か検証器で確認し、ラッチ解放後の裸ポインタを許さない。集約はグループ ID の解決と状態更新を分け、未対応式の評価だけを局所化する。

## 5. docs/ir/ をどう活かすか

[50章](../ir/50-pipeline-layer.md) の状態・中断、[70章](../ir/70-pipeline-ir-v0.1.md) の EncCol、Sel、Matches、State は残す。70章冒頭の入口である RelationalExecutor は現在存在しない。後半の設計履歴と現行コードを混同しない。High と Low を最初から両方作る必要はない。

推奨は、既存 PipelineGraph の生成を「データと状態の依存を記述する段階」と「実行オブジェクトへ確定する段階」に分けること。High は前者の型付き表現にする。SQL の別経路や第2の実行器を持たない。初期バックエンドは現在の C++ バッチ処理。Low が必要かどうかはその後の測定で決める。

| High で検証する事実 | 実行時に決めること |
|---|---|
| 列の由来、最後の使用、評価順と例外、出力の多重度 | 借用・連続コピー・選択 gather のどれが安いか |
| 選択が指す行空間、左右の一致対、外部結合の未一致 | バッチの長さ、残りの一致対をどこから再開するか |
| 状態の所有者、分割キー、完成条件、公開可能な要約 | grant に収まる分割数、退避先、実行可能なタスク |
| 副作用の確定点、順序、再開位置 | I/O 完了、出力の空き、キャンセルへの応答 |

特に50章の「ベクタの先頭から再開」は、途中まで出力済みの多対多結合、外部結合の matched 更新、更新済み集約状態ではそのまま適用できない。入力位置・一致列挙位置・出力確定位置を区別し、予約済み範囲だけを確定する。70章の matched フラグも同一バイトへの並行書き込みは C++ でデータ競合になる。所有分割か worker 別ビット集合の結合などで排他を保証する。

## 6. 仮説を棄却できる検証順

1. **現行のまま観測する**。各辺に入力・出力行数、使用列と実体化列、コピーと復元の論理バイト、Row 化件数、選択の具体化位置を記録。各状態に常駐ピーク、索引サイズ、spill 前後のフィルタ有効性、実効並列度、待機理由を加える。worker 単位に集計し、CPU 時間の総和とクリティカルパスを分ける。
2. **同じ意味で幅だけを変える**。重複ありの結合で、複合キーの幅、残余条件専用の列幅、出力列数を独立に振る。直後の消費者が使わない列の復元量が小さければ、列の最終使用よりもハッシュ探索やプランの行数膨張を優先する。
3. **予算だけを変える**。同じプランで初回 spill 前後を細かく測る。I/O 量、probe へ入る行数、同時実行数を分離し、I/O 増加だけで説明できるならスケジューラ改修の順位を下げる。
4. **選択率と型を変える**。固定長、辞書、可変長、NULL、混在型で同じ集約を試す。入力行に比例している部分と通過行に比例している部分を分ける。コピー削減後も式評価が支配的な区間だけ Low の候補にする。
5. **採否は全体で判断する**。現行版を新規に基準計測し、変更ごとに通常 SQL、複数の分析系スイート、更新を伴う読み取り、メモリ競合と強制 spill の正答・実行時間・RSS・追跡外メモリを比較する。専用演算子を増やさず、置き換えた分岐を同じ変更で削除する。

最初の成果物は、物理計画の各辺について「必要な列と実際に復元した列、その理由」を表示できる EXPLAIN ANALYZE とする。これで高水準 IR の最小構成が有用かどうかを、コード生成器の完成を待たずに判断できる。
