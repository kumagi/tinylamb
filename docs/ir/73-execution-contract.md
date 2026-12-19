# 73. 物理プランから LLVM までの実行契約

[70 の提案](70-pipeline-ir-v0.1.md) と実装の対応を記す。`ir/relprogram-core` の `d53af2ad` までを照合し、RelProgram の入力スロット、実行前検証、公開順序の考え方を HighProgram と PipelineGraph に取り込んだ。別ブランチの SQL ビルダー、インタプリタ、JIT への切り替えは設けない。

## SQL の入口

[GoogleSQL フロントエンド](../../query/googlesql_frontend.cpp) は構文解析が再試行不能なエラーを返した場合に限り、修飾のない集合演算、集約の FILTER、LISTAGG WITHIN GROUP、SUBSTRING、POSITION、TRIM の一部の標準 SQL 表記を変換し、同じパーサーで解析する。FILTER は集約内の WHERE に変換する。これにより ARRAY_AGG でも、除外する行と集約に残す NULL を区別する。LISTAGG の区切り文字の省略時は空文字列を渡す。

ORDER BY では、単独の名前でも式の内部でも SELECT の別名を入力列より優先し、テーブルで修飾した参照は入力列に束縛する。[SQL の回帰テスト](../../query/query_test_part3.cpp) では名前の衝突、集約、ウィンドウの ROWS と RANGE、複数の相関キーを持つ ARRAY 副問い合わせを同じ実行経路で検査する。

## 複合型と相関する配列

[Column](../../type/column.hpp) は ARRAY の要素と STRUCT のフィールドを子の列として保持する。スキャンや列の別名を含む射影ではスキーマにこの情報を引き継ぐ。永続化の形式と型を推論できない場合の扱いは [値の格納形式](../value_storage.md) を参照。型検査とカタログ更新は C++ の文実行処理で行う。

[DecorrelateGroupedSubqueries](../../query/join_reduction.cpp) は SELECT または WHERE の式内にある ARRAY 副問い合わせについて、内側の表を等値相関キーでグループ化し、ARRAY_AGG の結果を外側の表へ左外部結合する。内側の WHERE 条件は集約前、要素の ORDER BY は集約内に置く。キーが NULL の行は一致せず、集約結果の欠落は要素型が同じ空配列で補う。外側の重複行と配列内の NULL 要素は残る。High IR には通常の filter、reduce、join、map として現れる。

対象は単一表の列を返す副問い合わせで、内側の条件を先に評価しても例外や揮発性関数の評価回数が変化せず、順序キーを内側の列に解決できる場合に限る。非等値相関、グループごとの LIMIT、計算式を返す場合などは相関を保持する。検証は [複合型の再オープン](../../query/nested_column_type_test.cpp) と [複数キー、空配列、要素参照](../../query/query_test_part3.cpp) を含む。

## 浮動小数点の累積

[ExactF64Sum](../../expression/exact_sum.cpp) は有限の binary64 を 2 の −1074 乗を単位とする符号付き整数として加える。近い指数は固定領域に収め、離れた指数が現れたときだけクエリ用メモリを確保する。ワーカー間の結合と一時退避では未丸めの状態を受け渡す。SUM は確定時に最近接偶数丸めを行い、AVG はその結果を非 NULL 件数で割る。入力が同じ浮動小数点値の集合なら、加算順序と部分集約の分割によって和は変わらない。分散などの別の統計量や、ORDER BY がない結果の行順序についての保証はない。

コンパクト集約の LowState 命令 `kAddExactF64` は行の検査を終えた後、NULL を除いて状態を更新する。基数は 2 の 32 乗で、各桁を符号付き 64 ビット整数に格納する。また `kTwoSumF64` / `kAddLazyExactF64` は初期状態をインラインの浮動小数点数として保持し、Knuth `TwoSum` の丸め誤差が 0 の間は `ExactF64Sum` を確保せず、丸め誤差・非有限値・非正規数が現れた行で初めて原子的に `ExactF64Sum` へ昇格させる。LLVM は現在の範囲内の正規数について `TwoSum` 判定および仮数分解をインライン生成し、1,024 回ごとの桁上げ、指数範囲の拡張、ゼロ、非正規数、無限大、NaN の処理は C++ の累積器に委ねる。メモリ確保失敗時は処理を中止し、更新済みの行を再試行しない。汎用集約、要素別集約、ウィンドウも同じ累積器を使う。

## グループ集約の状態とメモリ見積もり

[グループ集約](../../executor/detail/pipeline/ooc_group_agg_sink.cpp) は、直接参照する入力スロットと LowState の更新命令が等しい場合に状態を共有する。たとえば同じ DOUBLE 列の SUM と AVG は和と件数を共有し、出力時にそれぞれの結果を求める。整数 SUM はオーバーフロー検査があるため AVG と更新命令が異なる。式の評価を伴う入力は個別に扱う。結合、退避、汎用集約への移行、結果の読み出しにも同じ対応表を使う。

ハッシュ表の拡張時もグループ ID は維持される。入力順に並べた ID をチャンク末尾または退避で状態を破棄する直前にまとめて適用する。チャンク全体を汎用集約で再処理する場合に備え、文字列キーが格納可能かどうかは最初の更新前に検査する。

HighProgram の集約命令は入力行数とキーの種類数の見積もりを渡す。入力スロットの対応を保つ選択では、選択前の列統計も参照する。各ワーカーはキーの種類数と担当行数の小さい方を使って、物理状態、キー、ハッシュ表、メモリ予約用キャッシュの必要量を見積もる。これは PipelineGraph が希望するメモリ量に反映し、割り当ての上限と退避条件は維持する。

## 文と関係演算の境界

[SqlEngine](../../query/sql_engine.cpp) は文の実行、EXPLAIN、キャッシュからの再実行を HighCommand で区別する。最初に HighProgram の単独命令 `command` として文種別、モード、入力の有無を検証する。再実行できない文のリプレイや、検証前に関係演算が混在したプログラムはハンドラを呼ぶ前に拒否する。EXPLAIN の対象にできない文の診断は SQL のバインド処理が行う。[PipelineGraph::ExecuteCommand](../../executor/detail/pipeline/pipeline_ir.cpp) は期限の検査と文の呼び出しを順に実行する。DDL と DML の副作用は準備時にもカーソルの初回読み出し時にも生じ得る。文の戻り値となるカーソルは再オープンできない単一ワーカーの出力ステージに束縛する。キャッシュを使う場合も失敗した書き込みを再実行しない。文の種別は StatementType を共有し、バインド、カタログ操作、書き込み、トランザクション処理は C++ の実装を呼ぶ。

INSERT、MERGE、CREATE TABLE AS SELECT などの入力に必要なスキーマがハンドラ内で確定する場合、[HighProgram::BindCommandInput](../../executor/pipeline_lowering.cpp) がその時点で入力を同じ HighProgram に追加し、`command` から `call` で参照する。追加時には入れ子の呼び出し元と再帰の差分参照も含めて命令番号を付け替える。入力の評価で書き込み命令自体を再実行しない。

[HighProgram](../../executor/detail/high_program.hpp) は関係演算ごとに HighOp、出力スキーマ、入力命令番号、式、キー、順序などを保持する。物理プランから取り込んだ命令と、SQL バインド後に追加する命令を同じ配列に置く。[グループ化](../../query/grouped_pipeline_lowering.cpp) は集約、HAVING、射影、重複排除、ソート、件数制限を解析前に追加する。これらの命令には対応する物理プランがなくてもよい。

[取り込み](../../executor/high_ir.cpp) で物理プランを読み、HighQuery に主プログラム、転送フィルタの入力とキー、メモリ見積もりを格納する。共有 CTE や実行時フィルタの接続には数値 ID を使う。取り込みに使ったプランのアドレスは残さない。[アクセス記述](../../executor/detail/high_access.hpp) はスキャン範囲、射影、結合方式の引数を保持する。テーブルとインデックスはトランザクションの有効期間内で参照する。式は Expression で保持する。通常の入力辺は同じ HighProgram の先行命令を参照する。実行済みカーソルを保持する命令はない。

[HighLowering](../../executor/high_lowering.hpp) は HighQuery とトランザクションから PipelineGraph を作る。[変換本体](../../executor/pipeline_lowering.cpp) は命令番号で入力をたどる。High IR の検証・解析・変換には物理プランの型を必要としない。[寿命テスト](../../executor/high_ir_test.cpp) ではスキャン、結合、集約のプランを解放した後に同一の HighQuery からグラフを二度生成し、メモリ内実行と強制退避の結果を照合する。

### 部分問い合わせの合成

[PlanBase::EmitExecutor](../../executor/relational_factory.cpp) は組み込みプランの共通入口で、部分木を一度に High IR に取り込む。[集合演算のバインド](../../query/sql_engine.cpp) では各枝の出力列名と型を確定し、BY NAME の列対応を射影で表す。派生表と集合演算の枝は子プランに番号付け前の命令列を結び付けて親に渡す。[集約](../../query/grouped_pipeline_lowering.cpp) は同じ `reduce` 命令を使う。親の計画時にも集約キーの統計と射影後の列対応を利用する。

取り込み時に子から順に番号を付け、共有する生成元は一度だけ登録する。`set` と `alias` の入力幅を検証し、全利用者から必要列を逆伝播する。集約命令に記録した作業メモリの見積もりは問い合わせ全体で合算する。未束縛のプランは検証時に拒否する。

順次連結する UNION ALL では、専用の出力を持つブロッキングステージをその入力が開かれるまで遅延できる。実行する際は親と同じグラフ、メモリ割り当て、期限を使う。LIMIT が先に満たされれば、後続の入力のために遅延したステージを実行しない。

### 相関と反復

[HighProgram::BindRegions](../../executor/pipeline_lowering.cpp) は主問い合わせの出力命令を確定してから、式の副問い合わせ、APPLY の内側、再帰 CTE の各項を同じ命令配列に追加する。部分問い合わせの入力辺は追加先の番号に付け替える。出力は最後の命令とは限らない。EXPLAIN では通常の入力辺と次の参照を区別する。

| 表示 | 参照の意味 |
|---|---|
| `call=%k` | 式または APPLY が呼び出す部分問い合わせの出力 |
| `capture=[i,j]` | 呼び出し元の論理列。評価時に物理位置に変換して順に渡す |
| `anchor=%k` | 再帰の初期行を生成する項 |
| `step=%k` | 直前の差分行を入力にする反復項 |
| `op=delta feedback=%k` | 再帰命令 %k が前回確定した作業表の読み取り |
| `deferred_error` | 実際に呼び出した時点で返すバインドエラー |

[名前解決](../../query/sql_engine.cpp) で外側の参照を型付き引数に変換し、各呼び出しの参照列を必要列解析と結果キャッシュで共有する。内側の表、CTE、別名による遮蔽を考慮する。同一の呼び出し元で構造が等しい非揮発性の副問い合わせは出力命令を共有できる。実行中に列依存を SQL 文から推測しない。

High IR で独立した HAVING の filter 命令は、集約出力を受け取る通常の Selection として残す。lowering で前段の種類と消費者数を調べて集約シンクへ移動しない。集約状態の内部レイアウトを述語の評価に使わない。

#### Pipeline IR での呼び出しと反復

[LowerCalls](../../executor/pipeline_lowering.cpp) は、各呼び出し先のステージ構成、依存関係、メモリ見積もり、バッチとバリアの LowControl を最初の入力行より前に確定する。文ハンドラ内で初めて入力スキーマが判明する場合は、そのスキーマで初めて入力を束縛するときに確定する。同じスコープで出力命令を共有する呼び出しは同じ PipelineGraph を参照する。未到達の CASE 分岐などでエラーを早く報告しないため、呼び出し先の診断をその辺に保持する。

[PipelineCall](../../executor/detail/pipeline/pipeline_ir.hpp) は呼び出し元と出力の番号、引数の開始位置、外側の列番号と列名、キャッシュ可否を持つ。式に残る SelectStatement は呼び出し位置の識別に使う。実行中の式から部分問い合わせのプランを生成する処理はない。[PipelineLoop](../../executor/detail/pipeline/ooc_sinks.hpp) は初期項、追加の初期項、反復項の呼び出し先と、各項の列対応を直接保持する。[反復処理](../../executor/detail/pipeline/ooc_join_cte_sources.cpp) は直前の差分を反復項に渡し、重複排除、深さ、列対応、退避を管理する。差分は制御命令の番号で参照する。同じ差分を読む複数のカーソルは独立した読み取り位置を持つ。

EXPLAIN の `PipelineIR` 行には呼び出し先ごとのステージ数と、その呼び出しで追加する引数の数を記録する。次の例では、反復項 %12 が %0 の差分を使い、%3 が外側の列を一つ渡して %21 を評価する。

```text
PipelineIR %0 anchor=%7 stages=1 captures=0
PipelineIR %0 step=%12 stages=2 captures=0 feedback=%0
PipelineIR %3 call=%21 stages=2 captures=1
```

[VisitCallBatches](../../executor/detail/pipeline/pipeline_ir.cpp) が呼び出しごとのフレームを束縛して、各バッチを次の pull まで貸し出す。式は選択を一度だけ物理位置に変換して値を所有し、空の結果でも出力スキーマから型を取得する。再帰の差分など関係全体の保持が必要な消費者は Relation の課金と退避を使い、最終バッチ後のエラーも伝播する。

#### 呼び出しごとの状態

[PipelineStatePlan](../../executor/detail/pipeline/pipeline_state.hpp) はソース、演算子、シンク、結合表や集合演算の共有状態にスロットを割り当てる。スロット 0 は未指定を表す。[Activate](../../executor/detail/pipeline/pipeline_ir.cpp) は呼び出しごとに PipelineFrame の引数で式を束縛し、専用のスロット配列に実行状態を生成する。PipelineStageState は読み取り専用のステージ記述を参照する。終了時はカーソル、出力の公開先、メモリ割り当てなどを解放する。次の外側行や再帰の次の反復でも、呼び出し先のステージと制御コードはそのまま使う。

小規模 CTE も共有する生成元から実行時に読み取る。呼び出し元が同じ CTE をすでに公開していれば、その実体を参照し、生成に専用の状態初期化とステージを省略する。公開元の参照は、その CTE を読み取らない中間の呼び出しにも実行フレームを通じて引き継ぐ。これによって RAND() を含む行も同じ値を保つ。スカラー副問い合わせを準備中に実行してリテラルに変える処理はない。

[索引走査](../../executor/high_access.cpp) はカーソルを開くときに可視性を検査する。索引のキーが古い場合の表走査と順序の復元も、事前に変換したグラフを使う。行位置を必要とする更新用走査では順序を復元しない。`vector_scan` は表、索引名、検索ベクトル、件数、探索幅、候補の述語を持つ。呼び出し先での検索は実行フレームの束縛後に行う。距離列に依存する述語は検索結果に適用し、結果のメモリ課金はカーソルが保持する。

[データ変更](../executor/90-data-modification.md) の対象走査と挿入行も関係命令にする。SQL 文単位の効果、行の読み取り、ストレージ内部の検査は別の責務を持つ。たとえば MERGE の対象走査は High IR で表し、WHEN の分類と変更の適用は文ハンドラが行う。

## 列の依存と寿命

`HighProgram::BindOperands` は必要列の解析前に、左右の結合キーを各入力の論理列番号に束縛する。順序キーの列参照と位置指定も論理列番号にそろえ、複合式は式として残す。キーの個数と範囲、ウィンドウ関数の引数や出力幅などの違反は命令番号を付けて報告する。列を間引いた後の物理位置は変換時に求める。例えば元の第 1 列と第 3 列を残したとき、第 3 列のキーはバッチの第 2 列を読む。

[HighProgram](../../executor/detail/high_program.cpp) は各命令の入力数、アクセス記述、参照先が先行命令であることを検査し、根から逆順に必要列を伝える。列の識別子は生成ノード番号と出力列番号の組である。各辺の required はその利用者の要求、生成側の live は全利用者の要求の和集合を表す。EXPLAIN の HighIR 行で ! が付く列はこの順序で最後に参照される。並列実行では最後の利用者が先に終了する場合もあるため、解放には実際の利用者の終了確認も必要となる。

[PipelineGraph::BindInputColumns](../../executor/pipeline_lowering.cpp) は利用側の演算子を作る前に、辺ごとの要求と現在の列配置を照合する。縮小したバッチの各列が元の何列目かを保持し、結合キーや実行時フィルタの参照先を合わせる。GROUP BY のグループキーと集約式も入力列の寿命を決める。

生成側で列を選べる場合はスキャンや結合の出力を直接絞る。それ以外は既存のソート出力や射影で選ぶ。例えば A(k, x) と B(k, y) を k で結合して x * y を求める場合、両方の k は照合まで必要だが、計算には x と y だけを渡せる。EXPLAIN の `HighIR edge %2 width=2/4 producer` は生成側で 4 列から 2 列に絞ったことを示す。`projection` は射影による縮小を示す。これは辺を渡る列数であり、読み出したバイト数や退避量を表さない。

結合と集約はそれぞれ独立した演算として残す。常駐時と退避後の再読み込み時に同じ結合出力の配置を使う。最終射影の順序と重複、外部結合の NULL 補完、結果に使わない計算式のエラーも維持する。列の対応を証明できない境界では全幅を維持する。

[ProjectOp](../../executor/detail/pipeline/pipeline_ops.cpp) は、列参照と計算式が混在するバイトコード射影に対し、入力の列配置に合わせた last_use を受け取る。ワーカーが単独で所有するバッチに限り、最後の参照に対応する列バッファを出力へ移す。同じ列を複数回返す場合は最後の出力だけに移す。計算と複製がすべて成功するまで入力を変更しない。借用した入力からは移さない。直接射影で不要になった列は、再利用領域に入れる前に辞書や他のバッチの文字列領域への参照を外す。

ブロッキングステージは出力を公開すると、生成側が持っていた出力への参照を外す。下流の利用者がそれぞれ参照を保持するため、並列の完了順に依存しない。ルートの最終バッチを渡し終わったとき、または失敗したときに、実行器は保有するステージと共有 CTE の参照を手放してからメモリの割当を返す。実行統計の取得を指定した場合は正常終了時に表示用の情報を残す。

タスクが終了すると、そのスロットを所有しているワーカーが入力バッチ、作業バッチ、ワーカー専用の演算子を手放す。再開予定のスロットは保持する。並列の最終出力では各ワーカーの終了と、その出力を呼び出し側が読み終えた時点を区別する。

副問い合わせの結果キャッシュは実行フレーム内に閉じる。キャッシュキーには出力命令番号と捕捉した値を使う。揮発性のある文はキャッシュしない。

## 行の参照

[RowMapping](../../expression/selection_vector.hpp) は連続範囲とインデックス列を同じ方法で参照し、`kNullRowIndex` で外部結合の NULL 拡張スロットを表す。`ComposeRowMapping` は範囲・疎選択・重複・並べ替え・NULL 拡張を一度に合成する。JoinMatches の左右は入力ごとの論理行番号であり、入力選択との合成を一度だけ行う。辞書、定数、通常の列は UnifiedVectorFormat で参照でき、`ColumnVector::Generation()` と `UnifiedVectorFormat::IsValid()` により `Reset()` 後の借用参照を検出できる。圧縮ブロックの範囲を選ぶ際にも行の対応を使う。全コーデックの展開を省略できるわけではない。

`OocQueryScope` は実体化とコピーの計測として `selection_compactions` / `compacted_rows` / `compacted_bytes`（`DataChunk::MaterializeSelection` の出力バッファの使用バイト数）、`copied_bytes`（バッチの Gather、結合 Gather、Slice で増えた出力バッファの使用バイト数）、`row_conversions`（`DataChunk::RowAt` の変換行数）を集計し、EXPLAIN ANALYZE と Dump では未計測の項目をゼロ表示しない。コピーのうち行対応を解決して書き込んだ分が `materialized_bytes`、そのうち選択を詰めた分が `compacted_bytes` で、これらの数値は加算しない。列の値・文字列スライス・辞書コード・NULL ビットマップと行位置が対象で、共用する辞書本体、文字列の参照先、未使用の予約容量は含めない。`decoded_bytes` は TLCS のブロック列のデコードで生成した数値、辞書コード、文字列本体、終端オフセット、NULL 配列の使用バイト数。選択行だけをデコードした場合も生成したバッファを数える。キャッシュヒット、圧縮入力の読み込み量、単一行取得の Value は含めない。各値は対象ステートメントとその子フレームで累積する。

全 10 種のパイプラインシンク（`OocSortSink`、`OocDistinctSink`、`OocGroupAggSink`、`OocSemiProbeIntakeSink`、`OocHashBuildSink`、`OocTransferFilterBuildSink`、`OocWindowSink`、`OocSetOpInputSink`、`OocCrossJoinBuildSink`、`OocSharedCteSink`）は選択付き入力を受け入れる。

[LowerBatch](../../executor/detail/pipeline/pipeline_ir.cpp) は通常のステージと結合の probe などの内部の演算列を共通の規則で変換する。各命令が選択行を直接扱えるときは、選択した行番号と列バッファを次へ渡す。連続した入力が必要な命令の直前で選択行を詰める。集約は入力選択と自身のフィルタを合成し、列へのアクセスには物理行番号、RowAt には論理行番号を使う。選択外の行で式を評価しないよう、選択に対応しない計算は行評価に戻す。

連続した行を必要とする利用者の直前で選択を実体化する。[ColumnVector](../../expression/data_chunk.cpp) は同じ辞書を共有できる範囲で Dict8 のコードと NULL ビットだけを集める。別の辞書の列を追加する場合には文字列に展開する。

[BytecodeProgram](../../expression/bytecode.cpp) は物理列の長さを PhysicalSize で検証し、計算結果を論理行順で返す。選択があるときはロード命令が参照する列だけを UnifiedVectorFormat から読む。定数はスカラーとして扱い、辞書文字列は入力が存続する間だけスライスから参照する。行評価にも同じ行番号対応を適用する。計算と列参照が混在する射影では、計算列と同じ順番で直接参照列のコードと行位置を集める。

[DataChunk::AppendSlice](../../expression/data_chunk.cpp) の開始位置と行数は論理行単位である。順序、重複、NULL、行位置を保ち、部分範囲にはその範囲だけの統計を付ける。退避時もこの処理を使う。選択行のサイズを見積もってからフレームを切り、その範囲だけを連続化する。メモリ見積もりは物理列と選択インデックスの両方を数え、定数や辞書は展開しない。

統計生成を省いたバッチへの追加後は、NULL 数と値数の合計が物理行数に一致するまで統計を未確定とする。部分的な統計で NULL 検査を省略できない。

## 状態と再読み込み

[PipelineContext::BeginWave](../../executor/detail/pipeline/pipeline_ir.cpp) は同時実行するステージ群の開始前に、既に使用中の量を割当から引き、残りをステージ数で等分する。各演算子はこの上限と既存の利用者数に応じた予算の小さい方を使う。明示的な演算子予算の指定は従来どおり優先する。実際の確保量は引き続き共有の QueryMemoryGrant で制約する。

ブロッキングステージと並列出力のワーカー数は ComputeStageDop で決める。割当の残量、入力のバッファ需要、演算子の並列安全性、行数見積もりを使う。有限の割当を使い切った場合は 1 ワーカーで開始する。結合、集約、ソート、重複排除、並列出力は WorkerBudgetBytes でステージ予算を分ける。

並列出力はワーカーごとの [SpillableStore](../../executor/detail/ooc/spillable_store.cpp) に保持する。全ワーカーの完了とエラーの確認後に読み出す。単一利用者の DrainBatch は、バッチ全体を渡せる場合にはバッファを移し、部分読み出しでは未読部分を保持する。各バッチを消費し終えると常駐量を減らし、最後の行でストアをリセットして退避領域と割当を返す。読み出し中の巻き戻しは禁止する。複数回参照するストアには従来の読み出しカーソルを使う。

回収要求を受けたワーカーは Consume が終わったバッチと作業バッファを破棄し、PipelineContext::Reclaim から担当する sink の OnSpillRequested を呼ぶ。回収後に割当を返す際は同時実行中の各ステージの最低ワーカー予算を合わせた量を確保する。退避対象の選択とシリアライズは各演算子が行う。実行中の別ワーカーの内部状態には触れない。

[PartitionBudget と PartitionAccount](../../executor/detail/ooc/partition_memory.hpp) は各ワーカーの常駐量を共有する。通知は近似値で、実際のメモリ確保には引き続き QueryMemoryGrant を使う。移動で二重計上せず、破棄時は自分の寄与だけを引く。タプル追加時はブロックと文字列スラブの増分を予約する。

PartitionState は常駐、分割済み、再読み込み中の三状態を持つ。Hash Join は入力を保持しながらワーカーの結合表をバケットへ転送する。書き込みが成功してから所有権を移す。Group Agg と Hash Join は再読み込みに同じ Reload を使い、失敗時は未確定の状態を破棄する。集約のキー単位のマージと結合の照合済みビットは各演算子に属する。双方のディスク上のレコード形式には互換性を要求しない。

| 演算・状態 | キー形式・ハッシュ | 所有・課金 | Combine / Finalize と公開 | 破棄 |
|---|---|---|---|---|
| `OocHashBuildSink`（整数単一キー） | `KeyMode::kInt64` + `LowProbe` / `BuildInt64Parallel` | ワーカー別 `DataChunk` / `PartitionAccount` + `QueryMemoryGrant` | バケット範囲分割の無ロック並列構築、動的フィルタ公開後に `finalized=true` | `OocHashJoinContext` 終了時または spill 移行時 |
| `OocHashBuildSink`（複合・文字列キー） | `TupleDataCollection` + `ooc::HashTupleKeys`（16-bit salt） | ワーカー別 `TupleDataCollection` + `PartitionAccount` | `BuildTupleJoinIndexFromCollection` でキー列のみ並列ハッシュ・分割バケット鎖構築（全列復元なし） | `build_tuples` / `build_tuple_ptrs` 解放時 |
| `OocGroupAggSink` | 固定幅 `LowState`（≤16列）/ `TupleRowLayout` / 汎用 `Row` | ワーカー別ハッシュ表 + `PartitionAccount` + `QueryMemoryGrant` | グループ ID 解決と状態更新を分離、並列 `Combine` 後に `Finalize` で公開 | `workers_` クリア・spill 退避時 |
| `OocDistinctSink` | `DistinctFlatIndex` + 予算上限付き int64 前段フィルタ / `RecursivePartitioner` | ワーカー別 `LocalBatchCache` | ワーカー別一意行統合またはパーティション葉セット公開 | `Finalize` の `workers_.clear()` 時 |
| `OocSetOpCoordinator` | 照合順序対応キー + 出現回数（ALL）/ 存在（DISTINCT） | `OocSetOpCoordinator` + `LocalBatchCache` | 全入力消費後に `Finalize` で出力ソース公開 | 出力ソース完了・破棄時 |

## タスク

`PipelineGraph::WaveEnd` は完了済みステージが先頭から連続することを利用する。`ready_after` は必要な完了済みステージ数を表す。未指定なら直列境界、0 なら先行条件なしとする。直接接続した実行時フィルタや転送フィルタの生成元が複数あるときは最大のステージ番号に 1 を足す。EXPLAIN の `after` は生成元の番号を表示する。開始前に `Verify` が遅延入力の生成元と公開順を検査する。実行時依存を持つソースなど、引き続き単独で実行するステージもある。

[RunStageTasks](../../executor/detail/pipeline/pipeline_ir.cpp) はブロッキングステージの実行を論理ワーカー単位で管理する。32 バッチを上限にキューへ戻し、ワーカー番号、演算子、入力位置を引き継ぐ。同じスロットを同時に実行しない。直列入力のメモリ不足時は回収後に未完了の pull を一度だけ再試行する。確定済みの Consume を再実行しない。Combine と Finalize は全タスクの終了後に実行する。ルートのストリームは呼び出し側が NextBatch で再開する。同期 I/O の途中でスレッドを解放する機能は含まない。

[RunParallelTasks](../../common/parallel_work.cpp) ではヘルパーは処理終了後すぐプールに戻る。参加スレッドのうち完了条件を待つ呼び出し元の待機時間を `barrier_wait_ns` として各クエリスコープに一度加算する。タスク処理、未取得タスクの回収、すでに完了している場合は含めない。

[Grace ハッシュ結合](../../executor/detail/pipeline/ooc_hash_join_sink.cpp) はビルド側の確定とプローブ側の全入力消費、書き込み完了後に区画を公開する。ハイブリッド結合の常駐区画は単一の読み手が入力の振り分けと未一致行の出力を終えてから、退避した兄弟区画を公開する。各論理ワーカーは未処理の区画対、再分割した子、読み出しカーソル、付与メモリのキャッシュを所有する。再分割の両側を確定するまで親を破棄しない。`spill_repartition_bytes` は再分割で確定したセグメントの書き込みバイト数を両側で数える。入力に相関する残余述語、安全に共有できない処理、区画数や付与メモリの不足では直列処理を維持する。

## Low IR

[LowControl](../../expression/control_ir.hpp) の各ブロックには実行時関数、オペランド、分岐先がある。関数の戻り値が正なら次へ、ゼロなら分岐先へ進み、負なら実行を打ち切る。バッチの取得、各命令、出力、次のバッチへのループをこの形式に変換する。ブロッキングステージには初期化、ワーカーの実行、結合、確定、公開を制御するブロックがある。演算子の組み合わせ別の融合クラスは作らない。

[LLVM バックエンド](../../expression/jit.cpp) は制御フローを LLVM ORC でコンパイルする。関数表と実行時の状態を引数で渡すため、分岐先とオペランドが同じコードをワーカー間やクエリ間で再利用できる。LLVM がないビルドやコンパイルできなかった場合は同じブロック列を解釈する。EXPLAIN ANALYZE の `llvm_stages` と `interpreted_stages` は実行したステージの制御フローを数える。文の効果や個々の式のコンパイル数は含まない。

[LowProbe と LowState](../../expression/state_ir.hpp) はメモリ操作を表す。[命令列の生成](../../expression/state_ir.cpp) は LLVM に依存しない。

- LowProbe はバケットの先頭の読み出し、空き判定、ハッシュと NULL マスクの照合、キーの比較、衝突時の巡回を表す。返すバケットは検索と挿入で共有する。整数キーの挿入はキー、行番号、以前のチェーン先頭を格納してから新しい先頭を公開する。並列構築では担当区間を越える前に未更新で戻り、区間外の探索はワーカーが完了した後に行う。整数キーのバッチ探索では列の基点と選択ベクトルで物理行を求め、ハッシュとチェーンの先頭を計算する。可変長キーの比較は長さとバイト列を使う。再配置のたびに変わるアドレスは引数で渡す。結合の実行コンテキストは整数キーとバイト列キーごとにコンパイル結果を一度だけ束縛する。共有キャッシュが回収されても再読み込みのたびにコンパイルしない。失敗もその結合の終了まで保持する。
- LowState は物理行番号、グループ番号、NULL ビット、各入力列と集約スロットを読む。COUNT、SUM、AVG の和と件数、MIN、MAX の候補を計算し、全検査の成功後にだけ値、件数、型タグを書き込む。整数演算のオーバーフロー時はその行の手前までの完了件数を返す。再開時に先行する集約を二重に更新しない。
- ORC は上記の命令列からループ、分岐、ロード、ストアを生成する。結合の重複チェーン展開、ハッシュ表の拡張と所有権、メモリ許可、退避、MVCC、集約の結合と確定は C++ が担当する。固定幅のグループキーは 16 列まで、コンパクト集約は対応する数値型などの 32 状態までを対象とする。文字列のグループ化など対象外の型や LLVM が利用できない場合は同じ演算子の汎用実装を使う。

[LowerToLowProgram](../../expression/jit.cpp) は検証済みバイトコードから、値と実行マスクを 32 ビットの命令番号で参照する SSA を作る。分岐の合流では異なる入力のみに Select が必要になる。結果とエラーを起こし得る演算を起点に依存を逆向きにマークする。LLVM への変換では値、NULL、実行マスクを区別し、評価しない枝のエラーを伝播しない。定数スロットは再束縛可能なまま保持する。対象は既存の式とステージ JIT が検証できる演算であり、汎用 SQL の意味は [式評価契約](../expression_evaluation.md) に従う。

式の遅延コンパイルでは型、NULL の有無、オーバーフロー検査などに応じて実行コードを選ぶ。メモリ不足などでコードの生成に失敗した場合は、同じバリアントの生成をバッチごとに繰り返さず、式評価をバイトコードなどに戻す。新たにプログラムを束縛したときは再試行できる。成功済みのバリアントは引き続き利用できる。

## High IR 最適化とプランキャッシュ契約

- [HighProgram::EliminateRedundantFilters](../../executor/detail/high_program.cpp) は `AnalyzeLiveness()` の前に前方データフローで支配的な述語集合を追跡し、上流の `kScan` / `kFilter` / `kJoin` で既に保証された重複述語を除去する（パラメータスロットを含む述語や非決定的な式は対象外）。
- [PlanBase::DependsOnClusteredOrder](../../plan/plan.hpp) は、実測クラスタ順序に依存するプラン（根の `OrderIsMeasured()`、クラスタ走査への `LIMIT` 畳み込み、`MergeJoin` / `IncrementalSort` / `Limit` / `Window` / `Distinct` による実測順序の消費）およびスナップショット証明（`DependsOnSnapshotProof()`）を判定する。これらに該当するプランはキャッシュしない。
- [CompiledPlan](../../query/plan_cache.hpp) は単一表のスロット化 SELECT に加え、複数表・派生表 SELECT および集約 SELECT（`CompiledPlan::Kind::kGroupedSelect`）をスレッドローカルに完全一致リテラル（`parameter_slots` 空）でキャッシュする。カタログ清浄性（`IsCatalogClean`）、`SchemaEpoch()`、`IsCurrentIncarnation()`、`opt_bits`、メモリ設定、`inherited_shared_ctes_.empty()`、`lifted_ctes_` 空、および `TimedSelectReuse` による劣化退避をすべて維持し、再実行時は常に新しいトランザクションのスナップショット上でパイプラインを生成する。
- [FullScanIterator](../../table/full_scan_iterator.cpp) の初期化（`InitScan`）は `typed_batches_only` 時を含めページ共有ラッチ（`PageRef`）を戻す前に必ず解放する。`PageRef` のスレッドローカル共有ラッチ表はスレッド固有であり、別ワーカーが初回バッチを読む際にラッチを解放して元スレッドでリーク・自己デッドロックすることを防ぐ。
- [HighOp::kLateMaterializationJoin](../../executor/pipeline_lowering.cpp) はトランザクション内で索引が陳腐化（`IndexKeysMayBeStale`）した場合、等値キーを右射影へ対応付けられる限り交差結合ではなく標準の `OocHashJoin`（`OocHashBuildSink` + `OocAdaptiveHashProbeSource`）へフォールバックする。また [implementation_rules.cpp](../../plan/implementation_rules.cpp) の `LateMaterializationAlternative` と `AddIndexJoinAlts` は、統計未収集（`rst->Rows() == 0`）の非一意索引を点検索と仮定せず、候補ファンアウトと残余・内側フィルタを `kIndexHeapFetchCost` で見積もる。
