# 論文由来の最適化が有効になる経路

2026-12-11〜12 の導入コミット 18 件を対象に、テスト・ベンチマーク以外の呼び出し元を確認した。対象は `93f96fa7` から `38bc870e` までの機能追加。表の「既存」は実行可能な呼び出し経路があるという意味で、利用率や性能改善の測定結果を示すものではない。

## 今回接続した 5 件

| 導入 | 本体での利用と制限 | 回帰テスト |
|---|---|---|
| `38bc870e` Sublime | [ColumnCollector](../table/table_statistics.cpp) が INT64 の非 NULL 値が 4,096 件を超えた時点で標本から初期化。頻出値と結合推定の次数を補正する。ヒストグラムは標本のまま。飽和時の追加メモリが増えた場合は標本推定に戻る。 | `StreamingStatsCollectorTest.RefinesFrequentKeysBeyondReservoir` |
| `f6de7d7e` Diva | [LSM の書き込み・コンパクション](../page/page_lsm_store.cpp)で削除印を含むブロックに構築。[点検索と範囲カーソル](../page/page_manager.cpp)で読み込み前に棄却する。64 件未満、128 バイトを超えるキーを含むブロック、チェックポイントから復元した既存ブロックは従来通り。フィルタはメモリ上のみ。 | `PageManagerTest.DivaRejectsGapsWithoutReadingRunBlocks` |
| `ef90b2e1` FSST LIKE | [TLCS のスカラー集計](../executor/detail/columnar_tlcs_fast_path.cpp)から [PAX のマスク生成](../expression/pax_jit.cpp)へ渡す。前方一致、後方一致、`%a%b%` を圧縮状態で判定。単一の部分一致には既存の Shift-And を利用。UTF-8 の `_` はバイト DFA に渡さない。展開済み列は直接比較する。 | `TlcsRowsTest.SqlLikeRunsOnCompressedFsstWithNullableStrings` |
| `e9569f55` Parachute | [実体化したスター結合](../executor/detail/build_input_joins.cpp)の列指向経路。2 本以上の疎な主キー表に対し、キー自体を属性とする 16 ビットの指紋で絞り込む。512 行以上のフラットなチャンクで 32 行を標本に通過率が半分未満の 2 列を選び、候補行だけ NULL とキーを厳密照合。メモリを確保できなければ従来の照合を使う。 | `RelationalRegressionTest.SparseStarPrunesBeforeExactProbes` |
| `0c4041f8` Fused CSV | [tinylamb_import](../cloud/import.cpp) の `--jobs` が 2 以上の取り込みで、分割済みの範囲を各ワーカーが直接 TLCS 列に変換する。形式は引き続き引用符処理のないパイプ区切り。境界が確定しているので投機的再解析や内側のスレッド生成は不要。 | `tinylamb_offline_import`、`FusedCsvParserTest.ParallelRawImportKeepsQuotesCrAndTrailingEmptyFields` |

## 既存経路の 13 件

| 導入 | 主な入口と条件 |
|---|---|
| `99795e74` Window co-evaluation | [ComputeWindowColumns](../executor/detail/window_eval.cpp) でソートや区画を共有できるランキング・集約をまとめる。今回、`CUME_DIST` の計算を単独評価と同じ除算に修正。 |
| `6e58f454` Predictive translation | [PageManager](../page/page_manager.cpp) の行ページ取得で予測スロットを先に確認し、外れれば通常のページ表を参照。 |
| `0e392ca3` Generalized unnesting | [相関サブクエリ](../executor/detail/subquery_runtime.cpp)の対象形で相関キーの処理を共有。 |
| `a6cf5f6a` Adaptive IN | [InExpression](../expression/in_expression.cpp) と [式評価](../executor/detail/expression_eval.cpp)で 4 要素以上の対応する定数リストを利用。 |
| `28eb079b` Per-Split Query Plans | [SQL 経路選択](../query/sql_engine.cpp)と [SplitJoin](../executor/detail/split_join.cpp)。三表の鎖状結合と三角形の分割計画。小さいディメンション等は別経路が優先される。 |
| `7cb7d0b1` TPDE | [JIT](../expression/jit.cpp) の直接コード生成は Apple ARM64 限定。Linux x86-64 では有効にならない。 |
| `6d2d25ba` LpBound / CorrBound | [結合の推定](../plan/implementation_rules.cpp)で統計のある等価結合に次数ノルムの上限を利用。実行時の走査コスト削減は計画が変わる場合に限られる。 |
| `e5354e76` Saving Private Hash Join | [Grace 分割](../executor/detail/pipeline/ooc_hash_join_sink.cpp) → [WriteDataChunk](../executor/detail/ooc/chunk_codec.cpp)。スピル時に FOR+BitPacking がサイズ判定で勝った列に使用。 |
| `b5149ce0` OptFSST | [PAX エンコード](../table/pax_chunk/pax_chunk_encode.cpp)の FSST 符号表と動的計画法。主に書き込み・圧縮時の処理。 |
| `3edc2ca9` FastCompose / Token hashing | [JIT](../expression/jit.cpp) で定数プールを使いコードを再利用。[列指向結合](../executor/detail/columnar_join.cpp)でビルド側が同じ辞書を共有する単一文字列キーを処理。 |
| `9001c483` FastLanes | [TLCS 圧縮](../table/tlcs_compression.cpp)の対象列で 1,024 値ごとのタイルを使用。[NEON](../table/fastlanes_bitpack.cpp) は ARM64 限定。 |
| `79760d8b` SplitJoin | [BuildInput](../executor/detail/build_input.cpp) → [TryCyclicSplitJoin](../executor/detail/split_join.cpp)。対象は循環する内部等価結合。 |
| `93f96fa7` Robust Predicate Transfer | [PipelineLowering](../executor/pipeline_lowering.cpp) と [RelationalExecutor](../executor/detail/relational_rpt_transfer.cpp) で対象の結合キーにフィルタを伝播。 |

## SQL での確認例

Linux x86-64、RelWithDebInfo で、`items(name VARCHAR)` の 131,072 行を FSST で TLCS に圧縮した。行番号を 0 から始め、`https://cdn.example.net/catalog/electronics/smartphones/` に十進の行番号を付け、偶数行を `/blue`、奇数行を `/red` で終えた。圧縮時に `TINYLAMB_FORCE_SCHEME=FSST` を指定した。実行時には `TINYLAMB_TLCS_MMAP_LIMIT_BYTES=1` でページ単位の読み込みを選び、`TINYLAMB_DEBUG_TLCS=1` で経路を確認した。

`SELECT COUNT(*) FROM items WHERE name LIKE ...` の結果を通常実行で確認し、同じ SQL の `EXPLAIN ANALYZE` が返す `execute_ms` を比較した。各条件でプロセスを 3 回起動し、各回 13 回のうち先頭 2 回を除いた合計 33 回の中央値。比較側では `TINYLAMB_DISABLE_PAX_JIT=1` によりこの専用経路を含む PAX 最適化を無効化した。

| LIKE パターン | 両経路の件数 | 通常 | PAX 最適化無効 |
|---|---:|---:|---:|
| `%catalog%blue%` | 65,536 | 0.823 ms | 3.822 ms |
| `%red` | 65,536 | 0.661 ms | 2.412 ms |
| `https%` | 131,072 | 0.427 ms | 1.841 ms |

この測定はページ単位で読む FSST ファイルに限定したもの。OS のキャッシュを消去していない。展開済みの列では比較順が逆転するケースがあったため、単独の LIKE のために展開済みデータから圧縮ファイルへ戻る処理は入れていない。他の最適化や複合ワークロードの速度はこの測定からは分からない。
