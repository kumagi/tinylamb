# tinylamb の未決事項と判断材料

2026-12-14 時点（`roadmap-p0-p3` / `phase3-complete` `a7d53cc0` 以降）における未解決の設計判断・構造課題・横断負債の整理。2026-12-07 時点（`master` `61f3ddfd`）の旧 Tracker 票のうち、Phase 0〜3 で修正・収束済みの項目は末尾に記録して整理した。

**優先して決めたい軸は 3 つ**: (1) オンディスク互換性と ADR 不変条件の厳守範囲、(2) BYTES・STRUCT・NUMERIC・collation の全レイヤ一貫性、(3) 3 系統実行スタック／3 系統オプティマイザの統合と並列 OOC の仕上げ順。

## 判断・方針整理が必要な項目

| 項目 / 票 | 現状 | 決めること・確認方法 |
| --- | --- | --- |
| `#15057` JSON と不正 UTF-8 | `ToJsonText` の VARCHAR/BYTES 境界と不正 UTF-8 検証の厳格化。 | STRING と BYTES の識別境界、不正 UTF-8 を拒否する位置を決め、GoogleSQL とリテラル・列・`FROM_HEX` 一致を確認する。 |
| `#9238` spill 行のデコード | `type/row_block_codec.cpp` の初期 reserve 上限は 4,096 済み。 | 巨大 payload 展開に予算課金（`ProcessMemoryBudget`）を課すかを決め、破損入力と予算超過の `Status` 分離を確認する。 |
| `#15392` Lean 監査・TCB 整理 | `CheckProofs.lean` は `TinylambOpt` + `flock` を監査（`check_unimported_proofs.py` 導入済）。一方 `ResearchProofs/` の肥大化・`native_decide` が残存。 | 未接続モデルと本番 C++ の検証接続方針、`native_decide` / `maxHeartbeats 0` の許容上限を決める。 |
| `EvictedPageTable` Stage 2（`#38637` 残余） | `checkpoint_disk_fixups` の `SpillStore` 退避は完了済み。一方 `EvictedPageTable` 自体は `std::map` で ADR-0009 Stage 2（外部化）が未実装。 | 1 TiB 級の常駐メモリ上限に備え Stage 2 を実装するか、ADR-0009 の対象範囲を改定するかを決める。 |
| ADR-0004 / 0005 / 0007 残余 | シンク無し 0 B 付与・`kSpillableQuery` 登録・`ProcessMemoryBudget::ResolveTempDirectory()` 委譲は完了。一方 `Sink::MinWorkerBudgetBytes()` と 1 セグメント/ページ `'TUPO'`・圧縮 ADR 整理が残存。 | `plan/*_plan.hpp` の固定 64 MiB 定数撤廃と、チャンク圧縮（`chunk_codec.cpp`）の ADR 整備を行う。 |
| `#38569` 一時表予約 prefix | 一時表キャッシュ分離（`SQL-001`）とセッション管理（`TXN-004`）は整備途上。 | DDL での予約済み temp prefix 拒否とキャッシュ消去キー統一を確認する。 |
| `#38623` クエリキャンセル伝播 | `SRV-002` で `committed && cancelled` 誤応答は抑止済みだが、1 ms タイムアウト流用と一部葉・OOC ループの `CheckCancelled` 漏れが残存。 | 直接キャンセルフラグの伝播へ置換し、全葉・OOC ループに展開する。 |

## 残存する性能・構造課題

| 項目 | 内容・次の一手 |
| --- | --- |
| 3 系統オプティマイザ統合（`OPT-01`, `OPT-03`） | `query/*_rewrites.cpp` / `plan/` Cascades / `executor/detail/{build_input,planning_heuristics}` の 3 分割と `HashJoin` 構築側判定の統合。`multi_relation && has_aggregate` の Cascades バイパス縮小と `ProductPlan::BuildLeft()` 共通化を進める。 |
| 3 系統実行スタック・二重演算子整理 | Legacy Volcano / `relational*.cpp` / Pipeline (`executor/detail/pipeline/`) の統合推進、`typed_stream_aggregate*.cpp` と `window_eval*.cpp` の重複集約・コード予算超過抑制、`MaterializeRelation` の不要コピー削減（`#38374`, `#38376`）。 |
| `#38382` BandJoin / Cross / BNL | `OocCrossJoinProbeSource` の真の BNLJ 化と `BandJoin` 右側保持範囲の整理。 |
| `#38401` スキャン列刈り込み既定 ON | `TINYLAMB_SCAN_PROJECTION` 既定 OFF の原因となった回帰（TPC-H Q19 等）を切り分け、既定 ON 条件を確定する。 |
| 並列 OOC・コールド I/O・ファザー基盤 | 残りシンクの並列 `Combine()`/`Finalize()`・並列プル対応、32+ コア/マルチスレッド並行 DB ファザー追加、`BenchmarkHistory.md` への SF=100 最新実測反映（[既存の測定記録](benchmark/comparison/reports/sf100/measurements.jsonl)）。 |

## 2026-12-07 時点からの完了・収束済み項目

Phase 0〜3（`f9fa74e2`..`a7d53cc0`）までに以下は実装・修正済み（一部ハードニングは継続タスクへ移行）：
- オンディスク安全化・TLCS: `#38518`（旧チェックポイント明示拒否）、`#38769`（stub 化済み `.tlcs` 保護と fail-closed）、`#38637` 前半（`checkpoint_disk_fixups` の `SpillStore` 退避）、`#38542`–`#38545`（TLCS 高速経路端ケース）。
- 型・SQL 意味論・準拠: `#34028`（STRUCT 内 ARRAY 型保持）、`#37674`（analytic compliance 有効化）、`#38502`/`#38503`/`#38547`/`#38583`/`#38584`（BYTES 一貫性）、`#38616`/`#38659`/`#38675`（set-op/agg/WITH TIES 修正）、`#38431`/`#38581`/`#38632`（`GROUPS`・`SGROUP/EGROUP`・DOUBLE 結合順）。
- セッション・DML・サーバ・EXPLAIN: `#38592`（部分書込み時 `MarkFailed`）、`#38506`（一時表プランキャッシュ分離）、`#38536`/`#38586`/`#38589`/`#38771`（PGWire Parse/Describe・pre-auth・起動 GUC・CLI EOF exit 1）、`#38617`/`#38619`/`#38620`（EXPLAIN 時間計測分離・パイプライン低下表示）。
- 並列実行・JIT・CI・テスト: `#1847`（`effective_dop` 配線）、`#38352`/`#38389`/`#38390`（`JitBranchlessProgram`・`JitStageProgram`・`OocFusedHashProbeAggSink`）、`#38740`/`#38750`/`#38499`/`#38603`（ベンチマーク照合・指紋）、`#38500`/`#38562`/`#38612`/`#38613`/`#38651`/`#38783`/`#38784`/`#38790`/`#38754`（ファザー・Lean `flock` 監査・distcomp）、`#4294`（TPC-DS 日付検証）。
