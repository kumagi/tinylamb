# tinylamb の未決事項と判断材料

2026-12-07 時点（`master` `61f3ddfd`）のローカル Tracker における非アーカイブ票（`needs decision` 3 件、`started` 12 件、`open` 57 件）を現行コードと照合し、完了済みの項目を削って整理した。番号はローカル Tracker 票 ID（外部から到達不能な `127.0.0.1` URL は除去済み）。アーカイブ済みで状態のみ open の票は集計対象外。

**優先して決めたい軸は 3 つ**: (1) オンディスク互換性と ADR 不変条件の厳守範囲、(2) BYTES・collation・STRUCT 型の表現境界、(3) 並列 OOC / パイプライン融合 / 列刈り込みの設計投資順。

## Tracker で明示的に判断待ちの 3 件

| 票 | 現状 | 決めること・判断方法 |
| --- | --- | --- |
| `#15057` JSON と不正 UTF-8 | `ToJsonText` が VARCHAR を検証せずに `EncodeJsonString` へ渡し、BYTES 由来の値も同経路に入り `TO_JSON(FROM_HEX('ff'))` が不正 JSON を返す報告がある。 | STRING と BYTES の識別境界、不正 UTF-8 を拒否する位置、BYTES の JSON 表現を決める。GoogleSQL を基準にリテラル・列・`FROM_HEX` の結果一致を確認する。 |
| `#9238` spill 行のデコード | `type/row_block_codec.cpp` の列数・配列要素数の初期 reserve は 4,096 まで制限済み。 | 初期 reserve 制限で閉じるか、正当な巨大 payload 展開にも予算を課すかを決める。破損入力と予算超過の `Status` を分け、直接呼び出しでも例外が境界を越えないことを確認する。 |
| `#15392` Lean の監査対象 | `lean/TinylambOpt.lean` は該当 `ProposedProofs` 8 件を import し、`CheckProofs.lean` はそのルートを読む状態に更新済み。 | 8 件の `sound` が監査環境に載ることを確認して閉じるか判断する。今後 goal のみ追加して通るのを防ぐビルド入口検査も決める。 |

## オンディスク互換・ADR 不変条件

| 票 | 現状の違反・懸念 | 決めること・確認方法 |
| --- | --- | --- |
| `#38518` `Column` オンディスク互換 | `Column` レイアウト変更を format-version bump 無しで行っており、旧 v4 DB の誤解析リスクがある（`high`）。 | format-version を上げるか後方互換デコード経路を設けるか決め、旧フォーマット fixture からの reopen テストを追加する。 |
| `#38637` ADR-0009 stage-1 | `checkpoint_disk_fixups` がバッチを跨いで蓄積し、「全ページベクタを作らない」契約に抵触する。 | fixup のバッチ単位フラッシュ／ストリーミング化方針を決め、大量ページ時のメモリ上限を確認する。 |
| `#38638`、`#38639`、`#38640` ADR-0003/0004/0007 | シンク無しクエリへの無条件 64 KiB 付与、`kSpillableQuery` 未登録、`SpillStore` 単位の上限（合算でない）。 | ADR 側を現行実装に合わせて改定するか、合算予算・調停登録を実装するかを整理する。 |
| `#38769` ADR-0011 規則 4 | バージョン不一致の TLCS が再構築も明示拒否もされず黙って未アタッチになる。 | 破棄して再構築するか、エラーで拒否するかを決め、不一致 TLCS ファイルの reopen テストで固定する。 |

## SQL 型・意味論・準拠・高速経路の穴

| 票 | 内容 | 決めること・確認方法 |
| --- | --- | --- |
| `#34028` STRUCT 内の ARRAY 型 | `STRUCT(ARRAY_AGG(CAST(e AS DATE))).*` が JSON round-trip で `ARRAY<DATE>` の要素型を失う。 | STRUCT の型付き保持か JSON 内要素型メタデータ付与を選び、DATE/STRING/空配列/NULL で衝突しないことを確認する。 |
| `#37674` analytic compliance | `ANALYTIC_FUNCTIONS` ホワイトリストが通過可能な compliance ケースを skip してカバレッジ欠落を隠している。 | 一括解禁か段階的対応表かを選び、対象 44 ファイルの通過・期待失敗・他 feature skip を可視化する。 |
| `#38502`、`#38503`、`#38547`、`#38583`、`#38584` BYTES 一貫性 | `SupportsSchema` ゲート・`MemTable::Put`・Window `ElementSqlTypeOf` で BYTES が欠落／誤扱いされ、`CONCAT`/`TRIM` が STRING/BYTES 混在を受理する。 | BYTES を全レイヤ（TLCS/LSTable/MemTable/Window/式）で一貫対応し、混在引数は GoogleSQL 通り拒否するか整理する。 |
| `#38542`、`#38543`、`#38544`、`#38545` TLCS 高速経路の端ケース | 直接 TLCS scan/TopN のスキーマ collation 無視、dict-grouped `COUNT(DISTINCT)` の CI 分割、`LIMIT 0` mono-trunc `front()` 読み、star-TLCS 単一 VARCHAR group key の `INTERVAL` 欠落。 | 高速経路の適用条件を厳密化（非対応時はフォールバック）し、それぞれ単体テストで固定する。 |
| `#38616`、`#38659`、`#38675`、`#38431`、`#38581`、`#38632` | grouped set-op の `BY NAME`/`CORRESPONDING` 無視、scalar-agg UNION pushdown の collation 無視、`WITH TIES` 式キー、`GROUPS` オフセット skew、`SGROUP/EGROUP` protobuf、DOUBLE block-sum の浮動小数結合順序。 | 正確性バグ（`#38616`, `#38659`, `#38675`）を優先修正し、`#38632`（IEEE 結合順序の許容方針）や `#38431`/`#38581` は仕様優先度を決める。 |

## セッション・プロトコル・DML・EXPLAIN 計測

| 票 | 内容 | 決めること・確認方法 |
| --- | --- | --- |
| `#38592` lazy DML の部分書込み | 多行 INSERT 等で途中失敗した際に `MarkFailed` されず接頭辞が commit されうる。 | 部分書込み時のトランザクション失敗マークまたはステートメントロールバック規約を定め、fault injection で検証する。 |
| `#38623` クエリキャンセル | キャンセルが executor に届かず、コミット済み文にも `57014` を返す。 | キャンセルフラグの executor 伝播とコミット確定後のキャンセル応答規約を決める。 |
| `#38506`、`#38569` 一時表の命名とキャッシュ | 一時表キャッシュキー（論理名 vs 物理名）の不整合、予約済み temp prefix 名の `CreateTable`/`RenameTable` 受理。 | 予約 prefix を DDL で拒否し、キャッシュ消去キーを統一する。 |
| `#38536`、`#38586`、`#38589`、`#38771` サーバ・CLI 境界 | Extended Query `Parse`/`Describe` での集合演算実行、pre-auth 絶対デッドライン欠如、未知 startup GUC の黙殺、CLI 未閉鎖 `BEGIN` の EOF 時黙殺 exit 0。 | 各境界でのエラー応答・タイムアウト・終了コード規約を決める。 |
| `#38617`、`#38619`、`#38620` EXPLAIN 計測整合 | derived-boundary ミラーと実行の乖離、`Planning Time` に parse 時間を含めない点、set-op/materialized-CTE の eager 実行が `Planning Time` に計上される点。 | `Planning Time` / `Execution Time` の定義と EXPLAIN パスの単一化方針を決める。 |

## 並列実行・性能アーキテクチャ

同じ中間結果を扱う改善が多いため、個別の短縮見込みは単純加算せず、実測ベースで投資順を決める。

| 票 | 設計の選択と検証 |
| --- | --- |
| `#1847` OOC sink の並列度 | `effective_dop` を計算しながら全 OOC sink が `worker_count=1` で動作。worker ごとの状態・grant・spill partition の分離と Combine 導入対象を決め、DOP 1 vs 複数で実働 worker 数・ピークメモリ・spill 量を比較する。 |
| `#38374`、`#38376` 中間結果の materialize / コピー | 既定 grouped 経路の `LegacySource` 全件 materialize からの脱却と、`MaterializeRelation` の cache/replay hit ごとの行 deep-copy 削減（列専用源との所有権・変更規約の統一）。 |
| `#38382` BandJoin / Cross / BNL の右側保持 | BandJoin の右側全 drain + pair-sorter と Cross/BNL の右側無条件 materialize について、再読可能性と順序要件からストリーミング可能範囲を決める。 |
| `#38352`、`#38389`、`#38390` 圧縮列 JIT・stage 融合・join+agg 融合 | 一般式 JIT の圧縮列直接消費、stage を跨ぐ ORC 融合モジュール、pipeline レーンの `ProductPlan+Aggregation` 融合について、コンパイル費込みの損益と保守性から投資順を選ぶ。 |
| `#38401` スキャン列刈り込み既定 ON | `TINYLAMB_SCAN_PROJECTION` が既定 OFF の理由となった TPC-H Q19 の回帰を同一 plan feedback 条件で切り分け、既定 ON にできる条件を確定する。 |

## ベンチマーク・ファザー・テスト・運用基盤

- **ベンチマーク結果検証・計測整合**: `#38740`（`high` — 12-suite ランナーが誤答・空応答を成功扱いする）、`#38750`（`gap_results` の protocol-blind 照合）、`#38499`（`expression_jit_benchmark` の未知フラグ黙殺）、`#38603`（TPC-H manifest 指紋）。
- **ファザー・テスト品質**: `#38523`（`EXPECT` 後の無検査 `Value()`）、`#38562`（ファザー行正規化での型情報喪失）、`#38783`（expression ファザー bytecode 許容条件の拡散）、`#38784`（OOC pipeline-sinks ファザーの独立意味モデル欠如）、`#38788`（存在しない環境変数名）、`#38790`（`TINYLAMB_DISABLE_INDEX_RESERVATION=5` がモード 0 と同一）。
- **CI・ツール・ビルド**: `#38500`（`oci_small_fuzz.sh deploy` の未追跡 supervisor 依存）、`#38612`（`build_tracker_coverage.py` の dup 抽出 `pairs=0`）、`#38613`（flock `lean_lib` が defaultTargets/CI/監査に含まれない）、`#38651`（CI の comparison テスト常時 skip）、`#38754`（distcomp コーディネータの曖昧失敗後再送による二重コンパイル）。

## 着手済みの横断作業（Tracker `started` 12 件）

- **Lean の共通補題**（`#26995`、`#32596`、`#32600`、`#32603`、`#32606`、`#32612`、`#32785`、`#32794`、`#32796`、`#32797`、`#32799`）。重複 private 宣言を共通モジュールへ集約し、個別 goal の import と全体監査（`CheckProofs`）の両通過を確認して閉じる。
- **TPC-DS の日付 fixture**（`#4294`）。曜日式 `(sk + 1) % 7` の適用済み差分に対し、1998-01-01（`2450815`・木曜）および Q8/Q35 基準の更新要否を判定して閉じる。

性能案件の比較には、既存の SF=100 記録から該当クエリを選び、同一ロード形式・実行レーンで結果一致を確認したうえで、行数・メモリ・I/O・実行時間を比較する。[既存の測定記録](benchmark/comparison/reports/sf100/measurements.jsonl)
