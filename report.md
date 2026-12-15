# tinylamb 包括的コードベース・ドキュメント監査レポート

- **対象リポジトリ**: `/Users/kumagi/develop/tinylamb`
- **監査基準コミット**: `0f15e478` (`feat(type): add typed ValueType::kStruct for query execution (#34028)`) + 未コミット変更 18 ファイル（`kStruct`/`JSON` 関連）
- **監査範囲**: 全 10 領域（ストレージ/WAL/リカバリ、トランザクション/MVCC/GC、テーブルエンジン/TLCS、型/式評価/JIT、SQL パーサ/キャッシュ、オプティマイザ、エグゼキュータ、パイプライン/OOC、PGWire サーバ/クラウド/CLI、ドキュメント/Lean 4/TLA+/リポジトリ衛生）
- **検証済み検出件数**: **計 56 件**（Critical: **2** / High: **22** / Medium: **25** / Low: **7**）

## エグゼクティブサマリー

`tinylamb` のソースコードおよびドキュメント全体を横断精査した結果、実コード・実ファイルに基づく検証済みの不具合・競合状態・セキュリティ課題・SQL 標準非準拠・ドキュメント乖離を **計 56 件** 特定した。
特に **データ消失・Snapshot Isolation 破壊に直結する Critical 欠陥 2 件**（`TXN-001` の Out-of-Line Blob GC 競合および `TXN-002` の MVCC バージョン GC 競合）は、並行トランザクション環境で直ちに修正すべき最優先課題である。

### 重要度別サマリー

| 重要度 | 件数 | 主な影響範囲 |
| --- | ---: | --- |
| **Critical** | 2 | ライブ Blob 誤削除によるデータ消失、MVCC 履歴破壊による Snapshot Isolation 違反 |
| **High** | 22 | クラッシュ時データ喪失、OOM DoS、デッドロック/ロック順序違反、型・SQL 誤答、キャンセル不達、平文認証 |
| **Medium** | 25 | 境界値オーバーフロー/切詰め、メモリ予算・ADR 乖離、CLI 終了コード不備、並列度未接続、ドキュメント乖離 |
| **Low** | 7 | シャットダウン停止リスク、JIT/最適化の未対応型、運用タイムアウト、検証基盤の抜け漏れ |
| **合計** | **56** | — |

### ドメイン別サマリー

| ドメイン | Critical | High | Medium | Low | 合計 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1. ストレージ・ページ・WAL・リカバリ・メモリ予算 | 0 | 4 | 7 | 3 | **14** |
| 2. トランザクション・MVCC・ロック・GC・インデックス・カタログ | 2 | 2 | 2 | 0 | **6** |
| 3. テーブルエンジン・FullScan・TLCS・SearchIndex | 0 | 3 | 2 | 0 | **5** |
| 4. 型システム・Value・シリアライズ・式評価・JIT | 0 | 3 | 2 | 1 | **6** |
| 5. クエリパーサ・プランキャッシュ・一時表・SQL 準拠 | 0 | 3 | 1 | 1 | **5** |
| 6. プランナ・オプティマイザ | 0 | 1 | 2 | 0 | **3** |
| 7. エグゼキュータ主要オペレータ | 0 | 3 | 1 | 0 | **4** |
| 8. パイプライン実行・OOC スピル・TLCS 高速経路 | 0 | 1 | 3 | 0 | **4** |
| 9. サーバ (PGWire)・クラウド・CLI・ビルド | 0 | 2 | 2 | 1 | **5** |
| 10. ドキュメント・形式検証・リポジトリ衛生 | 0 | 0 | 3 | 1 | **4** |
| **合計** | **2** | **22** | **25** | **7** | **56** |

### 優先修正ロードマップ

1. **P0（即時対応：データ消失・ACID 破壊）**:
   - `TXN-001` (`Database::CollectOutOfLineGarbage`): TLCS スタブページ・MVCC バージョン鎖・進行中コミットを考慮せずライブ Blob を削除する競合を修正。
   - `TXN-002` (`TransactionManager::GarbageCollectVersions`): アイドル判定と `durable_lsn`/シャード読取りの間のレースによる履歴バージョン消失を修正。
   - `STOR-001` / `STOR-002` / `STOR-003` / `STOR-004`: `OutOfLineStore` の世代ピン漏れ・ディレクトリ `fsync` 漏れ・ディレクトリ読込時の整数オーバーフローと OOM DoS を修正。
2. **P1（高優先：正確性・並行安全性・可用性・セキュリティ）**:
   - `EXEC-001` / `PIPE-001` / `SRV-002`: `HashJoin`・`Aggregation`・`SetOperation`・`Window`・パイプライン/OOC 全体へキャンセル／タイムアウト検査を伝播させ、`HandleCancelRequest` と連動させる。
   - `EXEC-002`: ストリーミング複数行 `INSERT` 失敗時の部分書込み残留をステートメントロールバックまたは `MarkFailed` で封じる。
   - `TYPE-001` / `TYPE-002` / `TBL-001` / `TYPE-005` / `OPT-001` / `EXEC-003`: `Column` フォーマットバージョン整合、`ValueType::kStruct` の TLCS/式/オプティマイザ/結合/集合演算の一貫対応、および JSON 文字列の誤った位置比較バグを修正。
   - `TBL-002` / `TBL-003` / `TXN-004` / `SQL-001` / `SQL-002` / `SQL-003`: `PageRef` ラッチ保持中 I/O 解消、`Table::Update` の SearchIndex 失敗時ロールバック、一時表 `thread_local` 設計とプランキャッシュ汚染の解消。
   - `SRV-001`: `PostgresServer` の TLS 非対応＋平文認証リスクへの対処（TLS/SCRAM 実装または明示的制限）。
3. **P2（中長期：互換性・性能・運用・検証基盤）**:
   - `PIPE-002` / `PIPE-004`: OOC シンクのマルチスレッド化（`permitted_dop` の実接続）および ADR メモリ/スピル予算・TLCS 高速経路の端ケース修正。
   - `SRV-003` / `SRV-004` / `DOC-001` / `DOC-002` / `DOC-003`: Pre-auth デッドライン導入、CLI 未閉鎖 `BEGIN` の非ゼロ終了、環境変数・フォーマット文書同期、Lean `flock` の `defaultTargets` 追加、ルート一時ファイル整理。

### 全検出事項クイックインデックス

| ID | 重要度 | カテゴリ | 概要 |
| --- | --- | --- | --- |
| `STOR-001` | High | 競合状態 (Race Condition) / Use-After-Unlink | OutOfLineStore::ReadRange が GenerationPin 未取得でディスク読み込みを行い GC によるセグメント削除と競合 |
| `STOR-002` | High | クラッシュ耐久性 / データ破損 (Durability / Crash Consistency) | Out-of-Line Blob セグメント新規作成時に親ディレクトリの fsync が欠落（電源断でデータ消失・起動不能） |
| `STOR-003` | High | 整数オーバーフロー / 破損検出バイパス (Integer Overflow) | OutOfLineStore::LoadDirectory の境界チェックにおける uint64_t 整数オーバーフロー |
| `STOR-004` | High | メモリ安全性 / DoS (Unbounded Allocation) | OutOfLineStore::LoadDirectory が未検証のディスク値で vector::reserve() を呼び出し OOM クラッシュ可能 |
| `STOR-005` | Medium | 整数アンダーフロー・切り詰め (Arithmetic / Bounds Bug) | OutOfLineStore::ReadRange インメモリ分岐の符号なしアンダーフローおよび StagePendingValue/AppendFrameToSegment のサイズ切り詰め |
| `STOR-006` | Medium | 算術バグ (Unsigned Underflow) | OutOfLineStore::CompactForGc のガベージ率計算における符号なしアンダーフローと浮動小数点精度劣化 |
| `STOR-007` | Medium | 無限ループ / 境界値バグ (Integer Wraparound) | WAL Logger::TruncateTo / LowestRetainedLSN でセグメント番号 UINT64_MAX により無限ループ |
| `STOR-008` | Medium | 未定義動作 (Signed Integer Overflow UB) | page_lsm_store.cpp の v2 LSN デルタ符号化・復号における符号付き整数オーバーフロー (UB) |
| `STOR-009` | Medium | メモリ上限違反 / スケーラビリティ (Unbounded Memory / ADR Violation) | WriteFuzzyCheckpoint の checkpoint_disk_fixups が全ページバッチを RAM に蓄積し ADR-0009 契約に違反 |
| `STOR-010` | Medium | 設定不整合 / 運用バグ (Configuration Mismatch) | 一時ディレクトリ指定の環境変数名が ProcessMemoryBudget と SpillStore で不一致 |
| `STOR-011` | Medium | 競合状態 (TOCTOU / Lifetime Race) | SpillSegmentWriter / SpillSegmentReader の lifetime token チェックにおける TOCTOU 競合 |
| `STOR-012` | Low | 競合状態 / ロック設計 (TOCTOU) | OutOfLineStore::SealRecoveryValue の TOCTOU 二重ロック |
| `STOR-013` | Low | 競合状態 / デッドロック (Shutdown Hang) | ParallelPool::Submit が終了フラグ stopping_ を確認せず静的破棄競合時に永久ハング |
| `STOR-014` | Low | ドキュメント不整合 (Doc-Code Mismatch) | WAL フォーマット文書およびチェックポイント定数コメントのバージョン不整合 |
| `TXN-001` | Critical | データ消失 / 競合状態 / GC バグ (Data Loss / Race Condition) | Database::CollectOutOfLineGarbage が TLCS スタブページ・MVCC バージョンチェーン・並行コミットをマーク対象から漏らし、生存 Blob を誤削除（データ消失） |
| `TXN-002` | Critical | 競合状態 / MVCC 分離レベル違反 (Snapshot Isolation Violation) | TransactionManager::GarbageCollectVersions の oldest_snapshot 算出と durable_lsn 読み取り間の競合による MVCC スナップショット破壊 |
| `TXN-003` | High | エラー握り潰し / サイレント障害 (Silent Failure) | Database::MaybeAttachBackingTlcs が TLCS オープン失敗・不整合時にエラーを返さずサイレントに未接続のまま探索済みに登録（#38769） |
| `TXN-004` | High | 並行性 / セッション状態管理バグ (Thread-Local State Leak / Visibility Bug) | 一時テーブルレジストリが thread_local 管理であり、ワーカースレッド切替や並列実行時に一時テーブルが不可視・リークする |
| `TXN-005` | Medium | トランザクション原子性 / ロールバック不整合 (Atomicity Bug) | Database::DropTable がコミット前に PageManager のテーブル末尾情報および tlcs_probed_pids_ を破壊（ロールバック時に不整合） |
| `TXN-006` | Medium | 設計結合・パフォーマンス・正確性リスク (Layer Violation / Performance) | LsmIndexIterator::Value() のデフォルト（非キャッシュ）パスが毎回 LsmRead を再発行し、消失キーに IndexScan 専用の8バイトゼロ番兵を返す |
| `TBL-001` | High | 型対応漏れ / ストレージ互換性 (Type Coverage Bug) | TlcsFile::Open が ValueType::kStruct を未対応型として kCorrupt で拒否 |
| `TBL-002` | High | ロック順序違反 / 並行性劣化 (Lock Order Violation) | FullScanIterator が PageRef ページラッチ保持中に Out-of-Line Blob のディスク I/O を実行（ロック順序違反） |
| `TBL-003` | High | 原子性違反 / インデックス不整合 (Partial Write / Index Divergence) | Table::Update で SearchIndex 更新失敗時にヒープ・B-tree 更新が補償されず不整合が残存 |
| `TBL-004` | Medium | ストレージ肥大化 / 性能劣化 (Unbounded Index Bloat) | SearchIndex が UPDATE / DELETE 時に旧ポスティングを一切削除せず肥大化し、全文検索がフルスキャンへ劣化 |
| `TBL-005` | Medium | 整数切り詰め / バッファ破壊リスク (Integer Truncation) | FullScanIterator の TypedBatch デコードで Out-of-Line 文字列連結長が uint32_t へ無検査切り詰め |
| `TYPE-001` | High | ディスクフォーマット互換性破壊 (On-Disk Compatibility Break) | Column シリアライズ形式の変更でフォーマットバージョンが未更新（既存カタログとの非互換・#38518） |
| `TYPE-002` | High | 型対応漏れ / カタログ破損エラー (Type Coverage Bug) | Column::operator>> および DecodeLegacyColumn が ValueType::kStruct を不正型として拒否 |
| `TYPE-003` | Medium | メモリ安全性 / DoS (Unbudgeted Allocation) | Value::TryDecodeMemcomparableFormat の無制限 reserve によるメモリ予算バイパス・大量確保リスク |
| `TYPE-004` | Medium | SQL 標準準拠違反 / 型安全性 (Type Safety / SQL Compliance) | 二項比較で STRUCT と JSON 風 STRING を暗黙変換して比較してしまう（SQL/GoogleSQL 標準違反） |
| `TYPE-005` | High | SQL 標準準拠違反 / 誤結果 (Wrong Result / SQL Compliance) | 通常の STRING 同士の比較で JSON 風テキストを STRUCT として値抽出比較してしまう（SQL 標準違反） |
| `TYPE-006` | Low | 機能ギャップ / 性能フォールバック (Feature Gap) | JIT / PAX-JIT 評価器が kBytes・kStruct・kArray に一切未対応 |
| `SQL-001` | High | 誤結果 / セッション分離違反 (Wrong Result / Cache Contamination) | プランキャッシュおよびテンプレートキャッシュがセッション一時テーブルを分離せず誤テーブルを参照（#38506） |
| `SQL-002` | High | 誤結果 / キャッシュ整合性バグ (Stale Plan Replay) | plan_cache.hpp の ContainsNonDeterministicCall / CloneWithPreparedValues が Window・Subquery・Lambda 式を未走査 |
| `SQL-003` | High | 並行性 / セッション状態破壊 (Cross-Thread State Bug) | TempTableTxnUndoHook が thread_local レジストリを終了スレッド側で操作し、異スレッド終了時にマッピングがリーク |
| `SQL-004` | Medium | SQL 標準・PostgreSQL 互換性ギャップ (SQL Feature Gap) | EXPLAIN が SELECT / WITH 以外の DML（INSERT / UPDATE / DELETE / MERGE）に未対応（#38617 / #38619 / #38620 関連） |
| `SQL-005` | Low | SQL 標準 / GoogleSQL 準拠ギャップ (Compliance Gap) | GoogleSQL 準拠スイートで struct_equality_different_field_names 等の一部クエリがスキップ・特殊扱い |
| `OPT-001` | High | 正確性 / 型システム / オプティマイザ健全性 | `SafeExtendedExprType` / `ExtendedTypesComparable` が `ValueType::kStruct` を除外しておらず順序比較の安全証明が破綻する |
| `OPT-002` | Medium | 型一貫性 / 最適化欠落・正確性 | `ValueType::kBytes` の反射律・NaN 非含有判定漏れおよび `SkipScanDistinctPlan` の `kStruct` ガード欠落 |
| `OPT-003` | Medium | 可観測性 / EXPLAIN 計測整合 | `EXPLAIN` / `EXPLAIN ANALYZE` 経路と実実行経路の乖離および `Planning Time` 計上の不整合 |
| `EXEC-001` | High | 可用性 / DoS 耐性 / キャンセル不備 | 主要ブロッキングオペレータに `CheckStatementTimeout` / クエリキャンセル検査が一切存在しない |
| `EXEC-002` | High | トランザクション原子性 / データ整合性 | `Insert::Execute` のストリーミング複数行 INSERT 途中失敗時にトランザクション失敗マークやステートメントロールバックが行われない |
| `EXEC-003` | High | SQL 標準準拠 / 正確性 | `SetOperationRowEqual` と `HashJoin` で `ValueType::kStruct` の SQL 等価性・`NaN`・Collation 意味論が破綻する |
| `EXEC-004` | Medium | SQL 標準準拠 / 型システム一貫性 | 集合演算・集約・ウィンドウにおける `kBytes` / `kStruct` サポート欠落と暗黙型変換の緩さ |
| `PIPE-001` | High | 可用性 / DoS 耐性 / キャンセル不備 | パイプライン実行エンジンおよび OOC スピル基盤全体にタイムアウト・キャンセル検査が存在しない |
| `PIPE-002` | Medium | 性能 / 並列実行アーキテクチャ未完 | `PipelineContext::effective_dop` が常に `1` 固定であり、算出された `permitted_dop` が実行に接続されていない |
| `PIPE-003` | Medium | 型システム一貫性 / 正確性 | OOC スピルシンク群における `ValueType::kStruct` 未対応と `ooc_hash_join_sink` のキーエンコード不整合 |
| `PIPE-004` | Medium | メモリ管理 / ADR 不変条件 / 正確性 | メモリ予算・スピル上限の ADR 契約不整合および TLCS 高速経路のエッジケース欠陥 |
| `SRV-001` | High | セキュリティ / 通信暗号化 | `PostgresServer` が TLS/SSL を常に拒否し、認証に平文パスワードのみを使用する |
| `SRV-002` | High | 並行処理 / プロトコル準拠 / DoS 耐性 | `HandleCancelRequest` がワーカー実行中の Executor へキャンセルを伝播せず、完了まで資源を消費する |
| `SRV-003` | Medium | プロトコル準拠 / DoS 耐性 | PGWire プロトコル境界（Extended Query・pre-auth タイムアウト・未知 GUC）の未整備 |
| `SRV-004` | Medium | CLI 信頼性 / エラー通知漏れ | CLI (`main.cpp`) が未閉鎖の `BEGIN` トランザクションで EOF に達した際に終了コード `0` を返す |
| `SRV-005` | Low | クラウド運用性 / 堅牢性 | `cloud/` 制御面の固定 60 秒チェックポイントタイムアウトおよびゲートウェイの認証・エラー境界 |
| `DOC-001` | Medium | ドキュメント整合性 / 運用保守性 | 環境変数ドキュメント・オンディスクフォーマット記述と実装の乖離 |
| `DOC-002` | Medium | 形式検証 / CI カバレッジ | Lean 4 の `flock` ライブラリが `defaultTargets`・CI・監査から漏れている |
| `DOC-003` | Medium | リポジトリ衛生 / 構成管理 | リポジトリルートに未追跡のテスト生成物・監査スクリプトおよび未コミット差分が残留している |
| `DOC-004` | Low | テスト・ベンチマーク・CI 品質 | ベンチマーク・ファザー・CI 検証基盤における誤陽性／スキップ欠陥 |

## ドメイン 1: ストレージ・ページ管理・WAL/リカバリ・チェックポイント・Spill/メモリ予算 (`STOR-*`)

### [STOR-001] OutOfLineStore::ReadRange が GenerationPin 未取得でディスク読み込みを行い GC によるセグメント削除と競合
- **深刻度**: High
- **カテゴリ**: 競合状態 (Race Condition) / Use-After-Unlink
- **対象ファイル**: `page/out_of_line_store.cpp:285-372`, `page/out_of_line_store.cpp:740-919`
- **技術的詳細**:
  - `OutOfLineStore::ReadRange()`（285–372行目）は `dir_mu_` ロック下で対象チャンクの `ChunkLoc` 配列をローカルコピーした後、`dir_mu_` を解放して `ReadChunkFromDisk()` を呼び出している。
  - しかし `ReadRange()` は `OutOfLineGenerationPin`（`AcquireGenerationPin()`）を取得しておらず、`dir_mu_` 解放後から `OpenBlobReadOnly()` までのウィンドウにおいて、並行実行される `CompactForGc()`（740–900行目）および `UnlinkReclaimableSegments()`（902–919行目）が旧セグメントファイル `.blob.<segment_id>` を `unlink()` できる。
  - 実際にファイル削除が先行すると、`OpenBlobReadOnly()` が失敗して `StatusCode::kCorrupt: missing blob segment file` が返り、正当なスナップショット読み取りクエリが破損エラーとして失敗する。
- **再現条件**: 大容量 BYTES/VARCHAR 値を含むテーブルへの並行読み取りと、チェックポイント後の Out-of-Line GC コンパクションが同時実行されたタイミング。
- **修正案**: `ReadRange()` 内で `dir_mu_` を解放する前（あるいは関数の冒頭）に `AcquireGenerationPin()` を取得し、全ディスクチャンクの読み込みが完了するまでピンを保持する。

### [STOR-002] Out-of-Line Blob セグメント新規作成時に親ディレクトリの fsync が欠落（電源断でデータ消失・起動不能）
- **深刻度**: High
- **カテゴリ**: クラッシュ耐久性 / データ破損 (Durability / Crash Consistency)
- **対象ファイル**: `page/out_of_line_store.cpp:594-602`, `page/out_of_line_store.cpp:870-877`
- **技術的詳細**:
  - `PackCommittedToSegments()`（594–602行目）および `CompactForGc()`（870–877行目）では、新規作成した `.blob.<segment_id>` ファイルに対して `DataSync()` を呼び出しているが、親ディレクトリに対する `platform::SyncDirectory()`（ディレクトリエントリの fsync）を行っていない。
  - その後、チェックポイントメタデータ（v5）がこれらの新規セグメントを参照するディレクトリを永続化する。
  - POSIX ファイルシステム（ext4 / XFS / APFS 等）では新規ファイルのエントリは親ディレクトリを fsync するまで永続化保証されないため、クラッシュ・電源断時にチェックポイント側だけ永続化されて `.blob.<segment_id>` エントリが消失し、再起動時に `kCorrupt: missing referenced blob segment` でデータベースが起動不能になる。
- **再現条件**: チェックポイントまたは Out-of-Line GC による新規セグメント作成直後に OS クラッシュ・電源断が発生した場合。
- **修正案**: 新規 `.blob.<segment_id>` ファイルを `DataSync()` した後、チェックポイントにディレクトリを公開する前に親ディレクトリへ `platform::SyncDirectory()` を実行する。

### [STOR-003] OutOfLineStore::LoadDirectory の境界チェックにおける uint64_t 整数オーバーフロー
- **深刻度**: High
- **カテゴリ**: 整数オーバーフロー / 破損検出バイパス (Integer Overflow)
- **対象ファイル**: `page/out_of_line_store.cpp:678-680`
- **技術的詳細**:
  - `LoadDirectory()` の678–680行目において、各チャンクのディスク配置検証が `loc.offset + loc.frame_length > sit->second.committed_end` で実装されている。
  - `loc.offset` が `UINT64_MAX` 近傍の破損値・細工値である場合、`loc.offset + loc.frame_length` が 64bit 符号なしラップアラウンドを起こして小さな値となり、`committed_end` チェックをすり抜ける。
- **再現条件**: 破損したチェックポイント v5 の Out-of-Line ディレクトリペイロードを読み込んだ場合。
- **修正案**: `loc.offset > sit->second.committed_end || loc.frame_length > sit->second.committed_end - loc.offset` のように減算ベースでオーバーフロー安全な境界検証を行う。

### [STOR-004] OutOfLineStore::LoadDirectory が未検証のディスク値で vector::reserve() を呼び出し OOM クラッシュ可能
- **深刻度**: High
- **カテゴリ**: メモリ安全性 / DoS (Unbounded Allocation)
- **対象ファイル**: `page/out_of_line_store.cpp:614`, `page/out_of_line_store.cpp:641`, `page/out_of_line_store.cpp:659`
- **技術的詳細**:
  - `LoadDirectory()` は入力バッファ `data.size()` の残容量と照合する前に、ディスクから読み出した未検証の `uint32_t` 件数で `loaded_segs.reserve(seg_count)`（614行目）、`loaded_vals.reserve(val_count)`（641行目）、`e.chunks.reserve(e.chunk_count)`（659行目）を直接実行している。
  - 破損した数バイトのペイロードに巨大なカウント値が含まれているだけで数 GiB のメモリ確保を試み、`std::bad_alloc` によりプロセスがクラッシュする。
- **再現条件**: チェックポイントの Out-of-Line ディレクトリ部におけるビット反転や破損入力。
- **修正案**: 各 `reserve()` 前に「1要素あたりの最小シリアライズサイズ × 件数 <= 残りバッファ長」を検証し、超過時は `StatusCode::kCorrupt` を返す。

### [STOR-005] OutOfLineStore::ReadRange インメモリ分岐の符号なしアンダーフローおよび StagePendingValue/AppendFrameToSegment のサイズ切り詰め
- **深刻度**: Medium
- **カテゴリ**: 整数アンダーフロー・切り詰め (Arithmetic / Bounds Bug)
- **対象ファイル**: `page/out_of_line_store.cpp:138`, `page/out_of_line_store.cpp:326-328`, `page/out_of_line_store.cpp:502`
- **技術的詳細**:
  - `ReadRange()` のインメモリチャンク読み取り分岐（326–328行目）では、`mc.data.size() - in_chunk` を `in_chunk > mc.data.size()` のチェックなしに計算している（ディスク分岐の365行目には `if (in_chunk > chunk_buf.size())` チェックがあるがインメモリ分岐に欠落）。チャンク長不整合時に巨大な `size_t` へアンダーフローし、`std::memcpy` の境界外読み取りを引き起こす。
  - また `StagePendingValue()`（138行目）の `(payload.size() + chunk_size - 1) / chunk_size` は `payload.size()` が極端に大きい場合にオーバーフローしうるほか、`AppendFrameToSegment()`（502行目）は `payload.size()` を暗黙的に `uint32_t` へ切り詰めている。
- **修正案**: インメモリ分岐にも `if (in_chunk > mc.data.size()) return StatusError(StatusCode::kCorrupt, ...)` を追加し、チャンク数計算は `payload.size() == 0 ? 0 : 1 + (payload.size() - 1) / chunk_size`、フレーム長は `UINT32_MAX` 上限チェックを行う。

### [STOR-006] OutOfLineStore::CompactForGc のガベージ率計算における符号なしアンダーフローと浮動小数点精度劣化
- **深刻度**: Medium
- **カテゴリ**: 算術バグ (Unsigned Underflow)
- **対象ファイル**: `page/out_of_line_store.cpp:802-809`
- **技術的詳細**:
  - `CompactForGc()` のソート比較関数（802–809行目）で `b.stored_bytes - b.live_bytes` を計算しているが、`live_bytes > stored_bytes` となる不整合発生時に符号なしアンダーフローを起こし巨大な値になる。また `double` への変換により `2^53` を超えるバイト数で比較精度が失われ、厳密弱順序（strict weak ordering）の破綻リスクがある。
- **修正案**: `stored_bytes > live_bytes ? stored_bytes - live_bytes : 0` で飽和減算し、`__uint128_t` による交差乗算で厳密な整数比較を行う。

### [STOR-007] WAL Logger::TruncateTo / LowestRetainedLSN でセグメント番号 UINT64_MAX により無限ループ
- **深刻度**: Medium
- **カテゴリ**: 無限ループ / 境界値バグ (Integer Wraparound)
- **対象ファイル**: `recovery/logger.cpp:326`, `recovery/logger.cpp:810`, `recovery/logger.cpp:996`
- **技術的詳細**:
  - `ParseSegmentSuffix()`（326行目）は `UINT64_MAX` (`18446744073709551615`) を有効なセグメント番号として受理する。
  - 一方、`TruncateTo()`（810行目）の `for (uint64_t index = tail_index + 1; index <= highest; ++index)` および `LowestRetainedLSN()`（996行目）の `for (uint64_t index = start; index <= highest_segment; ++index)` は、上限が `UINT64_MAX` のときループ末尾の `++index` が `0` にラップアラウンドし無限ループとなる。
- **再現条件**: WAL ディレクトリに `*.log.18446744073709551615` のようなセグメントファイルが存在する状態で起動・トランケートを実行した場合。
- **修正案**: `ParseSegmentSuffix()` で `UINT64_MAX` を拒否するか、ループ終了条件を `if (index == highest) break;` に変更する。

### [STOR-008] page_lsm_store.cpp の v2 LSN デルタ符号化・復号における符号付き整数オーバーフロー (UB)
- **深刻度**: Medium
- **カテゴリ**: 未定義動作 (Signed Integer Overflow UB)
- **対象ファイル**: `page/page_lsm_store.cpp:212-215`, `page/page_lsm_store.cpp:355`
- **技術的詳細**:
  - `LsmRunStreamWriter::Add()`（212–215行目）は `uint64_t committed_lsn` を `int64_t` にキャストした上で `lsn - block_last_lsn_` を計算しており、差分が `INT64_MAX` を超える場合に C++ の符号付きオーバーフロー未定義動作（UB）となる。
  - 同様に `LoadAndDecodeLsmBlock()`（355行目）は破損した varint から復号した値を `lsn += UnZigZag(packed >> 1U)` で符号付き加算しており、`lsn < 0` チェック前に UB を引き起こす。
- **修正案**: デルタ加算・減算は `uint64_t` 上でラップアラウンド安全なオーバーフロー検出（または `__builtin_add_overflow` / `__builtin_sub_overflow`）を用いて計算し、範囲外時は `StatusCode::kCorrupt` を返す。

### [STOR-009] WriteFuzzyCheckpoint の checkpoint_disk_fixups が全ページバッチを RAM に蓄積し ADR-0009 契約に違反
- **深刻度**: Medium
- **カテゴリ**: メモリ上限違反 / スケーラビリティ (Unbounded Memory / ADR Violation)
- **対象ファイル**: `page/page_manager.cpp:5611`, `page/page_manager.cpp:6068`, `page/page_manager.cpp:6454`
- **技術的詳細**:
  - `WriteFuzzyCheckpoint()` は本来 ADR-0009 に従い定数メモリでストリーミングチェックポイントを行う設計だが、`checkpoint_disk_fixups` ベクタがチェックポイント期間中の全ページバッチにわたって解放されず RAM に蓄積し続ける（`TODO.md` の `#38637` としても既知）。
  - 大規模データベースでチェックポイントを実行すると、メモリ予算を圧迫し OOM や高レイテンシを招く。
- **修正案**: ページバッチ単位でディスク反映・確定を行うか、固定サイズバッファ超過時に一時ファイルへスピルするストリーミング方式に変更する。

### [STOR-010] 一時ディレクトリ指定の環境変数名が ProcessMemoryBudget と SpillStore で不一致
- **深刻度**: Medium
- **カテゴリ**: 設定不整合 / 運用バグ (Configuration Mismatch)
- **対象ファイル**: `common/memory_budget.cpp:825`, `common/spill/spill_store.cpp:82`
- **技術的詳細**:
  - `ProcessMemoryBudget::ResolveTempDirectory()`（`common/memory_budget.cpp:825`）は環境変数 `TINYLAMB_TEMP` を参照する一方、`SpillStore` の `ResolveTempDir()`（`common/spill/spill_store.cpp:82`）は `TINYLAMB_TEMP_DIR` を参照している。
  - 運用者が片方の環境変数のみを設定した場合、SpillStore またはメモリ予算側の一時ファイル配置先が期待通りに切り替わらない（ディスク容量の小さい `/tmp` に溢れて `kNoSpace` になる恐れがある）。
- **修正案**: 参照する環境変数名を `TINYLAMB_TEMP_DIR`（または共通ヘルパ `ProcessMemoryBudget::ResolveTempDirectory()`）に統一し、互換性が必要であればフォールバック順序を明文化する。

### [STOR-011] SpillSegmentWriter / SpillSegmentReader の lifetime token チェックにおける TOCTOU 競合
- **深刻度**: Medium
- **カテゴリ**: 競合状態 (TOCTOU / Lifetime Race)
- **対象ファイル**: `common/spill/spill_store.cpp:537-560`, `common/spill/spill_store.cpp:635-735`
- **技術的詳細**:
  - `SpillStore` は `alive_anchor_`（`std::weak_ptr<AliveAnchor>`）を用いて `~SpillStore()` との並行破棄を検知する設計になっている。
  - しかし `SpillSegmentWriter::EnsureOpen/Write/Flush` および `SpillSegmentReader::Open/Refill/ReadExact` は `store_alive_.expired()` を確認した直後にロックを保持しないまま生ポインタ `store_` を逆参照して `store_->Append()` / `store_->Read()` を呼び出している。
  - `expired()` 判定直後に別スレッドで `~SpillStore()` が実行されると Use-After-Free となる（`DropSegmentIfAlive()` のように `alive_anchor_->mu` で保護されていない）。
- **修正案**: `alive_anchor_` を `lock()` して `anchor->mu` で生存確認するか、`SpillStore` 自体を `std::shared_ptr` 管理（または呼び出し側の生存期間保証を明文化して誤解を招く `expired()` チェックを整理）する。

### [STOR-012] OutOfLineStore::SealRecoveryValue の TOCTOU 二重ロック
- **深刻度**: Low
- **カテゴリ**: 競合状態 / ロック設計 (TOCTOU)
- **対象ファイル**: `page/out_of_line_store.cpp:416-450`
- **技術的詳細**:
  - `SealRecoveryValue()` は一度 `dir_mu_` を取得して `committed_disk_` / `committed_mem_` の重複確認を行った後にロックを解放し、再度 `dir_mu_` を取得して `recovery_staging_` の参照と `committed_mem_` への挿入を行っている。現在はシングルスレッドのリカバリパスからのみ呼ばれるため顕在化していないが、再入・並列リカバリ導入時に競合する。
- **修正案**: 確認から挿入までを単一の `dir_mu_` クリティカルセクション内で完結させる。

### [STOR-013] ParallelPool::Submit が終了フラグ stopping_ を確認せず静的破棄競合時に永久ハング
- **深刻度**: Low
- **カテゴリ**: 競合状態 / デッドロック (Shutdown Hang)
- **対象ファイル**: `common/parallel_work.cpp:101-125`, `common/parallel_work.cpp:178-193`
- **技術的詳細**:
  - `ParallelPool::Submit()` はキュー投入時に `stopping_` フラグを検査していない。プロセス終了時の静的オブジェクト破棄順序により `ParallelPool` のワーカースレッド群が終了した後に `Submit()` が呼ばれると、`batches_` に投入されたタスクが二度と消費されず `batch.done.wait()` で永久にハングする。
- **修正案**: `Submit()` 内でロック取得後に `if (stopping_)` を確認し、停止中であれば呼び出し元スレッドでフォールバック実行するか即座に返却する。

### [STOR-014] WAL フォーマット文書およびチェックポイント定数コメントのバージョン不整合
- **深刻度**: Low
- **カテゴリ**: ドキュメント不整合 (Doc-Code Mismatch)
- **対象ファイル**: `docs/wal_format.md:40,50,60-74`, `page/page_manager.cpp:69-73`
- **技術的詳細**:
  - `LogRecord::kCurrentVersion` は `9` であり、Out-of-Line Blob 用の `kValueChunk` / `kValueSeal` レコードが実装されているが、`docs/wal_format.md` のヘッダ表・エンディアン記述は `version 8` のままであり、レコードペイロード表に `kValueChunk` / `kValueSeal` が記載されていない。
  - また `page/page_manager.cpp:69` のコメントには `kFuzzyCheckpointVersion (currently 4)` と記載されているが、直下の73行目の実際の定数値は `5` である。
- **修正案**: `docs/wal_format.md` を WAL v9 仕様（`kValueChunk` / `kValueSeal` 含む）に更新し、`page/page_manager.cpp:69` のコメントを `5` に修正する。

## ドメイン 2: トランザクション・MVCC・ロック・カタログ・インデックス (`TXN-*`)

### [TXN-001] Database::CollectOutOfLineGarbage が TLCS スタブページ・MVCC バージョンチェーン・並行コミットをマーク対象から漏らし、生存 Blob を誤削除（データ消失）
- **深刻度**: Critical
- **カテゴリ**: データ消失 / 競合状態 / GC バグ (Data Loss / Race Condition)
- **対象ファイル**: `database/database.cpp:2941-3012`
- **技術的詳細**:
  - `Database::CollectOutOfLineGarbage()` のマークフェーズ（2951–2993行目）は、カタログ上の全テーブルのページを走査して `live_ids` を収集した後、ロックなしで `CompactForGc(live_ids, ...)`（2998行目）および `UnlinkReclaimableSegments()`（3009行目）を実行している。ここには 3 つの致命的な欠陥がある:
    1. **TLCS コンパクション済みスタブページのスキップ**: 2972行目で `if (!rp.IsColumnarStub())` と判定しているため、TLCS ファイルへコンパクション済みのページに格納された行が参照する `OutOfLineValueId` が一切マークされない。GC 実行により生存 Blob が削除され、後続読み取りが永久に破損する。
    2. **MVCC バージョンチェーンの未走査**: 2973行目は各ページの最新コミット済みイメージ `rp.CommittedPacked()` のみを走査し、`TransactionManager` 上に保持されている過去スナップショット向けの MVCC バージョンチェーンをマークしていない。進行中のスナップショットトランザクションが参照する旧行の Out-of-Line 値が削除され、`kCorrupt` エラーとなる。
    3. **マークフェーズと CompactForGc 間の並行コミット競合**: マークフェーズは通常の読み取り専用スナップショット（`BeginReadOnlyContext()`）で実行されるため、スキャン完了後から `CompactForGc()` が `dir_mu_` を取得するまでの間に別トランザクションがコミットした新規 `OutOfLineValueId` は `live_ids` に含まれず、コミット直後の最新データが即座にガベージとして破棄される。
- **再現条件**: (a) Out-of-Line 値を含むテーブルを TLCS コンパクションした後に `CollectOutOfLineGarbage()` を実行する、(b) 長時間トランザクション実行中に更新/削除された Out-of-Line 行に対して GC を走らせる、(c) `CollectOutOfLineGarbage()` と並行して Out-of-Line 値を INSERT コミットする。
- **修正案**: (1) TLCS スタブページまたは紐づく `TlcsFile` からも Out-of-Line 参照をマークする、(2) `TransactionManager` のアクティブな MVCC バージョンチェーン（および未コミット書き込みセット）の参照をマークする、(3) GC 開始時点の世代/エポックまたはコミット LSN を記録し、それ以降にコミットされた新規 `OutOfLineValueId` は常に生存扱い（保護）とする。

### [TXN-002] TransactionManager::GarbageCollectVersions の oldest_snapshot 算出と durable_lsn 読み取り間の競合による MVCC スナップショット破壊
- **深刻度**: Critical
- **カテゴリ**: 競合状態 / MVCC 分離レベル違反 (Snapshot Isolation Violation)
- **対象ファイル**: `transaction/transaction_manager.cpp:4463-4503`
- **技術的詳細**:
  - `GarbageCollectVersions()` は 4469–4476行目で `transaction_table_lock` を取得して `active_snapshots_` の最小値を `oldest_snapshot` に求め、ロック解放後の 4477–4479行目で `durable_lsn = logger_->DurableLSN()` を取得し、4483行目以降で各 `VersionShard` を掃除している。
  - アクティブなトランザクションが一時的に 0 件だった場合、`oldest_snapshot` は `std::nullopt` となる。この直後（4476行目〜4479行目の間、あるいは `logger_ == nullptr` のインメモリ構成では 4476行目〜4483行目の間）に:
    1. トランザクション A が `Begin()` し、`snapshot_ts = T` を取得。
    2. トランザクション B が行 R を更新して `commit_ts = T + 1` でコミットし、WAL がフラッシュされる。
    3. GC スレッドが `oldest_snapshot == std::nullopt` のまま 4495–4502行目に到達し、`!oldest_snapshot` が真となって行 R のバージョンチェーン全体（A が必要とする `<= T` の旧版）を削除してしまう。
  - 結果として、進行中のトランザクション A が未来のコミット（`T + 1`）を観測する Non-Repeatable Read / Snapshot Isolation 違反が発生する。
- **再現条件**: アイドル状態から新規読み取りトランザクションと更新トランザクションが連続開始された瞬間にバックグラウンド MVCC GC パスが重なった場合（特に `logger_ == nullptr` または高速 WAL 環境で発生しやすい）。
- **修正案**: `active_snapshots_` が空の場合に `std::nullopt` とするのではなく、`transaction_table_lock` を保持したまま（または直前に）現在の `commit_timestamp_` を取得して `oldest_snapshot = current_commit_ts` を上限値として設定する。これによりロック解放後に開始されたトランザクションより新しいコミット（`begin_ts > current_commit_ts`）が誤って GC されることを防げる。

### [TXN-003] Database::MaybeAttachBackingTlcs が TLCS オープン失敗・不整合時にエラーを返さずサイレントに未接続のまま探索済みに登録（#38769）
- **深刻度**: High
- **カテゴリ**: エラー握り潰し / サイレント障害 (Silent Failure)
- **対象ファイル**: `database/database.cpp:3089-3215`
- **技術的詳細**:
  - `Database::MaybeAttachBackingTlcs()`（戻り値 `void`）は、テーブルに `IsColumnarStub()` ページが存在するにもかかわらず `TlcsFile::Open()` がフォーマットバージョン不一致や破損で失敗した場合（3162–3166行目）、`LOG(WARN)` を出力するだけでエラーを呼び出し元に返さず終了する。
  - さらにファイルが存在しない場合やバックアップも含め `stub_pages_match` が成立しなかった場合でも 3214行目で `tlcs_probed_pids_.insert(first_pid)` を実行してしまうため、以後二度と再アタッチが試みられず、スタブページ上の行読み取りが後続クエリで予期せぬ失敗を引き起こす（`TODO.md` `#38769` と一致）。
- **修正案**: `MaybeAttachBackingTlcs()` の戻り値を `Status` に変更し、スタブページが存在するのに有効な TLCS ファイルをアタッチできなかった場合は `StatusCode::kCorrupt` または `kIncompatibleVersion` を即座に返して呼び出し元（`GetTable` / 起動時リカバリ）でフェイルファストさせる。

### [TXN-004] 一時テーブルレジストリが thread_local 管理であり、ワーカースレッド切替や並列実行時に一時テーブルが不可視・リークする
- **深刻度**: High
- **カテゴリ**: 並行性 / セッション状態管理バグ (Thread-Local State Leak / Visibility Bug)
- **対象ファイル**: `database/transaction_context.cpp:35-156`, `database/transaction_context.cpp:173-204`
- **技術的詳細**:
  - `AllTempTableRegistries()`（42–45行目）および `tl_temp_table_session_scope`（37行目）は `thread_local` 変数として保持されており、`TransactionContext::TableExists()` / `GetTable()` / `GetStats()` が `ResolveCatalogName()` を通じて暗黙的に呼び出しスレッドの `thread_local` を参照している。
  - `TransactionContext::ScopedRuntimeOverride`（158–171行目）は `tl_runtime_ptr` のみを引き継いでおり、一時テーブルスコープやレジストリをワーカースレッドに伝播しない。
  - そのため、スレッドプール上でセッションが別スレッドにマイグレーションされた場合や、並列クエリ実行ワーカースレッドが `TransactionContext::GetTable()` を呼んだ場合、セッションの一時テーブルが解決できず `kNotExists` になるか、別の同名永続テーブルを誤って参照する。またスレッド終了前に明示解放されないとメモリリークも残る。
- **修正案**: 一時テーブルレジストリを `thread_local` ではなく `Session` または `TransactionContext` が共有所有するインスタンス（`std::shared_ptr` 等）として明示的に渡す設計に改める。

### [TXN-005] Database::DropTable がコミット前に PageManager のテーブル末尾情報および tlcs_probed_pids_ を破壊（ロールバック時に不整合）
- **深刻度**: Medium
- **カテゴリ**: トランザクション原子性 / ロールバック不整合 (Atomicity Bug)
- **対象ファイル**: `database/database.cpp:1769-1779`
- **技術的詳細**:
  - `Database::DropTable()` はトランザクションのコミット確定前（さらには `catalog_.Delete()` 実行前）に `storage_->pm_->ForgetTableTail(current.first_pid_)`（1769行目）および `tlcs_probed_pids_.erase(current.first_pid_)`（1774行目）を直接実行している。
  - `catalog_.Delete()` が失敗した場合や、複数文トランザクション内で `DROP TABLE` の後に `ROLLBACK` された場合、カタログとページは巻き戻されても `PageManager` 側の末尾キャッシュが消失したままになり、後続の INSERT やチェックポイントで不整合または不要な再走査を招く。
- **修正案**: `ForgetTableTail()` と `tlcs_probed_pids_.erase()` の実行を `TableDropFinishHook`（コミット確定時のみ発火するフック）に移動する。

### [TXN-006] LsmIndexIterator::Value() のデフォルト（非キャッシュ）パスが毎回 LsmRead を再発行し、消失キーに IndexScan 専用の8バイトゼロ番兵を返す
- **深刻度**: Medium
- **カテゴリ**: 設計結合・パフォーマンス・正確性リスク (Layer Violation / Performance)
- **対象ファイル**: `index/lsm_index.cpp:139-167`
- **技術的詳細**:
  - `LsmIndexIterator` は昇順スキャン時に `stable_leaf_cache_ = false` で初期化される。呼び出し元が明示的に `EnableStableLeafCache()` を呼ばない場合（例: `Database::DropTable` や `Database::RenameTable` の `catalog_.Begin(ctx.txn_)`）、`Value()` を呼ぶたびに既にカーソルがスナップショット解決済みの `e->second` を無視して `PageManager::LsmRead()` を再実行する。
  - さらに再読み取りで `Status::kNotExists` が返った場合、158行目で `std::string(sizeof(uint64_t), '\0')`（`IndexScanIterator` が「空の値リスト」と解釈する独自プロトコル）を返却する。カタログ等の一般呼び出し元がこの値を受け取ると、`Deserialize(iter.Value(), &other)` が `kCorrupt` として誤検知する。
- **修正案**: `LsmIndexIterator` はスナップショットカーソルが返した `e->second` を既定で返し、resolve-head 用のライブ再読み取りモードは明示的フラグ（かつ `kNotExists` は番兵バイト列ではなく `StatusOr` または明示的なスキップ処理）として分離する。

## ドメイン 3: テーブルエンジン・フルスキャン・TLCS・全文検索インデックス (`TBL-*`)

### [TBL-001] TlcsFile::Open が ValueType::kStruct を未対応型として kCorrupt で拒否
- **深刻度**: High
- **カテゴリ**: 型対応漏れ / ストレージ互換性 (Type Coverage Bug)
- **対象ファイル**: `table/tlcs_file.cpp:8028`, `table/tlcs_file.cpp:8066`
- **技術的詳細**:
  - `TlcsFile::Open()` のカラム型検証（8028行目）および辞書ヘッダ検証（8066行目）が `if (vt > static_cast<uint8_t>(ValueType::kBytes) || ...)` とハードコードされている。
  - 新設された `ValueType::kStruct` は列挙値として `kBytes` より大きいため、`STRUCT` カラムを含むテーブルを TLCS へコンパクション・再オープンしようとすると `StatusCode::kCorrupt: tlcs invalid column type byte` で失敗する。
- **修正案**: 上限チェックを `ValueType::kStruct`（または `kMaxValueType` 定数）へ更新し、TLCS エンコーダ/デコーダ側での `kStruct` 対応（または `STRUCT` カラムを含むテーブルの TLCS コンパクション対象外ガード）を整合させる。

### [TBL-002] FullScanIterator が PageRef ページラッチ保持中に Out-of-Line Blob のディスク I/O を実行（ロック順序違反）
- **深刻度**: High
- **カテゴリ**: ロック順序違反 / 並行性劣化 (Lock Order Violation)
- **対象ファイル**: `table/full_scan_iterator.cpp:963-976`, `table/full_scan_iterator.cpp:1336-1340`
- **技術的詳細**:
  - `docs/lock_order.md`（ルール 2・4a・"No page/tree lock while blocking on disk I/O"）および `table/table.cpp:1686` のコメントで明示されている通り、ページラッチを保持したまま `OutOfLineStore` からのディスクチャンク読み込み（`dir_mu_` 取得＋ファイル `pread`）を行ってはならない。
  - しかし `FullScanIterator::DeserializeCurrent()`（963–976行目）および `NextTypedBatch()`（1336–1340行目）は、`page_`（`PageRef` の共有ラッチ）を保持したまま `TryDeserialize*WithResolver(..., &resolver)` を呼び出している。
  - これにより、大容量 Blob のディスク読み込み遅延の間ページラッチが解放されず、同一ページへの書き込み・チェックポイント・Eviction を長時間ブロックするほか、将来的なロック順序逆転（ABBA デッドロック）リスクを生む。
- **修正案**: `Row::HasOutOfLineRefs(row)` が真の場合は、対象行イメージをローカルバッファへコピーして `PageRef` ラッチを解放（またはバッチ末尾でまとめて解決）してから `TxnOutOfLineResolver` を実行する。

### [TBL-003] Table::Update で SearchIndex 更新失敗時にヒープ・B-tree 更新が補償されず不整合が残存
- **深刻度**: High
- **カテゴリ**: 原子性違反 / インデックス不整合 (Partial Write / Index Divergence)
- **対象ファイル**: `table/table.cpp:985-999`
- **技術的詳細**:
  - `Table::Update()` は先に `UpdateWithoutSearch()`（987行目）でヒープ行と通常インデックスを更新し、その後 991–999行目で各 `search_indexes_` に対して `IndexInsert()` を実行している。
  - `IndexInsert()` が失敗した場合、`LogCompensationFailure()` でログを出してエラーを返すだけで、先行したヒープおよび B-tree 更新を補償（またはトランザクションを強制アボート・wounded 状態に設定）していない。
  - 明示的トランザクション内でアプリケーションが文エラーを捕捉して続行・コミットした場合、ヒープ行は更新されているのに全文検索インデックスに新テキストのポスティングが存在しない永続的不整合が発生する。
- **修正案**: `IndexInsert()` 失敗時にトランザクションを強制アボート対象（wounded / must-abort）にマークするか、セーブポイント相当の補償ロールバックを実行する。

### [TBL-004] SearchIndex が UPDATE / DELETE 時に旧ポスティングを一切削除せず肥大化し、全文検索がフルスキャンへ劣化
- **深刻度**: Medium
- **カテゴリ**: ストレージ肥大化 / 性能劣化 (Unbounded Index Bloat)
- **対象ファイル**: `table/table.cpp:975-978`, `table/search_index.cpp:150-255`
- **技術的詳細**:
  - `Table::Update()` および `Table::Delete()` は、過去スナップショットとの整合性を理由に `search_indexes_` の旧バイグラムポスティングを一切削除せず、GC やコンパクションによる回収機構も実装されていない。
  - 更新・削除が繰り返されるテーブルでは死んだポスティングが LSM ツリー内に無限に蓄積し、`CollectSearchCandidates()`（`table/search_index.cpp:200-255`）の `posting_budget` を枯渇させて `over_budget = true` となり、インデックス検索が機能せず毎回フルテーブルスキャンにフォールバックする。
- **修正案**: `oldest_snapshot` より古い削除済み・旧版 `RowPosition` のポスティングを LSM コンパクション時またはバックグラウンド GC で回収する仕組みを導入する。

### [TBL-005] FullScanIterator の TypedBatch デコードで Out-of-Line 文字列連結長が uint32_t へ無検査切り詰め
- **深刻度**: Medium
- **カテゴリ**: 整数切り詰め / バッファ破壊リスク (Integer Truncation)
- **対象ファイル**: `table/full_scan_iterator.cpp:1353`
- **技術的詳細**:
  - `FullScanIterator` の Out-of-Line 行デコード分岐（1353行目）において、`batch->varchar_ends[varchar_slot][index] = static_cast<uint32_t>(batch->varchar_bytes[varchar_slot].size());` と無検査で `uint32_t` へキャストしている。
  - Out-of-Line 値が格納されたバッチで累計バイト数が `UINT32_MAX`（4 GiB）を超えた場合、オフセットがラップアラウンドして後続の文字列スライス計算が破壊される（または範囲外読み取りとなる）。
- **修正案**: バッチ追加前に `varchar_bytes[slot].size() + len > UINT32_MAX` を検査し、超過する場合はバッチを早めにフラッシュして分割返却する。

## ドメイン 4: 型システム・値表現・式評価・JSON/シリアライズ (`TYPE-*`)

### [TYPE-001] Column シリアライズ形式の変更でフォーマットバージョンが未更新（既存カタログとの非互換・#38518）
- **深刻度**: High
- **カテゴリ**: ディスクフォーマット互換性破壊 (On-Disk Compatibility Break)
- **対象ファイル**: `type/column.cpp:289-320`
- **技術的詳細**:
  - `Column::operator<<` / `operator>>`（289–320行目）に `NOT NULL` および `DEFAULT` 用の `attr_flags` と任意 `default_value_` が追加されたが、Schema / Table / Catalog のフォーマットバージョン番号がインクリメントされていない（`TODO.md` `#38518`）。
  - 旧バージョンで作成された既存データベースのカタログエントリを読み込むと、後続フィールドのバイト列が `attr_flags` や `default_value_` として誤解釈され、`e.Fail()`（`kCorrupt`）またはサイレントなメタデータ破損が発生する。
- **修正案**: Schema/Table カタログのバージョン番号を上げ、旧バージョンでは `attr_flags` を読まずデフォルト値（nullable / default なし）として復号するマイグレーション分岐を追加する。

### [TYPE-002] Column::operator>> および DecodeLegacyColumn が ValueType::kStruct を不正型として拒否
- **深刻度**: High
- **カテゴリ**: 型対応漏れ / カタログ破損エラー (Type Coverage Bug)
- **対象ファイル**: `type/column.cpp:332`, `type/column.cpp:456`
- **技術的詳細**:
  - `Column::operator>>`（332行目）が `bool valid = raw_type <= static_cast<uint8_t>(ValueType::kBytes);`、`DecodeLegacyColumn`（456行目）が `raw_type > static_cast<uint8_t>(ValueType::kBytes)` で型範囲を検証している。
  - 新設された `ValueType::kStruct`（値 `7`）は `ValueType::kBytes`（値 `6`）より大きいため、`STRUCT` カラムを含むテーブル定義を永続化・再読み込みすると必ず `e.Fail()`（`StatusCode::kCorrupt`）となる。
- **修正案**: 範囲チェックの上限を `static_cast<uint8_t>(ValueType::kStruct)` に拡張し、`kStruct` カラム固有の検証ルール（`integer_bits == 64`、unsigned/interval/numeric_kind 不可など）を明示する。

### [TYPE-003] Value::TryDecodeMemcomparableFormat の無制限 reserve によるメモリ予算バイパス・大量確保リスク
- **深刻度**: Medium
- **カテゴリ**: メモリ安全性 / DoS (Unbudgeted Allocation)
- **対象ファイル**: `type/value.cpp:2067-2075`, `type/value.cpp:2131-2139`
- **技術的詳細**:
  - `TryDecodeMemcomparableFormat()` の `kMemcomparableArray`（2067–2075行目）および `kMemcomparableStruct`（2131–2139行目）は、`count <= 1U << 20` かつ `count <= end - p` を確認した上で `elements.reserve(count)` / `fields.reserve(count)` を即座に実行している。
  - `row_block_codec.cpp:25` の `kUpfrontReserveCap = 4096` や `value.cpp:1010, 1068` の `std::min<uint32_t>(count, 1024)` と異なり、1 MiB の破損キー入力で `1,048,576 * sizeof(std::pair<std::string, Value>)`（約 64 MiB 以上）をネスト深度分だけ `ProcessMemoryBudget` を経由せず一括確保できる。
- **修正案**: `elements.reserve(std::min<uint32_t>(count, 1024))` および `fields.reserve(std::min<uint32_t>(count, 1024))` に上限を設ける。

### [TYPE-004] 二項比較で STRUCT と JSON 風 STRING を暗黙変換して比較してしまう（SQL/GoogleSQL 標準違反）
- **深刻度**: Medium
- **カテゴリ**: SQL 標準準拠違反 / 型安全性 (Type Safety / SQL Compliance)
- **対象ファイル**: `expression/binary_expression.cpp:528-537`, `expression/binary_expression.cpp:1307-1315`
- **技術的詳細**:
  - `TryEvaluateBinary()` の `IS [NOT] DISTINCT FROM`（528–537行目）および等価比較（1307–1315行目）において、片方が `ValueType::kStruct`、もう片方が `IsStructJson()` を満たす `ValueType::kVarChar` の場合、型不一致エラーにせず `STRUCT` を `AsString()` で文字列化して比較している。
  - GoogleSQL および SQL 標準では `STRUCT` と `STRING` の比較は型エラーであり、暗黙の文字列変換は許可されない。
- **修正案**: `kStruct` と `kVarChar` の比較は暗黙変換を廃止し、型不一致エラーを返す（旧文字列ベース STRUCT の互換レイヤーが残っている場合は完全移行後に撤去する）。

### [TYPE-005] 通常の STRING 同士の比較で JSON 風テキストを STRUCT として値抽出比較してしまう（SQL 標準違反）
- **深刻度**: High
- **カテゴリ**: SQL 標準準拠違反 / 誤結果 (Wrong Result / SQL Compliance)
- **対象ファイル**: `expression/binary_expression.cpp:538-566`
- **技術的詳細**:
  - `TryEvaluateBinary()`（538–566行目）で、両辺が通常の `ValueType::kVarChar` であっても `IsStructJson()` が真であれば `ExtractStructValues()` で JSON 値配列のみを取り出して位置比較を行っている。
  - このため、たとえば `'{"a": 1}' IS NOT DISTINCT FROM '{"b": 1}'` のような明らかに異なる `STRING` リテラル同士の比較が、キー名 `'a'` と `'b'` を無視して `TRUE` と誤判定される。
- **修正案**: `ValueType::kStruct` が独立型として導入された以上、通常の `kVarChar` 同士の比較から `IsStructJson()` 特別分岐を撤去し、純粋な文字列比較（照合順序に従う）を行う。

### [TYPE-006] JIT / PAX-JIT 評価器が kBytes・kStruct・kArray に一切未対応
- **深刻度**: Low
- **カテゴリ**: 機能ギャップ / 性能フォールバック (Feature Gap)
- **対象ファイル**: `expression/jit.cpp`, `expression/pax_jit.cpp`
- **技術的詳細**:
  - `expression/bytecode.cpp` は `kBytes` / `kStruct` / `kArray` に対応しているのに対し、`expression/jit.cpp` および `expression/pax_jit.cpp` にはこれら 3 型への対応コードが一切存在しない（出現数 0）。
  - これらの型を含む式は JIT コンパイル対象から常に外れてインタプリタ評価へフォールバックする。
- **修正案**: 少なくとも頻繁に使われる `kBytes` の等価・長 さ・NULL 判定を JIT/PAX-JIT のサポート対象に追加するか、非対応型のフォールバック条件をテストで明示固定する。

## ドメイン 5: SQL パーサ・フロントエンド・プランキャッシュ・セッション制御・SQL 標準準拠 (`SQL-*`)

### [SQL-001] プランキャッシュおよびテンプレートキャッシュがセッション一時テーブルを分離せず誤テーブルを参照（#38506）
- **深刻度**: High
- **カテゴリ**: 誤結果 / セッション分離違反 (Wrong Result / Cache Contamination)
- **対象ファイル**: `query/sql_engine.cpp:2003-2035`, `query/plan_cache.hpp:330-345`
- **技術的詳細**:
  - `SqlEngine::Prepare()` の2006–2016行目（`CompiledPlan` キャッシュ参照）および2024–2035行目（AST テンプレートキャッシュ参照）は、`catalog_clean` のみを確認しており、`HasAnySessionTempTables()` を検査していない。
  - さらに `CompiledPlan`（`query/plan_cache.hpp:330-345`）のキャッシュ照合キーには `database`, `epoch`, `opt_bits`, `memory_settings` は含まれるが `TempTableSessionScope()` が含まれていない。
  - そのため、セッション A が `CREATE TEMP TABLE t (...)` で永続テーブル `t` をシャドウした状態で `SELECT * FROM t` を実行すると、他セッションが永続テーブル `t` 用にキャッシュしたプラン（またはその逆）がヒットし、別テーブルのデータを返す誤結果が発生する。
- **修正案**: `HasAnySessionTempTables()` が真の場合はプロセス共有のプランキャッシュ・テンプレートキャッシュをバイパスするか、キャッシュキーにセッションの一時テーブル世代・スコープ識別子を含める。

### [SQL-002] plan_cache.hpp の ContainsNonDeterministicCall / CloneWithPreparedValues が Window・Subquery・Lambda 式を未走査
- **深刻度**: High
- **カテゴリ**: 誤結果 / キャッシュ整合性バグ (Stale Plan Replay)
- **対象ファイル**: `query/plan_cache.hpp:131-218`, `query/plan_cache.hpp:222-311`
- **技術的詳細**:
  - `ContainsNonDeterministicCall()`（222–311行目）は `kFunctionCallExp`, `kBinaryExp`, `kUnaryExp`, `kAggregateExp`, `kCaseExp`, `kInExp`, `kArrayExp`, `kCastExp` のみを再帰走査し、それ以外を `default: return false;` で通過させている。
  - 同様に `CloneWithPreparedValues()`（131–218行目）も `kWindowFunctionExp`, `kQueryExp`, `kLambdaExp`, `kIntervalExp` を `default: return expression;` としている。
  - ウィンドウ関数引数内（例: `SUM(RAND()) OVER (...)`）やサブクエリ・ラムダ式内に非決定関数（`RAND()`, `CURRENT_TIMESTAMP()` 等）や `ParameterSlot` が含まれる場合、非決定性が検知されずキャッシュされ、以降の実行で初回キャッシュ時の定数・バインド値が再利用される。
- **修正案**: `TypeTag` の全式ノード（特に `kWindowFunctionExp`, `kQueryExp`, `kLambdaExp`, `kIntervalExp`）を明示的に switch に網羅し、未知ノードは安全側（`ContainsNonDeterministicCall` は `true`）に倒す。

### [SQL-003] TempTableTxnUndoHook が thread_local レジストリを終了スレッド側で操作し、異スレッド終了時にマッピングがリーク
- **深刻度**: High
- **カテゴリ**: 並行性 / セッション状態破壊 (Cross-Thread State Bug)
- **対象ファイル**: `query/sql_engine_statements.cpp:3453-3485`
- **技術的詳細**:
  - `TempTableTxnUndoHook::OnFinish` は、一時的に `SetTempTableSessionScope(target)` を設定した上で `TempTableRegistry(db_id_)` を更新する。
  - しかし `TempTableRegistry()` の実体は `thread_local` マップであるため、トランザクションのロールバックや破棄が元のクエリ実行スレッドとは別スレッド（接続切断ハンドラ等）で走った場合、別スレッドの空マップを操作してしまい、元スレッド側の一時テーブルマッピングがロールバックされず残留する。
- **修正案**: `[TXN-004]` と合わせて、一時テーブルレジストリを `thread_local` ではなくセッション共有オブジェクト（ミューテックス保護またはセッション専有）へ移行する。

### [SQL-004] EXPLAIN が SELECT / WITH 以外の DML（INSERT / UPDATE / DELETE / MERGE）に未対応（#38617 / #38619 / #38620 関連）
- **深刻度**: Medium
- **カテゴリ**: SQL 標準・PostgreSQL 互換性ギャップ (SQL Feature Gap)
- **対象ファイル**: `query/sql_engine_statements.cpp:5533`, `query/sql_engine.cpp:1949`
- **技術的詳細**:
  - `EXPLAIN` は `SELECT` および `WITH` クエリのみを受理し、`INSERT` / `UPDATE` / `DELETE` に対して `"EXPLAIN currently supports SELECT and WITH queries"` を返して拒否する。PostgreSQL 互換クライアントやパフォーマンス調査において DML 実行計画・`EXPLAIN ANALYZE` による実測確認ができない。
- **修正案**: DML の内部走査プラン（`UPDATE`/`DELETE` の対象スキャンや `INSERT ... SELECT` のソースプラン）を `EXPLAIN` 出力対象に組み込む。

### [SQL-005] GoogleSQL 準拠スイートで struct_equality_different_field_names 等の一部クエリがスキップ・特殊扱い
- **深刻度**: Low
- **カテゴリ**: SQL 標準 / GoogleSQL 準拠ギャップ (Compliance Gap)
- **対象ファイル**: `query/googlesql_compliance_file_test_util.cpp:188`, `query/googlesql_compliance_file_test_util.cpp:723`
- **技術的詳細**:
  - `googlesql_compliance_file_test_util.cpp:723` にて `struct_equality_different_field_names` のような構造体等価比較の準拠ケースをスキップしており（また `TODO.md` `#37674` の通り解析関数準拠テストのスキップも存在）、`ValueType::kStruct` 導入後のフィールド名非依存比較・型厳密性との整合検証が未完了である。
- **修正案**: `ValueType::kStruct` 完全移行と合わせて、スキップ中の準拠ケースを段階的に有効化し CI で回帰監視する。

## 6. プランナ・オプティマイザ (`plan/`)

### OPT-001: `SafeExtendedExprType` / `ExtendedTypesComparable` が `ValueType::kStruct` を除外しておらず順序比較の安全証明が破綻する
- **重要度**: High
- **カテゴリ**: 正確性 / 型システム / オプティマイザ健全性
- **該当箇所**: `plan/cascades_predicate_rules.cpp:60-70, 96, 104, 177-187`
- **技術的メカニズム**:
  `SafeExtendedExprType`（`:85-225`）は式が実行時に例外を投げない総関数であることを証明して述語リライトやプッシュダウンを許可するヘルパ関数である。定数（`:96`）および列参照（`:104`）では `ValueType::kArray`（および `IsInterval()`）のみを除外しており、`ValueType::kStruct` をそのまま返却する。さらに `ExtendedTypesComparable(lhs, rhs)`（`:60-70`）は `lhs == rhs` であれば `lhs != ValueType::kArray` を返すため、`ExtendedTypesComparable(ValueType::kStruct, ValueType::kStruct)` が `true` となる。この結果、`:179-182` の順序比較演算子（`kLessThan`, `kLessThanEquals`, `kGreaterThan`, `kGreaterThanEquals`）に対して `STRUCT < STRUCT` のような非順序型比較も「例外を投げない安全な式」と誤判定される。
- **再現・発動条件**:
  `ValueType::kStruct` 型の列またはリテラルを含む順序比較述語を Cascades の拡張述語リライト（フィルタプッシュダウン・述語簡約）へ通した場合。
- **影響**:
  実行時にエラーとなるべき式が安全なリライト対象として別位置へ移動・消去され、エラー抑止または誤ったクエリ結果を引き起こす。
- **修正案**:
  `SafeExtendedExprType`（定数・列の両分岐）および `ExtendedTypesComparable` で `ValueType::kStruct` を明示的に除外する（順序比較では `kStruct` を不可とし、等価比較のみを扱う場合は演算子別に判定を分ける）。

### OPT-002: `ValueType::kBytes` の反射律・NaN 非含有判定漏れおよび `SkipScanDistinctPlan` の `kStruct` ガード欠落
- **重要度**: Medium
- **カテゴリ**: 型一貫性 / 最適化欠落・正確性
- **該当箇所**: `plan/cascades_predicate_rules.cpp:4198-4200`, `plan/cascades.cpp:1014-1017`, `plan/distinct_plan.cpp:164-175`
- **技術的メカニズム**:
  1. `plan/cascades_predicate_rules.cpp:4198-4200` の自己比較述語簡約（`col = col` → `col IS NOT NULL` 等）では反射律を満たすドメインとして `kInt64`, `kDate`, `kVarChar` のみを許可しており、同様に NaN を持たず反射律を満たす `ValueType::kBytes` が抜けている。
  2. `plan/cascades.cpp:1014-1017` の `is_nan_free_setop_domain` も `kInt64`, `kVarChar`, `kDate` のみ許可しており、`BYTES` 列を含む `INTERSECT`/`EXCEPT` のセミジョイン・アンチジョイン変換が常に抑止される。
  3. `plan/distinct_plan.cpp:164-175` の `SkipScanDistinctPlan::IsOrderedBy` は memcomparable キー順序と `ORDER BY` 順序の不一致を避けるために `ValueType::kArray` を拒否しているが、`ValueType::kStruct` に対する同様のガードが存在しない。
- **再現・発動条件**:
  `BYTES` 列での `col = col` や `INTERSECT`/`EXCEPT`、または `STRUCT` 型を含むインデックス／統計上の `SkipScanDistinctPlan` 適用時。
- **影響**:
  `BYTES` 列での重要な論理最適化が発動せず性能劣化を招くほか、`STRUCT` がインデックスキーに導入された際に順序保証が破綻するリスクがある。
- **修正案**:
  `kBytes` を反射律・NaN 非含有ドメインに追加し、`SkipScanDistinctPlan::IsOrderedBy` には `ValueType::kStruct` の除外ガード（`kArray` と同様）を追加する。

### OPT-003: `EXPLAIN` / `EXPLAIN ANALYZE` 経路と実実行経路の乖離および `Planning Time` 計上の不整合
- **重要度**: Medium
- **カテゴリ**: 可観測性 / EXPLAIN 計測整合
- **該当箇所**: `plan/`・`query/` 連携経路（既知票 `#38617`, `#38619`, `#38620`, `TODO.md:42`）
- **技術的メカニズム**:
  `EXPLAIN` 出力において、(1) derived-boundary をミラーする別経路と実実行経路が乖離し得る構造、(2) `Planning Time` に SQL パース時間が含まれない、(3) 集合演算やマテリアライズド CTE の eager 実行コストが `Execution Time` ではなく `Planning Time` に計上される、という 3 点の不整合が存在する。
- **再現・発動条件**:
  重い集合演算や CTE を含むクエリに対して `EXPLAIN ANALYZE` を実行した場合。
- **影響**:
  ボトルネック分析時にプランニング時間と実行時間が誤認され、性能回帰の切り分けを誤らせる。
- **修正案**:
  `EXPLAIN` と通常実行のプラン構築パスを単一化し、パース時間・プランニング時間・eager マテリアライズ時間の計上区分を明確に分離する。

## 7. エグゼキュータ主要オペレータ (`executor/`)

### EXEC-001: 主要ブロッキングオペレータに `CheckStatementTimeout` / クエリキャンセル検査が一切存在しない
- **重要度**: High
- **カテゴリ**: 可用性 / DoS 耐性 / キャンセル不備
- **該当箇所**: `executor/hash_join.cpp`（3,505行・0件）, `executor/aggregation.cpp`（2,059行・0件）, `executor/set_operation.cpp`（873行・0件）, `executor/window.cpp`（390行・0件）
- **技術的メカニズム**:
  DML 系オペレータ（`executor/update.cpp:123`, `executor/insert.cpp:387`, `executor/delete.cpp:29`）は 256 行ごとに `txn_->CheckStatementTimeout()` を検査しているのに対し、計算量・メモリ消費が最も大きい読み取り系ブロッキングオペレータ（`HashJoin`, `Aggregation`, `SetOperationExecutor`, `Window`）には `CheckStatementTimeout()` も `kQueryCanceled` の確認コードも 1 箇所も実装されていない（全 4 ファイル合計 6,827 行中で 0 件）。
- **再現・発動条件**:
  `statement_timeout` を設定したセッションやクライアントから `CancelRequest` を送った状態で、大規模テーブルのハッシュ結合・集約・`UNION`/`INTERSECT`/`EXCEPT`・ウィンドウ関数を実行した場合。
- **影響**:
  タイムアウト超過やキャンセル要求後もブロッキングフェーズ（ビルド・ソート・パーティション分割・集約）が最後まで走り切り、CPU・メモリ・ロックを長時間占有し続ける（`#38623` と連動）。
- **修正案**:
  `HashJoin`・`Aggregation`・`SetOperationExecutor`・`Window` の主要な入力消費ループおよび出力ループに、一定バッチ/行数間隔（例: 256〜1024 行ごと）で `txn_->CheckStatementTimeout()` およびキャンセルフラグ検査を導入する。

### EXEC-002: `Insert::Execute` のストリーミング複数行 INSERT 途中失敗時にトランザクション失敗マークやステートメントロールバックが行われない
- **重要度**: High
- **カテゴリ**: トランザクション原子性 / データ整合性
- **該当箇所**: `executor/insert.cpp:751-798`
- **技術的メカニズム**:
  `Insert::Execute` の非マテリアライズ（lazy / ストリーミング）経路（`:786-798`）では、ソースから行を逐次取得しながら `target_->Insert(*txn_, new_row)`（`:751`）を実行する。N 行目で一意制約違反・外部キー違反・タイムアウト・`ASSERT_ROWS_MODIFIED` 不一致（`:799-806`）が発生すると `FailWith(...)` で `false` を返して終了するが、1〜(N-1) 行目の書込みに対するステートメントロールバックや `txn_->MarkFailed()` を発行しない。
- **再現・発動条件**:
  明示的トランザクション（`BEGIN`〜`COMMIT`）内で複数行 `INSERT` を実行し、途中行で制約違反エラーが発生した後に、クライアントがそのまま `COMMIT` を発行した場合（既知票 `#38592`）。
- **影響**:
  失敗したはずの `INSERT` 文の前半行（接頭辞）だけがコミットされ、SQL 標準のステートメント原子性（all-or-nothing）に違反する。
- **修正案**:
  ステートメント開始時にセーブポイント（または write-set 位置）を記録し、`FailWith` 経路で部分書込みを確実に巻き戻すか、少なくとも明示的トランザクションを `MarkFailed()` にして後続の `COMMIT` を拒否する。

### EXEC-003: `SetOperationRowEqual` と `HashJoin` で `ValueType::kStruct` の SQL 等価性・`NaN`・Collation 意味論が破綻する
- **重要度**: High
- **カテゴリ**: SQL 標準準拠 / 正確性
- **該当箇所**: `executor/set_operation.cpp:77-104`, `executor/hash_join.cpp:106-112, 221-224`
- **技術的メカニズム**:
  1. `SetOperationRowEqual::operator()`（`executor/set_operation.cpp:87-101`）は `kDouble`・`kArray` を `CompareForOrderBy(a, b) == 0`、`kVarChar` を `EqualUnderCollation(a, b)` で比較するが、`ValueType::kStruct` は `else if (!(a == b))`（`:99`）にフォールバックする。`Value::operator==` は生のビット列・文字列比較を行うため、`STRUCT` 内に `DOUBLE` の `NaN` / `-0.0` や case-insensitive `VARCHAR` が含まれると集合演算（`UNION` / `INTERSECT` / `EXCEPT`）の重複排除・一致判定が GoogleSQL 仕様と乖離する。
  2. `HashJoin` の `ContainsUnmatchableNaN`（`executor/hash_join.cpp:106-112`）はスカラー `kDouble` のみを検査しており、`STRUCT(CAST('NaN' AS DOUBLE))` のような `NaN` を内包する `STRUCT` キーを除外しないまま `EncodeMemcomparableFormat()`（`:223`）でハッシュ結合キー化する。GoogleSQL の `=` では `STRUCT(NaN) = STRUCT(NaN)` は `FALSE` となるべきだが、memcomparable エンコード経由では一致扱いとなり得る。
- **再現・発動条件**:
  `DOUBLE` (`NaN`, `-0.0`) や case-insensitive `VARCHAR` をフィールドに含む `STRUCT` 値に対する `UNION` / `INTERSECT` / `EXCEPT` または等価 `JOIN`。
- **影響**:
  重複行が残る・消える、あるいは `NaN` を含む `STRUCT` 同士が誤って結合されるなど、サイレントな誤答が発生する。
- **修正案**:
  `SetOperationRowEqual` に `kStruct` の再帰的比較（`CompareForOrderBy` / `EqualUnderCollation` 適用）を追加し、`HashJoin` の `ContainsUnmatchableNaN` も `kStruct` フィールドを再帰走査するよう拡張する。

### EXEC-004: 集合演算・集約・ウィンドウにおける `kBytes` / `kStruct` サポート欠落と暗黙型変換の緩さ
- **重要度**: Medium
- **カテゴリ**: SQL 標準準拠 / 型システム一貫性
- **該当箇所**: `executor/set_operation.cpp:42-73`, `executor/aggregation.cpp`（`kBytes`/`kStruct` 参照 0 件）, `executor/window.cpp`（`kBytes`/`kStruct` 参照 0 件）
- **技術的メカニズム**:
  `CommonSetValueType`（`executor/set_operation.cpp:42-73`）は `DATE` と `VARCHAR`、数値と `VARCHAR` の暗黙変換を許容する一方、`Aggregation` および `Window` の本体には `ValueType::kBytes`・`ValueType::kStruct` 向けの専用処理が存在しない。また `TODO.md:30-32` にもある通り、grouped set-op の `BY NAME` / `CORRESPONDING` 無視（`#38616`）、scalar-agg UNION pushdown の collation 無視（`#38659`）、`WITH TIES` の式キー（`#38675`）など複数オペレータに SQL 意味論の欠落が残っている。
- **再現・発動条件**:
  `BYTES`・`STRUCT` 列を含む `GROUP BY` / ウィンドウ関数、または `UNION BY NAME` / `ORDER BY expr FETCH FIRST n ROWS WITH TIES` の実行時。
- **影響**:
  型エラー・予期せぬ暗黙変換・または仕様と異なる結果セットが返却される。
- **修正案**:
  `Aggregation`・`Window`・`SetOperationExecutor` の型ディスパッチを全 `ValueType` 網羅の `switch` に統一し、`BY NAME` / `WITH TIES` / collation の回帰テストを追加して修正する。

## 8. パイプライン実行・OOC スピル・TLCS 高速経路 (`executor/detail/`)

### PIPE-001: パイプライン実行エンジンおよび OOC スピル基盤全体にタイムアウト・キャンセル検査が存在しない
- **重要度**: High
- **カテゴリ**: 可用性 / DoS 耐性 / キャンセル不備
- **該当箇所**: `executor/detail/pipeline/` 全ファイル（0件）, `executor/detail/ooc/` 全ファイル（0件）, `executor/detail/pipeline/pipeline_ir.cpp:428-437, 479-520`
- **技術的メカニズム**:
  `executor/detail/pipeline/` および `executor/detail/ooc/` の全非テストソースファイルに `CheckStatementTimeout` / `kQueryCanceled` 呼び出しが 1 件も存在しない。`PipelineExecutor::Initialize()`（`pipeline_ir.cpp:428-437`）の `ExecuteBlockingStage` ループ、外部ソート（`ExternalSorter`）のマージパス、再帰パーティショニング（`RecursivePartitioner`）のスピル書込み・再読込みループのいずれも中断ポイントを持たない。
- **再現・発動条件**:
  ディスクスピルを伴う大規模ソート・ハッシュ結合・集約がパイプラインレーンで実行されている最中に `statement_timeout` に達した、またはクライアントが `CancelRequest` を送信した場合。
- **影響**:
  OOC 処理はディスク I/O を伴うため通常のインメモリ処理よりもさらに長時間化し、キャンセル不能なまま一時ディスク容量（`SpillStore`）と CPU を枯渇させるリスクがある。
- **修正案**:
  `PipelineContext::txn` を通じて `ExecuteBlockingStage` のチャンク消費ループ、および `ExternalSorter`・`RecursivePartitioner` のラン生成／マージループ内で定期的に `CheckStatementTimeout()` を確認し、キャンセル時は直ちにスピルファイルを解放して `kQueryCanceled` を返す。

### PIPE-002: `PipelineContext::effective_dop` が常に `1` 固定であり、算出された `permitted_dop` が実行に接続されていない
- **重要度**: Medium
- **カテゴリ**: 性能 / 並列実行アーキテクチャ未完
- **該当箇所**: `executor/detail/pipeline/pipeline_ir.hpp:64-70`, `executor/detail/pipeline/pipeline_ir.cpp:410-413`
- **技術的メカニズム**:
  `PipelineExecutor::Initialize()`（`pipeline_ir.cpp:410-413`）では `QueryMemoryGrant::ComputeEffectiveDop(graph_.requested_dop, ctx_->OperatorBudgetBytes(), min_dop_bytes)` を呼び出して `ctx_->permitted_dop` を算出している。しかし `pipeline_ir.hpp:64-70` のコメントにも明記されている通り、`ExecuteBlockingStage` はすべてのシンクを `Init(ctx, 1)` / `Consume(ctx, 0, ...)` で単一スレッド駆動しており、`ctx_->effective_dop` は常に `1` のまま `permitted_dop` は一切使用されていない（既知票 `#1847`）。
- **再現・発動条件**:
  マルチコア環境でパイプライン実行レーン（OOC シンクを含むクエリ）を実行した場合。
- **影響**:
  メモリ予算上は並列実行可能なクエリであっても、パイプライン上のブロッキングステージがすべてシングルスレッドに制約され、マルチコア性能を引き出せない。
- **修正案**:
  各 OOC シンク（`ooc_group_agg_sink`, `ooc_hash_join_sink`, `ooc_sort_distinct_sink` 等）のワーカー単位状態・メモリグラント・スピルパーティション分離と `Combine` フェーズを実装し、`permitted_dop` を `effective_dop` として実働ワーカー数に接続する。

### PIPE-003: OOC スピルシンク群における `ValueType::kStruct` 未対応と `ooc_hash_join_sink` のキーエンコード不整合
- **重要度**: Medium
- **カテゴリ**: 型システム一貫性 / 正確性
- **該当箇所**: `executor/detail/ooc/external_sorter.cpp`, `executor/detail/ooc/recursive_partitioner.cpp`, `executor/detail/pipeline/ooc_group_agg_sink.cpp`, `executor/detail/pipeline/ooc_window_sink.cpp`, `executor/detail/pipeline/ooc_setop_incsort_sink.cpp`, `executor/detail/pipeline/ooc_sort_distinct_sink.cpp`（いずれも `kStruct` 参照 0 件）, `executor/detail/pipeline/ooc_hash_join_sink.cpp:187-190`
- **技術的メカニズム**:
  `chunk_codec.cpp` には `kStruct` 対応がある一方、主要な OOC シンク 6 ファイルには `kStruct` 固有の比較・ハッシュ・ソートキー処理が存在しない。また `ooc_hash_join_sink.cpp:187-190` は `kStruct` をそのまま `v.EncodeMemcomparableFormat()` へ渡すため、`EXEC-003` と同様に `NaN` を含む `STRUCT` や case-insensitive `VARCHAR` フィールドを持つ `STRUCT` が SQL の等価性規則に反してハッシュ・比較される。
- **再現・発動条件**:
  `STRUCT` 型をキーとするクエリが OOC パイプラインレーン（または強制スピルモード）で実行された場合。
- **影響**:
  インメモリ実行と OOC スピル実行の間で結果が不一致となる、あるいは実行時エラーが発生する。
- **修正案**:
  OOC シンク共通のキーエンコーダ／コンパレータで `kStruct` の再帰的正規化（`NaN` 除外・collation 折り畳み・型タグ付与）を統一実装し、強制スピル有効時の回帰テストを追加する。

### PIPE-004: メモリ予算・スピル上限の ADR 契約不整合および TLCS 高速経路のエッジケース欠陥
- **重要度**: Medium
- **カテゴリ**: メモリ管理 / ADR 不変条件 / 正確性
- **該当箇所**: `executor/detail/ooc/spillable_store.cpp:24-63`, `executor/detail/columnar_tlcs_fast_path.cpp`（6,994行・`kStruct`/`kBytes` 参照 0 件）, `TODO.md:21, 31`
- **技術的メカニズム**:
  1. メモリ予算・スピル基盤において、(a) シンク無しクエリへの無条件 64 KiB 付与（`#38638`）、(b) `kSpillableQuery` の調停未登録（`#38639`）、(c) スピル上限がプロセス全体合算ではなく `SpillStore` 単位でしか効かない（`#38640`）という ADR-0003 / ADR-0004 / ADR-0007 との不整合がある。
  2. `executor/detail/columnar_tlcs_fast_path.cpp` は `kBytes`/`kStruct` を扱っておらず、さらに直接 TLCS scan/TopN のスキーマ collation 無視（`#38542`）、辞書グループ化 `COUNT(DISTINCT)` の CI 分割（`#38543`）、`LIMIT 0` 時の `front()` 読み（`#38544`）、star-TLCS 単一 VARCHAR グループキーでの `INTERVAL` 欠落（`#38545`）といった高速経路の適用条件漏れが残存している。
- **再現・発動条件**:
  複数クエリ同時スピル時のディスク上限超過、または collation・`LIMIT 0`・`INTERVAL` を含むクエリが TLCS 高速経路にヒットした場合。
- **影響**:
  複数同時実行時にディスク上限を超過する恐れがあるほか、TLCS 高速経路ヒット時に誤った集約・ソート結果や未定義動作（空ベクタの `front()` 参照）を引き起こす。
- **修正案**:
  `SpillStore` の使用量をプロセス共有カウンタで合算管理し、TLCS 高速経路の適用ゲートで collation / `LIMIT 0` / `INTERVAL` / `kBytes` / `kStruct` を厳密に検査して非対応時は標準経路へフォールバックさせる。

## 9. サーバ (PGWire)・クラウド・CLI・ビルド (`server/`, `cloud/`, `main.cpp`, `scripts/`, `CMakeLists.txt`)

### SRV-001: `PostgresServer` が TLS/SSL を常に拒否し、認証に平文パスワードのみを使用する
- **重要度**: High
- **カテゴリ**: セキュリティ / 通信暗号化
- **該当箇所**: `server/postgres_server.cpp:2322-2335, 2431-2443`
- **技術的メカニズム**:
  `PostgresServer` はクライアントからの `SSLRequest`（`kSSLRequestCode`）および `GSSENCRequest`（`kGSSEncRequestCode`）に対して常に `"N"` を返して暗号化を拒否する（`:2322-2335`）。一方で、パスワードが設定されている場合は `AuthenticationCleartextPassword()`（`:2440`）を送信し、クライアントから平文パスワードを受け取って `ConstantTimeEquals` で照合する（`:2291`）。なお、非ループバックアドレスへのバインド時にパスワード未設定だと起動を拒否する安全策はある（`:915-920`）が、パスワードを設定したリモート接続であっても通信路自体は暗号化されない。
- **再現・発動条件**:
  `tinylamb_server` を `cloud/sql_gateway.py` のような TLS 終端プロキシを介さずに非ループバックネットワーク上で直接公開し、パスワード認証を有効にして接続した場合。
- **影響**:
  ネットワーク経路上の盗聴により、パスワード・SQL クエリ・機密データが平文で漏洩する。
- **修正案**:
  サーバ単体で SCRAM-SHA-256 認証および TLS（OpenSSL 等）をサポートするか、少なくともリモートバインド時に「TLS 非対応のため信頼できないネットワーク上では TLS リバースプロキシ必須」である旨の強い警告／設定フラグを明示する。

### SRV-002: `HandleCancelRequest` がワーカー実行中の Executor へキャンセルを伝播せず、完了まで資源を消費する
- **重要度**: High
- **カテゴリ**: 並行処理 / プロトコル準拠 / DoS 耐性
- **該当箇所**: `server/postgres_server.cpp:1227-1247, 4900-4930`
- **技術的メカニズム**:
  バックグラウンドの読み取りワーカーでクエリが実行中（`target.read_query_in_flight == true`）にクライアントから `CancelRequest` が届くと、`HandleCancelRequest`（`:4913-4918`）は `target.cancel_requested = true` と `target.reply_socket->cancel_in_flight.store(true)` を設定するのみである。`ReplySocket::Send`（`:1229-1232`）はソケット送信を抑止するが、ワーカー側で実行中の `TransactionContext` や `Executor` へキャンセルフラグが渡されない（既知票 `#38623`、`EXEC-001`/`PIPE-001` とも連動）。さらに、すでにコミット済みの文に対しても後着のキャンセル処理により `57014`（`query_canceled`）が返却され得る。
- **再現・発動条件**:
  `read_worker_threads > 0` の環境で長時間クエリを実行中に `psql` の Ctrl+C 等で `CancelRequest` を送信した場合。
- **影響**:
  クライアント上はキャンセルされたように見えてもサーバ側ワーカーがクエリ完了まで CPU・メモリを消費し続け、またコミット済み文への `57014` 返却がアプリケーション側の再送（二重適用）を誘発する。
- **修正案**:
  接続ごとのキャンセル用 `std::atomic<bool>` を `TransactionContext` に紐付けて各オペレータでポーリングし、コミット確定後（`PreCommit` 完了後）はキャンセル応答ではなく正常完了応答を返す規約に統一する。

### SRV-003: PGWire プロトコル境界（Extended Query・pre-auth タイムアウト・未知 GUC）の未整備
- **重要度**: Medium
- **カテゴリ**: プロトコル準拠 / DoS 耐性
- **該当箇所**: `server/postgres_server.cpp:1671-1703, 2246-2446`, `TODO.md:41`
- **技術的メカニズム**:
  1. **Pre-auth 絶対デッドライン欠如（`#38586`）**: 認証完了前の接続に対して `idle_timeout` に依存するのみで、接続開始時刻からの絶対デッドライン（ハンドシェイク完了上限時間）が存在しない。攻撃者が 1 バイトずつ緩慢にデータを送り続ける（Slowloris 型）ことで、未認証ソケットを長時間占有できる。
  2. **Extended Query `Parse`/`Describe` での集合演算実行（`#38536`）**: 実行フェーズ（`Execute`）ではなく `Parse`/`Describe` 段階で集合演算が実実行されてしまい、メタデータ取得のみのクライアントに対して不要な負荷や副作用が発生する。
  3. **未知 startup GUC パラメータの黙殺（`#38589`）**: `StartupMessage` 内の未知パラメータをエラーにせず黙って無視する。
- **再現・発動条件**:
  未認証クライアントによる低速パケット送信、または JDBC / psycopg3 等の Extended Query プロトコルで集合演算を `Parse`/`Describe` した場合。
- **影響**:
  接続スロット枯渇（DoS）および Extended Query ドライバでの予期せぬ遅延・プロトコル不整合。
- **修正案**:
  未認証接続に短い絶対デッドライン（例: 10〜30 秒）を導入し、`Parse`/`Describe` は型推論・スキーマ解決のみに限定する。

### SRV-004: CLI (`main.cpp`) が未閉鎖の `BEGIN` トランザクションで EOF に達した際に終了コード `0` を返す
- **重要度**: Medium
- **カテゴリ**: CLI 信頼性 / エラー通知漏れ
- **該当箇所**: `main.cpp:645-650, 669`
- **技術的メカニズム**:
  バッチ CLI（`tinylamb <db> < input.sql`）のメインループ終了後、`in_explicit_txn` が `true` のまま EOF に到達した場合、`:645-650` で `abort_with_diagnostic(context, "unclosed transaction")` を呼んでロールバックし `pending_output.clear()` で出力も破棄する。しかしエラーメッセージを標準エラー出力に出さず、そのまま `:669` の `return 0;` に到達して正常終了する（既知票 `#38771`）。
- **再現・発動条件**:
  `BEGIN; INSERT INTO t VALUES (1);` のように `COMMIT;` を書き忘れた SQL スクリプト、またはパイプ経由で途中切断された入力を `tinylamb` CLI に渡した場合。
- **影響**:
  すべての更新がロールバックされたにもかかわらず終了コード `0` が返るため、上位のシェル・ETL・CI パイプラインが成功と誤認し、サイレントなデータ欠落を引き起こす。
- **修正案**:
  `in_explicit_txn` で EOF に達した場合は `std::cerr` に未閉鎖トランザクションの診断メッセージを出力し、非ゼロ終了コード（例: `1`）を返す。

### SRV-005: `cloud/` 制御面の固定 60 秒チェックポイントタイムアウトおよびゲートウェイの認証・エラー境界
- **重要度**: Low
- **カテゴリ**: クラウド運用性 / 堅牢性
- **該当箇所**: `cloud/control.py:355-369`, `cloud/sql_gateway.py:303-319`
- **技術的メカニズム**:
  1. `cloud/control.py:359-364` の `checkpoint()` は外部コマンド `checkpoint data` を `timeout=60` 固定で実行している。データ量や WAL サイズが増大した場合、60 秒で `TimeoutExpired` となりチェックポイントが永久に成功しなくなる。
  2. `cloud/sql_gateway.py:305-313` では `StartupMessage` の `database` 属性が存在しない場合に `attrs[b"database"]` が `KeyError` を送出し、また不正な UUID の場合も `ValueError` が生じる。プロトコル上の適切な SQLSTATE（例: `3D000` invalid_catalog_name）を明示的に返す構造になっていない。
- **再現・発動条件**:
  大規模ブランチでのクラウドチェックポイント実行、または `database` 属性を省略した PG クライアントの接続。
- **影響**:
  大規模データでのチェックポイント失敗ループ、およびクライアント接続時の不明瞭な切断。
- **修正案**:
  `checkpoint()` のタイムアウトを環境変数またはデータサイズ連動で設定可能にし、`sql_gateway.py` では `database` 欠落・不正 UUID に対して適切な PGWire `ErrorResponse`（SQLSTATE `3D000` / `08P01`）を返す。

## 10. ドキュメント・形式検証 (`lean/`, `tlaplus/`)・リポジトリ衛生

### DOC-001: 環境変数ドキュメント・オンディスクフォーマット記述と実装の乖離
- **重要度**: Medium
- **カテゴリ**: ドキュメント整合性 / 運用保守性
- **該当箇所**: `docs/environment_variables.md`, `docs/wal_format.md`, `storage/page_manager.cpp:69`, `common/memory_budget.cpp:825`, `common/spill/spill_store.cpp:82`
- **技術的メカニズム**:
  1. **環境変数の乖離**: `STOR-010` で指摘した `TINYLAMB_TEMP`（`common/memory_budget.cpp:825`）と `TINYLAMB_TEMP_DIR`（`common/spill/spill_store.cpp:82`）の分裂に加え、実行時コードで参照される `TINYLAMB_SERVER`（`cloud/engine.py` 等）・`TINYLAMB_TPCDS_COMPARE`・`TINYLAMB_TRACKER_URL` が `docs/environment_variables.md` に未記載である一方、同ドキュメントに記載された **56 個** の `TINYLAMB_*` 変数（例: `TINYLAMB_CHECKPOINT_FLUSH_MS`, `TINYLAMB_DISABLE_ANCHOR_VOID` 等）が非テストコード上から既に消滅・改名されている。
  2. **フォーマットバージョンの乖離**: `docs/wal_format.md` が WAL フォーマットを v8 として記述しているが実装は v9 であり、`storage/page_manager.cpp:69` のコメントが v4 のまま実装は v5 である（`STOR-014` 参照）。
- **再現・発動条件**:
  運用者や開発者がドキュメントを参照して環境変数やバイナリフォーマット解析ツールを設定した場合。
- **影響**:
  効かない環境変数の設定による誤運用、およびオンディスク仕様の誤認による互換性バグ（`TYPE-001` のような version bump 漏れ）の再発。
- **修正案**:
  CI に `docs/environment_variables.md` と `GetEnv`/`getenv` 呼び出し箇所の自動突合チェックを追加し、`docs/wal_format.md` とコードコメントのバージョン番号を現行実装（WAL v9 / Page v5）へ同期する。

### DOC-002: Lean 4 の `flock` ライブラリが `defaultTargets`・CI・監査から漏れている
- **重要度**: Medium
- **カテゴリ**: 形式検証 / CI カバレッジ
- **該当箇所**: `lean/lakefile.toml:4, 23-25`
- **技術的メカニズム**:
  `lean/` 配下の既存証明コードには実行コード上の `sorry` が 0 件、`axiom` も 0 件であり、`TinylambOpt` / `CheckProofs` / `CheckAllGoals` の機械検証基盤は健全である。しかし `lean/lakefile.toml:23-25` で定義されている `[[lean_lib]] name = "flock"` が `:4` の `defaultTargets = ["TinylambOpt", "demo", "CheckProofs", "CheckAllGoals"]` に含まれていない（既知票 `#38613`）。
- **再現・発動条件**:
  `lake build` を引数なしで実行した場合、または既定ターゲットのみを検証する CI ジョブを実行した場合。
- **影響**:
  `flock` 配下の Lean 証明がビルド破壊や型エラーを起こしても既定ビルド・CI で検知されない。
- **修正案**:
  `lean/lakefile.toml:4` の `defaultTargets` に `"flock"` を追加し、CI の Lean 検証ステップで全 `lean_lib` が確実にビルド・監査されるようにする。

### DOC-003: リポジトリルートに未追跡のテスト生成物・監査スクリプトおよび未コミット差分が残留している
- **重要度**: Medium
- **カテゴリ**: リポジトリ衛生 / 構成管理
- **該当箇所**: リポジトリルート (`/Users/kumagi/develop/tinylamb/`)
- **技術的メカニズム**:
  監査時点（`HEAD: 0f15e478`）で、リポジトリルートに以下が残留している。
  1. **未追跡のテスト一時ファイル**: `Testing/`, `db_extra_emptywal-*.{db,log,log.meta}`, `db_extra_seg-*.log.meta`, `index_scan_failure-*.db.blocks`, `table_test-*.{db,log,log.meta}`。テストコードがカレントディレクトリに DB/WAL ファイルを作成し、失敗時や終了時に掃除していない。
  2. **未追跡の補助スクリプト**: `register_audit_issues.py`, `register_audit_issues_v2.py`。
  3. **未コミットの変更（18 ファイル, +261/-40 行）**: `ValueType::kStruct` / JSON 関連の作業中変更がワーキングツリーに残存。
- **再現・発動条件**:
  テストスイート実行後の `git status` や、誤った `git add .` 操作時。
- **影響**:
  テスト生成バイナリや一時スクリプトの誤コミット、および再実行時のファイル名衝突によるフレーキーテストの原因となる。
- **修正案**:
  `scripts/clean_root_artifacts.py` の活用およびテストの一時ファイル出力先を `testing::TempDir()` へ統一し、`.gitignore` の見直しと不要な一時ファイルの整理を行う。

### DOC-004: ベンチマーク・ファザー・CI 検証基盤における誤陽性／スキップ欠陥
- **重要度**: Low
- **カテゴリ**: テスト・ベンチマーク・CI 品質
- **該当箇所**: `TODO.md:58-60`, `scripts/oci_small_fuzz.sh`, `benchmark/comparison/`
- **技術的メカニズム**:
  `TODO.md` に記録されコードベース上でも未解決となっている検証基盤の課題として、以下が存在する。
  - 12-suite ベンチマークランナーが誤答・空応答を成功扱いする（`#38740`）。
  - CI の comparison テストが常時 skip されている（`#38651`）。
  - `scripts/oci_small_fuzz.sh deploy` が未追跡の supervisor ファイルに依存している（`#38500`）。
  - OOC pipeline-sinks ファザーに独立した意味モデル（オラクル）が欠如している（`#38784`）。
- **再現・発動条件**:
  ベンチマーク回帰判定、CI での比較テスト、または OOC ファジングキャンペーン実行時。
- **影響**:
  正確性リグレッションや性能劣化がベンチマーク・CI・ファザーをすり抜けて本番コードへ混入する。
- **修正案**:
  ベンチマークランナーに厳密な結果照合（行数・値チェック）を必須化し、CI の比較テスト skip 条件と OOC ファザーのオラクル照合を修復する。
