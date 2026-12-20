# tlaplus/

TLA+ による設計モデル。

| モデル | 対象 |
|---|---|
| `TxSpill.tla` | 未コミットページの専用スピル（[ADR 0007](../docs/adr/0007-uncommitted-pages-private-spill.md)）と、コミット済みだけを再生するリカバリ（[recovery invariants](../docs/recovery_invariants.md)） |
| `MvccGc.tla` | MVCC 版チェーン GC（`GarbageCollectVersions`）と読者スナップショット捕捉（TXN-002）・`durable_lsn` 保持（[lock order](../docs/lock_order.md)） |
| `OolBlobGc.tla` | Out-of-line ブロブ GC（`CollectOutOfLineGarbage`）の heap→MVCC TOCTOU 対策・`gc_cutoff_epoch`・チェックポイント先行公開・ピン保護 |
| `WalV9.tla` | WAL v9 の `kValueChunk` / `kValueSeal`・チェックポイントアンカー・セグメント回収・クラッシュリカバリ（[WAL format](../docs/wal_format.md)） |
| `LambHashBuild.tla` | [LambIR P3a](../docs/ir/74-lambir.md) のハッシュ構築完了・退避・公開・探索と実行世代 |
| `FlockExchange.tla` | Flock 分散シャッフルの `SetTopology` 同期・`ChannelKey{attempt, channel}` 試行フェンス・全ランク `END` 完了（`cloud/flock/`） |
| `S3Wal.tla` 〜 `ManifestGc.tla` | Primary + S3 構成の WAL/GC/分岐/退避モデル（下の「Primary + S3 のモデル」節を参照） |

## 実行

```sh
# tla2tools.jar を tools/ に置く（https://github.com/tlaplus/tlaplus/releases）か、
# TLA2TOOLS_JAR=/path/to/tla2tools.jar を指定する
./run.sh              # 全設定を実行し、期待どおりの結果か判定する
./run.sh fixed        # 1 つだけ
```

`out/<設定名>.log` に TLC の版、探索状態数、反例、使用した構成を記録する。負例は対象の不変条件または性質の違反と反例トレースが揃ったときだけ合格とする。
構文・設定エラー、デッドロック、時間切れは別に報告する。各構成の制限時間は `TLC_TIMEOUT` で設定でき、既定値は 45 分。

## TxSpill.tla が表すもの

| モデルの要素 | 実装 |
|---|---|
| `Write` | 行の更新。`AddLog` のあと `live_packed_` を変える |
| `LogCommit` | `PreCommit` の kCommit 追記と `kCommitted` への切り替え（`chain_mu_` 内） |
| `ApplyCommit` | `ApplyTransactionCommitRecord`。1 レコードずつ、コミットの耐久化を待たずに反映する。退避済みページは先に `FaultIn` |
| `FinishPublish` / `Forget` / `Ack` | `CommitVersions`（write intent の解放）/ `ForgetTransaction` / `WaitForDurable` 後の応答 |
| `StartAbort` / `UndoStep` / `FinishAbort` | `Abort`。新しいレコードから順に live を戻し、待たずに kAbort を追記する |
| `Flush` | グループコミットの fdatasync。`durable` が 1 レコードずつ進む |
| `FaultIn` | `EnsureEvictedPageResident`。blocks の committed 像に 'TUPO' オーバーレイを重ね、セグメントを捨てる |
| `EvictClean` | `EvictBatch` の clean_match かつ非 dirty の経路 |
| `EvictCapture` → `EvictWrite` → `EvictPublish` | `EvictBatch` の 3 段（ラッチ下で像を作る → ラッチなしで WAL 待ち・pwrite・fdatasync・SpillStore 書き込み → ラッチを取り直して再確認し公開または断念） |
| `CkptBegin` / `CkptPage` / `CkptFinish` | `CheckpointManager` の anchor 決定 / `WriteFuzzyCheckpoint` のページ単位の走査 / `<db>.db` の rename。`CkptFinish(TRUE)` は blocks の世代交代（参照中の像を新世代へ複写して記述子を更新（モデル上の旧像は残存））を含む |
| `Crash` | RAM・SpillStore・未同期の WAL 末尾・実行中の退避とチェックポイント・Tx 表を失う。スナップショットを読み、anchor 以降のコミット済み Tx だけをスロット LSN で冪等に再生する |

ゴースト変数 `gCommitted` / `gLive` は「本来見えるべき DB」を持つ。`Crash` は `gCommitted` を
「kCommit が耐久化した Tx の更新を LSN 1 から全部再生した状態」に置き直す。そのため
実装側の再起動結果と食い違えば `CommittedStateCorrect` が落ちる。

### 不変条件

| 名前 | 意味 |
|---|---|
| `CommittedStateCorrect` | どこにあるページ（RAM・blocks）でも、コミット済みの値がゴーストと一致する。再起動後も一致する |
| `LiveStateCorrect` | 未コミットの値も一致する（オーバーレイ経由の退避と読み戻し、Abort を含む） |
| `EvictedPageReadable` | 退避済みページの記述子が、消されていない blocks 世代を指す |
| `CheckpointReadable` | スナップショットが消されていない blocks 世代だけを参照する |
| `WalBeforeData` | blocks に書いた各スロットについて、更新レコードと、その更新を公開した Tx の kCommit の両方が耐久化済みである |
| `AckedIsDurable` | 応答したコミットは耐久化している |
| `SpillOnlyForEvicted` | オーバーレイは退避中のページにしか無い |

### 抽象化して省いたもの

- ページの確保と破棄（`kSystemAllocPage` / `kSystemDestroyPage`）。ページは最初から全部確保済みで、`kUncommittedOnlyDiskOffset` の経路は無い
- 列形式スタブ、LSM、索引、カタログ。ページ間リンク（prev/next）
- 1 バッチ複数ページの `EvictBatch`。1 ページずつ退避する（`eviction_mu_` で退避役は 1 つ）
- WAL 読み戻しモード（ADR 0008）。staged 写しと WAL の再読は結果が同じなので区別しない
- WAL の回収。再生は anchor から読むだけで、それより前は使わない
- 非同期コミット。応答は常に `WaitForDurable` の後
- 値は「書いた Tx の ID」だけ。1 Tx は 1 キーを 1 回まで書く

## 設定と期待する結果

| 設定 | 内容 | 期待 |
|---|---|---|
| `fixed` | コミット耐久化を待つ版（最大 2 回の crash/restart を探索） | 全て成立 |
| `fixed_2pages` | 同上を 2 ページで（重い） | 全て成立 |
| `current` | 現行実装のコミット耐久化待ち。1 ページ・最大 1 回の crash | 全て成立 |
| `bug_record` | 修正前の更新レコードだけを待つ版 | `WalBeforeData` 違反 |
| `current_harm` | 現行実装の耐久化待ちで 2 ページの再起動結果を検査 | 全て成立 |
| `bug_record_harm` | 修正前の版、2 ページ。`WalBeforeData` を外し、再起動後の害だけを見る | `CommittedStateCorrect` 違反 |
| `bug_stale` | `EvictBatch` が公開前に `live_seq_` / `committed_seq_` を見ない | `LiveStateCorrect` 違反 |
| `bug_gen` | 公開前に blocks 世代の生存を見ない（page_manager.cpp の "zombie" コメントの件） | `EvictedPageReadable` 違反 |
| `bug_forget` | 反映が終わる前に `active_transactions_` から外す | `CommittedStateCorrect` 違反 |
| `bug_nowait` | blocks へ書く前に WAL を待たない | `WalBeforeData` 違反 |

`bug_*` は、モデルが既知のバグを実際に捕まえることの確認用。

TLC2 Version 2026.11.26.020825 (rev: 1138302) で `current` の 42,659,198 状態と `current_harm` の 114,868 状態を全探索し、
各設定の不変条件が成立した。`bug_record` と `bug_record_harm` では表に示した違反をそれぞれ再現した。

## 修正前の反例

修正前に blocks への書き込みが待っていたのは「更新レコードの LSN」までで、そのレコードを含む Tx の
kCommit の耐久化は待っていなかった。

- `ApplyTransactionCommitRecord` はコミットの耐久化前に走り、スロット LSN には更新レコードの
  `record_lsn`（先頭 LSN）を入れる（`RowPage::ApplyCommittedSlot`）
- 修正前の `EvictBatch` は `WaitForDurableLSN(max_batch_lsn)`、`WriteFuzzyCheckpoint` は
  `WaitForDurableLSN(max_dirty_lsn)` を待つ。どちらもその最大スロット LSN で、kCommit の LSN ではない

想定する反例（`bug_record_harm`）:

1. T がページ A、B を更新する（LSN 1, 2）
2. チェックポイント開始。T は登録中なので anchor = 1、snap = 3
3. T の kCommit を追記する（LSN 3、未同期）。A へだけ反映する
4. WAL が LSN 2 まで同期する。チェックポイントが A を書く（待つのは LSN 1 まで）。B はまだ反映前の像を参照する
5. `<db>.db` を rename し、クラッシュ。LSN 3 は失われる
6. 再起動: A のスナップショット像には T の値がある。T は kCommit が無いので再生されず、
   undo も無いので消されない。B には T の値が無い → kCommit の無い Tx が半分だけ見える

チェックポイントの `WaitForDurable(snap_lsn)` は snap より前の kCommit しか守らないので、
snap より後に追記されたコミットがこの穴を通る。

## 現行実装との対応

`PageManager::NoteCommitReflected` は、反映するコミットの終端 LSN を
`PageManager` 全体の最大値 `max_reflected_commit_end_` に記録する。
`EvictBatch` と `WriteFuzzyCheckpoint` は blocks 書き込みやスナップショットの公開時に
この値を耐久化の待機対象に含める。モデルの `commit` モードは、書き出す像に寄与した
各 Tx の kCommit が耐久化済みであることを要求する。実装は別ページに反映した
コミットも待つ場合がある。モデルは WAL をレコード単位で扱う。
実装のバイト単位の待機点は[コミット耐久化の仕様](../docs/commit_durability.md)に記載している。

## 回帰テスト

`CheckpointManagerTest.SnapshotDoesNotPersistCommitWhoseCommitRecordIsNotDurable`
は WAL の同期を止めたままチェックポイントを開始し、その時点のファイルを複写して
再起動する。kCommit が WAL に届いていない更新について、復旧後の行が更新前の値
`old` を保つことを検査する。

## Primary + S3 のモデル（[docs/primary-s3.md](../docs/primary-s3.md)）

| モデル | 対象 |
|---|---|
| `S3Wal.tla` | WAL のパイプライン送信（条件付き PUT、遅れた到着、応答の喪失、再送）、連続した接頭部での応答、エポックの封印と作成、追い越し、ゾンビ writer、再起動時のローカル状態（設計モデルではローカル WAL を破棄して正式な履歴 H で置き換える）、S3 チェックポイント、封印の削除（外した版だけ） |
| `ReplyBarrier.tla` | 応答のバリア。現行の D4（版の依存）と、木ごとの公開済み変更 LSN・公開済みコミット LSN・`BufferedLSN` の各規則 |
| `ObjectGc.tla` | データオブジェクトのアップロード・参照と、マーク・スイープの GC。消せるのは、マークの時点で確定済み（作成エポックが封印済みか、writer が確定を宣言した）のものだけ |
| `GcRegistry.tla` | 読者の登録と GC の削除の競合。削除する集合の記録、GC の停止と引き継ぎ、遅れて届く DELETE |
| `BranchGc.tla` | ブランチがオブジェクトを共有するときのプロジェクトの GC（[docs/s3-branching.md](../docs/s3-branching.md)）。ブランチの作成と登録、親と子の参照、ブランチの削除 |
| `GcHandover.tla` | 子が分岐区間の pin から自分の先頭へ保護を移す途中と、GC が根の改訂番号・親の先頭・子の先頭・pin を別々に読む順序（s3-branching.md §9.2）。読者の登録と取りやめも含む |
| `RestoreCutover.tla` | 接続名を時点に戻す操作 2 件の予約・準備・閉鎖・公開と、取り消し・失敗（s3-branching.md §6.3） |
| `PageEvict.tla` | 追い出しで S3 に書かずにログから作り直すこと、変わったページだけを書くチェックポイント、必要時の再生、ローカルを使わない再起動（primary-s3.md §10.1 の L1・L5・L9・L10、§9.2、§11.5） |
| `BranchTxn.tla` | 分岐をまたぐ取引。子のトランザクション ID の取り方と、T ちょうどのスナップショットの用途（s3-branching.md §7.1、§7.3） |
| `ManifestGc.tla` | 同じ親から作ったマニフェストの公開と、GC が別々のキーから封印・先頭を読む順序。候補 2 件の被覆上限と封印の終了 LSN は同じ |

設定名の接頭辞でモデルを選ぶ（`s3wal_*`、`barrier_*`、`objgc_*`、`gcreg_*`、`manifestgc_*`、`branchgc_*`、`handover_*`、`cutover_*`、`evict_*`、`brtxn_*`）。`*_design*` と通過を期待する設定は全不変条件が成り立つこと、`*_bug_*` は設計の規則を 1 つ外すと狙った不変条件が落ちることを確かめる。

| 設定 | 期待 | 落ちる不変条件 |
|---|---|---|
| `s3wal_design`、`s3wal_design_nofsync`、`s3wal_design_w3` | 通過 | — |
| `s3wal_bug_noncontig` | 違反 | `DurableIsOfficial` |
| `s3wal_bug_same_epoch` | 違反 | `ActiveWriterAgrees` |
| `s3wal_bug_noseal` | 違反 | `HistoryMonotone` |
| `s3wal_bug_trust412` | 違反 | `DurableIsOfficial` |
| `s3wal_bug_reuse`、`s3wal_bug_tail` | 違反 | `RestoredIsOfficial` |
| `s3wal_bug_ckpt` | 違反 | `CkptConsistent` |
| `s3wal_bug_chase`、`s3wal_bug_t2race` | 違反 | `ActiveEpochUnsealed` |
| `s3wal_bug_sealgc` | 違反 | `NoLostAck` |
| `barrier_version_heap`、`barrier_tree`、`barrier_snapshot`、`barrier_buffered` | 通過 | — |
| `barrier_version`、`barrier_version_gc`、`barrier_tree_late` | 違反 | `ObservedDurable` |
| `objgc_design` | 通過 | — |
| `objgc_bug_timebased`、`objgc_bug_tail`、`objgc_bug_late_seal`、`objgc_bug_dedupe`、`objgc_bug_settle_early` | 違反 | `RefsResolve` |
| `gcreg_design` | 通過 | — |
| `gcreg_bug_norecord`、`gcreg_bug_stalemark` | 違反 | `HeldExists` |
| `branchgc_design` | 通過 | — |
| `branchgc_bug_ownerroots`、`branchgc_bug_stalemark`、`branchgc_bug_noverify` | 違反 | `OpenResolves` |
| `handover_design` | 通過 | — |
| `handover_bug_norootrev`、`handover_bug_laterev`、`handover_bug_breakbeforemake` | 違反 | `ChildSafe` |
| `cutover_design` | 通過 | — |
| `cutover_bug_noreservation` | 違反 | `ClosesExpected` |
| `cutover_bug_cancelafterclose` | 違反 | `QuiescentOpen` |
| `evict_design`、`evict_design_evictearly` | 通過 | — |
| `evict_bug_resetearly`、`evict_bug_trustlocal`、`evict_bug_nogate` | 違反 | `MemCorrect` |
| `evict_bug_omitevicted`、`evict_bug_ckptpending` | 違反 | `CkptCorrect` |
| `brtxn_design` | 通過 | — |
| `brtxn_bug_txnfrombase` | 違反 | `ChildCorrect` |
| `brtxn_bug_exactforparent` | 違反 | `ParentCorrect` |
| `manifestgc_design` | 通過 | — |
| `manifestgc_bug_headfirst` | 違反 | `HeadResolves` |
| `manifestgc_bug_sibling` | 違反 | `PublishedChain` |

`s3wal_design` は 32 コアで約 1.5 分（約 300 万状態）、`s3wal_design_nofsync` は約 3 分（約 380 万状態）かかる。`run.sh` は `-noGenerateSpecTE` を付けて実行するので、反例は `out/<設定名>.log` にだけ出て、`<Module>_TTrace_*` のファイルは残らない。

### S3Wal.tla の要素

| モデルの要素 | 設計 |
|---|---|
| `Cut` / `Land` / `Receive` / `Resend` / `DropResp` | チャンクの切り出しと条件付き PUT、S3 での適用、応答（412 はチェックサムで照合）、再送・ヘッジ、応答の喪失 |
| `Ack` | S3 永続化 LSN 以下のコミットへの成功応答 |
| `PublishCkpt` | S3 チェックポイントの公開 |
| `Crash` / `DiskLoss` | プロセスの停止（送信中の要求は残る）、ディスクの交換 |
| `BeginTransfer` → `PickTarget` → `ScanStep` → `CreateEpoch` → `Prepare` → `Activate` | 転送の T1〜T6（`PickTarget` が T2 の `tgen` の確認） |
| `DeleteSeal` | 旧エポックの封印の削除（`SealsDeletable` のときだけ） |

### 抽象化して省いたもの

- 読み取りの隔離とリース、読者の登録、マニフェストの連鎖、standby の適用、LSN のパディング、マルチパート、範囲キャッシュ
- WAL の GC（封印の削除だけは `s3wal_bug_sealgc` で扱う）
- レコードの中身。レコードは一意な ID で、別の履歴が同じに見えることはない
- 切り出しの方針。`Cut` は任意の時点・任意の範囲を選べるので、適応型の切り出しとヘッジはモデルの振る舞いに含まれる

## ストレージ / MVCC / WAL v9 / 分散シャッフルのモデル（`FV-07`）

ローカル永続化・GC・分散 gRPC シャッフルに関するモデルと設定（`mvccgc_*`、`oolgc_*`、`walv9_*`、`flock_*`）。

| 設定 | 対象モデル | 期待 | 落ちる不変条件 |
|---|---|---|---|
| `mvccgc_design` | `MvccGc.tla` | 通過 | — |
| `mvccgc_bug_empty_snap` | `MvccGc.tla` | 違反 | `SnapshotConsistent` |
| `mvccgc_bug_undurable` | `MvccGc.tla` | 違反 | `UndurableChainRetained` |
| `oolgc_design` | `OolBlobGc.tla` | 通過 | — |
| `oolgc_bug_pre_scan_only` | `OolBlobGc.tla` | 違反 | `LiveBlobsExist` |
| `oolgc_bug_no_cutoff_epoch` | `OolBlobGc.tla` | 違反 | `LiveBlobsExist` |
| `oolgc_bug_unlink_before_ckpt` | `OolBlobGc.tla` | 違反 | `CkptBlobsExist` |
| `oolgc_bug_ignore_pins` | `OolBlobGc.tla` | 違反 | `PinnedSegsExist` |
| `walv9_design` | `WalV9.tla` | 通過 | — |
| `walv9_bug_no_seal` | `WalV9.tla` | 違反 | `CommittedBlobsIntact` |
| `walv9_bug_seal_mismatch` | `WalV9.tla` | 違反 | `CommittedBlobsIntact` |
| `walv9_bug_recycle_early` | `WalV9.tla` | 違反 | `CommittedBlobsIntact` |
| `flock_design` | `FlockExchange.tla` | 通過 | — |
| `flock_bug_no_attempt_fence` | `FlockExchange.tla` | 違反 | `NoAttemptContamination` |
| `flock_bug_stale_topology` | `FlockExchange.tla` | 違反 | `TopologyReadyBeforeQuery` |
| `flock_bug_partial_ack` | `FlockExchange.tla` | 違反 | `ShuffleConservation` |

## LambHashBuild.tla とハッシュ構築の公開（P3a）

[PipelineGraph::Verify](../executor/detail/pipeline/pipeline_ir.cpp) が書き手と探索側の状態と結果番号を照合済みの等値ハッシュ結合を一つ扱う。
ワーカーごとに 0 行か 1 行を割り当て、行をワーカー番号で識別する。2 ワーカーの全 4 通りを各世代で選び直す。
空の構築側にも同じ公開手順が必要になる。

1. `Return` と `JoinWorkers` が全ワーカーの終了と成功を確認し、結果 2（`kDone`）を確定する。退避の書き込み待ちはシンクに残り得る。
2. [OocHashBuildSink](../executor/detail/pipeline/ooc_hash_join_sink.cpp) の `Combine` で常駐行と退避待ちを集める。最終化中の予算不足でも `Spill` が常駐行を退避待ちへ移す。`FinishBucket` で読み出せる区画が確定し、退避待ちが空になれば `Finalize` が成功できる。
3. `Publish` が結果 3（`kReady`）を一度だけ公開する。ワーカー、統合、退避、最終化の失敗と、公開直前までに実行側が確認したキャンセルは公開を阻止する。
4. `Probe` は直列・並列の探索と多重度準備の共通の読み取り許可を表す。`Reenter` は同じ領域の再実行ごとに新しい `OocHashJoinContext` を使う。`published` は検査用の履歴で、前の実行が公開した行を保存しても新しい実行の読み取り権限にはならない。

正常系は 2 世代で安全性とデッドロックの有無を検査する。`EventuallyFinished` は、実行可能な遷移を永遠に先送りしないという弱公平性の下で、最後の世代も探索・失敗・キャンセルのいずれかに到達することを表す。
無故障の `SuccessSpec` では Cancel、Fail と Return の error を除外し、最後の世代の公開と読み取りを `FinalRead` で要求する。
各世代でワーカーの返却と区画ごとの退避・確定は各一度に限られるため、無限に競合する処理はない。`NoAbortSpec` でワーカーの error だけを許すと、終了しても探索できない反例が得られる。
キャンセル後のワーカー停止と合流は一つの操作にまとめた。C++ のメモリ順序、退避データの符号化やバイト数、L1a の再計画と世代をまたぐハッシュ表の再利用は扱わない。

| 設定 | 検査する変更 | 期待する結果 |
|---|---|---|
| `hashbuild_design` | 上記の公開手順 | 全条件が成立 |
| `hashbuild_design_success` | 無故障時に最後の世代を読み取る | `FinalRead` 成立 |
| `hashbuild_bug_worker_error` | ワーカーの失敗を許し、成功を要求する | `FinalRead` 違反 |
| `hashbuild_bug_publish_failed` | 失敗後も段階を問わず公開を許す | `NoFailedPublication` 違反 |
| `hashbuild_bug_probe_build` | 構築中に公開検査も省いて読み取る | `ReadyBeforeProbe` 違反 |
| `hashbuild_bug_early_done` | 一部のワーカーが終了した時点で完了とする | `DoneAfterSuccess` 違反 |
| `hashbuild_bug_failed_worker` | ワーカーの失敗を無視する | `DoneAfterSuccess` 違反 |
| `hashbuild_bug_lost_spill` | 未確定の退避区画を残して最終化する | `CompleteImage` 違反 |
| `hashbuild_bug_cancel` | 最終化後のキャンセルを無視して公開する | `NoFailedPublication` 違反 |
| `hashbuild_bug_early_publish` | 空入力のとき統合だけで公開を許す | `FinalizedBeforeReady` 違反 |
| `hashbuild_bug_duplicate` | 同じ世代で二度の公開を許す | `PublishedOnce` 違反 |
| `hashbuild_bug_early_read` | 最終化済みなら公開前でも読む | `ReadyBeforeProbe` 違反 |
| `hashbuild_bug_stale` | 前回の公開で今回の読み取りを許す | `SameGeneration` 違反 |

```sh
cd tlaplus
./run.sh hashbuild_design hashbuild_bug_lost_spill hashbuild_bug_stale
```
