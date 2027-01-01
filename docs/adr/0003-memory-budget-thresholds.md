# メモリ予算の階層・しきい値・最小メモリ

Status: accepted（2026-11-16 決定、2026-11-17 P1 実装済み: `common/memory_budget.*`。比率は初期値で実測後に見直し可）
決定者: 最小メモリはユーザー。それ以外はユーザーの委任による Claude の判断
関連: [`ooca-v2.md`](../../ooca-v2.md) §1.4、§4 D1、§5.1

## 背景

現行の `ProcessMemoryBudget`（`common/memory_budget.*`）は次の値を持つ。

- 上限 `M`: `TINYLAMB_MEMORY_LIMIT_BYTES`、既定 `min(16 GiB, max(1 GiB, phys / 2))`（ホスト/cgroup 物理メモリが取得不能な場合は 16 GiB、`auto` 時は `max(1 GiB, phys / 2)` で 16 GiB 下限なし）
- 追跡量のソフト上限: `M` の 80%
- RSS による打ち切り: `M` の 87.5%
- `kStorage` の上限 `min(4 GiB, M/4)`、`kColumnar` の上限 `min(8 GiB, M/2)`（ただし `TINYLAMB_MEMORY_LIMIT_BYTES=auto` で自動スケールされた場合は 4 GiB / 8 GiB キャップを外し、それぞれ `M/4`・`M/2` を使う）、`kQuery` は上限なし

これとは別に `QueryMemoryBudget`（`executor/detail/query_memory.hpp`）がプロセス全体の
シングルトンとして実行用の上限を持つ。上限が 2 か所にあり、プール間で回収する仕組みが無い。
強制予約（確保した後で加算する）が非テストコードに 7 箇所ある。

元の設計（`ooca.md`）は「管理対象 85%、RSS が 90% で緊急退避」としたが、未追跡分に 15% を
見込みながら 5% 増えただけで緊急退避が走る値であり、現行コードの値とも合っていなかった。

## 決定

### 境界

| 境界 | 値 | 動作 |
|---|---|---|
| `M_t`（追跡量のソフト上限） | `0.80 M` | `respect_soft_limit=true`（通常予約）の上限。超える予約は失敗する。なお `respect_soft_limit=false` 経路（storage / tx / recovery 等の必須課金）は実効上限をハード `M`（RSS 上限 `0.9375 M`）とし、さらに emergency / untracked 台帳は別枠で加算されうる |
| RSS 警戒 | `0.875 M` | 新規の予約を失敗させ、回収フックを呼ぶ |
| `M` | `1.0 M` | 超えてはならない。超えたら不具合として調べる |

現行の値をそのまま使う。変えるのは、これを唯一のしきい値にすることである。

### プール

- プールは `storage` / `columnar` / `query` / `tx` の 4 つを維持する（独立プールは新設しない）。
- 各プールに**下限**（他のプールに奪われない量）を持たせる。下限の合計は `M_t` 以下。
  残りは全プールで共有する。
- 下限の初期値は `M_t` に対して `storage` 25%、`query` 25%、`tx` 5%、`columnar` 0%
  （カラムナは純粋なキャッシュとして扱う）。
- `kColumnar` 内に予約優先度 `MemoryReservePriority`（`kNormal` / `kHigh`）と
  **高優先度保護枠**を設ける（`ColumnarHighPriorityUsed()` は `ColumnarUsed()` の内数）。
  - `kHigh` は JIT コードおよび JIT メタデータ用、`kNormal` はテーブル/カラムキャッシュ等の一般利用。
    `kColumnar` 以外のプールにおける `kHigh` は `kNormal` と同一に扱う。
  - 保護枠の算出式: `col_cap >= 16 MiB && soft_limit >= 64 MiB` のとき
    `min(64 MiB, col_cap / 4, soft_limit / 32)` を
    `SatSub(soft_limit, storage_floor + query_floor + tx_floor)` でクランプする
    （それ未満または無制限 `M = 0` では `0`。参考値: `M = 1 GiB` で `25.6 MiB`、`M = 16 GiB` で `64 MiB`）。
  - `(kColumnar, kNormal)` は未使用保護枠を侵害できない（プール上限・ソフト上限の双方から差し引く）。
    他プール（`kStorage` / `kQuery` / `kTx`）の `respect_soft_limit=true` 予約も
    `SumOtherPoolFloors(pool, true)` を通じて未使用保護枠を保護する
    （`kColumnar` 下限とは重複するため `max` を取る）。
  - 起動時および算出値と一致する `ApplyConfigForTest`（derived モード）では、
    `SetPoolCapForTest` / `SetPoolFloorsForTest` の変更に追従して保護枠を再計算する。
    `ResetForTest` や `SetColumnarHighPriorityReserveForTest` で明示指定した場合は固定する。
- `TlcsFile` のストリームキャッシュ登録は `respect_soft_limit=true` で予約し、
  ソフト上限と `kHigh` 保護枠を侵害しない。
- 既存の `TINYLAMB_BUFFER_POOL_BYTES` と `TINYLAMB_COLUMNAR_CACHE_BYTES` は、上限の意味のまま残す。

### 回収

予約が通らないときは、次の 5 段階の `ReclaimStage` 順で回収を試み、最後まで通らなければ予約の失敗を返す。

1. `kColumnar`: テーブル/カラムデータキャッシュ（`TlcsFile`、`TableIncarnation`。
   共通の LRU ティック `TableIncarnation::NextRecencyTick()` を共有する）
2. `kQueryMetadataCache`: クエリメタデータキャッシュ
   （`ParseCacheState`、`PreparedPlanCache`、`TemplateCacheState`、`ScanFilterCache`）
3. `kCleanStorage`: クリーンなストレージページ・ブロックキャッシュ
   （`PageManager`、`LsmBlockCache`）
4. `kCodegen`: コンパイル済み JIT コード（`JitCacheRegistry`）
5. `kSpillableQuery`: 実行中の回収可能な演算子
   （`QueryMemoryGrant`、Phase 0 `kTrimUnused` → Phase 1 `kRequestSpill`、[ADR 0004](0004-query-memory-grants.md)）

呼び出し元ごとの回収範囲は次のとおり。

- `(kColumnar, kNormal)`: プール上限不足時は `{kColumnar, kQueryMetadataCache}`、
  ソフト上限/RSS 超過時は `{kColumnar, kQueryMetadataCache, kCleanStorage}`
  （ただし非 RSS 超過時かつ `kStorage` 下限が正のときは、`kCleanStorage` の回収目標を
  `SatSub(StorageUsed(), PoolFloorBytes(kStorage))` に抑え、`kColumnar` が稼働中の
  `kStorage` を下限未満へ押し下げないようにする）。
  **`kCodegen` および `kSpillableQuery` は絶対に回収しない。**
- `(kColumnar, kHigh)`: プール上限不足時は `{kColumnar, kQueryMetadataCache, kCodegen}`、
  ソフト上限/RSS 超過時は `{kColumnar, kQueryMetadataCache, kCleanStorage, kCodegen, kSpillableQuery}`。
- `kQuery` / `kStorage` / `kTx`: プール上限不足時は当該プールを解放できるステージ
  （`kStorage` は `kCleanStorage` のみ）、ソフト上限/RSS 超過時は全 5 ステージ。
- **純 RSS 超過時の `kSpillableQuery`（`stage_from_rss && live_tracked_need == 0`）**:
  未使用付与クレジットの削減では RSS が下がらないため Phase 0（`kTrimUnused`）のみをスキップし、
  Phase 1（`kRequestSpill`）を実行して常駐使用量のある演算子（`used_bytes > 0`）へスピルを要求する
  （末尾の `ReleaseFreeHeapToOs()` と組み合わせて実 RSS を下げる。未使用クエリはトリムもスピルもしない）。

純 RSS 超過時の回収と `resident_mmap_` 返却:

- `check_rss_pressure_` が有効で `rss_now + bytes > RssWarnLimit()` のとき、
  `ReclaimCallContext::from_rss_pressure = true` を設定する。
  追跡量のソフト上限不足（`tracked_target`）とライブの RSS 超過量
  （`rss_deficit(r) = r >= rss_warn ? SatAdd(r - rss_warn, bytes) : SatSub(bytes, rss_warn - r)`）を分離して保持し、
  各ステージの目標を `stage_target = max(live_tracked_need, live_rss_need)`、
  `stage_from_rss = live_rss_need > 0` として再計算・`tl_reclaim_ctx` 更新する
  （RSS が警戒線を下回った後の後続ステージは余計な RSS 再サンプリングや `ReleaseFreeHeapToOs()` を行わない）。
- `from_rss && hooks_ran` の記述をコードに合わせて是正: `stage_from_rss && hooks_ran` の各ステージ直後は、まず `SampledRssBytes(true)` を実行して予約を再試行する。
  `platform::ReleaseFreeHeapToOs()`（および 2 回目の `SampledRssBytes(true)`）は
  `freed > 0 || total_used` が低下したときのみ呼び、20 ms の purge クールダウンを温存する。
- `TlcsFile::EvictDecodedCacheForReclaim` は `freed < target_bytes || from_rss_pressure` のとき、
  `resident_mmap_` を次のように扱う。追跡量は減らないため `Size()` は `freed` に加算しない。
  - `from_rss_pressure == true`: ピン止めの有無に関係なく `MemoryMap::AdviseDontNeed`
    （POSIX では `MADV_DONTNEED`、Windows は no-op）でクリーンなファイルマップページを OS へ返し、
    マッピング自体は保持する（アンマップと同じだけ RSS が減る）。ただし `AdviseDontNeed`
    は追跡バイト数を `0` 返すため、`InvokeReclaimStage` がより新しい（ホットな）ファイルへ進む前に
    `SampledRssBytes(true)` を再取得し、古いファイルや追跡キャッシュの回収で既に
    `live_rss <= RssWarnLimit() - max(target_bytes, Limit() / 8)` を満たしていれば `AdviseDontNeed` を省略する。
  - 追跡量だけの不足（`!from_rss_pressure`）: `freed < target_bytes && resident_mmap_.use_count() == 1`
    のときのみアンマップし、ピン止め中のマッピングには `AdviseDontNeed` しない。
    アンマップしたファイルは `ResolveMmap` がスキャンの読み取りコンテキストごとに最大 1 回、
    `AlwaysSpill` でなく `UnderMemoryPressure()`（追跡量のソフト上限・RSS 警戒線）でもなく、
    `ColumnarUsed() - ReclaimableColumnarBytesEstimate()`（回収で解放できないピン等）が
    `kColumnar` 実効上限の 3/4 未満のときに
    `EnsureResidentMmap` で再マップする。マップは `kColumnar` に課金しないため他テーブルを追い出さず、
    圧迫中は再マップしないので同じ圧迫下でのマップ/アンマップの往復も起きない。

エポックベースの JIT 再試行:

- `ProcessMemoryBudget::ColumnarReleaseEpoch()` は `Release(kColumnar, ...)` および
  `kCleanStorage` 以外のキャッシュステージで `reclaimed_stage > 0` のときにインクリメントする。
  `from_rss_pressure` 下のゼロバイト `kColumnar` 回収パスでは、持続的な回収不能 RSS 圧迫下での
  再コンパイル暴走を防ぐため、ステージ後の `SampledRssBytes(true)` がステージ前の RSS を
  実際に下回った（`rss_after < rss_before`）場合のみインクリメントする。
- `LazyKernelFamily` / `EnsureCompiledSlot` は `CurrentJitRetryEpoch()`
  （`g_jit_reclaim_epoch + ColumnarReleaseEpoch()`、`0` と `UINT64_MAX` のセンチネルを回避）を用いて
  一時的な予算不足後の再試行を判定する。

回収フックは待たない。ラッチは `try_lock` で取り、取れなければその対象を諦める。
待つのは予約側に限る: `TlcsFile` のフックはスキップしたラッチをスレッドローカルに数え、
`ReserveColumnarWithReclaim`（`PinBlockColumns` / `PinBlockColumn` と FOR/BP ピンバッファ用、`TlcsFile` のロック非保持で呼ぶ）は
失敗した `kColumnar` 予約を、自身の回収パスが他スレッド保持のラッチをスキップしたとき、
または パス中に `ColumnarReleaseEpoch()` が進み（`kColumnar` の解放か、ステージの回収があった）
かつ `ReclaimableColumnarBytesEstimate()` がまだ要求量以上のとき（解放した分を他スレッドに取られた）だけ再試行する
（最大 64 回、yield / 最大 1 ms スリープのバックオフ、ステートメントタイムアウト・キャンセルで打ち切り）。
並列ワーカー同士の回収競合だけによる偽の `kMemoryLimitExceeded` を防ぎ、
本当に追い出せるものが無いパス（注入失敗や、フックが追い出せない `used_bytes` ヒント。
例: 他プールの圧迫下でピンされたキャッシュ）は、推定値が要求量以上でも即座に失敗する。

`kColumnar` 限定回収と回収可能バイト推定:

- `TryReserveReclaimingColumnar(pool, bytes, priority)`（`noexcept`）は
  `TryReserveWithReclaim` と同じライブ目標計算・`tl_reclaim_ctx` 更新・RSS 再サンプリング・条件付き purge を共有しつつ、
  **`ReclaimStage::kColumnar` のみを実行する**（`kQueryMetadataCache` / `kCleanStorage` / `kCodegen` / `kSpillableQuery` は呼ばない）。
  `kColumnar` 以外のプール上限不足は即座に失敗し、注入故障を消費せず、最終の無条件 purge もスキップする。
  `kColumnar` フックは `try_lock` のみのため、`QueryMemoryGrant` 関連ロック保持下からでも呼び出せる。
- `ReclaimableColumnarBytesEstimate()` は `kColumnar` フックが `RegisterReclaimHook(..., used_bytes)` で公開する
  `std::shared_ptr<const std::atomic<size_t>>` ヒントの合計を `ColumnarUsed() - ColumnarHighPriorityUsed()` でクランプした下界を返す。
  `TlcsFile`（各キャッシュ合算、`meta_reserved_bytes_` と未追跡 `resident_mmap_` は除外）と `TableIncarnation` がこのヒントを維持する。
  未指定フックやピン留め済み領域、未追跡 `resident_mmap_` は `0` として扱う。

未使用下限の可逆貸出（`QueryMemoryGrant` および回収可能 `kColumnar`）と固有枠保護:

- `QueryMemoryGrant` の付与クレジット（`TryReserveGrantBytes` / `TryReserveGrantBytesWithReclaim` / `GrantPoolMaxBytes` / `GrantReserveHeadroom`）は、
  未使用の `kStorage` / `kTx` 下限を借用できる。`kColumnar` 下限と未使用 `kHigh` 保護枠は絶対に貸し出さない。
  `kQuery` / `kStorage` / `kTx` の `EffectivePoolMaxBytes` およびプランキャッシュが参照する `MaxGrantFromEnv()` の意味は変更しない。
- `(kColumnar, kNormal)` は、**`ReclaimStage::kColumnar` の非空回収フックが 1 件以上登録されているあいだ**に限り、
  未使用の `kStorage` / `kQuery` / `kTx` 下限を `SoftLimit()` および `ColumnarPoolLimit()` の範囲内で可逆借用できる
  （`kHigh` 保護枠は差し引き、`kHigh` 予約自体は他プール下限を借用しない。フック未登録時は従来の固定下限差し引きを維持する）。
  この間 `EffectivePoolMaxBytes(kColumnar)` は他プールの `min(PoolFloorBytes(k), PoolUsed(k))` のみを差し引き
  （他プールが下限を超えて一時バーストしても `SoftLimit() - sum(other_floors)` 未満には落ちない）、
  実予約時は `SoftLimit()` と未使用 `kHigh` 保護枠を厳守する。
- 各プール自身の未使用固有枠内（または `(kColumnar, kHigh)` の未使用保護枠内）の予約は、
  `total_used + 未使用下限` を変えないため貸出対象 3 プール（`kStorage` / `kQuery` / `kTx`）の未使用下限を二重計上しない。
- **制約（ADR-0003 適用範囲の注意点）**: 貸し出された下限がクエリまたは `kColumnar` キャッシュにより**使用中**のあいだ、
  非回収の `kStorage` / `kQuery` / `kTx` `TryReserve` / `TryReserveNoFault` および `CanReserve` は自身の固有枠内であっても失敗しうる。
  回復は `TryReserveWithReclaim`（または `QueryMemoryGrant` の `TryReserveReclaimingColumnar`）を通じた協調回収で行う:
  - `!columnar_only` の `ReserveReclaiming` 先頭で `RevokeLentFloor` を実行し（RSS 超過時は早期 return）、
    `ReclaimCallContext::revoke_lent_floor = true` のもと `kSpillableQuery` Phase 0（`kTrimUnused`）のみを呼んで
    未使用付与クレジットを `64 KiB` 下限なしに **`0` バイトまで**トリムして再試行する（スピルやキャッシュ追い出しは行わない）。
  - それでも足りない場合のみ通常のステージ回収へ進み、`ReclaimStage::kColumnar` で `kColumnar` キャッシュを追い出し、
    最終的に `kSpillableQuery` Phase 1（`kRequestSpill`）でクエリがスピルして下限を返還する。
- `kHigh` / `kNormal` 固有枠保護の無競合化:
  - `columnar_high_prio_used_` に加えて `kNormal` 分の `columnar_normal_used_` を管理する
    （予約時は `share_claims_` 解放前に publish、解放時は `pool_used_` 減算前に saturating 減算）。
  - `share_claims_[0..4]`（4 プール下限＋`kHigh` 保護枠）で進行中の固有枠予約を登録し、
    `UnusedFloorShare` は `min(floor - PoolUsed - claimed, SatSub(floor - ColumnarHighPriorityReserve(), columnar_normal_used_ + claimed))`
    として `columnar_high_prio_used_` を読まずに算出する。
  - `SoftLimit` / プール上限超過の不可能要求は `share_claims_` 登録前に弾き、
    登録値は `min(bytes, share)` でクランプしてオーバーフローや偽拒否を防ぐ。

### クエリ終了時のヒープ返却

- `QueryMemoryGrant::ReleaseGrant` は予約を返した後（ロック非保持）に
  `ProcessMemoryBudget::MaybeTrimHeapAfterQuery(granted)` を呼ぶ。
  `granted < kHeapTrimMinQueryBytes`（16 MiB）の小さなクエリは RSS を読まずに即座に戻る。
- 返却（レート制限付き `platform::ReleaseFreeHeapToOs()`）は次をすべて満たすときに限る:
  `/proc/self/statm` の総 RSS が RSS 警戒線の 3/4 以上、かつ匿名 RSS
  （statm の resident − shared）が追跡量を `HeapTrimSlackBytes(M) = max(256 MiB, M/16)`
  （`M = 0` なら 1 GiB）より多く上回る。RSS 警戒線から遠いプロセスは返却とその後の
  再フォールトを払わない。
- glibc の `mallopt(M_MMAP_THRESHOLD / M_TRIM_THRESHOLD, 512 MiB)`（`database/database.cpp`）は維持する。
  TPC-H SF=10（16 GiB）で 8/16/32 MiB を測ったが Peak RSS は 7.75 GiB から 0.2〜0.3 GiB しか
  下がらず（大半は追跡済みの列キャッシュとマップ済みファイル）、上の条件付き返却の方が
  4 GiB 制約下の RSS 超過（TPC-DS q67）を抑えた。

### 予約のしかた

- メモリを確保する前に予約する。ベクタやハッシュ表を伸ばすときは、新しい領域の分を先に予約する。
- 予約は 64 KiB〜1 MiB の単位でまとめて取り、スレッドごとに小分けにする。
- 必ず成功しなければならない小さな確保（エラー経路、カタログ、リカバリ）は、専用の小さな
  予備プールから払う。強制予約はこの用途だけに残し、呼び出し箇所を lint で固定する。

### 追跡漏れ

「RSS − 追跡量」を常時計測する。`0.075 M` を超えたら追跡漏れとして直す。

### 最小メモリ

サポートする最小の `M` は **1 GiB**。空の DB で `SELECT 1` を実行したときの最大 RSS は
約 42 MiB（CLI、Linux x86-64、32 論理 CPU、2026-11-16 実測）で、固定費は障害にならない。
負荷中の追跡漏れを `0.075 M`（1 GiB で約 77 MiB）に収められない場合は、比率を緩めずに
最小の `M` を 2 GiB に上げる（4 GiB までは許容されている）。

## 保証しないこと

OS の OOM Killer を確実に避けることは保証しない。RSS のサンプリングは間引かれており
（256 回に 1 回、または 2 ms ごと）、cgroup の下ではページキャッシュも数えられる。
保証するのは通常の `respect_soft_limit=true` 予約が `M_t`（`0.80 M`）を超えないことまでであり、`respect_soft_limit=false` 経路（storage / tx / recovery の必須課金、上限 `M`、RSS ハード上限 `0.9375 M`）や emergency / untracked 台帳を含めた追跡合計は `M_t` を超え `M`（および予備枠分）まで達しうる。
また、`QueryMemoryGrant` や回収可能な `(kColumnar, kNormal)` キャッシュへ貸し出された下限が使用中のあいだ、非回収の `TryReserve` / `CanReserve` は失敗しうるため、固有枠の回収には `TryReserveWithReclaim`（または `TryReserveReclaimingColumnar`）を用いる（上記「未使用下限の可逆貸出」を参照）。

## 検討した案

| 案 | 採否 |
|---|---|
| 85% / 90%（元文書） | 不採用。上記のとおり定常的に緊急状態になる |
| プールごとに固定の割り当てだけを持ち、共有しない | 不採用。OLTP と OLAP でストレージと実行の比率が大きく変わる |
| RSS だけで制御する | 不採用。サンプリングの遅れの間に上限を超える |

## 影響

- `QueryMemoryBudget` は `query` プールを見る窓口になる（ADR 0004）。
- [`docs/environment_variables.md`](../environment_variables.md) に、プールの下限の変数を足す。
- [`docs/lock_order.md`](../lock_order.md) に「予約を呼ぶ側が保持してよいラッチ」と
  「回収フックが取ってよいラッチ」を足す。

## 見直す条件

- プール別の実測（`ooca-v2.md` の P0）が出たら、下限の比率を決め直す。
- 追跡漏れが `0.075 M` に収まらないことが分かったら、最小の `M` を上げる。

## 2026-11-17: 列キャッシュの既定上限の見直し

TPC-H SF 10のQ1では、既定2GiBの列キャッシュ上限で投影を保持できず、
毎回の準備に約2.7秒、フォールバック集約に約1.2秒を費やしていた。
保持可能な配分で同じ集約を実行すると約34msになった。
列キャッシュの既定上限を `min(8 GiB, M/2)` に変更する（`TINYLAMB_MEMORY_LIMIT_BYTES=auto` で自動スケールされた場合は 8 GiB キャップを外し `M/2` を適用する。`kStorage` も同様に `auto` 時は 4 GiB キャップ無しの `M/4`）。
総予算16GiB、追跡量80%、RSS警戒87.5%、各プールの下限は変更しない。
実効上限には他プールの下限も適用されるため、空いている共有枠を使う変更である。
`TINYLAMB_COLUMNAR_CACHE_BYTES` を指定した場合はその上限を優先する。
1GiB・16GiBの予算で、大きな投影と他プールの下限を同時に予約でき、
列キャッシュの実効上限を超える予約が失敗することをテストする。
