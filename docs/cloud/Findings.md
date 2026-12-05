# docs/cloud レビュー指摘事項

- 日付: 2026-12-05
- 対象: `docs/cloud/` の README.md・workflows.md・operations.md・bulk-import.md・flock.md
- 照合先: `docs/primary-s3.md`、`docs/s3-branching.md`、`cloud/README.md`（aws-emulator 版の実装）
- 行番号はレビュー時点のもの

## A. 方針レベル

### A1. flock が「分散実行は並列スキャンまで」の方針を越えている

当面の方針は「分散実行は最大でも並列スキャンまでに留め、分散シャッフル（JOIN のスキュー対策など）までは手を広げない」。flock.md の大半はこの範囲の外を扱っている。

- broadcast / hash shuffle による分散 INNER JOIN（§INNER JOINに進むときの追加仕様）
- predicate transfer の生成・配布・適用
- ホットキー42を分割するスキュー対策、保存した shuffle からの適応実行（§通信契約の固定範囲とJOINのスキュー対策）
- Lambda への走査配布（§述語付きCOUNTをEC2とLambdaのどちらで走査するか）

**文書の中でも食い違っている。** flock.md 43行目は「分散JOIN、window、順序依存集約も当初は同じ固定時点で単一ノード実行」としている。一方、320行目は「初版のCOUNTと固定配置JOINにライブ移送用RPCは要らない」と、初版に JOIN が入る前提で書いている。

**提案:** 初版の範囲を「走査・絞り込み・射影・部分集約・Gather」と明記する。JOIN・スキュー対策・適応実行・Lambda は「将来」の節か別文書に分ける。

### A2. 保持契約で、下位仕様の書き換えが済んでいない

- README.md 29行目は「容量制約は既存の『Hを唯一の調整値とする』方針を変更する提案であり、採用時には下位仕様の保持契約も更新する」としている。
- 一方、workflows.md・operations.md・実装は、容量制約をすでに前提にしている。s3-branching.md 9行目（§0）は「履歴の保持期間 H を、ただ 1 つの調整値にする」のまま変わっていない。

意味の上での矛盾:

- operations.md §履歴の予算の手順1は「まず期間から左端の候補を求め、容量超過なら古い復元可能区間から左端を進める」。つまり容量が期間に優先し、H は保証ではなく上限になる。s3-branching §8.1 は「戻せる範囲 = [max(retained_from, now − H), head]」と約束している。
- s3-branching §8.3 では、H の縮小は取り消せない変更として明示的な確認を求める。容量制約では、WAL の増加だけで左端が自動的に進み、利用者の確認を経ずに履歴が失われる。
- 設定名がそろっていない。設計では `history_window_seconds` / `max_history_wal_bytes`、実装（`cloud/schema.sql`）では `history_seconds` / `wal_limit`。
- operations.md 40行目の「『最大バックアップ日付』はここでは相対期間と解釈する」が指す「最大バックアップ日付」は、どの文書にも定義がない。

**提案:** 採用するなら s3-branching §0・§8 を改訂する。期間と容量のどちらを優先するか、および容量によって縮むときの通知・確認の扱いを決める。設定名は一つに統一する。

## B. 設計の矛盾・未定義

### B1. endpoint と binding（接続名）の関係がはっきりしない

- workflows.md 46行目以降: 「安定ホスト名は不変のendpoint ID（復元で切り替える接続名ではbinding ID）に対応する」。
- s3-branching.md §6.3 手順4（191行目）: 復元時に「エンドポイント `prod` の接続先も同じ CAS で X にする」。つまり endpoint もブランチを移る。

未定義の点:

- 分岐した直後の子が持つのは `ep-…` のホスト名だけなのか、すべてのブランチに binding があるのか。
- 停止・再開は endpoint に対する操作だが（workflows.md の「接続」「停止」「再開」の行）、復元のあとに生き残るのはどちらのホスト名か。

### B2. 冪等キーの記録が2か所にあり、範囲も食い違う

| 場所 | 一意の範囲 | 保持 |
|---|---|---|
| 管理DB `request_keys`（operations.md 8行目） | 組織・クライアント・キー | 未定義 |
| S3 `idempotency/`（s3-branching.md §10.3、470行目） | プロジェクト・クライアント・キー | 完了から少なくとも24時間 |

- 同じキーを別のプロジェクトで使うと、管理DBでは409、S3では受理と判定が割れる。
- operations.md は「S3操作の段階と再送結果は既存の operations/ と idempotency/ が正本」としている。ところが同じ文書の手順1では「管理DB内の一取引で要求…を保存」しており、どちらが409を決めるのかが読み取れない。

### B3. 「スナップショットID」という受け渡し方が下位仕様にない

- bulk-import.md 3行目は「完了時に一つのスナップショットIDを受け取り」。ところが7行目では、既存ツリーへの追加の結果は「同じツリーの新しい子ブランチ」の公開である。
- flock.md 7行目は `point_id` または `snapshot_id` を受け付ける。96行目の例 `"snapshot_id": "snap-orders"` は、s3-branching §3 の ID 形式（`sn_` + 26文字）にも、「名前を ID にしない」という規則にも反する。
- s3-branching で利用者が渡すのは `point_id` と復元点（`rp_`）。`sn_` は復元点にぶら下がる内部の識別子である。

**提案:** 受け渡しは `point_id` か復元点のどちらかに統一する。

### B4. 「作成直後は空DB」とバルク挿入が両立しない

README.md 27行目は「ツリー…作成直後は空DBのスナップショットとそこを指す main だけを持つ」。bulk-import.md の新設経路は、データ入りの genesis でツリーを作る。README に「通常の作成では」と限定を付ける必要がある。

### B5. flock の pin がどの種類なのか決まっていない

s3-branching の pin は2種類ある。

- 期限付き（point・プレビュー・操作）: リースの失効で外れる。
- 期限なし（子の分岐区間・復元点）: 明示的な操作でしか外れない（§9.2 規則7、429行目）。

flock.md 8行目の「flockのpin」はどちらにも当たらない。

- リースで管理するなら、コーディネータが落ちたときに保護が外れる。
- 期限なしにするなら、孤児の pin が残る。
- 容量 GC で「削除不能な量」としてどう数えるかも未定。

### B6. Lambda が README の前提と運用設計から外れている

- README.md 3行目の前提は「単一リージョンのEC2とS3 Standard」で、Lambda は入っていない。
- operations.md の S3 権限分離（読み取り・WAL書き込み・GC削除）にも、配置予約の表（pools・hosts・allocations）にも、Lambda の実行ロールや同時実行枠の勘定がない。
- bulk-import.md の公開サンプル（`coiled-datasets`、`redshift-downloads`）が設置先と別のリージョンにある場合、リージョン間の転送費と遅延が前提と合わない。各バケットのリージョンは確認が必要。

### B7. スケジューラの容量予約にインポートと flock が入っていない

operations.md 32行目のスケジューラが容量を割り当てる対象は「復元・合成・spill」だけである。`tinylamb_import` の worker（bulk-import.md）と、flock の N台一括予約（flock.md 9行目）は含まれていない。

## C. 細かい点

- **flock 末尾の業務DBの節は範囲外:** 「業務DBのCOMMIT応答を受ける前にクライアントが落ちた場合」（575行目〜）は、クライアント側アプリの冪等な加算パターンで、flock の仕様の範囲外。付録か別文書へ移す。
- **接続URIの例の DB名:** workflows.md 46行目の例 `…:5432/app` で、経路を TLS SNI で選ぶ設計（operations.md §配置・接続・隔離）では DB名 `app` に意味がない。実装は DB名（route UUID）で経路を選んでおり、設計と食い違う。SNI を送らない古いクライアントは拒否されることも明記する。
- **「スナップショットを作成」の意味のずれ:** workflows.md と s3-branching では `synthesized` を合成する操作。`cloud/README.md` 19行目（実装）では、エンジンの checkpoint として実体化する操作になっている。
- **停止したプレビューの TTL:** プレビュー用の endpoint を停止した場合に TTL と pin がどう扱われるか、定義がない。
- **時刻のオフセット:** workflows.md 3行目は「時刻はAPIではUTC」、s3-branching は末尾が `Z` でない時刻を `422 invalid_timestamp` で拒む。実装（`cloud/service.py` の resolve）は任意のオフセットを受け付ける。

## D. 確認済み（問題なし）

docs/cloud から張られている相対リンクを確認した。調べた範囲では、`lean/flock/*.lean`（11本）、`executor/detail/pipeline/pipeline_ir.hpp`、`executor/detail/ooc/chunk_codec.hpp`、`table/table_statistics.hpp`、`docs/executor/80-window-recursion-distribution.md`、`docs/page_format.md`、`docs/recovery_invariants.md`、`docs/environment_variables.md` はいずれも実在した。
