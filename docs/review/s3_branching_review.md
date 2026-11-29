# S3 ブランチ設計レビューと v1 API 案

対象は [S3 上のブランチと時点復元](../s3-branching.md)。同一プロジェクト内の分岐は、共有オブジェクトの寿命を制御できれば実現できる。初版はメタデータによる分岐と逐次再生を提供できる。作成の一定時間保証、親履歴の任意時点へのスナップショット再利用、並列適用の性能保証には、それぞれ追加の条件がある。以下は実装前の提案である。

## 1. 実装前に解消する指摘

| 優先度・対象 | 成立しないケース | 提案 |
|---|---|---|
| 高・§7.1、§7.4 | 時点 T の確定済みデータだけを持つスナップショットを、同じ親の T より先へ進むベースにすると、T をまたいでコミットした取引の前半が欠ける。下に実測を示す。 | ベースに用途を持たせる。初版の `exact_point` は T の読み取りと T を起点とする新しい子の初期化に限る。親の先へ進む場合は、最古の未完了取引の最初の WAL を含む `replayable` ベースを選ぶ。 |
| 高・§7.1、§9 | 子が使うベースと親の WAL を保護しても、M から T の間に install され、別の install で置き換わった TLCS・ページ対応表が回収されると再生できない。さらに親から子へ保護を引き渡す途中で、GC が双方の参照を見落とせる。 | 保護する再生区間には祖先ごとのマニフェスト、WAL、封印、途中の全 install とその参照先・範囲ダイジェスト表を含める。末尾がマニフェストで未被覆なら、後続の一覧がそろうまで元の保護を維持する。全体の引き渡し手順を後述する。 |
| 高・§5.3、§7.1 | 親 P の LSN 100 で子 X を作り、P と X が別々に進む。X の 180 を開くとき、P の 140 のベースは数値上の条件を満たすが、子に無い更新を含みうる。複数ブランチの epoch 1 には同じ LSN が存在しうる。 | 位置は `(履歴を所有する branch_id, epoch, end_lsn)` とする。親へ遡るたびに祖先側の検索上限をその分岐点で切り、ベースと再生経路の双方が対象の接頭部に属することを検証する。親を論理削除しても、子に約束した区間の系譜と参照を保存する。 |
| 高・§7.2 | 初回の `active` に空の先頭を置くと、最初のチェックポイント前のクラッシュで、子の通常の復元手順にはベースが無い。既存の子を常に分岐点 T から開くと、子自身の成功済みコミットも読み飛ばす。 | 初回は T の状態を用意し、子の ID・開始位置 T・親の確定位置を結んだ初期マニフェストを作る。`writer.json` の条件付き作成はそのキーと SHA-256 を指す。通常の再オープンは子自身の有効な先頭と封印・WAL 末尾から行う。既存の writer と二重起動しない。子の最初のコミットまで、履歴の最新位置は継承した T とする。正の T から始まる空 WAL は明示的に表す。現行の `RecoverFrom` は「チェックポイントあり・WAL ファイル長 0」を破損とするため、子の開始位置を持つローカル WAL を実装する。[初回公開と転送](../primary-s3.md)・[現在の復旧入口](../../recovery/recovery_manager.cpp) |
| 高・§6.3、§10.3 | 旧 writer を閉じた後も利用者が取り消せると、元の名前が書き込み不能のまま残る。同じ名前への復元 2 件や、遅れたランナーの再試行でも、準備した世代と異なる接続先を閉じうる。 | 名前と接続先を表す binding の ID・世代と退避名を予約する。旧 writer を閉じる権限を確定する前に取消可能期間を終える。付け替えは同じ操作 ID の予約だけができる。別ブランチ S から戻した場合、X の実際の親は解決した履歴の所有者で、退避先 B は別の役割を持つ。 |
| 中・§7.1、§8 | データのコピーがゼロでも、M の N 個の実体と C 個の WAL チャンクを個別確認すれば作成は少なくとも N+C 件に比例する。確認失敗時に同じ不変のブランチ記録のベースだけを置き換えることもできない。 | 初版は受付・登録・SQL 接続可能を別の状態にし、検査量を操作に返す。固定する T と公開する子 ID は一度決める。検証中は操作配下の試行ごとの記述子を使い、検証済みのものだけを最終の不変ブランチ記録にする。一定回数をうたうには、登録時に検査できる保持区間の証明と索引が別途必要になる。 |
| 中・§5.2、§8.1 | 同じコミット時刻が続く、あるチャンクにコミットがない、被覆上限がコミット終端ではない、H=0 のまま保証付き復元点を使う、という場合の応答が定まらない。 | 時刻は固定した正式な接頭部で「指定時刻以下の最後のコミット」に解決する。同値は履歴順で最後を選ぶ。子の時計は分岐点のコミット時刻以上から始める。空区間を処理できる累積の最後のコミット位置・時刻を索引に持たせる。H は連続した一般履歴に適用し、復元点と有効な pin は個別に到達可能とする。 |
| 中・§7.3、§7.5 | 現行の第 1 パスはコミット集合に加えて最大取引 ID とコミット済みページ破棄位置を求める。第 2 パスのページ更新は共有アロケータに触れ、LSM 更新は木の状態とロックを共有する。Lean の定理は「1 区画だけを変える」という仮定の下で成り立つ。 | 初版は GET・復号を並行化し、T で両パスを打ち切る。全区間の取引集合と破棄位置を確定した後、逐次適用する。並列適用は共有状態を含む逐次結果との比較後に有効化する。1 GiB はチェックポイント開始の目安で、再生上限には古い取引、公開待ち、ベース取得時間も効く。[復旧処理](../../recovery/recovery_manager.cpp)・[適用処理](../../page/page_manager.cpp)・[Lean の前提](../../lean/TinylambOpt/ResearchGoals/S3Durability/ParallelReplay.lean) |

### T をまたぐ取引の再現

現行ストレージを使い、取引 A が索引に `late` を書き、取引 B が `marker` を書いて先にコミットし、その終端 T でチェックポイントを取った。その後 A をコミットして再起動した。§7.4 の記述子を模擬するケースでは、既存の低水準 API `WriteFuzzyCheckpoint(T)` で再生開始を明示した。対照は通常の `CheckpointManager::WriteCheckpoint()`。両者で同じ WAL 操作を実行した。

| ベースの作り方 | T | 再生開始 | A のコミット終端 | 再起動後の marker | 再起動後の late |
|---|---:|---:|---:|---|---|
| 記述子の再生開始を T に固定 | 271 | 271 | 301 | 存在 | **欠落** |
| 通常のチェックポイント | 271 | 129 | 301 | 存在 | 存在 |

T で新しい子を開始する場合、A は子に引き継がない。元の親を 301 まで復元する場合には A が必要である。スナップショットがどちらの用途に使えるかで保持すべき WAL が変わる。

### GC と親参照の引き渡し

オブジェクト K を、親 P の通常の根から外れた後も、子 X の起動用の登録が保護しているとする。GC が X の古い先頭を読む → X が K を含む初回マニフェストを公開する → X が起動用の登録を外す → GC が P を読んで、現在の登録を差し引いて削除を確定する。この順序では K を使用中でも消せる。既存の `BranchGc.tla` は登録とブランチの参照を一つの集合として扱う。別々の S3 キーを読む実装には、引き渡しを見落とさない規則が要る。[BranchGc.tla](../../tlaplus/BranchGc.tla)・[S3 のキー単位の整合性](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel)

初版では、GC がプロジェクト一覧を読む**前に** `gc.json` の根の改訂番号を読む。子の登録・引き渡し、復元点の付け替え、履歴の保持範囲の拡大など、別のキーにある参照を新たに保護する操作は、以前の保護を残して新しい根を登録し、公開を確認した後に古い保護を外す。登録を変える各 CAS がこの改訂番号を進める。削除集合を記録する CAS では、マーク開始時の改訂番号を照合し、変わっていれば初めから読み直す。一度記録した削除集合に含まれるキーは、後で登録しても使用できない。期限のないブランチと復元点の pin は、ランナーや一時接続のリース失効では外さない。

レビュー用の 2 ブランチ・1 オブジェクトの TLC モデルで上の削除を再現した。改訂番号を検査する版は 61 状態を探索して通過した。実装試験には同じ順序を明示的に注入する。登録の更新が多い規模では、マークのやり直し回数も測る。

## 2. v1 の HTTP 契約案

名前が指す対象と履歴上の位置を分ける。SQL 接続名 `prod` には不変の `binding_id` があり、`branch_id` は復元時に切り替わる。REST のパスには不変 ID を使う。`epoch`・`end_lsn`・世代は符号なし 64 ビットの十進文字列とし、ブラウザでも下位ビットを保持する。以下のパスは `/v1/projects/{p}` からの相対パスである。

| 呼び出し | 入力と結果 |
|---|---|
| `POST /branches/{b}/points` | 時点を確定する。入力 `at` は後述の 4 形式から一つ。成功は `201`。短期の保持登録が完了した `point_id`、解決した不変位置、コミット時刻、`expires_at` を返す。 |
| `POST /branches` | `{name, point_id, open}`。`open` は `none/read_only/read_write`。恒久的な子を作る。`202` の操作に割当済み `branch_id` を含め、完了後の `GET /branches/{id}` で状態を取得する。 |
| `GET /bindings/{id}`、`PATCH /bindings/{id}` | GET は現在の `branch_id` と強い ETag を返す。PATCH はその ETag を `If-Match` に指定し、下の例に従って接続名の復元を要求する。親への合わせ直しも、親の確定済み point をこの操作に渡す。 |
| `POST /branches/{id}/endpoints`、`GET /endpoints/{id}` | モードを指定して既存のブランチを開く。`202`。ブランチ確定と compute 起動を別々に再試行できる。SQL の接続先は `ready` 時に返し、ブランチ閲覧権限とデータベース接続権限を個別に検査する。 |
| `POST /previews` | `{point_id, ttl_seconds}` で読み取り専用の一時接続を作る。期限を越えたら新規接続・既存セッションの読み取りを打ち切ってから登録を外す。恒久的な子の pin とは別に管理する。 |
| `POST /restore_points`、`DELETE /restore_points/{id}` | `{name, point_id}` で固定時点に無期限の pin を付ける。同じ時点の実体化は `POST /restore_points/{id}/materializations`。時点を動かす定期世代は新規 ID で作り、必要なら名前の対応だけを CAS する。 |
| `GET /branches/{b}/history` | 祖先を含む検索に `from`・`to`・`cursor` を使う。保持中の連続区間と、H の外でも開ける保証付き復元点を別フィールドで返す。ページ送りでは最初に選んだ履歴の末尾を固定する。 |
| `PATCH /v1/projects/{p}`、`DELETE /branches/{b}` | 前者はプロジェクトの ETag と `history_window_seconds` を取り、保持範囲の縮小を明示して変更する。後者はブランチの ETag を取り、稼働中の binding・予約と競合すれば `409`。削除後も子の pin と系譜を維持する。 |
| `GET /operations/{id}`、`POST /operations/{id}/cancel` | 状態、段階、確定時点、結果またはエラーを返す。取消は可否の表示後にも競合しうるため、受付時に改めて段階を検査する。 |

`at` の各形は `{"kind":"head"}`、`{"kind":"timestamp","value":"2026-11-27T03:00:00Z"}`、`{"kind":"commit","branch_id":"br_parent","epoch":"3","end_lsn":"1048576"}`、`{"kind":"restore_point","id":"rp_nightly"}`。パスのブランチから到達できる履歴だけを解決する。通常のコミットがまだない新規ルートは、確定した導入ベースを `kind: "genesis"` の結果として返す。実在しないコミット終端を合成しない。プレビューと本実行には同じ `point_id` を使う。

### 例　確認した本番の時点に接続名を戻す

```http
POST /v1/projects/p_shop/branches/br_prod/points HTTP/1.1
Content-Type: application/json
Idempotency-Key: inspect-722

{"at":{"kind":"timestamp","value":"2026-11-27T03:00:00Z"}}
```

```json
{
  "id": "pt_72",
  "requested_branch_id": "br_prod",
  "position": {"kind":"commit","branch_id":"br_prod","epoch":"3","end_lsn":"1048576"},
  "commit_time": "2026-11-27T02:59:58.240000Z",
  "expires_at": "2026-11-27T03:15:00Z"
}
```

クライアントは `GET /bindings/bind_prod` で `branch_id=br_prod` と `ETag: "bind-17"` を確認する。新しい開発ブランチだけが必要なら、次の PATCH に代えて `POST /branches` に `{"name":"dev","point_id":"pt_72","open":"none"}` を渡す。

```http
PATCH /v1/projects/p_shop/bindings/bind_prod HTTP/1.1
Content-Type: application/json
If-Match: "bind-17"
Idempotency-Key: restore-722

{"action":"restore","point_id":"pt_72","preserve_as":"prod_before_722"}
```

```http
HTTP/1.1 202 Accepted
Location: /v1/projects/p_shop/operations/op_44
Content-Type: application/json

{"id":"op_44","state":"running","phase":"reserved","point_id":"pt_72","new_branch_id":"br_new"}
```

完了時の `GET /operations/op_44` は `200` で次を返す。同じ接続名への新規接続は新しい世代へ向ける。既存の SQL セッション内でデータベースを入れ替えず、旧接続は切断して再接続させる。

```json
{
  "id": "op_44", "state": "succeeded", "phase": "published",
  "result": {
    "binding_id":"bind_prod", "binding_generation":"18", "branch_id":"br_new",
    "preserved":{"name":"prod_before_722","branch_id":"br_prod"},
    "point_id":"pt_72"
  }
}
```

### 再送、取消、失敗の契約

- 変更要求は `Idempotency-Key` を必須とする。同じプロジェクト・クライアント・キーの最初の受付を条件付き作成で永続化し、メソッド・宛先・正規化した本文・もとの `If-Match` を照合する。再送時は認可の後、現在の binding 世代・point の有効期限を再評価する前に既受付分を調べる。同一要求なら同じ資源または操作を返し、異なる要求なら `409 idempotency_key_reused`。稼働中と完了後少なくとも 24 時間は保存し、保証期限を応答に返す。
- `202` は時点の固定、操作への pin の引き継ぎ、操作 ID の耐久化後に返す。binding 復元では加えて、期待する世代・旧ブランチ ID の照合、接続名と退避名の予約が完了していることを要求する。ETag は binding の公開済み ID 対応と世代に対して返す。他の binding の更新だけで `project.json` の CAS が失敗したら、対象の条件を再検査して続ける。新 writer の準備中は利用者の SQL を受け付けない。`operations/{id}` と `project.json` の片方だけを書いて止まっても、同じ ID が所有する予約と実物から再開する。[HTTP 202 の意味](https://www.rfc-editor.org/rfc/rfc9110.html#name-202-accepted)
- 復元の段階を `reserved → preparing → closing → published` とする。取消と `closing` への移行は、同じ `project.json` の予約に対する競合 CAS にする。`closing` が先に成立したら取消は `409 cutover_started`。旧 writer の close と再 open・転送を同じ予約で直列化し、close は予約に結んだ旧 branch・epoch・所有者だけに適用する。close 後の障害では同じ操作を前進させる。予約済みの旧 ID・世代・操作 ID を照合する最後の CAS で名前・退避名・経路をまとめて公開し、恣意的な別世代への再試行を防ぐ。
- ブランチの公開後に compute 起動だけが失敗した場合は、操作の `result.branch_id` と `error.code=endpoint_start_failed` を両方返し、既存の ID に対して起動を再試行できる。公開前に中止した試行の pin と名前予約は、同じ操作 ID の所有を確認して解放する。祖先の point の使用と、別の接続名の復元には、それぞれ取得元データの権限と切替先を変更する権限を要求する。
- `428` は必要な `If-Match` の欠落、`412 binding_changed` はその不一致、`409 binding_busy/name_taken` は予約競合、`410 history_expired/point_expired` は保持終了、`422 invalid_commit/not_on_lineage` はレコード途中・異系譜を表す。保持を約束した範囲内で WAL や参照が欠ける場合はサービス側の `500 history_incomplete`、一時的にストレージを照会できないときは `503 storage_unavailable` とし、履歴期限切れと区別する。同期エラーは `application/problem+json`、受付後の失敗は操作の `error` に同じ `code` と説明を入れる。[HTTP 条件付き要求](https://www.rfc-editor.org/rfc/rfc9110.html#name-if-match)・[428](https://www.rfc-editor.org/rfc/rfc6585.html#section-3)・[Problem Details](https://www.rfc-editor.org/rfc/rfc9457.html#section-3)

操作の `state` は `running`、`succeeded`、`failed`、`cancelled` のいずれかとする。たとえば別の操作が先に接続名を切り替えていれば、初回の復元要求には次を返す。クライアントは最新の対応を表示し、対象を改めて選べる。

```http
HTTP/1.1 412 Precondition Failed
Content-Type: application/problem+json

{"type":"urn:tinylamb:problem:binding-changed","title":"接続先の世代が変わりました","status":412,"code":"binding_changed","binding_id":"bind_prod","current_generation":"18"}
```

## 3. リリース判定

1. **B0・B1**　同じ数値の LSN を持つ兄弟、祖先の fork 後のベース、コミットのないチャンク、同時刻のコミット、空の子、T をまたぐ取引で位置と復元状態を照合する。子で成功を返した更新が二度目の open でも読めることを確認する。
2. **B2**　中間 install の置き換え、親削除、登録の引き渡し、保留中の DELETE と H の変更を組み合わせ、公開済みの子・復元点から全件を再生する。
3. **B3**　各 S3 書き込みの直後、操作記録の更新前にランナーを停止させる。旧世代の restore 2 件、取消と close の競合、応答喪失後の同一キー再送で、接続名の切り替えが一度だけ起き、退避先には閉鎖時までの成功済みコミットが残ることを確認する。
4. **B4・B5**　計測は API 受付、分岐の公開、SQL の最初の読み取りに分け、ベースのバイト数・WAL 量・S3 リクエスト数と p50/p99 を併記する。参照共有だけの子と、スナップショットを新たに出力した子を別に測る。初版の `.db` は全体のアップロードを許すので、差分書き込みと即時起動の性能は P6 の形式と実測に依存する。[ストレージの実装段階](../primary-s3.md)
