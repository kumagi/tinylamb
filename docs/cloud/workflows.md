# ブラウザ操作からSQL接続まで

以下のパスはツリー内では `/v1/projects/{p}` を省略する。ツリー集合とプールの操作は絶対パスで示す。画面とCLIは同じHTTP APIを使う。変更要求には Idempotency-Key、既存資源の条件付き更新には強いETagと If-Match を用いる。時刻はAPIでは末尾ZのUTCだけを受け付け、それ以外は422 invalid_timestamp、UIでは利用者の現地時刻とする。

## 一連の操作

| 画面とAPI | 管理用PostgreSQL | EC2 / プロキシ | S3で何が確定するか |
|---|---|---|---|
| 「ツリーを作る」 POST /v1/projects（名前、期間、WAL容量） | 組織・作成キーを一意に予約し、project ID、operation ID、所有者、初期資源のIDを同じ取引で採番・保存 | 初期化ジョブが空DBを作り終了。常駐writerは不要 | 割当済みIDで空のベースとmainの履歴を初期化し、参照確認後にプロジェクトを公開。完了して初めてSQL起動可能 |
| 一覧・設定 GET /v1/projects、GET /、PATCH / | 自組織の可視IDを検索。名称・使用量の一覧キャッシュは更新時刻付き | 設定変更に計算ホストは不要 | 表示名・保持設定は project.json のCASで確定。縮小の事前表示には GET /storage を使う |
| ブランチの帯をクリック GET /branches/{b}/history、POST /branches/{b}/points | 認可し、要求者と結果のIDを監査記録に対応づける | APIワーカーが時刻をコミット終端に解決 | 固定した履歴の末尾から解決し、ベースと再生区間をpin。201で point_id、実際のコミット時刻、位置、期限を返す |
| 「覗く」 POST /previews（point_id、ttl_seconds） | 読み取り専用の配置・期限を記録 | agentが固定時点を再生し、DB自身も読み取り専用で開く。SQL疎通後にプロキシが接続を許可 | preview用pinを取得。親へのWALは発生しない。期限には新規接続を閉じ既存セッションを終了してpinを外す |
| 「復元点として保存」 POST /restore_points、その点で「スナップショットを作成」 POST /restore_points/{id}/snapshots | 操作IDを記録。後者には作業枠を予約 | ジョブが適格なベースからTまで再生し、Tで未完了の取引を除いた状態を書き出す | 名前付き復元点は期限なしのpin。合成は別操作で、生成物を保護・検証してから復元点の参照をCASで交換する |
| 「ここから分岐して起動」 POST /branches（name、point_id、open=read_write） | 計算枠を予約し、ブランチ作成と起動の結果を個別に記録 | agentが子を開く。既存参照を検証し、必要なWALを再生してからSQLを受ける | 分岐点と子のpin・ブランチ記録を公開。子専用の初期マニフェストとwriterエポックを確立。以後のWALは子の履歴にだけ伸びる |
| 「接続」「停止」「再開」 GET /endpoints/{id}、POST /endpoints/{id}/stop、POST /endpoints/{id}/start | endpointに希望状態と世代を記録し、配置を解放または再予約 | 停止は入口を閉じセッションを終了。再開は同じ公開名で新しい配置へ接続 | writer停止は閉鎖・封印まで確認。再開は正式な先頭から新エポックで開く。初回の分岐点へ戻らない |
| 「この時点に戻す」 PATCH /bindings/{id}（action=restore、point_id、preserve_as） | 操作進捗を表示し、新ブランチの実行枠を予約 | 新writerを非公開で準備し、旧writerを隔離。切替後はクライアントが同じ名前に再接続 | 予約→準備→閉鎖→公開。最後のCASで新旧ブランチへの名前とbinding世代を更新し、旧履歴は退避名で開ける |
| 管理者の「マシンを追加」 PATCH /v1/pools/{id}（desired_hosts） | プール世代と希望台数を保存、増設操作を発行 | 起動テンプレートでEC2を起動。agentの登録・健全性確認後に配置可能 | ユーザーのツリーには変更なし |
| 「ツリーを削除」 DELETE /v1/projects/{p}（If-Match） | 管理者と対象IDを確認し、組織の一覧に削除中と表示 | 新しい起動と接続を止め、既存ジョブを収束させ、セッションとwriterを閉じる | project.json に削除予約をCAS。競合する新規のpin・公開を排除し、既受付操作を回収してから、ツリー全体の復元点・子も対象に論理削除。物理回収はGCが追跡する |

ツリー削除は全ブランチと保証付き復元点に及ぶ。UIは対象数を表示する。単一の子だけを消す場合は DELETE /branches/{id} を使う。pin取得と削除予約が競合したら公開前に予約を再検査し、予約前の実行中操作が終了するまで保護を維持する。削除済みIDの墓標は再送・遅延したジョブを拒むために保持する。

プレビューの手動停止は残りTTLを放棄する終了操作とする。先に接続受付を閉じ、既存読取が止まったことを確認してpreviewのpinを外す。期限到来時も同じ順序で処理する。再利用には有効なpointから新しいpreviewを作る。

## 画面が受け取る値の例

12月4日21:00 JSTのマイグレーション直前を調べる。以下のIDは表示用に短縮したもの。ブラウザはクリック位置をUTCに変換して送る。

```http
POST /v1/projects/pj_…/branches/br_…/points
Idempotency-Key: investigate-42-point
Content-Type: application/json

{"at":{"kind":"timestamp","value":"2026-12-04T11:59:59Z"}}
```

201の応答で得た point_id をプレビュー、復元点の保存、子の作成のすべてに渡す。画面は解決したコミットの位置（履歴を所有するブランチ、エポック、終端LSN）と時刻を表示する。親をたどる際の上限は子の分岐点。履歴の空白を「一番近い利用可能な時点」へ自動で置き換えない。

```http
POST /v1/projects/pj_…/branches
Idempotency-Key: investigate-42-fork
Content-Type: application/json

{"name":"migration-rehearsal","point_id":"pt_…","open":"read_write"}
```

202は分岐の入力と操作が耐久化された受付を示す。GET /operations/{id} またはSSEで phase を追う。「ブランチ作成済み・起動待ち」と「接続可能」を別表示にする。容量不足で作成済みの子を後から開くときは POST /branches/{id}/endpoints を使う。固定スナップショットを何度も開く導線では、保存済み復元点の位置からpointを得て同じAPIを使う。初期の空DBではgenesisを選べる。

ready で返す例は `postgresql://alice@ep-123.db.example.org:5432/app?sslmode=verify-full`。画面には資格情報を除いたURIと、その利用者に許された短命のSQL資格情報の取得手段を出す。ep名は固定ブランチのendpointに属し、停止・再開で維持する。分岐だけではbindingを作らず、計算を開いたときにep名を発行する。復元で追随させたい接続はbinding IDの安定ホスト名を使う。切替後も旧ep名は退避枝を指し、そのendpointの再開後に接続できる。URIの app はSQLのDB名であり、経路はTLS SNIで決める。内部IPと動的ポートは管理者の配置詳細にだけ載せる。

## 受付境界

ストレージ操作は[分岐API §10](../s3-branching.md)の規約に従う。point期限・世代の再検査より先に認可と既受付キーを確認する。同一キーの同一要求には同じID、内容の違う要求には409を返す。pinや復元予約を必要とする操作はそれらが耐久化されてから202を返す。ツリー作成とプール変更では管理DBでの操作予約のコミットが受付境界となる。ツリー作成の進捗はプロジェクト公開前も組織の認可下で GET /v1/operations/{id} から読める。プロジェクト内の操作は GET /operations/{id} を使う。

UIは期限切れ・保持範囲外（410）、世代競合（412）、S3一時障害（503）、保証した履歴の欠落（500）を区別する。復元は closing 以降の取消を拒み、同じ操作を公開まで進める。合成ジョブが失敗しても先に保存した復元点は使える。時点をまたいだ未完了取引を除く synthesized は子の初期化とその時点の読み取りに用い、親の将来の再生には checkpoint を用いる。ANALYZE やLSMの圧縮を時点の確定条件に含めない。
