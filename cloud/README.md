# Tinylamb Cloud（aws-emulator版）

ブラウザでツリーを作成し、実際のtinylambにSQLを実行できる単一組織向けの実験環境。履歴から書き込み用の子、または固定時点の読み取り専用プレビューを起動できる。制御カタログは専用PostgreSQL、WALとデータはaws-emulatorのS3、ホストプールの作成は同じエミュレータのEC2 APIを使用する。[全体設計](../docs/cloud/README.md)

## stroboで使う

Tailscale上から[管理画面](https://100.72.78.109:9443/)を開く。ユーザー名は `cloud`。クライアントの初期設定は次のとおり。

```bash
./cloud/client.sh strobo
source ~/.config/tinylamb-cloud/strobo/env
cat "$CLOUD_PASSWORD_FILE"               # 自分の端末でブラウザ用パスワードを確認
```

管理画面とSQL入口は設置時に生成した専用証明書を使う。ブラウザではSSH経由で取得した `tls.crt` を信頼する。パスワードやエミュレータの署名鍵をGitに置かない。プロファイルのAWS設定はこのエミュレータ用のシェルで使う。

1. 「ツリーを作成」で空DBのmainを作る。「EC2プール」に空きがなければ「ホストを追加」。1ホストは4枠、設置単位の上限は8ホスト。
2. mainの「起動」を押す。ブラウザの「SQLを実行」で `CREATE TABLE notes (id INT64)`、続いて `INSERT INTO notes VALUES (1)` を実行する。「更新」で新しいコミットを履歴に表示する。端末では画面の接続URIをそのまま `psql -X 'postgresql://…'` に渡せる。
3. コミット履歴の「覗く」で過去を確認し、「分岐」で同じ状態から新しい枝を起動する。「履歴の時刻を指定」では、親の分岐位置までを含むその枝の履歴から、指定時刻以前の最後のコミットを5分間固定する。「復元点として保存」で期限なく保持し、「スナップショットを作成」でその状態をエンジンのcheckpointとして実体化できる。停止・再開では接続URIを維持する。「この時点に戻す」は元の先端を別名で残し、現在の接続先を選んだ点からの新しい枝に切り替える。
4. 「設定」で履歴期間とWALの容量目標を変更できる。どちらも空欄は無制限。管理画面はWALとスナップショットの実際の圧縮済みS3バイト数を別々に表示する。

管理画面は9443、pgwire/TLSは15432、[AWS Emulator](https://github.com/aws/aws-emulator)は9397。いずれも対象ホストのTailscale IPv4で待ち受ける。エミュレータはSigV4認証を有効にし、既存実験用の9297とは分離する。次のコマンドはクライアントからの疎通確認に使える。

```bash
curl --cacert "$AWS_CA_BUNDLE" "$AWS_ENDPOINT_URL/__admin/health"
aws --endpoint-url "$AWS_ENDPOINT_URL" ec2 describe-instances
aws --endpoint-url "$AWS_ENDPOINT_URL" s3 ls s3://tinylamb-cloud-images/
python3 cloud/smoke.py
```

## 設計APIと試作の対応

試作のpgwire入口は起動パケットのDB名（route UUID）で経路を選ぶ。設計版のendpoint・bindingホスト名はTLS SNIで選び、SNI欠落を拒否する。試作の時刻解決はUTCオフセット付き入力も受けるが、設計APIの入力は末尾Zに正規化する。試作で保存済みの点をcheckpointとして実体化する操作に対し、設計版の復元点では未完了取引を除く `synthesized` を公開する。通常のwriter用checkpointは独立の操作である。[設計版の操作契約](../docs/cloud/workflows.md)

## 境界と復旧

- HTTPの `GET /api/state` はツリー、親子、各時点、枠、接続先を返す。作成は `POST /api/projects` に `{"name":"research"}`、設定変更・削除は `PATCH|DELETE /api/projects/{id}`。分岐は `POST /api/points/{id}/fork` に `{"name":"dev","start":true}`。起動・停止は `POST /api/branches/{id}/start|stop` に `{}` を送る。変更の再送には同じUUIDの `Idempotency-Key` を渡す。SQL自体の再送はクライアントがトランザクション結果を確認する。
- スロットはエミュレートしたEC2インスタンスに対応する論理割当。実際のCPU・メモリはstroboを共有し、トランザクション中は実際の `tinylamb_server` が専用ディレクトリで動く。各枝のwriterを管理PostgreSQLのトランザクションロックで直列化する。異なる枝は並行に実行できる。
- 初版はコミットごとにtinylambを静止させ、ローカル形式のWAL・データを1 MiB単位で内容アドレス化し、S3へアップロードする。ゼロ領域は長さだけ記録する。マニフェストと管理DBの新しい先端が耐久化されてからSQL成功を返す。各履歴行は独立して開ける。失敗・切断時は未公開の作業ディレクトリを破棄する。これは低速な参照実装で、設計書の長寿命writer、S3上のエポック封印、パイプライン化されたWAL送信への移行は今後の作業である。カタログの正本はこの版では管理PostgreSQLにある。
- 公開SQL入口はPostgreSQL v3 Simple Queryで、一要求一文。psqlの明示トランザクションを扱う。ブラウザは一文ずつ自動コミットし最大200行表示する。SQLの文境界検査にはPostgreSQL構文解析器を使うため、tinylamb独自構文には制限がある。トランザクションをまたぐ一時表・セッション設定、Extended Query、カーソルの継続利用には対応していない。認証後のpgwire接続のアイドルタイムアウトは既定3600秒（`CLOUD_SQL_IDLE_TIMEOUT`で変更可能、0で無制限）。プレビューはエンジンの READ ONLY 取引でSELECTを実行し、既定1時間で失効する。
- 60秒ごと、または手動でGCを実行する。名前付き復元点、各枝の先端と分岐元を保護し、保持期間・容量を超えた古い時点を外す。各S3キーはツリー内で一度だけ計上する。容量超過が残り、先端の古いWALセグメントに独占参照があれば、その枝でエンジンの `WriteCheckpoint` を試す。空の作業領域で新ベースを開き、実際にWALが減る場合に付け替える。停止枝のSQL入口を開ける必要はない。最終参照がなくなってからオブジェクトを削除する。
- エミュレータのS3・EC2はメモリ上のため、この設置ではS3アップロード時に同じ不変データを `~/.local/share/tinylamb-cloud/emulator-backup/` にも保存する。専用PostgreSQLのカタログとこのディレクトリを一緒に保全する。管理サービス起動時に公開済み先端・履歴が使うオブジェクトを補い、失われたEC2枠を再作成する。鍵・CAはエミュレータの起動ごとに再発行されるため、クライアント側は `client.sh` を再実行する。同一物理ホスト全損への冗長化や組織間の隔離はこの構成の保証範囲外。

## 設置と管理

対象ホストにtinylambの同じビルドのサーバー・ライブラリ、GoogleSQLの `execute_query`、aws-emulator実行ファイル、PostgreSQLサーバーツール、C++20コンパイラ・リンク用ライブラリ、Python 3.11以降とvenv、OpenSSL、ユーザーsystemdを用意する。インストーラは選択したビルドのライブラリでcheckpointコマンドをリンクする。stroboでは既存のtinylambビルドを使用する。

```bash
rsync -a cloud/ strobo:.local/share/tinylamb-cloud/app/
ssh strobo 'TINYLAMB_SERVER=$HOME/develop/tinylamb/build/tinylamb_server \
  AWS_EMULATOR_BIN=$HOME/s3poc/root/opt/aws-emulator/bin/aws-emulator \
  ~/.local/share/tinylamb-cloud/app/install.sh'
```

通常のチェックアウト内なら `./cloud/install.sh`。必要に応じて `CLOUD_ADDRESS`、`PG_BIN`、`CXX`、`LLVM_CONFIG` を指定する。管理PostgreSQLは権限0700のUnix socketで待ち受ける。3つのユーザーサービスを有効化し、ログアウト後も運用するホストではsystemdのlingerを有効にする。ログは `journalctl --user -u tinylamb-cloud.service`。スタックの再起動は `systemctl --user restart tinylamb-cloud-emulator.service`。参照用の設計文書と、本ディレクトリで動く範囲は[クラウド設計](../docs/cloud/README.md)と併せて参照する。
