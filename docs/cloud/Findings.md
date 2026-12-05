# docs/cloud レビューの解決記録

2026-12-05のレビューを設計文書とaws-emulator試作の説明に反映した。下表は指摘と採用した契約の対応である。試作と設計APIの差は実装状況として明記した。

| 指摘 | 決定と参照先 |
|---|---|
| A1 分散実行の範囲 | 走査・部分集約から固定配置JOIN・Shuffleへ進み、適応的再分割は後続段階。Lambdaは任意。[ストレージ仕様](../primary-s3.md)・[Flock](flock.md) |
| A2 履歴保持 | プロジェクトの設定名は `history_seconds` と `wal_limit`。自動前進を通知し、保護中の読者・枝・復元点を優先する。[保持契約](../s3-branching.md)・[予算と枝別checkpoint](operations.md) |
| B1 endpointとbinding | 分岐後のendpointは固定枝に属し、復元で切り替える安定名はbinding。停止・再開はendpoint単位。[操作とURI](workflows.md)・[復元の公開CAS](../s3-branching.md) |
| B2 冪等キー | プロジェクト内の変更はS3で受付と409を決定する。組織スコープの操作は管理DBが正本。稼働中と完了後最低24時間保持。[受付と復旧](operations.md) |
| B3 snapshotの受渡し | インポートは枝と名前付き復元点を返し、Flockはpoint IDを受け付ける。worker内部で固定snapshotを識別する。[インポート](bulk-import.md)・[Flock起動](flock.md) |
| B4 genesis | 通常作成は空、バルク新設は入力済みのgenesis。[ツリーの初期状態](README.md) |
| B5 Flockのpin | 世代ごとの期限なしS3読者pinを設ける。旧世代の読取停止を確認して解除し、分断中は予算超過を許す。[寿命と障害試験](flock.md#読者pinの寿命)・[GC規則](../s3-branching.md) |
| B6 Lambdaと外部入力 | 任意機能として読取専用ロールと同時実行枠を管理する。外部バケットのリージョン・転送費を計画時に確認。[配置](operations.md)・[公開入力](bulk-import.md) |
| B7 容量予約 | インポートと索引併合も予約対象。FlockはN台を一括確保する。[配置と隔離](operations.md) |
| C 業務DB | クライアント側の適用例とLean証明を[Flockの付録](flock.md)に移した。 |
| C 接続URI | 設計の経路キーはSNI、試作はDB名のroute UUID。[接続仕様](workflows.md)・[試作の対応](../../cloud/README.md) |
| C スナップショット合成 | 設計版のsynthesized、writerのcheckpoint、試作の時点固定後のcheckpointを区別した。[操作](workflows.md)・[試作](../../cloud/README.md) |
| C プレビュー停止 | 手動停止・TTL満了とも読取を終了してからpinを解放する。[操作](workflows.md) |
| C 時刻 | 設計APIは末尾Z、試作はオフセットも受理する。[入力規約](workflows.md)・[試作](../../cloud/README.md) |

Dの相対ファイルリンクはレビュー時点で参照先の存在を確認済み。
