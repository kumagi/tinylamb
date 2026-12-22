# 模索段階ではディスク形式の互換性を保たない

Status: accepted（2026-11-16）
決定者: ユーザー
関連: [`ooca-v2.md`](../../ooca-v2.md) §4 D9

## 背景

Out-of-Core 化では、TLCS のディレクトリ、ページディレクトリ、チェックポイント、
ブロックファイル、LSM のランなど、複数のディスク形式を変える可能性がある。
形式を変えるたびに旧形式の読み取りや変換を書くと、設計の試行錯誤が遅くなる。
現時点で保護すべき利用者のデータは無い。

## 決定

1. 今後の形式変更では、旧形式の読み取りも変換も維持しない。
2. 形式を変えたら、その形式のバージョン番号（またはマジック）を必ず上げる。
   旧形式のファイルは、内容を解釈しようとせず、明示的なエラーで拒否する。
   誤って読んで壊れたデータを見せることだけは避ける。
3. 既存の DB は再ロードする。ベンチマーク用のロード済み DB も作り直す。
4. TLCS ファイル（`<db>.db.tlcs.<first_pid>`）の扱いは、その表のページチェーンに列指向スタブが含まれるかどうかで区別する（`DB-02`、[`database/database.cpp`](../../database/database.cpp) の `ReconcileVersionMismatchedTlcsOnOpen` / `MaybeAttachBackingTlcs`）:
   - **行ページが残っている表**（ページチェーンに列指向スタブが無い場合）:
     `.tlcs` は行ページから再生成できる派生データとして扱い、形式バージョンが合わないものは破棄して行ページから作り直す。
   - **列指向スタブへ置換済みの表**（行ページが `RowPage::IsColumnarStub()` のスタブページへ置き換わった後）:
     スタブページには行データ本体が残らないため、`.tlcs` はその表のコミット済み行データの**唯一の一次コピー**（sole primary copy）となり、スタブページから再構築することはできない。形式バージョンが合わない場合、エンジンは `.tlcs` を**決して削除せず**、スタブチェーンと一致する `.bak.*` バックアップがあれば復元し、無ければ `.tlcs` をディスク上に保持したまま `StatusCode::kCorrupt` で fail-closed する（一致するバイナリ版で開き直すか、DB を再ロードする）。
5. 形式を変える変更には、[`docs/page_format.md`](../page_format.md) と
   [`docs/wal_format.md`](../wal_format.md) の更新を含める。

## 既存の ADR との関係・記録済みの例外

[ADR 0001](0001-fixed-wal-logical-end.md) は既存の WAL メタデータ v1 を変換せずに残している。
その扱いは、WAL 形式に次の変更が入るまで現状のままとする。次の変更からは本 ADR に従う。

以下の2箇所は、計測および読取互換のための明示的な例外として記録する:
- **LSM ランブロック（`page/page_lsm_store.cpp`）**: リーダは v1 (`TLRB`) と v2 (`TLR2`) の
  両マジックを受理し、ライタは既定で v2 を出力しつつ `TINYLAMB_LSM_RUN_FORMAT_V1` で
  v1 を出力できる（A/B 性能測定用）。詳細は [`docs/page_format.md`](../page_format.md) を参照。
- **チェックポイント末尾 CRC（`docs/page_checksum.md`）**: 新規チェックポイントは標準 CRC-32C を
  書くが、読取検証 (`VerifyFileCrc`) は旧式の zero-seeded raw-register CRC も受理する。

かつて例外としていた次の2箇所は撤去済みで、旧形式は fail-closed で拒否する:
- **テーブル統計レコード**: stats v9（`TLSTMET9` / `TLSTCOL9` / `TLSTFD09` / `TLSTSMP9` /
  `TLSTEXT9`、`.tlcs` 内は `TLCSST09` および Zstd 内部サブタグ `0x09`）のみを読み書きし、
  stats v8（`TLSTMET8` / `TLSTCOL8` / `TLSTFD08` / `TLSTSMP8` / `TLCSST08` / サブタグ `0x08`）
  および `TLSTATS` v7 以前・`TLSTMET7` は `Status::kCorrupt` で fail-closed 拒否する
  （`.tlcs` は `codec = 0` / `codec = 1` の双方で `TlcsFile::Open` 時に拒否し、
  スタブページを持つ `.tlcs` を決して削除しない。[`docs/page_format.md`](../page_format.md)）。
- **TLCS 列指向ファイルと `PaxNativeBlock`**: `TlcsFile::kFormatVersion = 5`
  （マジック `TLCS0001`・72 バイトヘッダ配置は維持）および
  `kPaxNativeWireVersion = 2`（`kPaxSchemeCount == 11` 維持）のみを読み書きする。
  `kForBp` を FastLanes 1024 値 LE（端数 `< 1024` は LSB-first LE）へ、`kBitWeave`・
  数値 `kPlain`・`kDict`/`kOpDict`（符号と数値エントリ）を LE へ統一し、
  `kBitPackedFor` の旧 `0x80` フラグ（`TINYLAMB_DISABLE_FASTLANES`）を撤去し、
  `meta_dir` 末尾に任意タグ付き補助セクション表（`kAuxTagParachute = "PRCH"` 予約）を
  追加した。v4 以前・v6 以降および `PaxNativeBlock` v1 は `Status::kCorrupt` で
  fail-closed 拒否し、上記 4 のスタブページ保護（一致する v5 `.bak.*` が無い限り
  `.tlcs` を削除しない）を維持する（[`docs/page_format.md`](../page_format.md)）。
- **テーブルカタログ（`database/database.cpp`・`table/table.cpp`・`type/column.cpp`）**:
  `DecodeLegacyTable` / `DecodeLegacySchema` / `DecodeLegacyColumn` へのフォールバックは削除した。
  U3 B.2c で `VARCHAR` に載せていた旧 INTERVAL・テキスト領域（TIMESTAMP）・DATETIME/TIME の印も撤去し、
  `Column` の `flags & 0x0E` / `attr_flags & 0x30` と `Value` タグ（`VARCHAR` かつ照合タグ 4）を
  `kCorrupt` で拒否する（照合タグ 4 は `INT64` の STRUCT BOOL 印としてのみ有効）。
  詳細は [`docs/value_storage.md`](../value_storage.md)。

## 影響

- 規模試験と最終ゲートは、その時点の形式で新しくロードした DB で測る。
  元文書（OOC-A 設計）の「既存のロード済み DB を再利用する」は採らない。
- ロードにかかる時間が試験の手間に乗る。TPC-H SF=100 などの大きな DB は、
  形式が変わる変更をまとめてから作り直す。

## 見直す条件

保持しなければならないデータを持つ利用者が現れたとき、または形式を安定版として
宣言するとき。そのときは本 ADR を置き換える ADR を書く。
