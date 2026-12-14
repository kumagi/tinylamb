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

以下の4箇所は、計測および読取互換のための明示的な例外として記録する:
- **LSM ランブロック（`page/page_lsm_store.cpp`）**: リーダは v1 (`TLRB`) と v2 (`TLR2`) の
  両マジックを受理し、ライタは既定で v2 を出力しつつ `TINYLAMB_LSM_RUN_FORMAT_V1` で
  v1 を出力できる（A/B 性能測定用）。詳細は [`docs/page_format.md`](../page_format.md) を参照。
- **チェックポイント末尾 CRC（`docs/page_checksum.md`）**: 新規チェックポイントは標準 CRC-32C を
  書くが、読取検証 (`VerifyFileCrc`) は旧式の zero-seeded raw-register CRC も受理する。
- **テーブル統計レコード（`table/table_statistics.cpp`）**: ライタは v4（`kStatisticsVersion = 4`、
  `layout_generation_` および列ごとの任意 `VectorColumnStatistics` 付き）のみを書き出すが、
  デコーダは v3（`kStatisticsVersionV3 = 3`、`VectorColumnStatistics` なし）、v2
  （`kStatisticsVersionWithoutProof = 2`）、およびマジック導入前の legacy レイアウトも受理する
  （v2 および legacy は `layout_generation_ = 0` すなわちクラスタ順証明なし、かつ
  `VectorColumnStatistics` なしとして読み込む）。
- **テーブルカタログ（`database/database.cpp`・`table/table.cpp`・`type/column.cpp`）**:
  `Deserialize(std::string_view, Table*)` は現行 `Table` / `Column` 形式の復号を先に試し、
  失敗した場合に旧形式レイアウト向けの `DecodeLegacyTable` / `DecodeLegacySchema` /
  `DecodeLegacyColumn` へフォールバックする（`DecodeLegacyColumn` は 1 バイトのビットマスク
  `raw_type & 0x07U` を使うため `ValueType::kStruct` 以前のみ対象。今後フォーマット整理時に
  バージョン判定へ統合または撤去する）。

## 影響

- 規模試験と最終ゲートは、その時点の形式で新しくロードした DB で測る。
  元文書（OOC-A 設計）の「既存のロード済み DB を再利用する」は採らない。
- ロードにかかる時間が試験の手間に乗る。TPC-H SF=100 などの大きな DB は、
  形式が変わる変更をまとめてから作り直す。

## 見直す条件

保持しなければならないデータを持つ利用者が現れたとき、または形式を安定版として
宣言するとき。そのときは本 ADR を置き換える ADR を書く。
