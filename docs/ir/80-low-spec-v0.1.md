# 80. TinylambIR-Low 仕様 v0.1（旧案・実装記録）

状態: **汎用 Low IR の移植は見送り（2026-12-19）**。LambIR のコード生成は [74 §6.1、6.2](74-lambir.md)、移行順序は [74 §10.4](74-lambir.md) を参照。
関連: [10 §2](10-background-survey.md)（Umbra IR の調査）、[50](50-pipeline-layer.md)、[70](70-pipeline-ir-v0.1.md)（High のパイプライン IR）。

## 0. 位置づけと目標

> 以下は 2026-12-10 の設計と `ir/relprogram-core` ブランチの実装記録である。LambIR の JIT は `CodegenBuilder` を通じて直接 LLVM IR を生成する。本書の汎用 SSA、検証器、インタプリタは移植しない。[73](73-execution-contract.md) にある既存の個別の実行契約は引き続き有効である。

```
TinylambIR-High（RelProgram: パイプライン・状態・圧縮列）
  ↓ パターンで下ろす（§6）
TinylambIR-Low（本書: 平らな SSA）
  ↓ バックエンド（§7）
LLVM-IR → ORC JIT（第 1 段）／ Low のインタプリタ（試験用）／ 高速バックエンド（将来）
```

- **速く作れること**: Umbra IR と同じく、命令を密な配列に置き、追加するときに畳み込む。最適化は High で済ませ、Low では DCE だけを行う。
- **ベクタとビット操作を明示すること**: 調査時点の JIT（`expression/jit.cpp`、旧版の `pax_jit.cpp`（`1b170998`））は主にスカラーの IR を出して LLVM の自動ベクタ化に頼っている。Low では、SIMD・マスク・ビット詰めの展開・圧縮（compress）・プリフェッチを命令として持ち、LLVM の最適化に頼らずに狙ったコードを出す。
- **x86-64 と AArch64 の両方**: 命令は ISA に依存しない形で定め、ISA ごとの選択はバックエンドで行う（Umbra が後から苦労した点を先回りする。[10 §2.3](10-background-survey.md)）。
- **LLVM の版の違いを 1 か所に閉じ込める**: Linux（LLVM 18）と macOS（LLVM 23）の違いは、Low → LLVM-IR の変換層だけが知る。
- **例外を使わない**: エラーは Status を返して関数を抜ける出口として表す。

## 1. プログラムの構造

```
Module   = 関数の配列 ＋ 定数の表 ＋ 外部関数（Proxy）の宣言
Function = 引数 ＋ 基本ブロックの配列
Block    = 命令の配列（最後は終端命令）
Inst     = { opcode, type, operands[] }    // 可変長、4 バイトの参照で指す
```

- 命令・ブロック・関数は、それぞれ連続した配列に置き、4 バイトのオフセットで参照する。ポインタの木は作らない。
- **追加時の畳み込み**: 命令を追加するとき、定数の畳み込み・定数の重複排除・自明な恒等式（`x + 0`、`x & ~0` など）の除去を行う。
- **最適化パスは DCE だけ**（使われない命令と到達しないブロックの除去）。

## 2. 型

| 型 | 内容 |
|---|---|
| `i1` `i8` `i16` `i32` `i64` `i128` | 整数（符号は命令の側で区別する） |
| `f64` | binary64 |
| `ptr` | アドレス（64 ビット） |
| `v<T>` | **ターゲットの自然な幅のベクタ**（T は `i8`〜`i64`、`f64`）。レーン数 `lanes(T)` は関数ごとの定数で、バックエンドが決める（例: AVX-512 で `v<i64>` は 8 レーン、AVX2 で 4 レーン、NEON で 2 レーン） |
| `m<T>` | `v<T>` に対応するマスク（レーンごとの真偽） |
| `w64` | 選択のビットマスクの 1 語（`i64` と同じだが、意味を区別するための別名） |
| `status` | Status のコード（`i32`）。0 が成功 |

`v<T>` の幅を固定しない理由は、同じ Low のプログラムを AVX2・AVX-512・NEON の各バックエンドで使い回すため（キャッシュのキーには ISA を含める。[50 §8.2](50-pipeline-layer.md)）。

## 3. 命令

### 3.1 スカラーとベクタの演算（スカラーもベクタも同じ命令）

| 命令 | 意味 |
|---|---|
| `add` `sub` `mul`（wrap） | 2 の補数で折り返す整数演算 |
| `sadd.chk` `ssub.chk` `smul.chk` | 溢れの検査付き。結果と溢れのフラグの 2 つを返し、フラグは `br.err` で使う（Umbra の「影の命令」と同じ考え方） |
| `sdiv.chk` `srem.chk` | ゼロ除算と `INT64_MIN / -1` を検査 |
| `fadd` `fsub` `fmul` `fdiv` | IEEE。融合積和（FMA）への自動変換はしない（SQL の結果をビット単位で再現するため） |
| `and` `or` `xor` `not` `shl` `lshr` `ashr` `rotl` | ビット演算 |
| `popcnt` `ctz` `clz` | ビット数え |
| `icmp.{eq,ne,slt,sle,ult,ule…}` `fcmp.{oeq,olt,…,uno}` | 比較。ベクタでは `m<T>` を返す |
| `select c a b` | 条件選択（CASE、分岐のない絞り込み） |
| `sext` `zext` `trunc` `sitofp` `fptosi.chk` `bitcast` | 型変換（`fptosi.chk` は範囲外と NaN を検査） |
| `i128` の `add` `sub` `mul` | 整数の SUM の途中経過 |

### 3.2 ベクタ固有

| 命令 | 意味 | x86-64 の例 / AArch64 の例 |
|---|---|---|
| `splat x` | スカラーを全レーンに複製 | broadcast / dup |
| `lane.extract v i` / `lane.insert v i x` | レーンの取り出しと差し込み | |
| `reduce.{add,min,max,or}` | 全レーンの縮約 | |
| `mask.to_bits m` → `i64` | マスクをビット列に（movemask） | vpmovm2 系・movemask / 比較と narrow で合成 |
| `bits.to_mask b` → `m<T>` | ビット列からマスク | k レジスタ / 表引き |
| `compress v m` → `v<T>` ＋ 個数 | マスクで選ばれたレーンを前に詰める | AVX-512 の vpcompress / AVX2・NEON は表引きのシャッフル |
| `load.v p` `store.v p v` `load.v.masked` `store.v.masked` | ベクタの読み書き（端数はマスク付き） | |
| `gather p idx` | 添え字のベクタで集める | vpgather / スカラーの繰り返し |

### 3.3 データベース向け

| 命令 | 意味 |
|---|---|
| `bitunpack.w p first n` → `v<i64>` | ビット幅 w で詰めた整数列から、`first` 番目から 1 ベクタ分を取り出す（[40](40-high-spec-v0.1.md) の `BitPack` の展開）。並び（bit / byte）とバイト順は属性。BMI2 の pext、シャッフル、スカラーのどれで実装するかはバックエンドが選ぶ |
| `crc32 h x` | ハッシュ用。SSE4.2 と ARMv8 の CRC32 命令がある |
| `hash.mix h1 h2` | 複合キーのハッシュの混ぜ合わせ（定義は固定し、Proxy 側の今のハッシュと一致させる） |
| `prefetch p {read,write} {L1,L2}` | ハッシュ表の探索の前のプリフェッチ（[50 §5.2](50-pipeline-layer.md)） |
| `sel.word.load` `sel.word.store` | 選択のビットマスクの 1 語の読み書き（`w64`） |

### 3.4 メモリ

- `load T p` / `store T p x`。アドレスは `addr base index scale offset` として命令の中に持ち、x86 のアドレス指定にそのまま落とす（Umbra の「load/store に組み込んだアドレス計算」）。
- 整列の仮定は属性として明示する（既定は非整列）。
- アトミック: `atomic.{load,store,add,cas} T p … order=relaxed|acquire|release|seq_cst`。順序は必ず明示する（AArch64 では順序ごとに命令が違う。[10 §2.3](10-background-survey.md)）。v0.1 の生成コードはワーカーごとの局所状態しか触らないので、主に統計用。

### 3.5 制御とエラー

| 命令 | 意味 |
|---|---|
| `br bb` / `cbr c bb1 bb2` | 分岐 |
| `phi` | SSA の合流 |
| `br.err flag code` | `flag` が真なら Status `code` を返して関数を抜ける（溢れ・ゼロ除算・範囲外など） |
| `ret status` | 関数の終わり |
| `call @f(args)` → 値 | 外部関数（Proxy）。C の呼び出し規約。戻り値が `status` のものは、0 以外なら `br.err` で即座に抜ける |
| `poll.interrupt` | 文のタイムアウトと中止の確認。外側のループ（モーセル内のベクタごと）に 1 つ置く |

## 4. 関数の約束事

パイプライン 1 本は、次の C の関数としてコンパイルされる。

```c
// 戻り値: 0 = 成功、kNeedSpill = ベクタの先頭からやり直し（50 §4）、それ以外 = エラー
int32_t pipeline_fn(PipelineCtx* ctx,          // 文の情報、計測、中止のフラグ
                    const MorselDesc* morsel,   // TLCS のブロック（列ごとの符号化木の payload と形）
                    const ConstArgs* args,      // $ の定数（キャッシュのために外から渡す）
                    StateHandles* states,       // ワーカーごとの局所状態（Proxy の相手）
                    MorselCursor* cursor);      // 再開位置（ベクタの番号）
```

- Proxy はすべて `extern "C"` の関数で、ポインタと長さだけを受け取る。C++ の例外は境界を越えない（tinylamb は例外を使わない方針）。
- 再開は `cursor` に記録したベクタの番号から行う（[50 §4.3](50-pipeline-layer.md)）。

## 5. ベクタの区切りとループの形

High のパイプラインは、Low では次の 2 重のループになる。

```
for each vector k in morsel (V 行ずつ、V はベクタの大きさ [50 §5.3]):
  poll.interrupt
  // SIMD 区間: lanes(T) 行ずつの内側のループ（端数はマスク付き）
  for each strip j in vector k: … filter / gather / 算術 / hash …
  // stage: 中間の列を V 行分の作業領域に書いたら、ランダムアクセス区間へ
  prefetch のループ → probe / upsert の Proxy 呼び出し（ベクタ単位）
```

- 内側のループは `lanes(T)` 行ずつ進む。ビットマスクの選択は 64 行で 1 語なので、`lanes(T)` が 64 の約数になるように扱う（8・4・2 レーン）。
- 作業領域（`stage` の中間の列、選択、`Matches`）は `ctx` が持つ V 行分の固定の領域で、関数の中で動的に確保しない。

## 6. High からの下ろし方

| High の命令（[70 §3](70-pipeline-ir-v0.1.md)） | Low での形 |
|---|---|
| `filter.*`（圧縮列の層） | 符号化木の形ごとの断片を合成したループ。例: `Patch→Alp→For→BitPack` の範囲述語は、`bitunpack.w` → `icmp` → `mask.to_bits` → `sel.word.store`、例外は別ループで上書き（[70 §6](70-pipeline-ir-v0.1.md)） |
| `gather c s` | 選択の語を走査し、`compress` で生き残った行の値を詰める。`RowList` の場合は行番号で直接拾う |
| `codes`、`agg.dense` | 辞書のコードを `bitunpack` で取り出し、コードの組から添え字を計算して、集約状態の配列を直接更新する（Proxy なし） |
| ベクタの算術・比較・CASE | 同名の Low の命令（ベクタ形）。検査付きの演算は `br.err` を伴う |
| `hash` | `crc32` と `hash.mix` |
| `stage` | SIMD 区間のループを閉じ、作業領域に書き出す |
| `join.probe`、`agg.upsert`、`agg.update` など状態の操作 | ベクタ単位の Proxy の `call`（手前にプリフェッチのループ）。計測の結果、インライン化したものは Low の命令列に置き換える |
| `call @proxy` | そのまま `call` |

形（符号化木の形）ごとの断片は、部品ごとの「Low の断片を出す関数」の組み合わせで作る。同じ形のブロックには同じコンパイル結果を使う（[40 §2.4](40-high-spec-v0.1.md) の形のハッシュ）。

## 7. バックエンド

### 7.1 LLVM（第 1 段）

- Low の関数 1 つを LLVM の関数 1 つに素直に写す。`v<T>` は ISA に応じた固定幅の LLVM のベクタ型に、`compress`・`bitunpack.w`・`crc32` などは ISA ごとの組み込み関数（intrinsic）か、命令列に展開する。
- LLVM のパスは **O2 相当**（LLVM の既定の O2 パイプライン。2026-12-10 決定、§10）。Low ですでにベクタ化しているので、自動ベクタ化の効果は期待しない（O2 に含まれるので外しはしない）。コンパイル時間は計測し、コンパイルを始める閾値（[50 §8](50-pipeline-layer.md)）に反映する。遅すぎる場合は、パスを絞る形か段階的な形に戻す。
- LLVM の版の違い（`Intrinsic::getOrInsertDeclaration` と `getDeclaration`、`CodeGenOptLevel`、`setTargetTriple` の引数など。今の JIT にある `#if LLVM_VERSION_MAJOR` の 5 か所）は、この変換層の中だけに置く。
- ORC の ResourceTracker をコンパイル単位ごとに持ち、キャッシュから追い出せるようにする（[50 §8.2](50-pipeline-layer.md)）。

### 7.2 Low のインタプリタ（試験用）

- Low を直接解釈して実行する。速さは求めない。目的は、High → Low の下ろし方と LLVM の変換を、それぞれ独立に差分試験できるようにすること（High のインタプリタ ⇔ Low のインタプリタ ⇔ LLVM のコード）。
- `v<T>` のレーン数は試験で自由に変えられる（2・4・8 など）。レーン数に依存するバグを見つけるため。

### 7.3 高速バックエンド（将来）

- Umbra の Flying Start や TPDE のような、1 パスで機械語を出すバックエンド。コンパイルの遅延が問題になったら足す。Low を密な配列にしておくのは、このための準備でもある。

## 8. 検証とテキスト表記

- 検証器: 型、SSA の支配関係、ブロックの終端、`br.err` のコード、`call` の型。
- テキスト表記: High と同じく読み書きできる形式にし、往復で一致させる（[70 §8.4](70-pipeline-ir-v0.1.md)）。
- fuzzer: ランダムな Low の関数を、インタプリタと LLVM のコードで実行して結果を比べる。レーン数を変えた実行も比べる。

## 9. 例: TPC-H Q6 の `p0` の一部（`l_discount` が `Patch→Alp→For→BitPack` のブロック）

```
func @q6_p0(ctx: ptr, morsel: ptr, args: ptr, states: ptr, cursor: ptr) -> status {
entry:
  %u_lo = load i64 (addr args 0 0 0)          // 範囲は High で仮数→ビット詰めの値に変換済み
  %u_hi = load i64 (addr args 0 0 8)
  %pay  = load ptr (addr morsel 0 0 16)        // l_discount のビット詰めの payload
  br loop
loop:
  %i    = phi i64 [0, entry], [%i2, loop]
  %u    = bitunpack.12 %pay %i lanes           // ビット幅 12 で詰めた値を 1 ベクタ分
  %ge   = icmp.uge %u, (splat %u_lo)
  %lt   = icmp.ult %u, (splat %u_hi)
  %m    = and %ge, %lt
  %bits = mask.to_bits %m
  … sel.word.store（%i に応じてビット位置を合わせて OR）…
  %i2   = add %i, lanes
  %c    = icmp.ult %i2, %n
  cbr %c loop exc
exc:
  … ALP の例外を値で直接比較して上書き …
  ret 0
}
```

## 10. 決めたこと（2026-12-10）

| # | 項目 | 決定 | ほかの選択肢 |
|---|---|---|---|
| 1 | ベクタの幅の扱い | **ターゲットの自然な幅の `v<T>`**（AVX-512 なら 512 ビット、NEON なら 128 ビット） | 512 ビット固定で、狭い ISA では分割してまねる |
| 2 | 制御の表し方 | **基本ブロック＋φ**（Umbra 型。LLVM にそのまま対応する） | 構造化したループと条件（MLIR の scf 型） |
| 3 | Low のインタプリタ | **作る**（High→Low の下ろしの誤りと、LLVM への下ろしの誤りを分けて差分試験できる） | 作らず、High のインタプリタと LLVM のコードだけを比べる |
| 4 | LLVM のパスの強さ | **O2 相当**（§7）。コンパイル時間を計測して、閾値に反映する | 絞る／段階的（初回は絞り、長く走るものは O3 で作り直す） |

## 11. 最初の実装（2026-12-10）

ブランチ `ir/relprogram-core` の `ir/low/` と `ir/exec/`。§10 の決定のうち、制御（基本ブロック＋φ）、Low のインタプリタ、LLVM の O2 は実装した。ベクタの型はまだで、すべてスカラーのループ（LLVM の自動ベクトル化に任せている）。

| ファイル | 中身 |
|---|---|
| `ir/low/low_ir.{hpp,cpp}` | 平らな SSA（`LInst`・`LFunction`）、組み立て器、テキストの出力、検証器、Low のインタプリタ |
| `ir/low/lower.{hpp,cpp}` | High のパイプライン 1 本を Low の関数 1 つに下ろす。下ろせない命令は `ctx->proxy(ctx, id)` の呼び出しにする |
| `ir/low/llvm_backend.{hpp,cpp}` | ORC LLJIT、O2 のパイプライン、関数ポインタを返す |
| `ir/exec/runtime.{hpp,cpp}` | 生成コードと C の配置で共有する構造（`PipelineCtx`・`SlotRec`・`ColRec`・`AggRec`・`AggAccum`）、全 Proxy の C++ 実装、状態（整数キーの開番地法の表、複合キーは値のハッシュと格納済みキーとの比較）、文字列の領域、メモリの計量器 |
| `ir/exec/compiled_program.{hpp,cpp}` | 下ろし・コンパイル・モジュールのキャッシュ（バックエンドとプログラムのテキストがキー、LRU）、常駐のスレッドプール、連続した範囲の並列実行と範囲の順の併合（[70 §8.8](70-pipeline-ir-v0.1.md)） |

- **インライン化している命令**: `sel.all`、数値の列の `filter.cmp`・`filter.range`・`filter.null`、数値の列の `gather`、算術（`.chk` の溢れ、f64 の 0 での除算と無限大はエラー出口）、`cmp`（f64 は IEEE）、3 値の `and`・`or`・`not`、`select`、`coalesce`、`cast`、`carry`、`keep`、`sel.from_vec`、状態だけが使う `hash` の省略、`agg.update` の count・sum.i64（途中の和の最小・最大つき）・sum.f64・avg.f64。
- **2026-12-11 に足したインライン化**: 整数キー 1 つの `agg.upsert`（表を生成コードで引き、新しいキーの行だけ Proxy へ。`PipelineCtx::miss_n` と結果の `rows` で渡す）、文字列の `gather`、文字列と定数の `cmp.eq`・`cmp.ne`、マスクつきの算術（第 3 オペランド）。Low の命令に `lshr` を足した。
- **Proxy のまま**: 文字列を含む複合キーの `agg.upsert`、`agg.dense`、`join.build`・`join.probe`・`join.payload`、`topn.offer`、`buffer.append`、`rf.*`、min・max、`call`（`like` は文字列のまま回す専用の道）、文字列の `filter.*`（辞書符号化された列では辞書の項目ごとに 1 回だけ判定）。
- **エラー出口の番号**: `kExecOverflowAdd|Sub|Mul`、`kExecDivByZero`、`kExecDoubleOverflow`、`kExecSumOverflow`、`kExecSumRangeOverflow`（1 ワーカーで実行し直す合図）、`kExecProxyFailed`。いずれもエンジンと同じ `kIsInfinity` などに戻す。
- **試験**: `compiled_program_test` で、LLVM・Low のインタプリタ・Proxy だけの 3 つのバックエンド × スレッド数 × ブロックの大きさを、High のインタプリタとビット単位で比べる。
