# not_comparison

- 状態: draft   /   執筆基準リビジョン: `3880673` (2026-09-12)
- 定義位置: `expression/rewrite.cpp` の `ExpressionRuleSet::Default()`（登録名 `"not_comparison"`）
- 関連コンポーネント: `R_NotCmp` / `SideCanBeDouble` / `ScopedActiveRewriteSchema`（`expression/rewrite.cpp`）

## 概要

比較演算に対する否定 $\neg(x < y)$ を逆向きの比較演算 $x \ge y$ へ、$\neg(x = y)$ を $x \ne y$ へと直接縮退させる式書き換え Rule です。

否定ノード（`NOT`）を 1 つ削除して比較演算子自体へ吸収し、述語の SARGable 化（インデックス Range スキャン適用可能性の向上）や Zone Map フィルタへの統合を促進します。ただし、浮動小数点数（DOUBLE 型）に対する順序比較では IEEE 754 の NaN（非数）意味論によって否定の同値性が破綻するため、`R_NotCmp` 自身がアクティブスキーマとノード単位の `SideCanBeDouble` / `ARRAY` ガードで安全性を判定します。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: NOT(x >= y)"]
    N1["NOT"] --> B1[">="]
    B1 --> X1["x"]
    B1 --> Y1["y"]
  end
  subgraph after["変換後: x < y"]
    B2["<"] --> X2["x"]
    B2 --> Y2["y"]
  end
```

## 適用条件

パターンは「単項否定演算子（`kNot`）の子ノードが任意の二項演算子」である構造を照合します。適用判定（guard）は比較演算子の判定に加え、順序比較ではアクティブスキーマ有無の確認、`SideCanBeDouble`、および `ARRAY` 型検査をノード単位で行います（`expression/rewrite.cpp` の `R_NotCmp`）。

```cpp
E R_NotCmp(const EB& b) {
  const auto& bin = AsBin(b.at("binary"));
  const BO op = bin.Op();
  if (!IsComparison(op)) {
    return {};
  }
  const Schema* s = ActS();
  if (op != BO::kEquals && op != BO::kNotEquals &&
      (s == nullptr || SideCanBeDouble(bin.Left(), *s) ||
       SideCanBeDouble(bin.Right(), *s) ||
       ResType(bin.Left(), *s) == TT::kArray ||
       ResType(bin.Right(), *s) == TT::kArray)) {
    return {};
  }
  return Bin(BL(b), NegateComparison(op), BR(b));
}
```

1. **比較演算子判定**: 子ノードの演算子が `=`、`!=`、`<`、`<=`、`>`、`>=` の 6 種類の比較演算子（`IsComparison`）のいずれかであること。
2. **IEEE 754 NaN / ARRAY 保護**: 順序比較（`IsComparison` のうち `=` / `!=` 以外）では、`ExpressionRewriter::TryRewrite` が設定する `ActS()` が非 null であることを要求します。さらに左右の被演算子について `SideCanBeDouble`（未知の列、パラメータ、サブクエリ、非 `NUMERIC` 除算、DOUBLE リテラル／列などを含めて安全側に倒す）または `ResType(..., *s) == TT::kArray` のいずれかが真なら変換しません。等号・不等号（`=` / `!=`）にはこのガードを適用しません。

これらをすべて満たす場合のみ、演算子を反転させた比較式が返されます。

## 意味論的根拠と IEEE 754 NaN の制約

### 1. 二値論理および三値論理（非 NaN）における同値性
SQL の三値論理系において、オペランドに NULL が含まれる場合、比較演算（例: $x < y$）は `UNKNOWN` を返し、その否定 $\neg \text{UNKNOWN}$ も `UNKNOWN` となります。反転した比較演算（$x \ge y$）も同様に `UNKNOWN` を返すため、NULL 伝播の意味論は完全に保存されます。

### 2. IEEE 754 NaN と順序比較の破綻
浮動小数点数に NaN が混入した場合、この対称性が破綻します。
IEEE 754 規格および AST 参照実装において、NaN を含む順序比較（`<`、`<=`、`>`、`>=`）は常に `FALSE` と評価されます。

- 変換前: $\neg(\text{NaN} < y) \to \neg(\text{FALSE}) \to \text{TRUE}$
- 変換後: $\text{NaN} \ge y \to \text{FALSE}$

この例では、元の式で通過する（$\text{TRUE}$ となる）行が、反転後の式では排除されます。そのため、変換前後でクエリ結果が一致しません。

一方、等号および不等号（`=` / `!=`）においては、$\text{NaN} = y$ は `FALSE`、$\text{NaN} \ne y$ は `TRUE` となるため、$\neg(\text{NaN} = y) \equiv (\text{NaN} \ne y)$ の同値関係が維持されます。したがって、ガード条件は順序比較にのみ課されます。

### 3. ノード単位のスキーマ検査
裸の列参照は構文だけでは DOUBLE 型か判定できません。`ExpressionRewriter::TryRewrite` は常に `ScopedActiveRewriteSchema` を設定するため、`R_NotCmp` 自身がその隙間をノード単位で塞ぎます。すなわち順序比較では `ActS() == nullptr` なら不発火とし、スキーマが得られる場合は `SideCanBeDouble` と `ARRAY` 型検査で左右の部分木（裸の列参照を含む）を調べるため、`col_double` のような列参照は反転の対象から弾かれます。同じ式木に `NOT (int_col < 5) AND NOT (dbl_col < 5)` が混在していても、整数側だけが `int_col >= 5` へ書き換えられ、`DOUBLE` 側だけが保持されます（かつて式木単位でルールを外していた `ContainsNotOfOrderedDoubleComparison` および `NotComparisonFreeRules()` は撤去済みです）。

## 実装の詳細

演算子の反転処理はヘルパー関数 `NegateComparison` に委譲されます。

```cpp
BinaryOperation NegateComparison(BinaryOperation operation) {
  switch (operation) {
    case BinaryOperation::kEquals:
      return BinaryOperation::kNotEquals;
    case BinaryOperation::kNotEquals:
      return BinaryOperation::kEquals;
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThanEquals;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThan;
    default:
      return operation;
  }
}
```

オペランドの左右位置は入れ替えず、演算子の境界包括性（等号の有無）を反転させた演算子へ差し替えます。オペランドの正規化（定数の右辺配置など）は `canonicalize_comparison` が独立して担当します。

## 最適化効果

1. **ノード数削減**: 単項否定ノードが除去され、式評価ツリーの深さと評価コストが減少します。
2. **SARGable 化**: 述語が直接の二項比較形式となることで、LSM インデックスのキー探索条件（下限・上限境界）への変換が可能になります。

## 関連 Rule との相互作用

- `de_morgan`: 論理積・論理和に対する否定を処理し、比較ノードに対する否定を本 Rule に委ねます。
- `canonicalize_comparison`: オペランドの位置（定数を右辺へ寄せる）を正規化し、本 Rule と協調して $\neg(5 > x) \to x \ge 5$ への収束を達成します。

## 検証テスト

- `expression/rewrite_test.cpp`:
  - `ExpressionRewriteTest.NotPushdownRewritesComparisons`:
    $\neg(x < y) \to x \ge y$ および $\neg(x = y) \to x \ne y$ の基本的な反転を検証します。
- `expression/differential_test.cpp`:
  - `DifferentialTest.Evaluate_ComparisonMatrix_MatchesAcrossPaths`:
    比較式の評価経路を AST／バイトコード／JIT で照合します。このテストは not_comparison の書き換え適用を含まず、JIT 対応の書き換え前後の同値性は別途検証されていません。
