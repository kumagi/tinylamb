import Std.Tactic

/-!
First failing op of one row, in op order.

`find?` + first value: the ballot's nonzero-guard step.

Named results include `findSome_eq_firstOf`, `findSome_eq_firstOf_guard`,
`findSome_congr`.
-/

namespace TinylambOpt.FirstErrorBallot

/-
# First failing (row, op) from several error masks

An expression evaluates `m` operations on each of `n` rows of a batch.  The
**reference** walks rows in order and, inside a row, operations in order; it
returns the first error under the short-circuit liveness mask.  The **ballot**
lowering computes one error mask per operation, ORs them into a row mask,
finds the first set row (LLVM `cttz`, guarded by a non-zero check), then finds
the first failing op of that row and adds the batch row offset.

Compared observation: `Option Found` = row index, op index, and error kind of
the first failure (or `none` if no live failure).

Hypotheses:

* the ballot mask is exactly `live && err.isSome` for every `(row, op)`, i.e.
  speculative errors on dead lanes are masked off before the ballot;
* lexicographic order is `(row, op)` — comparing op numbers first returns the
  wrong error kind (`op_first_is_wrong`);
* the reference order is row-major/op-minor (`seqFirst`), matching the C++
  scalar evaluator.

## C++ realization

`expression/jit.cpp`: build per-op error bitmasks over the batch, `or` them,
guard `mask != 0` before `cttz`, add `rowBase` to the extracted lane index,
and use the same lane index to select the error kind from the per-op masks.
-/

inductive ErrKind where
  | divZero | overflow
  deriving DecidableEq, Repr

structure Found where
  row : Nat
  op : Nat
  kind : ErrKind
  deriving DecidableEq, Repr

/-- First failing op of one row, in op order. -/
def rowFirst (f : Nat → Option α) (m : Nat) : Option (Nat × α) :=
  (List.range m).findSome? (fun j => (f j).map (fun e => (j, e)))

/-- `find?` + first value: the ballot's nonzero-guard step. -/
def firstOf {α β : Type} (xs : List α) (guard : α → Bool) (f : α → Option β) : Option β :=
  match xs.find? guard with
  | none => none
  | some a => f a

theorem findSome_eq_firstOf {α β : Type} (xs : List α) (f : α → Option β) :
    xs.findSome? f = firstOf xs (fun a => (f a).isSome) f := by
  induction xs with
  | nil => rfl
  | cons a xs ih =>
    by_cases h : (f a).isSome
    · rcases Option.isSome_iff_exists.mp h with ⟨b, hb⟩
      simp [List.findSome?, List.find?, firstOf, hb]
    · have hnone : f a = none := Option.not_isSome_iff_eq_none.mp h
      simp [List.findSome?, List.find?, firstOf, hnone, ih]

theorem findSome_eq_firstOf_guard {α β : Type} (xs : List α) (f : α → Option β)
    (guard : α → Bool) (h : ∀ a, (f a).isSome = guard a) :
    xs.findSome? f = firstOf xs guard f := by
  rw [findSome_eq_firstOf]
  have hg : (fun a => (f a).isSome) = guard := by
    funext a
    exact h a
  rw [hg]

theorem findSome_congr {α β : Type} (l : List α) (f g : α → Option β)
    (h : ∀ a ∈ l, f a = g a) : l.findSome? f = l.findSome? g := by
  induction l with
  | nil => rfl
  | cons a as ih =>
    have ha := h a (by simp)
    have htail : ∀ x ∈ as, f x = g x := by
      intro x hx
      exact h x (by simp [hx])
    simp [List.findSome?, ha, ih htail]

/-- Row mask: is there any live error in this row? (the `cttz` nonzero guard) -/
def ballotGuard (rowBase m : Nat) (mask : Nat → Nat → Bool)
    (err : Nat → Nat → Option ErrKind) (i : Nat) : Bool :=
  (rowFirst (fun j => if mask i j then err (rowBase + i) j else none) m).isSome

/-- First failing op in that row plus the batch row offset. -/
def ballotFound (rowBase m : Nat) (mask : Nat → Nat → Bool)
    (err : Nat → Nat → Option ErrKind) (i : Nat) : Option Found :=
  (rowFirst (fun j => if mask i j then err (rowBase + i) j else none) m).map
    (fun je => ⟨rowBase + i, je.1, je.2⟩)

/-- Reference: sequential row-major / op-minor evaluation with liveness. -/
def seqFirst (rowBase n m : Nat) (live : Nat → Nat → Bool)
    (err : Nat → Nat → Option ErrKind) : Option Found :=
  (List.range n).findSome? (fun i =>
    (rowFirst (fun j => if live (rowBase + i) j then err (rowBase + i) j else none) m).map
      (fun je => ⟨rowBase + i, je.1, je.2⟩))

/-- Optimized: first live row, then first failing op, then add `rowBase`. -/
def ballot (rowBase n m : Nat) (mask : Nat → Nat → Bool)
    (err : Nat → Nat → Option ErrKind) : Option Found :=
  firstOf (List.range n) (ballotGuard rowBase m mask err) (ballotFound rowBase m mask err)

/-- **Soundness**: with `mask = live && err.isSome` on every lane, the ballot
    returns exactly the reference's first error kind (and its row/op). -/
theorem first_error_ballot_sound (rowBase n m : Nat) (live : Nat → Nat → Bool)
    (err : Nat → Nat → Option ErrKind) (mask : Nat → Nat → Bool)
    (hmask : ∀ i j, mask i j = (live (rowBase + i) j && (err (rowBase + i) j).isSome)) :
    seqFirst rowBase n m live err = ballot rowBase n m mask err := by
  have hb := findSome_eq_firstOf_guard (List.range n) (ballotFound rowBase m mask err)
    (ballotGuard rowBase m mask err) (by
      intro i
      simp [ballotFound, ballotGuard])
  unfold ballot
  calc
    seqFirst rowBase n m live err = (List.range n).findSome? (ballotFound rowBase m mask err) := by
      unfold seqFirst ballotFound
      apply findSome_congr
      intro i hi
      congr 1
      congr 1
      funext j
      rw [hmask]
      by_cases hl : live (rowBase + i) j
      · by_cases he : (err (rowBase + i) j).isSome
        · simp [hl, he]
        · have hnone : err (rowBase + i) j = none := Option.not_isSome_iff_eq_none.mp he
          simp [hl, hnone]
      · simp [hl]
    _ = firstOf (List.range n) (ballotGuard rowBase m mask err)
          (ballotFound rowBase m mask err) := hb

/-- Trap from the issue: row 0 fails at op 1 (`overflow`), row 1 fails at
    op 0 (`divZero`). Comparing op numbers first returns the wrong kind. -/
def opFirst (n m : Nat) (err : Nat → Nat → Option ErrKind) : Option Found :=
  (List.range m).findSome? (fun j =>
    (List.range n).findSome? (fun i =>
      (err i j).map (fun e => ⟨i, j, e⟩)))

theorem op_first_is_wrong :
    opFirst 2 2 (fun i j => if i = 0 && j = 1 then some ErrKind.overflow
                  else if i = 1 && j = 0 then some ErrKind.divZero else none) ≠
    seqFirst 0 2 2 (fun _ _ => true)
      (fun i j => if i = 0 && j = 1 then some ErrKind.overflow
                  else if i = 1 && j = 0 then some ErrKind.divZero else none) := by
  decide

def guardedCtz (x : BitVec w) : Option Nat :=
  if x = 0 then none else some x.ctz.toNat

theorem first_bit_ctz (x : BitVec w) :
    (List.range w).find? x.getLsbD = guardedCtz x := by
  unfold guardedCtz
  split
  · rename_i hz
    simp [hz, List.find?_range_eq_none]
  · rename_i hn
    have set := BitVec.getLsbD_true_ctz_of_ne_zero hn
    apply List.find?_range_eq_some.mpr
    exact ⟨set, List.mem_range.mpr (BitVec.lt_of_getLsbD set),
      fun i hi => by simp [BitVec.getLsbD_false_of_lt_ctz hi]⟩

/-- Pack active row failures into an actual word and use guarded ctz for the
    row selection; the op and error kind are recovered at that same lane. -/
theorem packed_error_ballot (base w m : Nat) (live : Nat → Nat → Bool)
    (err : Nat → Nat → Option ErrKind) :
    let mask := fun i j => live (base+i) j && (err (base+i) j).isSome
    let pred := ballotGuard base m mask err
    let word := BitVec.ofBoolListLE ((List.range w).map pred)
    seqFirst base w m live err = (guardedCtz word).bind (ballotFound base m mask err) := by
  intro mask pred word
  rw [first_error_ballot_sound base w m live err mask (fun _ _ => rfl)]
  unfold ballot firstOf
  rw [← first_bit_ctz]
  have same : (List.range w).find? pred =
      (List.range ((List.range w).map pred).length).find? word.getLsbD := by
    simp only [List.length_map, List.length_range]
    simp only [List.find?_eq_findSome?_guard]
    apply findSome_congr
    intro i hi
    have lt := List.mem_range.mp hi
    have eq : word.getLsbD i = pred i := by
      unfold word
      rw [BitVec.getLsbD_ofBoolListLE, List.getD_eq_getElem?_getD]
      simp [List.getElem?_eq_getElem, lt]
    simp only [Option.guard, eq]
  rw [← same]
  cases (List.range w).find? pred <;> rfl

/-- A second AND operand runs after TRUE or UNKNOWN. Speculation uses a
    total classification (errors are data) so dead lanes can safely be masked. -/
inductive LeftResult where
  | pass | reject | unknown | fail (e : ErrKind)
  deriving DecidableEq

def leftFailure : LeftResult → Option ErrKind
  | .fail e => some e
  | _ => none

def needsRight : LeftResult → Bool
  | .pass | .unknown => true
  | _ => false

def sequentialAnd (left : LeftResult) (right : Option ErrKind) : Option (Nat × ErrKind) :=
  match left with
  | .fail e => some (0,e)
  | .reject => none
  | _ => right.map (fun e => (1,e))

theorem and_active_error_ballot (base w : Nat) (left : Nat → LeftResult)
    (right : Nat → Option ErrKind) :
    let live := fun row op => op == 0 || (op == 1 && needsRight (left row))
    let errs := fun row op => if op = 0 then leftFailure (left row) else right row
    let mask := fun i j => live (base+i) j && (errs (base+i) j).isSome
    (List.range w).findSome? (fun i => (sequentialAnd (left (base+i)) (right (base+i))).map
      fun je => Found.mk (base+i) je.1 je.2) = ballot base w 2 mask errs := by
  intro live errs mask
  rw [← first_error_ballot_sound base w 2 live errs mask (fun _ _ => rfl)]
  unfold seqFirst
  apply findSome_congr
  intro i _
  cases h : left (base+i) <;> cases h' : right (base+i) <;>
    simp [rowFirst, sequentialAnd,live,errs,h,h',leftFailure,needsRight,List.range_succ]

/-! ## LN-08. Ordered replay of eager projection results

Each output contributes its newly defined operations in first-use order.
A repeated root contributes an empty group. The error function returns the
same observation on repeated evaluation of a logical row and definition.
This excludes volatile operations, masked branches and fatal runtime errors.
The result may encode row, instruction and SQL error together. -/
namespace ProjectionReplay

variable {E : Type}

/-- First error of an ordered group of definitions across logical rows. -/
def scan (err : Nat → Nat → Option E) (rows defs : List Nat) : Option E :=
  rows.findSome? fun row => defs.findSome? (err row)

/-- InterpretStageRows replays each growing prefix and skips repeated roots. -/
def replay (err : Nat → Nat → Option E) (rows prior : List Nat) :
    List (List Nat) → Option E
  | [] => none
  | [] :: more => replay err rows prior more
  | (op :: ops) :: more =>
    let combined := prior ++ (op :: ops)
    (scan err rows combined).or (replay err rows combined more)

/-- Already successful definitions cannot change a later column's error. -/
theorem extend (err : Nat → Nat → Option E) (rows prior next : List Nat)
    (ok : scan err rows prior = none) :
    scan err rows (prior ++ next) = scan err rows next := by
  apply findSome_congr
  intro row hr
  rw [List.findSome?_append, List.findSome?_eq_none_iff.mp ok row hr]
  rfl

/-- Prefix replay gives the same first error as output-major evaluation. -/
theorem ordered (err : Nat → Nat → Option E) (rows prior : List Nat)
    (groups : List (List Nat)) (ok : scan err rows prior = none) :
    replay err rows prior groups = groups.findSome? (scan err rows) := by
  induction groups generalizing prior with
  | nil => rfl
  | cons group more ih =>
    rw [List.findSome?_cons]
    cases group with
    | nil =>
      have empty : scan err rows [] = none :=
        List.findSome?_eq_none_iff.mpr fun _ _ => rfl
      rw [replay, empty]
      exact ih prior ok
    | cons op ops =>
      rw [replay]
      have step := extend err rows prior (op :: ops) ok
      cases h : scan err rows (op :: ops) with
      | some e => rw [step, h]; rfl
      | none =>
        rw [step, h]
        exact ih _ (step.trans h)

/-- Successful rows before the first failing lane can be omitted even if a
later lane fails in an earlier output. This is the interpreter replay cut. -/
theorem from_first_failure (err : Nat → Nat → Option E) (passed remaining : List Nat)
    (groups : List (List Nat))
    (ok : ∀ defs ∈ groups, scan err passed defs = none) :
    replay err remaining [] groups =
      groups.findSome? (scan err (passed ++ remaining)) := by
  rw [ordered err remaining [] groups
    (List.findSome?_eq_none_iff.mpr fun _ _ => rfl)]
  apply findSome_congr
  intro defs hd
  have h := ok defs hd
  unfold scan at *
  rw [List.findSome?_append, h]
  rfl

/-- Direct row-major reporting would select the later output on row zero.
The earlier output's failure on row one must be reported instead. -/
theorem crossed_failures :
    let err := fun row op : Nat => if row + op = 1 then some op else none
    scan err [0, 1] [0, 1] = some 1 ∧
    replay err [0, 1] [] [[0], [], [1]] = some 0 := by decide

/-- Keep a shared definition at its first use, preserving operand order.
IDs identify identical deterministic computations, including the cast mode. -/
def fresh (seen : List Nat) : List Nat → List Nat
  | [] => []
  | op :: ops =>
    if op ∈ seen then fresh seen ops else op :: fresh (op :: seen) ops

def share (seen : List Nat) : List (List Nat) → List (List Nat)
  | [] => []
  | defs :: more => fresh seen defs :: share (seen ++ defs) more

theorem fresh_row (err : Nat → Option E) (seen ops : List Nat)
    (ok : ∀ op ∈ seen, err op = none) :
    (fresh seen ops).findSome? err = ops.findSome? err := by
  induction ops generalizing seen with
  | nil => rfl
  | cons op ops ih =>
    rw [fresh]
    split
    · next h => simp [List.findSome?, ok op h, ih seen ok]
    · cases he : err op with
      | some e => simp [List.findSome?, he]
      | none =>
        have h : ∀ i ∈ op :: seen, err i = none := by
          intro i hi
          rcases List.mem_cons.mp hi with rfl | hi
          · exact he
          · exact ok i hi
        simp [List.findSome?, he, ih _ h]

/-- A later column may drop earlier definitions only after every logical
row of each earlier column has succeeded. -/
theorem share_columns (err : Nat → Nat → Option E) (rows seen : List Nat)
    (groups : List (List Nat)) (ok : scan err rows seen = none) :
    (share seen groups).findSome? (scan err rows) =
      groups.findSome? (scan err rows) := by
  induction groups generalizing seen with
  | nil => rfl
  | cons defs more ih =>
    have step : scan err rows (fresh seen defs) = scan err rows defs := by
      apply findSome_congr
      intro row hr
      exact fresh_row _ _ _ (List.findSome?_eq_none_iff.mp
        (List.findSome?_eq_none_iff.mp ok row hr))
    rw [share]
    cases h : scan err rows defs with
    | some e => simp [List.findSome?, step, h]
    | none =>
      have next := (extend err rows seen defs ok).trans h
      simp [List.findSome?, step, h, ih _ next]

/-- InterpretStageRows observes success on the shared program before its
first failing lane. The reference evaluates the original unshared columns
from the first row. No success assumption about the reference is needed. -/
theorem shared_replay (err : Nat → Nat → Option E) (passed remaining : List Nat)
    (groups : List (List Nat))
    (ok : ∀ defs ∈ share [] groups, scan err passed defs = none) :
    replay err remaining [] (share [] groups) =
      groups.findSome? (scan err (passed ++ remaining)) := by
  have empty : scan err (passed ++ remaining) [] = none :=
    List.findSome?_eq_none_iff.mpr fun _ _ => rfl
  exact (from_first_failure _ _ _ _ ok).trans (share_columns _ _ _ _ empty)

/-- An invariant may occur after a row-dependent definition. Read the
cached failure at the original definition ID. No prefix assumption about
the invariant set, and no demand assumption about the batch, is needed. -/
theorem sparse_invariants (err : Nat → Nat → Option E) (cache : Nat → Option E)
    (hoist : Nat → Bool) (passed remaining : List Nat)
    (groups : List (List Nat))
    (stable : ∀ row id, hoist id = true → cache id = err row id)
    (ok : ∀ defs ∈ share [] groups, scan err passed defs = none) :
    replay (fun row id => if hoist id then cache id else err row id)
      remaining [] (share [] groups) =
      groups.findSome? (scan err (passed ++ remaining)) := by
  have eq : (fun row id => if hoist id then cache id else err row id) = err := by
    funext row id
    cases h : hoist id with
    | false => rfl
    | true => exact stable row id h
  rw [eq]
  exact shared_replay err passed remaining groups ok

/-- Moving the failure itself ahead of a row-dependent error is unsound. -/
theorem sparse_failure_order :
    let err := fun (_row id : Nat) => some id
    scan err [0] [0, 1] ≠ scan err [0] [1, 0] := by
  decide

end ProjectionReplay

/-! ## LN-08. Passing filter definitions and their use in projections.

Unroll a linked DAG root to its dependency tree. A leaf names a physical
column, never a query literal. The operation label includes the type, arity
and function (including the cast mode). V includes SQL NULL. -/
namespace PassingRows

inductive Expr (Op : Type) where
  | input (column : Nat)
  | unary (op : Op) (child : Expr Op)
  | binary (op : Op) (left right : Expr Op)

variable {Op V E R : Type}

def eval (read : Nat → V) (one : Op → V → Except E V)
    (two : Op → V → V → Except E V) : Expr Op → Except E V
  | .input col => .ok (read col)
  | .unary op child => (eval read one two child).bind (one op)
  | .binary op left right => (eval read one two left).bind fun l =>
    (eval read one two right).bind (two op l)

def aliases (a b : Nat → V) : Expr Op → Prop
  | .input col => a col = b col
  | .unary _ child => aliases a b child
  | .binary _ left right => aliases a b left ∧ aliases a b right

theorem linked (a b : Nat → V) (one : Op → V → Except E V)
    (two : Op → V → V → Except E V) (expr : Expr Op)
    (same : aliases a b expr) : eval a one two expr = eval b one two expr := by
  induction expr with
  | input col => exact congrArg Except.ok same
  | unary op child ih => simp only [eval, ih same]
  | binary op left right ihl ihr =>
    rw [aliases] at same
    simp only [eval, ihl same.1, ihr same.2]

/-- Rejected or failed lanes never demand the projection. -/
def project (keep : Except E Bool) (value : Except E V)
    (emit : V → Except E R) : Except E (Option R) :=
  keep.bind fun accepted =>
    if accepted then value.bind fun v => (emit v).map some else .ok none

/-- Code generation may take the filter's SSA value without repeating the
checked operation only when filter success guarantees its validity. -/
theorem reuse (a b : Nat → V) (one : Op → V → Except E V)
    (two : Op → V → V → Except E V) (expr : Expr Op)
    (same : aliases a b expr) (keep : Except E Bool) (v : V)
    (dominates : keep = .ok true → eval a one two expr = .ok v)
    (emit : V → Except E R) :
    project keep (.ok v) emit = project keep (eval b one two expr) emit := by
  cases keep with
  | error => rfl
  | ok accepted =>
    cases accepted with
    | false => rfl
    | true => rw [← linked a b one two expr same, dominates rfl]

/-- ISERROR can accept a failing computation. Reusing its placeholder as
a successful value would erase the projection's observable error. -/
theorem caught_failure :
    project (.ok true : Except Nat Bool) (.error 7 : Except Nat Nat) Except.ok =
      .error 7 ∧
    project (.ok true : Except Nat Bool) (.ok 0 : Except Nat Nat) Except.ok =
      .ok (some 0) := ⟨rfl, rfl⟩

/-! Passing-row demand for short-circuit predicates. An operand's result
describes what evaluating it would produce. Only a live operand supplies
an SSA definition, even when the hypothetical result is successful. -/
namespace Demand

/-- SQL NOT preserves UNKNOWN and propagates failures. -/
def negate : LeftResult → LeftResult
  | .pass => .reject
  | .reject => .pass
  | other => other

/-- Ordered AND uses the same right-hand mask as the error ballot. -/
def checkedAnd (l r : LeftResult) : LeftResult :=
  if needsRight l then
    match l, r with
    | .unknown, .pass => .unknown
    | _, _ => r
  else l

/-- Ordered OR stops on TRUE or a left failure. -/
def checkedOr (l r : LeftResult) : LeftResult :=
  negate (checkedAnd (negate l) (negate r))

/-- An enclosing NOT reverses the required truth of its operand. -/
theorem not_demand (x : LeftResult) :
    (negate x = .pass ↔ x = .reject) ∧
    (negate x = .reject ↔ x = .pass) := by
  cases x <;> simp [negate]

/-- Both definitions dominate a projection reached through a true AND. -/
theorem and_pass (l r : LeftResult) :
    checkedAnd l r = .pass ↔
      l = .pass ∧ needsRight l = true ∧ r = .pass := by
  cases l <;> cases r <;> simp [checkedAnd, needsRight]

/-- NOT of OR can pass only after both operands evaluated to FALSE. -/
theorem or_reject (l r : LeftResult) :
    checkedOr l r = .reject ↔
      l = .reject ∧ needsRight (negate l) = true ∧ r = .reject := by
  cases l <;> cases r <;> simp [checkedOr, negate, checkedAnd, needsRight]

/-- Success of either connective requires successful evaluation of its
left operand, including when the left value was SQL NULL. -/
theorem left_succeeded (l r : LeftResult) :
    leftFailure (checkedAnd l r) = none ∨ leftFailure (checkedOr l r) = none →
      leftFailure l = none := by
  cases l <;> simp [leftFailure, checkedAnd, checkedOr, negate, needsRight]

/-- If the left operand is known to be NULL, both connectives require
the right operand. A successful result rules out a masked right error. -/
theorem unknown_left (r : LeftResult) :
    needsRight .unknown = true ∧ needsRight (negate .unknown) = true ∧
    leftFailure (checkedAnd .unknown r) = leftFailure r ∧
    leftFailure (checkedOr .unknown r) = leftFailure r := by
  cases r <;> simp [checkedAnd, checkedOr, needsRight, negate, leftFailure]

/-- A passing OR can skip an overflowing right operand. Its value cannot
be supplied to a projection that really demands it. -/
theorem skipped_right :
    checkedOr .pass (.fail .overflow) = .pass ∧
    needsRight (negate .pass) = false := ⟨rfl, rfl⟩

/-- kCheckBool keeps only the low bit as the speculative payload. Even
when a word is invalid, eager rechecking of that payload in the parent
cannot raise a second, unmasked error. The child retains the failure.
The diagnostic is opaque and comes from ordered replay. -/
theorem strict_word (word : BitVec 64) (missing : Bool) (bad : ErrKind) :
    word.toNat % 2 ≤ 1 ∧
    (if !missing && decide (1 < word.toNat) then LeftResult.fail bad
     else if missing then .unknown
     else if word.toNat % 2 = 0 then .reject else .pass) =
    (if missing then .unknown else if word.toNat = 0 then .reject
     else if word.toNat = 1 then .pass else .fail bad) := by
  constructor
  · omega
  · cases missing <;> simp <;> (repeat' first | rfl | omega | split)

/-- The active right-child error bit contributes only if the left
succeeded and did not decide the result. NULL keeps the right child live.
The same equation covers errors raised inside either operand. -/
theorem strict_failure_mask (l r : LeftResult) (isOr : Bool) :
    leftFailure (if isOr then checkedOr l r else checkedAnd l r) =
      (leftFailure l).or (if needsRight (if isOr then negate l else l)
        then leftFailure r else none) := by
  cases isOr <;> cases l <;> cases r <;> rfl

/-- A raw word is checked only after evaluating both operands of XOR.
Execution errors remain distinct from the later domain check. The JIT
needs only the failure bit and the nullable result on successful lanes.
The two error values model ordered replay, not kernel diagnostics. -/
theorem eager_xor (l r : Except ErrKind LeftResult) :
    let result : Except ErrKind LeftResult := l.bind fun a => r.bind fun b =>
      Except.ok (match a, b with
        | .fail e, _ | _, .fail e => LeftResult.fail e
        | .unknown, _ | _, .unknown => .unknown
        | .pass, .reject | .reject, .pass => .pass
        | _, _ => .reject)
    let failure : Except ErrKind LeftResult → Option ErrKind := fun x : Except ErrKind LeftResult =>
      match x with
      | .error e => some e
      | .ok v => leftFailure v
    let word : Except ErrKind LeftResult → LeftResult := fun x : Except ErrKind LeftResult =>
      match x with
      | .ok v => v
      | .error e => LeftResult.fail e
    failure result = (match l, r with
      | .error e, _ | _, .error e => some e
      | .ok a, .ok b => (leftFailure a).or (leftFailure b)) ∧
    (failure result).isSome = ((failure l).isSome || (failure r).isSome) ∧
    (failure result = none →
      word result = if word l = .unknown ∨ word r = .unknown then .unknown
                    else if word l = word r then .reject else .pass) := by
  cases l with
  | error e => cases r <;> simp [Except.bind]
  | ok a =>
    cases r with
    | error e => cases a <;> simp [Except.bind, leftFailure]
    | ok b => cases a <;> cases b <;> simp [Except.bind, leftFailure]

end Demand

/-! The speculative interpreter publishes only complete batches. Here E
represents replayable SQL errors. Cancellation and resource errors bypass
this rule and must be propagated immediately. -/
namespace Batch

variable {Row Out Err : Type}

def selectRows (test : Row → Except Err Bool) : List Row → Except Err (List Row)
  | [] => .ok []
  | row :: rows => (test row).bind fun keep =>
    (selectRows test rows).map fun rest => if keep then row :: rest else rest

def projectRows (emit : Row → Except Err Out) : List Row → Except Err (List Out)
  | [] => .ok []
  | row :: rows => (emit row).bind fun value =>
    (projectRows emit rows).map fun rest => value :: rest

def attempt (test : Row → Except Err Bool) (emit : Row → Except Err Out) :
    List Row → Option (List Out)
  | [] => some []
  | row :: rows =>
    match test row with
    | .error _ => none
    | .ok false => attempt test emit rows
    | .ok true =>
      match emit row with
      | .error _ => none
      | .ok value => (attempt test emit rows).map (value :: ·)

/-- Successful fused execution produces the same selected sequence and
output values, including repeated logical rows. -/
theorem published (test : Row → Except Err Bool) (emit : Row → Except Err Out)
    (rows : List Row) (out : List Out) (ok : attempt test emit rows = some out) :
    ∃ kept, selectRows test rows = .ok kept ∧ projectRows emit kept = .ok out := by
  induction rows generalizing out with
  | nil =>
    simp [attempt] at ok
    subst out
    exact ⟨[], rfl, rfl⟩
  | cons row rows ih =>
    cases ht : test row with
    | error => simp [attempt, ht] at ok
    | ok keep =>
      cases keep with
      | false =>
        rw [attempt, ht] at ok
        obtain ⟨kept, hs, hp⟩ := ih out ok
        exact ⟨kept, by rw [selectRows, ht, hs]; rfl, hp⟩
      | true =>
        cases he : emit row with
        | error => simp [attempt, ht, he] at ok
        | ok value =>
          cases tail : attempt test emit rows with
          | none => simp [attempt, ht, he, tail] at ok
          | some rest =>
            simp [attempt, ht, he, tail] at ok
            subst out
            obtain ⟨kept, hs, hp⟩ := ih rest tail
            exact ⟨row :: kept, by rw [selectRows, ht, hs]; rfl,
              by rw [projectRows, he, hp]; rfl⟩

theorem commit_or_replay (test : Row → Except Err Bool)
    (emit : Row → Except Err Out) (rows : List Row) :
    let reference := (selectRows test rows).bind (projectRows emit)
    (match attempt test emit rows with
      | none => reference
      | some out => Except.ok out) = reference := by
  dsimp only
  cases h : attempt test emit rows with
  | none => rfl
  | some out =>
    obtain ⟨kept, hs, hp⟩ := published test emit rows out h
    rw [hs]
    exact hp.symm

/-- A pure checked prefix produces either its tuple of definitions or
an error. Compute it once, but observe the error only for a nonempty
demand. The suffix may itself fail on any row. -/
theorem invariant_prefix {Defs : Type} (checked : Except Err Defs)
    (suffix : Defs → Row → Except Err Out) (rows : List Row) :
    (if rows.isEmpty then Except.ok [] else
      checked.bind fun defs => projectRows (suffix defs) rows) =
    projectRows (fun row => checked.bind fun defs => suffix defs row) rows := by
  cases rows with
  | nil => rfl
  | cons row rows => cases checked <;> rfl

/-- Propagating the precomputed error before inspecting demand would
report an overflow when every row was filtered out. -/
theorem rejected_prefix_counterexample :
    let checked : Except Nat Nat := .error 1
    let suffix := fun (v row : Nat) => (Except.ok (v + row) : Except Nat Nat)
    checked.bind (fun defs => projectRows (suffix defs) []) ≠
      projectRows (fun row => checked.bind fun defs => suffix defs row) [] := by
  dsimp only
  intro h
  cases h

end Batch

end PassingRows

/-! ## LN-08. Computed group keys consumed by state transitions.

A group lookup may canonicalize its input. A transition still observes
the original value, including its NULL tag and representation. State can
include all groups, ordered error effects and pending spill partitions. -/
namespace KeyOperand

variable {Row Raw Key State Err : Type}

def reduce (key : Row → Except Err Raw)
    (child : Row → Raw → Except Err Raw) (canonical : Raw → Key)
    (step : State → Row → Key → Raw → Except Err State) :
    List Row → State → Except Err State
  | [], state => .ok state
  | row :: rows, state => (key row).bind fun raw =>
      (child row raw).bind fun value =>
        (step state row (canonical raw) value).bind fun next =>
          reduce key child canonical step rows next

/-- The successful key determines the child only for matching bindings.
No injectivity of the canonicalization function is required. -/
theorem share_key (key child : Row → Except Err Raw)
    (canonical : Raw → Key)
    (step : State → Row → Key → Raw → Except Err State)
    (same : ∀ row raw, key row = .ok raw → child row = .ok raw)
    (rows : List Row) (initial : State) :
    reduce key (fun _ raw => .ok raw) canonical step rows initial =
      reduce key (fun row _ => child row) canonical step rows initial := by
  induction rows generalizing initial with
  | nil => rfl
  | cons row rows ih =>
    rw [reduce, reduce]
    cases hk : key row with
    | error => rfl
    | ok raw =>
      simp only [Except.bind, same row raw hk]
      exact congrArg (Except.bind (step initial row (canonical raw) raw)) (funext ih)

/-- Group equality alone is not a sufficient test for transition sharing. -/
theorem folded_key_counterexample :
    let key : Nat → Except Nat Nat := fun _ => .ok 3
    let step := fun (_ _ _ v : Nat) => (Except.ok v : Except Nat Nat)
    reduce key (fun _ v => .ok v) (· % 2) step [0] 0 = .ok 3 ∧
    reduce key (fun _ v => .ok (v % 2)) (· % 2) step [0] 0 = .ok 1 :=
  ⟨rfl, rfl⟩

end KeyOperand

/-! ## Shared NULLIF operands in one active lane.

The operand evaluations are deterministic for the current binding and lane.
Equality can compare different types after conversion. The result retains
the original left representation, including the sign bit of floating zero. -/
namespace SharedNullIf

variable {A B E C : Type}

def strict (eq : A → B → Bool) (left : Except E (Option A))
    (right : Except E (Option B)) : Except E (Option A) :=
  left.bind fun a => right.bind fun b =>
    .ok (match a, b with
      | some x, some y => if eq x y then none else some x
      | _, _ => a)

/-- An SSA comparison controls only the NULL flag. A subsequent consumer
can still use the left operand, and another occurrence can read the same
result even if an intervening expression might fail. -/
theorem share (eq : A → B → Bool) (left : Except E (Option A))
    (right : Except E (Option B)) (next : Option A → Option A → Except E C) :
    (strict eq left right).bind (fun first =>
      left.bind fun a => (next first a).bind fun v =>
        (strict eq left right).bind fun again => .ok (v, again)) =
    left.bind (fun a => right.bind fun b =>
      let hit := a.any fun x => b.any (eq x)
      let result := if hit then none else a
      (next result a).bind fun v => .ok (v, result)) := by
  cases left with
  | error => rfl
  | ok a =>
    cases right with
    | error => rfl
    | ok b =>
      cases a with
      | none => rfl
      | some x =>
        cases b with
        | none => rfl
        | some y => cases h : eq x y <;> simp [strict, Except.bind, h]

/-- A missing left operand does not suppress a failing right operand. -/
theorem missing_left_error (eq : A → B → Bool) (e : E) :
    strict eq (.ok none) (.error e) = .error e := rfl

end SharedNullIf

end TinylambOpt.FirstErrorBallot
