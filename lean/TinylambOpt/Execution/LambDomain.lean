import TinylambOpt.Execution.RepresentativeRows

/-!
# LambIR row domains and batch guards

`expression/selection_vector.hpp` composes logical indices through an input
mapping. A checked index is a `Fin` after applying the block base, while
`none` is the NULL-extension sentinel. The logical mask belongs to an
occurrence, so two visits to the same physical row may have different masks.
The trace records demanded lanes in order, including SQL NULLs.

The scope below states sufficient conditions for reuse in sections 4.1, 4.12
and 4.15 of docs/ir/74-lambir.md. It is a specification, not a claim that a
generation counter alone tracks a borrowed selection. The source is immutable
for a version, and identities must not wrap or be recycled while in use.
-/

namespace TinylambOpt.Execution.LambDomain

open RepresentativeRows
open Algebra.RunExpansion

variable {n m k : Nat} {A : Type}

/-- Physical reference and active bit. An active NULL extension is still a row. -/
abbrev Lane (n : Nat) := Option (Fin n) × Bool

/-- ComposeRowMapping, combining the masks before accessing a column. -/
def follow (inner : Fin n → Lane m) : Lane n → Lane m
  | (none, active) => (none, active)
  | (some i, active) => ((inner i).1, active && (inner i).2)

/-- A second reselection can be folded into the first, including either
NULL sentinel. No injectivity or monotonicity is required. -/
theorem follow_assoc (inner : Fin n → Lane m) (middle : Fin k → Lane n)
    (outer : Lane k) :
    follow inner (follow middle outer) = follow (follow inner ∘ middle) outer := by
  rcases outer with ⟨_ | i, active⟩
  · rfl
  cases h : middle i with
  | mk row mask =>
    cases row <;> simp [follow, h, Bool.and_assoc]

/-- The outer option denotes an event; the inner option denotes SQL validity. -/
def demand (read : Fin n → Option A) (lane : Lane n) : Option (Option A) :=
  if lane.2 then some (lane.1.bind read) else none

/-- Reference execution tests the outer logical mask, then asks the inner
batch to supply a value only if an actual row was requested. -/
def nested (read : Fin m → Option A) (inner : Fin n → Lane m) :
    Lane n → Option (Option A)
  | (_, false) => none
  | (none, true) => some none
  | (some i, true) => demand read (inner i)

/-- A physical gather through the composed domain produces the exact ordered
trace of nested execution, even for reordered, repeated or masked requests. -/
theorem reselect (read : Fin m → Option A) (inner : Fin n → Lane m)
    (outer : List (Lane n)) :
    (outer.map (follow inner)).filterMap (demand read) =
      outer.filterMap (nested read inner) := by
  rw [List.filterMap_map]
  congr 1
  funext lane
  rcases lane with ⟨_ | i, _ | _⟩ <;> simp [follow, demand, nested]

/-- Compose before run expansion. Repetitions retain their weights, order
and masks, including zero copies and NULL-extended rows. -/
theorem weighted (inner : Fin n → Lane m) (runs : List (Lane n × Nat)) :
    expand (runs.map fun p => (follow inner p.1, p.2)) =
      (expand runs).map (follow inner) := by
  induction runs with
  | nil => rfl
  | cons x xs ih => simp [expand] at ih ⊢; exact ih

/-- Split a batch after any number of logical lanes. Each live occurrence is
observed exactly once even if the cut falls in a run of identical indices. -/
theorem split_batch (read : Fin m → Option A) (inner : Fin n → Lane m)
    (outer : List (Lane n)) (cut : Nat) :
    ((outer.take cut).map (follow inner)).filterMap (demand read) ++
    ((outer.drop cut).map (follow inner)).filterMap (demand read) =
      outer.filterMap (nested read inner) := by
  rw [reselect, reselect, ← List.filterMap_append, List.take_append_drop]

/-- Physical visibility is independent of SQL validity. Filtering hidden
rows before demand suppresses their events rather than turning them into
NULLs. A join sentinel has no physical row to test. -/
theorem visibility (read : Fin n → Option A) (visible : Fin n → Bool)
    (lanes : List (Lane n)) :
    (lanes.map (follow fun i => (some i, visible i))).filterMap (demand read) =
      (lanes.filter fun l => l.1.all visible).filterMap (demand read) := by
  rw [List.filterMap_map, List.filterMap_filter]
  congr 1
  funext lane
  rcases lane with ⟨_ | i, active⟩
  · cases active <;> rfl
  · cases h : visible i <;> simp [follow, demand, h]

/-- Identity includes the input edge (self joins), ordered row mapping and
active bits. The physical version is tracked separately. -/
structure DomainId (n : Nat) where
  producer : Nat
  operand : Nat
  lanes : List (Lane n)
  deriving DecidableEq

/-- A plan generation and region invocation locate an observation point.
A source generation identifies the backing column and representation within
the snapshot and parameter binding. The batch identifies the borrowing
lifetime. Layout includes type, signedness and physical format. -/
structure Version where
  plan : Nat
  invocation : Nat
  point : Nat
  output : Nat
  snapshot : Nat
  binding : Nat
  source : Nat
  generation : Nat
  batch : Nat
  layout : Nat
  deriving DecidableEq

/-- A batch-local fact can be reused only with the same domain and version. -/
structure Scope (n : Nat) where
  version : Version
  domain : DomainId n
  deriving DecidableEq

/-- A live backing column has stable values for a given version. -/
abbrev Column (n : Nat) := Version → Fin n → Option Int

/-- All evaluated values, including NULLs and repeated visits. -/
def trace (col : Column n) (s : Scope n) :=
  s.domain.lanes.filterMap (demand (col s.version))

/-- Admit a prior fact only for the original binding and complete row domain. -/
def reuse (prior current : Scope n) (fact : A) : Option A :=
  if prior = current then some fact else none

/-- Changes to either the binding or the row stream invalidate every fact,
even if the source pointer and row count are unchanged. -/
theorem reject_changed (a b : Scope n) (fact : A) :
    reuse a b fact = none ↔ a.version ≠ b.version ∨ a.domain ≠ b.domain := by
  by_cases h : a.version = b.version
  · cases a
    cases b
    simp_all [reuse]
  · have ne : a ≠ b := fun eq => h (congrArg Scope.version eq)
    simp [reuse, h, ne]

/-- A late completion cannot update a new plan, invocation or column generation. -/
theorem reject_stale (a b : Scope n) (fact : A)
    (stale : a.version.plan ≠ b.version.plan ∨
             a.version.invocation ≠ b.version.invocation ∨
             a.version.generation ≠ b.version.generation) :
    reuse a b fact = none := by
  apply (reject_changed a b fact).mpr
  left
  intro h
  simp [h] at stale

/-- Replacing an index or toggling just one lane's mask invalidates the
borrow even when the column generation and the number of lanes agree. -/
theorem reject_reselection (a b : Scope n) (fact : A) (i : Nat)
    (changed : a.domain.lanes[i]? ≠ b.domain.lanes[i]?) :
    reuse a b fact = none := by
  apply (reject_changed a b fact).mpr
  exact .inr fun h => changed (by rw [h])

/-- Complete filter counts may be used only after a drain with observed input.
A missing observation is distinct from an observed zero output. -/
def complete (prior current : Scope n) (drained : Bool)
    (input output : Nat) : Option (Nat × Nat) :=
  if drained && input != 0 then reuse prior current (input, output) else none

/-- A successful lookup identifies the exact producing scope and both counts. -/
theorem complete_iff (a b : Scope n) (drained : Bool) (i o x y : Nat) :
    complete a b drained i o = some (x, y) ↔
      drained = true ∧ i ≠ 0 ∧ a = b ∧ i = x ∧ o = y := by
  simp [complete, reuse, and_assoc]

/-- Exact signed range guard for input storage. No arithmetic or accumulator
width is inferred from an input bound. SQL NULL has no payload requirement. -/
def fits (width : Nat) : Option Int → Bool
  | none => true
  | some x => decide (-2 ^ (width - 1) ≤ x ∧ x < 2 ^ (width - 1))

/-- Narrow and sign-extend the represented input while retaining validity. -/
def narrow (width : Nat) (cell : Option Int) :=
  cell.map fun x => (BitVec.ofInt width x).toInt

/-- Test the scoped guard before any downstream effect. On failure replay
the current input from its beginning, never a prefix of the old batch. -/
def guarded (width layout : Nat) (col : Column n) (prior current : Scope n) :=
  let certified := (trace col prior).all (fits width)
  if current.version.layout = layout ∧ reuse prior current certified = some true then
    (trace col current).map (narrow width)
  else trace col current

/-- Exact equality preserves order, NULLs and the first error of any subsequent
deterministic consumer. In particular a stale successful guard cannot narrow
an out-of-range value introduced by reselection or a new generation. -/
theorem guarded_sound {width : Nat} (hw : 0 < width) (layout : Nat)
    (col : Column n) (prior current : Scope n) :
    guarded width layout col prior current = trace col current := by
  by_cases h : prior = current
  · subst prior
    simp only [guarded, reuse, ↓reduceIte, Option.some.injEq]
    split
    · rename_i ok
      conv => rhs; rw [← List.map_id (l := trace col current)]
      apply List.map_congr_left
      intro cell hc
      have bounds := List.all_eq_true.mp ok.2 cell hc
      cases cell with
      | none => rfl
      | some x =>
        simp [fits] at bounds
        exact congrArg some (BitVec.toInt_ofInt_eq_self hw bounds.1 bounds.2)
    · rfl
  · simp [guarded, reuse, h]

/-- End to end: a successful observation of the guarded, composed batch
matches both logical counts of the current nested computation. The predicate
counts TRUE only and is fixed by the binding and observation point. -/
theorem observed_reselection {width : Nat} (hw : 0 < width) (layout : Nat)
    (col : Column m) (prior measured current : Scope m)
    (inner : Fin n → Lane m) (outer : List (Lane n))
    (mapping : current.domain.lanes = outer.map (follow inner))
    (keep : Option Int → Bool) (drained : Bool) (i o : Nat)
    (observed : let xs := guarded width layout col prior measured
                complete measured current drained xs.length (xs.filter keep).length =
                  some (i, o)) :
    let ys := outer.filterMap (nested (col current.version) inner)
    drained = true ∧ 0 < i ∧ i = ys.length ∧ o = (ys.filter keep).length := by
  dsimp only at observed ⊢
  rw [guarded_sound hw, complete_iff] at observed
  obtain ⟨done, seen, rfl, rfl, rfl⟩ := observed
  have eq := reselect (col measured.version) inner outer
  unfold trace at *
  rw [mapping, eq] at seen ⊢
  exact ⟨done, Nat.pos_of_ne_zero seen, rfl, rfl⟩

/-! ## Incremental forward analysis of a LambIR region

An instruction may have arbitrarily many consumers. Local transfer reads
only its operands. A clean instruction retains its own transfer and all
its producers are clean. A dirty instruction uses the new transfer even
when its operands have changed. -/
theorem incremental_rows {Fact : Type}
    (uses : Nat → Nat → Prop) (dirty : Nat → Prop)
    (old fresh partialFacts : Nat → Fact)
    (transfer : Nat → (Nat → Fact) → Fact)
    (prior : ∀ i j, uses i j → j < i)
    (closure : ∀ i j, uses i j → dirty j → dirty i)
    (locality : ∀ i a b, (∀ j, uses i j → a j = b j) →
      transfer i a = transfer i b)
    (full : ∀ i, fresh i = transfer i fresh)
    (unchanged : ∀ i, ¬dirty i → old i = transfer i old)
    (retain : ∀ i, ¬dirty i → partialFacts i = old i)
    (update : ∀ i, dirty i → partialFacts i = transfer i partialFacts)
    (i : Nat) : partialFacts i = fresh i := by
  induction i using Nat.strongRecOn with
  | ind i ih =>
    rw [full i]
    by_cases h : dirty i
    · rw [update i h]
      exact locality i _ _ fun j edge => ih j (prior i j edge)
    · rw [retain i h, unchanged i h]
      apply locality
      intro j edge
      have clean : ¬dirty j := fun hj => h (closure i j edge hj)
      exact (retain j clean).symm.trans (ih j (prior i j edge))

/-! ## Join cardinality transfer

Count input occurrences, including duplicates. Of the l and r occurrences,
m and n participate in a match. Every participating pair emits at most one
row. An outer join adds one NULL extension per unmatched occurrence on
each preserved side. The bounds also cover filters that remove rows. -/

/-- Each preserved occurrence emits at most the opposite bound or one
extension, whichever is larger. -/
private theorem preserved_rows {l r L R pairs : Nat}
    (hl : l ≤ L) (hr : r ≤ R) (hm : m ≤ l) (hn : n ≤ r)
    (hp : pairs ≤ m * n) :
    pairs + (l - m) ≤ L * max 1 R := by
  have matched := Nat.le_trans hp (Nat.mul_le_mul_left m
    (show n ≤ max 1 R by omega))
  have unmatched := Nat.mul_le_mul_left (l - m) (show 1 ≤ max 1 R by omega)
  rw [Nat.mul_one] at unmatched
  have total := Nat.add_le_add matched unmatched
  rw [← Nat.add_mul, Nat.add_sub_of_le hm] at total
  exact Nat.le_trans total (Nat.mul_le_mul_right _ hl)

/-- LambIR upper bounds for inner, left, right and full joins respectively.
For FULL, no matches can require the sum bound. With matches, the product
covers extensions since (m - 1)(n - 1) ≤ (L - 1)(R - 1). -/
theorem join_upper_bounds {l r L R pairs : Nat}
    (hl : l ≤ L) (hr : r ≤ R) (hm : m ≤ l) (hn : n ≤ r)
    (hp : pairs ≤ m * n) :
    pairs ≤ L * R ∧
    pairs + (l - m) ≤ L * max 1 R ∧
    pairs + (r - n) ≤ R * max 1 L ∧
    pairs + (l - m) + (r - n) ≤ max (L + R) (L * R) := by
  refine ⟨Nat.le_trans hp (Nat.mul_le_mul (Nat.le_trans hm hl) (Nat.le_trans hn hr)),
    preserved_rows hl hr hm hn hp,
    preserved_rows hr hl hn hm (by rw [Nat.mul_comm n m]; exact hp), ?_⟩
  cases m with
  | zero => rw [Nat.zero_mul] at hp; omega
  | succ i =>
    cases n with
    | zero => rw [Nat.mul_zero] at hp; omega
    | succ j =>
      cases L with
      | zero => omega
      | succ u =>
        cases R with
        | zero => omega
        | succ v =>
          have h := Nat.mul_le_mul (show i ≤ u by omega) (show j ≤ v by omega)
          simp only [Nat.succ_mul, Nat.mul_succ] at hp ⊢
          omega

/-- If either input is empty, no occurrence participates. With one
extension per unmatched occurrence the preserved sides survive exactly. -/
theorem join_empty_input {l r pairs : Nat}
    (hm : m ≤ l) (hn : n ≤ r) (hp : pairs ≤ m * n)
    (leftMatched : m ≤ pairs) (rightMatched : n ≤ pairs)
    (empty : l = 0 ∨ r = 0) :
    pairs = 0 ∧ pairs + (l - m) = l ∧ pairs + (r - n) = r ∧
    pairs + (l - m) + (r - n) = l + r := by
  rcases empty with h | h
  · rw [show m = 0 by omega, Nat.zero_mul] at hp
    omega
  · rw [show n = 0 by omega, Nat.mul_zero] at hp
    omega

end TinylambOpt.Execution.LambDomain
