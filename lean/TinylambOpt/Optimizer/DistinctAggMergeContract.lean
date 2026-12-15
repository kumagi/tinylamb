import Std

/-!
# Distinct aggregate merge contract across partitions

Merging partial states for `COUNT(DISTINCT x)` and `SUM(DISTINCT x)` across parallel
partitions preserves the exact set of distinct values (with SQL `NULL` treated as a
single distinct value) when each partial state carries its deduplicated value list
rather than scalar counts.

Modeled claims:
- `Goal` / `sound` — deduplicating per partition and merging the deduplicated lists
  produces the same distinct count (`values`) and distinct sum (`sumValues`) as
  evaluating over the flattened input.
-/

namespace TinylambOpt.Optimizer.DistinctAggMergeContract

abbrev V := Option Int

def appears (x : V) : List V → Bool
  | [] => false
  | y :: ys => x == y || appears x ys

/-- Keep the first occurrence of each distinct value (NULL is one group). -/
def dedup : List V → List V
  | [] => []
  | x :: xs => x :: (dedup xs).filter (fun y => y != x)

def addOpt (a : Option Int) (v : V) : Option Int :=
  match v with | none => a | some x => some (a.getD 0 + x)

def values (rows : List V) : Nat := (dedup rows).length
def sumValues (rows : List V) : Option Int := (dedup rows).foldl addOpt none

/-- A partial state is the exact set of distinct values seen so far. -/
def mergePartial (parts : List (List V)) : List V :=
  dedup (parts.foldl (fun acc p => acc ++ dedup p) [])

/-- Naive plan: merge only the scalar counts; this is deliberately wrong when
    partitions overlap and serves as a regression fixture. -/
def naiveCountSum (parts : List (List V)) : Nat :=
  (parts.map (fun p => values p)).sum

def Goal : Prop :=
  ∀ (parts : List (List V)),
    let rows := parts.flatten
    let merged := mergePartial parts
    values merged = values rows ∧ sumValues merged = sumValues rows

example : dedup [some 1, none, some 1, none, some 2] = [some 1, none, some 2] := by decide

example : values [some 1, none, some 1, none, some 2] = 3 := by decide

example : naiveCountSum [[some 1, some 2], [some 2, some 3]] = 4 := by decide
example : values [[some 1, some 2], [some 2, some 3]].flatten = 3 := by decide

private theorem addOpt_comm_apply (a : Option Int) (x y : V) :
    addOpt (addOpt a x) y = addOpt (addOpt a y) x := by
  cases a <;> cases x <;> cases y <;> simp [addOpt] <;> ac_rfl

private theorem foldl_addOpt_perm {l₁ l₂ : List V} (h : l₁.Perm l₂) (a : Option Int) :
    l₁.foldl addOpt a = l₂.foldl addOpt a :=
  h.foldl_eq' (by intro x hx y hy z; exact addOpt_comm_apply z x y) a

private theorem dedup_mem : ∀ (x : V) (l : List V), x ∈ dedup l ↔ x ∈ l
  | x, [] => by simp [dedup]
  | x, y :: ys => by
      simp [dedup, dedup_mem]
      constructor
      · intro h
        rcases h with h | ⟨hmem, hne⟩
        · exact Or.inl h
        · by_cases hxy : x = y
          · exact Or.inl hxy
          · exact Or.inr hmem
      · intro h
        rcases h with h | h
        · exact Or.inl h
        · by_cases hxy : x = y
          · exact Or.inl hxy
          · exact Or.inr ⟨h, hxy⟩

private theorem nodup_dedup : ∀ (l : List V), (dedup l).Nodup
  | [] => by simp [dedup]
  | x :: xs => by
      rw [dedup]
      apply List.nodup_cons.mpr
      constructor
      · intro hx
        rw [List.mem_filter] at hx
        simpa using hx.2
      · exact List.Pairwise.filter (fun y : V => y != x) (nodup_dedup xs)

private theorem mem_foldl_dedup (x : V) : ∀ (parts : List (List V)) (acc : List V),
    x ∈ parts.foldl (fun a p => a ++ dedup p) acc ↔ x ∈ acc ∨ ∃ p ∈ parts, x ∈ dedup p
  | [], acc => by simp
  | p :: ps, acc => by
      simp only [List.foldl_cons]
      rw [mem_foldl_dedup x ps (acc ++ dedup p)]
      simp [List.mem_append, or_assoc]

theorem sound : Goal := by
  intro parts
  let rows := parts.flatten
  let merged := mergePartial parts
  have hmem : ∀ x : V, x ∈ merged ↔ x ∈ rows := by
    intro x
    unfold merged mergePartial rows
    rw [dedup_mem]
    rw [mem_foldl_dedup]
    simp [dedup_mem]
  have hperm : (dedup merged).Perm (dedup rows) := by
    apply (List.perm_ext_iff_of_nodup (nodup_dedup merged) (nodup_dedup rows)).2
    intro x
    rw [dedup_mem, dedup_mem, hmem]
  constructor
  · exact hperm.length_eq
  · exact foldl_addOpt_perm hperm none

end TinylambOpt.Optimizer.DistinctAggMergeContract
