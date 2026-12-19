import Std

/-!
This model describes the former LowProgram reverse marking pass. Its roots
include the result and fallible instructions, with activation masks among
their dependencies. It justifies skipping dead pure nodes with stable IDs.
Production EmitScalar now keeps masked errors live through the LLVM row
error output. These theorems do not establish correctness of LLVM DCE.
-/

namespace TinylambOpt.JitSimd.EffectAwareDce

/-- Data dependencies and the potential to signal a SQL error. -/
structure Node where
  deps : List Nat
  effect : Bool

/-- One backward pass propagates demand to all predecessors. -/
def demand (code : List Node) (start result : Nat) :=
  (code.zipIdx start).foldr (fun (n,i) live =>
    if n.effect || live.contains i then i :: n.deps ++ live else live) [result]

/-- Start numbering at the entry node. -/
def mark (code : List Node) (result : Nat) := demand code 0 result

/-- Live masks and operands survive a single reverse scan of topological code. -/
def ClosureGoal : Prop :=
  ∀ (code : List Node) (result : Nat),
    (∀ (i : Nat) (n : Node), code[i]? = some n → ∀ j ∈ n.deps, j < i) →
    ∀ (i : Nat) (n : Node), code[i]? = some n →
      (n.effect = true ∨ i ∈ mark code result) →
      i ∈ mark code result ∧ ∀ j ∈ n.deps, j ∈ mark code result

/-- Evaluate with stable IDs. The operation reads only its explicit dependencies.
The Bool records an active error after masking. -/
def advance {V : Type} (op : Nat → List (Option V) → V × Bool)
    (keep : Nat → Bool) (state : List (Option V) × Bool) (entry : Node × Nat) :=
    let (vs,err) := state
    let (n,i) := entry
    if keep i then
      let v := op i (n.deps.map fun j => vs[j]?.join)
      (vs ++ [some v.1], err || (n.effect && v.2))
    else (vs ++ [none], err)

/-- Execute the numbered program from an empty register file. -/
def run {V : Type} (op : Nat → List (Option V) → V × Bool)
    (keep : Nat → Bool) (code : List Node) :=
  code.zipIdx.foldl (advance op keep) ([], false)

/-- Dead values can disappear, but popped errors and the final live value cannot. -/
def PreservationGoal : Prop :=
  ∀ (V : Type) (op : Nat → List (Option V) → V × Bool) (code : List Node) (r : Nat),
    (∀ (i : Nat) (n : Node), code[i]? = some n → ∀ j ∈ n.deps, j < i) →
    let all := run op (fun _ => true) code
    let dce := run op (mark code r).contains code
    all.2 = dce.2 ∧ all.1[r]? = dce.1[r]?

/-- Earlier nodes add only smaller IDs, so a later instruction cannot become
newly live after it was visited. The output ID stays live even for empty code. -/
private theorem closed (code : List Node) (start r : Nat)
    (topo : ∀ e ∈ code.zipIdx start, ∀ j ∈ e.1.deps, j < e.2) :
    r ∈ demand code start r ∧
    ∀ e ∈ code.zipIdx start, e.1.effect = true ∨ e.2 ∈ demand code start r →
      e.2 ∈ demand code start r ∧ ∀ j ∈ e.1.deps, j ∈ demand code start r := by
  induction code generalizing start with
  | nil => simp [demand]
  | cons n ns ih =>
    simp only [List.zipIdx_cons, List.forall_mem_cons] at topo ⊢
    obtain ⟨hr,ht⟩ := ih (start+1) topo.2
    let live := demand ns (start+1) r
    have eq : demand (n::ns) start r =
        if n.effect || live.contains start then start :: n.deps ++ live else live := rfl
    rw [eq]
    split
    · refine ⟨by simp [live,hr], fun _ => by simp; grind, ?_⟩
      intro e he h
      have bound := List.le_snd_of_mem_zipIdx he
      have old : e.1.effect = true ∨ e.2 ∈ live := by
        simp only [List.mem_cons,List.mem_append] at h
        rcases h with eff|(eq|dep)|mem
        · exact .inl eff
        · omega
        · have := topo.1 _ dep; omega
        · exact .inr mem
      obtain ⟨hi,hj⟩ := ht e he old
      exact ⟨by simp [live,hi], fun j hm => by simp [live,hj j hm]⟩
    · rename_i no
      exact ⟨hr, fun h => (no (by simpa using h)).elim, ht⟩

/-- Restate the reverse scan invariant in terms of instruction lookups. -/
theorem closure : ClosureGoal := by
  intro code r topo i n hi
  exact (closed code 0 r (fun e he => topo _ _ (List.mem_zipIdx_iff_getElem?.mp he))).2
    (n,i) (List.mk_mem_zipIdx_iff_getElem?.mpr hi)

/-- Register files agree at live IDs. Their lengths and sticky error flags agree. -/
private def agree {V : Type} (live : List Nat) (i : Nat)
    (a b : List (Option V) × Bool) : Prop :=
  a.1.length = i ∧ b.1.length = i ∧ a.2 = b.2 ∧ ∀ j ∈ live, a.1[j]? = b.1[j]?

/-- Appending an unused result cannot disturb other registers. -/
private theorem push {V : Type} {live : List Nat} {i : Nat}
    {a b : List (Option V) × Bool} (h : agree live i a b)
    (x y : Option V) (e : Bool) (same : i ∈ live → x = y) :
    agree live (i+1) (a.1 ++ [x],e) (b.1 ++ [y],e) := by
  obtain ⟨ha,hb,_,eq⟩ := h
  refine ⟨by simp [ha],by simp [hb],rfl,?_⟩
  intro j hj
  simp only [List.getElem?_append,ha,hb]
  split
  · exact eq j hj
  · by_cases hji : j = i
    · subst j; rw [same hj]
    · rw [List.getElem?_eq_none (by simp; omega), List.getElem?_eq_none (by simp; omega)]

/-- Forward simulation using the backward dependency invariant. -/
private theorem simulate {V : Type} (op : Nat → List (Option V) → V × Bool)
    (live : List Nat) (code : List Node) (i : Nat)
    (deps : ∀ e ∈ code.zipIdx i, e.1.effect = true ∨ e.2 ∈ live →
      e.2 ∈ live ∧ ∀ j ∈ e.1.deps, j ∈ live)
    (a b : List (Option V) × Bool) (h : agree live i a b) :
    agree live (i+code.length)
      ((code.zipIdx i).foldl (advance op (fun _ => true)) a)
      ((code.zipIdx i).foldl (advance op live.contains) b) := by
  induction code generalizing i a b with
  | nil => exact h
  | cons n ns ih =>
    simp only [List.zipIdx_cons,List.forall_mem_cons] at deps
    rw [List.zipIdx_cons,List.foldl_cons,List.foldl_cons,List.length_cons,
      show i + (ns.length + 1) = i + 1 + ns.length by omega]
    apply ih _ deps.2
    by_cases hi : i ∈ live
    · have eq : n.deps.map (fun j => a.1[j]?.join) = n.deps.map (fun j => b.1[j]?.join) :=
        List.map_congr_left fun j hj => congrArg Option.join (h.2.2.2 j ((deps.1 (.inr hi)).2 j hj))
      simp [advance,hi,eq,h.2.2.1]
      exact push h _ _ _ fun _ => rfl
    · have no : n.effect = false := Bool.eq_false_iff.mpr fun e => hi (deps.1 (.inl e)).1
      simp [advance,hi,no,h.2.2.1]
      exact push h _ _ _ fun mem => (hi mem).elim

/-- The final result and every active error survive dead-code elimination. -/
theorem preservation : PreservationGoal := by
  intro V op code r topo
  obtain ⟨hr,hd⟩ := closed code 0 r (fun e he => topo _ _ (List.mem_zipIdx_iff_getElem?.mp he))
  have sim := simulate op (mark code r) code 0 hd ([],false) ([],false)
    ⟨rfl,rfl,rfl,fun _ _ => rfl⟩
  exact ⟨sim.2.2.1,sim.2.2.2 r hr⟩

end TinylambOpt.JitSimd.EffectAwareDce
