import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8e82bb653
import TinylambOpt.ResearchGoals.ClickstreamLayout.Execution

/-!
These models describe encoded clickstream columns and the predicates and aggregates that
can consume them.

Named results include `sound`.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.ClickstreamLayout.DefaultGroupComplement
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8e82bb653.V1 (all_ones_map commute count_all_ones count_erase_head count_filter_compl count_nodup_same_elems intval length_filter_compl lookup_not_mem nat_beq_self nodup_eraseDups nodup_filter)

open TinylambOpt.ResearchGoals.ClickstreamLayout.Execution
open DefaultGroups



private theorem optval : ∀ (a b : Val), ((a == b) = true) ↔ a = b := by
  intro a b
  rcases a with _|u
  · rcases b with _|v
    · exact ⟨fun _ => rfl, fun _ => rfl⟩
    · simp
  · rcases b with _|v
    · simp
    · rw [show ((some u == some v) = (u == v)) from rfl]
      exact ⟨fun h => congrArg some ((intval u v).mp h),
        fun h => (intval u v).mpr (Option.some.inj h)⟩

private theorem listval : ∀ (a b : List Val), ((a == b) = true) ↔ a = b := by
  intro a
  induction a with
  | nil =>
    intro b
    cases b with
    | nil => exact ⟨fun _ => rfl, fun _ => rfl⟩
    | cons y ys =>
      refine ⟨fun h => ?_, fun h => ?_⟩
      · have hq : (([] : List Val) == y :: ys) = false := rfl
        rw [hq] at h
        exact absurd h (by decide)
      · have h2 := congrArg List.length h
        rw [List.length_nil, List.length_cons] at h2
        omega
  | cons x xs ih =>
    intro b
    cases b with
    | nil =>
      refine ⟨fun h => ?_, fun h => ?_⟩
      · have hq : ((x :: xs : List Val) == []) = false := rfl
        rw [hq] at h
        exact absurd h (by decide)
      · have h2 := congrArg List.length h
        rw [List.length_cons, List.length_nil] at h2
        omega
    | cons y ys =>
      rw [show ((x :: xs == y :: ys) = ((x == y) && (xs == ys))) from rfl]
      rw [Bool.and_eq_true, optval, ih]
      exact ⟨fun ⟨h1, h2⟩ => by rw [h1, h2], List.cons.inj⟩


private theorem tupleAt_default : ∀ (lanes : List Lane) (i : Nat),
    ¬(i ∈ touched lanes) → tupleAt lanes i = lanes.map Prod.fst := by
  intro lanes
  induction lanes with
  | nil => intro i _; rfl
  | cons l ls ih =>
    rcases l with ⟨d, es⟩
    intro i h
    have hfull : ¬(i ∈ List.flatMap (fun (x : Lane) => x.2.map Prod.fst) ((d, es) :: ls)) := by
      intro hh
      exact h ((List.mem_eraseDups (l := _)).mpr hh)
    have h1 : ¬(i ∈ es.map Prod.fst) := by
      intro hh
      exact hfull (List.mem_flatMap.mpr ⟨(d, es), List.Mem.head _, hh⟩)
    have h2 : ¬(i ∈ touched ls) := by
      intro hh
      exact hfull (List.mem_append.mpr (Or.inr ((List.mem_eraseDups (l := _)).mp hh)))
    show (es.lookup i).getD d :: tupleAt ls i = d :: ls.map Prod.fst
    rw [lookup_not_mem _ es i h1, ih i h2]
    rfl










private theorem count_map_default : ∀ (f : Nat → List Val) (d key : List Val),
    ∀ (ys : List Nat), (∀ y ∈ ys, f y = d) →
      (ys.map f).count key = if (key == d) = true then ys.length else 0 := by
  intro f d key ys
  induction ys with
  | nil =>
    intro _
    by_cases h : (key == d) = true
    · rw [if_pos h]
      rfl
    · rw [if_neg h]
      rfl
  | cons y t ih =>
    intro h
    rw [List.map_cons, List.count_cons,
      ih (fun j hj => h j (List.Mem.tail _ hj)), List.length_cons]
    have hfy : f y = d := h y (List.Mem.head _)
    rw [hfy]
    by_cases hk : (key == d) = true
    · have hd : (d == key) = true :=
        (listval d key).mpr ((listval key d).mp hk).symm
      simp only [if_pos hk, if_pos hd]
    · have hd : ¬((d == key) = true) := fun hh =>
        hk ((listval key d).mpr ((listval d key).mp hh).symm)
      simp only [if_neg hk, if_neg hd]

private theorem main : ∀ (lanes : List Lane) (n : Nat) (key : List Val),
    (∀ l ∈ lanes, ∀ e ∈ l.2, e.1 < n) →
    ((List.range n).map (tupleAt lanes)).count key =
      ((touched lanes).map (tupleAt lanes)).count key +
        (if key == lanes.map Prod.fst then n - (touched lanes).length else 0) := by
  intro lanes n key h
  have hnod : (touched lanes).Nodup := nodup_eraseDups _
  have hlt : ∀ i ∈ touched lanes, i ∈ List.range n := by
    intro i hi
    rw [List.mem_range]
    rw [DefaultGroups.touched] at hi
    rw [List.mem_eraseDups] at hi
    rcases List.mem_flatMap.mp hi with ⟨l, hl, hie⟩
    rcases List.mem_map.mp hie with ⟨e, he, hie'⟩
    rw [← hie']
    exact h l hl e he
  have hcnt_split := count_filter_compl (fun i => (i ∈ touched lanes))
    (List.range n) (tupleAt lanes) key
  have hlen_split := length_filter_compl (fun i => (i ∈ touched lanes)) (List.range n)
  have hAtd : ∀ i ∈ (List.range n).filter (fun i => (i ∈ touched lanes)),
      i ∈ touched lanes := by
    intro i hi
    exact of_decide_eq_true (List.mem_filter.mp hi).2
  have htdA : ∀ i ∈ touched lanes,
      i ∈ (List.range n).filter (fun i => (i ∈ touched lanes)) := by
    intro i hi
    rw [List.mem_filter]
    exact ⟨hlt i hi, decide_eq_true hi⟩
  have hAnod : ((List.range n).filter (fun i => (i ∈ touched lanes))).Nodup :=
    nodup_filter _ _ List.nodup_range
  have hBdef : ∀ y ∈ (List.range n).filter
      (fun x => !((fun i => (i ∈ touched lanes)) x)),
      tupleAt lanes y = lanes.map Prod.fst := by
    intro y hy
    obtain ⟨_, hy'⟩ := List.mem_filter.mp hy
    have hny : ¬(y ∈ touched lanes) := by
      intro hh
      have hd : decide (y ∈ touched lanes) = true := decide_eq_true hh
      rw [hd] at hy'
      exact absurd hy' (by decide)
    exact tupleAt_default lanes y hny
  have hcntA := count_nodup_same_elems
    ((List.range n).filter (fun i => (i ∈ touched lanes))) hAnod
    (touched lanes) hnod hAtd htdA (tupleAt lanes) key
  have h1 : ((List.range n).filter (fun i => (i ∈ touched lanes))
      |>.map fun _ => (1 : Nat)).count 1 =
      ((List.range n).filter (fun i => (i ∈ touched lanes))).length := by
    rw [← List.length_map (fun _ => (1 : Nat))]
    exact count_all_ones _ (all_ones_map _)
  have h2 : ((touched lanes).map fun _ => (1 : Nat)).count 1 = (touched lanes).length := by
    rw [← List.length_map (fun _ => (1 : Nat))]
    exact count_all_ones _ (all_ones_map _)
  have hlenA : ((List.range n).filter (fun i => (i ∈ touched lanes))).length =
      (touched lanes).length := by
    have hc := count_nodup_same_elems
      ((List.range n).filter (fun i => (i ∈ touched lanes))) hAnod
      (touched lanes) hnod hAtd htdA (fun _ => (1 : Nat)) 1
    rw [← h1, ← h2, hc]
  have hlenB : ((List.range n).filter
      (fun x => !(decide (x ∈ touched lanes)))).length =
      n - (touched lanes).length := by
    rw [List.length_range] at hlen_split
    rw [hlenA] at hlen_split
    omega
  have hcntB := count_map_default (tupleAt lanes) (lanes.map Prod.fst) key _ hBdef
  rw [hcnt_split, hcntA, hcntB, hlenB]

theorem sound : Goal := by
  intro lanes n key h
  exact main lanes n key h

end TinylambOpt.ResearchProofs.ClickstreamLayout.DefaultGroupComplement

-- C++ references to this model or its proof.
-- executor/detail/engine_decisions.hpp
