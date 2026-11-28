import TinylambOpt.ResearchProofs.SharedPairs.Pair_be836debff
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8e50e44130
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6746184ba5

open TinylambOpt.ResearchProofs.SharedPairs.Pair_be836debff.V1 (filterMap_range_split)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_8e50e44130.V1 (beforePos_eq_min decide_eq_of_iff filter_congr_bool flatMap_filter_length flatMap_filter_snd_sum lanePoints lanePoints_filter_eq list_sum_perm map_pair_filter pos_lt_iff range_count_lt range_sum_between rows_eq_filter_map rows_perm_lanes transpose_perm)

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `DeletedSpan.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
- `GrayTile.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout c).filter
  (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
- `PagedTombstones.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
- `RestartedDelta.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.DeletedAndRestartedSliceStates
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6746184ba5.V1 (choose2_succ partialSum_eq_sum partialSum_succ tri_succ)
open TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1.V1 (filterMap_congr' perm_length sum_map_add sum_map_zero_nat)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## Generic list helpers -/

private theorem filterMap_some_eq_map {α β : Type} (l : List α) (f : α → β) :
    l.filterMap (fun x => some (f x)) = l.map f := by
  induction l with
  | nil => rfl
  | cons x xs ih => simp [ih]


private theorem range_filterMap_all {α : Type} (n : Nat) (f : Nat → Option α) (g : Nat → α)
    (h : ∀ i, i < n → f i = some (g i)) :
    (List.range n).filterMap f = (List.range n).map g := by
  rw [← filterMap_some_eq_map (List.range n) g]
  apply filterMap_congr'
  intro i hi
  exact h i (List.mem_range.mp hi)

private theorem rows_range_map (lay : Layout) (c : Config) (f : Nat → Int)
    (h : ∀ i, i < c.n → lay.read c i = some (f i)) :
    rows lay c = (List.range c.n).map (fun i => (i, f i)) := by
  unfold rows
  exact range_filterMap_all c.n (fun i => (lay.read c i).map (fun v => (i, v)))
    (fun i => (i, f i)) (by intro i hi; simp [h i hi])



private theorem sum_map_sub {α : Type} (l : List α) (f g : α → Int) :
    (l.map (fun x => f x - g x)).sum = (l.map f).sum - (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]; omega

private theorem sum_map_mul_int (l : List Int) (c : Int) :
    (l.map (fun x => c * x)).sum = c * l.sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih, Int.mul_add]



private theorem flatMap_congr_left {α β : Type} (l : List α) (f g : α → List β)
    (h : ∀ a ∈ l, f a = g a) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons a as ih => simp [h a (by simp), ih (fun x hx => h x (by simp [hx]))]


private theorem filter_map_pair_snd {α : Type} [BEq α] (xs : List Nat) (f : Nat → α) (v : α) :
    ((xs.map (fun i => (i, f i))).filter (fun r => r.2 == v)).map Prod.fst =
      xs.filter (fun i => f i == v) := by
  induction xs with
  | nil => simp
  | cons x xs ih => by_cases h : f x == v <;> simp [h, ih]

private theorem countP_sum_indicator {α : Type} (l : List α) (p : α → Bool) :
    l.countP p = ((l.map (fun x => if p x then 1 else 0)).sum : Nat) := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih] <;> omega

private theorem countP_eq_sum (l : List (Nat × Int)) (f : Int → Bool) :
    l.countP (fun x => f x.2) = ((l.map (fun x => if f x.2 then 1 else 0)).sum : Nat) := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : f x.2 <;> simp [h, ih] <;> omega


/-! ## Lane arithmetic and slices -/







private theorem range_count_between (n tlo thi : Nat) (hle : tlo ≤ thi) :
    ((List.range n).filter (fun i => tlo ≤ i && i < thi)).length = min n thi - min n tlo := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append]
      by_cases h1 : tlo ≤ n <;> by_cases h2 : n < thi <;> simp [h1, h2, ih] <;> omega





private theorem lane_slice_count (a : Lane) (lo hi : Nat) (hle : lo ≤ hi) (hs : 0 < a.stride) :
    ((lanePoints a).filter (fun r => lo ≤ r.1 && r.1 < hi)).length = beforePos a hi - beforePos a lo := by
  rw [lanePoints_filter_eq a lo hi hs]
  simp only [List.length_map]
  let thi := (hi - a.start + a.stride - 1) / a.stride
  let tlo := (lo - a.start + a.stride - 1) / a.stride
  change ((List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi)).length =
    min a.n thi - min a.n tlo
  have hiff_hi : ∀ i, a.start + i * a.stride < hi ↔ i < thi :=
    fun i => pos_lt_iff a.start a.stride i hi hs
  have hiff_lo : ∀ i, a.start + i * a.stride < lo ↔ i < tlo :=
    fun i => pos_lt_iff a.start a.stride i lo hs
  have hfilter : (List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
      (List.range a.n).filter (fun i : Nat => tlo ≤ i && i < thi) := by
    apply filter_congr_bool
    intro i _
    change decide (lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
      decide (tlo ≤ i ∧ i < thi)
    apply decide_eq_of_iff
    constructor
    · intro h
      constructor
      · by_cases hn : tlo ≤ i
        · exact hn
        · have hitlo : i < tlo := by omega
          have hlt : a.start + i * a.stride < lo := hiff_lo i |>.mpr hitlo
          omega
      · exact hiff_hi i |>.mp h.2
    · intro h
      constructor
      · by_cases hlt : a.start + i * a.stride < lo
        · have hitlo : i < tlo := hiff_lo i |>.mp hlt
          omega
        · omega
      · exact hiff_hi i |>.mpr h.2
  have htle : tlo ≤ thi := by dsimp [tlo, thi]; apply Nat.div_le_div_right; omega
  rw [hfilter, range_count_between a.n tlo thi htle]

private theorem lane_slice_sum (a : Lane) (lo hi : Nat) (hle : lo ≤ hi) (hs : 0 < a.stride) :
    (((lanePoints a).filter (fun r => lo ≤ r.1 && r.1 < hi)).map Prod.snd).sum =
      partialSum a (beforePos a hi) - partialSum a (beforePos a lo) := by
  rw [lanePoints_filter_eq a lo hi hs, List.map_map]
  let f : Nat → Int := fun i => a.base + (i : Int) * a.step
  let thi := (hi - a.start + a.stride - 1) / a.stride
  let tlo := (lo - a.start + a.stride - 1) / a.stride
  have hiff_hi : ∀ i, a.start + i * a.stride < hi ↔ i < thi :=
    fun i => pos_lt_iff a.start a.stride i hi hs
  have hiff_lo : ∀ i, a.start + i * a.stride < lo ↔ i < tlo :=
    fun i => pos_lt_iff a.start a.stride i lo hs
  have hfilter : (List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
      (List.range a.n).filter (fun i : Nat => tlo ≤ i && i < thi) := by
    apply filter_congr_bool
    intro i _
    change decide (lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
      decide (tlo ≤ i ∧ i < thi)
    apply decide_eq_of_iff
    constructor
    · intro h
      constructor
      · by_cases hn : tlo ≤ i
        · exact hn
        · have hitlo : i < tlo := by omega
          have hlt : a.start + i * a.stride < lo := hiff_lo i |>.mpr hitlo
          omega
      · exact hiff_hi i |>.mp h.2
    · intro h
      constructor
      · by_cases hlt : a.start + i * a.stride < lo
        · have hitlo : i < tlo := hiff_lo i |>.mp hlt
          omega
        · omega
      · exact hiff_hi i |>.mpr h.2
  have htle : tlo ≤ thi := by dsimp [tlo, thi]; apply Nat.div_le_div_right; omega
  rw [hfilter]
  change (((List.range a.n).filter (fun i : Nat => tlo ≤ i && i < thi)).map f).sum =
    partialSum a (beforePos a hi) - partialSum a (beforePos a lo)
  rw [range_sum_between a.n tlo thi f htle]
  have bh : beforePos a hi = min a.n thi := by
    rw [beforePos_eq_min a hi hs, filter_congr_bool _ _ _ (fun i _ => decide_eq_of_iff (hiff_hi i)), range_count_lt]
  have bl : beforePos a lo = min a.n tlo := by
    rw [beforePos_eq_min a lo hs, filter_congr_bool _ _ _ (fun i _ => decide_eq_of_iff (hiff_lo i)), range_count_lt]
  rw [bh, bl, ← partialSum_eq_sum, ← partialSum_eq_sum]



private theorem slice_from_rows_eq (lay : Layout) (c : Config) (lo hi : Nat) (hle : lo ≤ hi)
    (heq : rows lay c = (lay.lanes c).flatMap lanePoints)
    (hs : ∀ a ∈ lay.lanes c, 0 < a.stride) :
    let selected := (rows lay c).filter (fun r => lo ≤ r.1 && r.1 < hi)
    let ls := lay.lanes c
    (selected.length,(selected.map Prod.snd).sum) =
      ((ls.map (fun a => beforePos a hi - beforePos a lo)).sum,
       (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a (beforePos a lo))).sum) := by
  dsimp only
  rw [heq]
  let p : Nat × Int → Bool := fun r => lo ≤ r.1 && r.1 < hi
  apply Prod.ext
  · rw [flatMap_filter_length]
    apply congrArg List.sum
    apply List.map_congr_left
    intro a ha
    exact lane_slice_count a lo hi hle (hs a ha)
  · rw [flatMap_filter_snd_sum]
    apply congrArg List.sum
    apply List.map_congr_left
    intro a ha
    exact lane_slice_sum a lo hi hle (hs a ha)

private theorem sum_range_const_nat (m v : Nat) :
    ((List.range m).map (fun _ => v)).sum = m * v := by
  induction m with
  | zero => simp
  | succ m ih =>
      rw [List.range_succ, List.map_append, List.sum_append]
      simp [ih, Nat.succ_mul]


private theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] (l : List α) :
    l.eraseDups.Nodup := by
  cases l with
  | nil => simp
  | cons a as =>
      rw [List.eraseDups_cons]
      apply List.nodup_cons.mpr
      constructor
      · intro hm
        have hm' := List.mem_eraseDups.mp hm
        have hf := (List.mem_filter.mp hm').2
        simp at hf
      · exact nodup_eraseDups (as.filter (fun x => !x == a))
termination_by l.length
decreasing_by
  have h := List.length_filter_le (fun x : α => !x == a) as
  simp only [List.length_cons]
  omega

private theorem eraseDups_perm {α : Type} [BEq α] [LawfulBEq α] {l₁ l₂ : List α}
    (p : l₁.Perm l₂) : l₁.eraseDups.Perm l₂.eraseDups := by
  apply (List.perm_ext_iff_of_nodup (nodup_eraseDups l₁) (nodup_eraseDups l₂)).mpr
  intro a
  rw [List.mem_eraseDups, List.mem_eraseDups]
  exact p.mem_iff

/-! ## LinearOrdinal -/


private theorem slice_from_perm (lay : Layout) (c : Config) (lo hi : Nat) (hle : lo ≤ hi)
    (heq : (rows lay c).Perm ((lay.lanes c).flatMap lanePoints))
    (hs : ∀ a ∈ lay.lanes c, 0 < a.stride) :
    let selected := (rows lay c).filter (fun r => lo ≤ r.1 && r.1 < hi)
    let ls := lay.lanes c
    (selected.length,(selected.map Prod.snd).sum) =
      ((ls.map (fun a => beforePos a hi - beforePos a lo)).sum,
       (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a (beforePos a lo))).sum) := by
  dsimp only
  have hp := heq.filter (fun r : Nat × Int => lo ≤ r.1 && r.1 < hi)
  apply Prod.ext
  · rw [hp.length_eq, flatMap_filter_length]
    apply congrArg List.sum
    apply List.map_congr_left
    intro a ha
    exact lane_slice_count a lo hi hle (hs a ha)
  · rw [list_sum_perm (hp.map Prod.snd), flatMap_filter_snd_sum]
    apply congrArg List.sum
    apply List.map_congr_left
    intro a ha
    exact lane_slice_sum a lo hi hle (hs a ha)


namespace RestartedDelta

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta

private theorem rows_lanes (c : Config) :
    rows layout c = (layout.lanes c).flatMap lanePoints := by
  simp only [layout, List.flatMap_cons, List.flatMap_nil, List.append_nil]
  unfold rows lanePoints span lane
  dsimp only
  have hn1 : (min c.n c.split - 0 + 1 - 1) / 1 = min c.n c.split := by omega
  have hn2 : (min c.n c.n - c.split + 1 - 1) / 1 = c.n - c.split := by omega
  rw [hn1, hn2]
  have hnk : min c.n c.split + (c.n - min c.n c.split) = c.n := by omega
  have key := filterMap_range_split
    (fun i => Option.map (fun x => (i, x))
      (if i < c.split then some (c.base + c.step * (i : Int))
        else some (c.bias + c.step * ((i - c.split : Nat) : Int))))
    (min c.n c.split) (c.n - min c.n c.split)
  rw [hnk] at key
  rw [key]
  congr 1
  · rw [range_filterMap_all _ _ (fun i : Nat => (i, c.base + c.step * (i : Int))) (by
      intro i hi
      have : i < c.split := by omega
      simp [this])]
    apply List.map_congr_left
    intro i _
    simp [Int.mul_comm]
  · by_cases hk : c.n - min c.n c.split = 0
    · rw [hk]
      have : c.n - c.split = 0 := by omega
      rw [this]; rfl
    · have hms : min c.n c.split = c.split := by omega
      rw [hms]
      rw [range_filterMap_all _ _ (fun j : Nat => (c.split + j, c.bias + c.step * (j : Int))) (by
        intro j hj
        have h1 : ¬ (c.split + j < c.split) := by omega
        have h2 : c.split + j - c.split = j := by omega
        simp [h1, h2])]
      have : c.n - c.split = c.n - c.split := rfl
      apply List.map_congr_left
      intro i _
      simp [Int.mul_comm]

theorem sound_RestartedDelta_SliceState : RestartedDelta.SliceState.Goal := by
  intro c lo hi hle
  exact slice_from_perm layout c lo hi hle (by rw [rows_lanes c]) (by
    intro a ha
    simp [layout, span, lane] at ha
    rcases ha with rfl | rfl <;> exact Nat.one_pos)

end RestartedDelta

private theorem filterMap_all_none {α β : Type} (l : List α) (f : α → Option β)
    (h : ∀ x ∈ l, f x = none) : l.filterMap f = [] := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.filterMap_cons]
    rw [h x (by simp)]
    exact ih (fun y hy => h y (by simp [hy]))

namespace DeletedSpan

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.DeletedSpan

private theorem rows_lanes (c : Config) :
    rows layout c = (layout.lanes c).flatMap lanePoints := by
  simp only [layout, List.flatMap_cons, List.flatMap_nil, List.append_nil]
  unfold rows lanePoints span lane
  dsimp only
  have hn1 : (min c.n c.split - 0 + 1 - 1) / 1 = min c.n c.split := by omega
  have hn2 : (min c.n c.n - (c.split + width c) + 1 - 1) / 1 = c.n - (c.split + width c) := by omega
  rw [hn1, hn2]
  have hnk : min c.n c.split + (min (c.n - min c.n c.split) (width c) +
      (c.n - min c.n c.split - min (c.n - min c.n c.split) (width c))) = c.n := by omega
  let F : Nat → Option (Nat × Int) := fun i => Option.map (fun x => (i, x))
      (if c.split ≤ i && i < c.split + width c then none else some (c.base + c.step * (i : Int)))
  have key1 := filterMap_range_split F (min c.n c.split)
    (min (c.n - min c.n c.split) (width c) +
      (c.n - min c.n c.split - min (c.n - min c.n c.split) (width c)))
  rw [hnk] at key1
  have key2 := filterMap_range_split (fun j => F (min c.n c.split + j))
    (min (c.n - min c.n c.split) (width c))
    (c.n - min c.n c.split - min (c.n - min c.n c.split) (width c))
  show (List.range c.n).filterMap F = _
  rw [key1, key2]
  have hw : 0 < width c := by unfold width; omega
  by_cases hk : c.n - min c.n c.split - min (c.n - min c.n c.split) (width c) = 0
  · have hz : c.n - (c.split + width c) = 0 := by omega
    rw [hk, hz]
    have hP2 : (List.range (min (c.n - min c.n c.split) (width c))).filterMap
        (fun j => F (min c.n c.split + j)) = [] := by
      apply filterMap_all_none
      intro j hj
      have hj' := List.mem_range.mp hj
      have : min c.n c.split + j < c.n := by omega
      by_cases hs : min c.n c.split = c.split
      · have h1 : c.split ≤ min c.n c.split + j := by omega
        have h2 : min c.n c.split + j < c.split + width c := by omega
        simp [F, h1, h2]
      · have : min c.n c.split = c.n := by omega
        omega
    rw [hP2]
    rw [range_filterMap_all _ _ (fun i : Nat => (i, c.base + c.step * (i : Int))) (by
      intro i hi
      have h1 : ¬ (c.split ≤ i) := by omega
      simp [F, h1])]
    simp [Int.mul_comm]
  · have hs : min c.n c.split = c.split := by omega
    have hmin : min (c.n - min c.n c.split) (width c) = width c := by omega
    have hP2 : (List.range (min (c.n - min c.n c.split) (width c))).filterMap
        (fun j => F (min c.n c.split + j)) = [] := by
      apply filterMap_all_none
      intro j hj
      have hj' := List.mem_range.mp hj
      have h1 : c.split ≤ min c.n c.split + j := by omega
      have h2 : min c.n c.split + j < c.split + width c := by omega
      simp [F, h1, h2]
    rw [hP2]
    rw [range_filterMap_all (min c.n c.split) F (fun i : Nat => (i, c.base + c.step * (i : Int))) (by
      intro i hi
      have h1 : ¬ (c.split ≤ i) := by omega
      simp [F, h1])]
    rw [range_filterMap_all (c.n - min c.n c.split - min (c.n - min c.n c.split) (width c))
      (fun j => F (min c.n c.split + (min (c.n - min c.n c.split) (width c) + j)))
      (fun j : Nat => (c.split + width c + j, c.base + c.step * ((c.split + width c + j : Nat) : Int))) (by
      intro j hj
      have h1 : ¬ (c.split + width c + j < c.split + width c) := by omega
      have h2 : min c.n c.split + (min (c.n - min c.n c.split) (width c) + j) = c.split + width c + j := by omega
      simp only [F, h2]
      have h3 : c.split ≤ c.split + width c + j := by omega
      simp [h1])]
    simp [hs, Int.mul_comm, Int.mul_add, Int.add_assoc]
    rw [show c.n - c.split - min (c.n - c.split) (width c) = c.n - (c.split + width c) by omega]

theorem sound_DeletedSpan_SliceState : DeletedSpan.SliceState.Goal := by
  intro c lo hi hle
  exact slice_from_perm layout c lo hi hle (by rw [rows_lanes c]) (by
    intro a ha
    simp [layout, span, lane] at ha
    rcases ha with rfl | rfl <;> exact Nat.one_pos)

end DeletedSpan




namespace GrayTile

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.GrayTile

private theorem rows_perm (c : Config) :
    (rows layout c).Perm ((layout.lanes c).flatMap lanePoints) := by
  have hw : 0 < width c := by unfold width; omega
  refine rows_perm_lanes layout c (width c) hw (fun _ => true) (fun _ => true)
    (fun i => c.base + c.step * (((i / width c) * width c + (i % width c ^^^ (i % width c) / 2) : Nat) : Int))
    (fun r j => (c.base + c.step * ((r ^^^ r / 2 : Nat) : Int)) + (j : Int) * (c.step * (width c : Int)))
    (fun i => rfl) (fun i _ => rfl) ?_ ?_
  · intro i _
    push_cast
    simp [Int.mul_add, Int.mul_comm, Int.mul_left_comm, Int.add_assoc]
    exact Int.add_comm _ _
  · simp only [layout, striped, List.flatMap_map]
    rw [List.filter_eq_self.mpr (fun _ _ => rfl)]
    simp [lanePoints, lane]

theorem sound_GrayTile_SliceState : GrayTile.SliceState.Goal := by
  intro c lo hi hle
  exact slice_from_perm layout c lo hi hle (rows_perm c) (by
    intro a ha
    simp only [layout, striped, List.mem_map] at ha
    obtain ⟨r, _, rfl⟩ := ha
    have : 0 < width c := by unfold width; omega
    simpa [lane] using this)

end GrayTile

private theorem filter_lt_range (m w : Nat) :
    (List.range m).filter (fun r => decide (r < w)) = List.range (min m w) := by
  induction m with
  | zero => simp
  | succ m ih =>
    rw [List.range_succ, List.filter_append, ih]
    by_cases h : m < w
    · have h1 : min (m+1) w = m + 1 := by omega
      have h2 : min m w = m := by omega
      rw [h1, h2, List.range_succ]
      simp [h]
    · have h1 : min (m+1) w = min m w := by omega
      rw [h1]
      simp [h]

private theorem paged_iff (w i : Nat) (hw : 0 < w) : (i / w) % 2 = 0 ↔ i % (2 * w) < w := by
  have h := Nat.mod_mul (x := i) (a := w) (b := 2)
  rw [Nat.mul_comm 2 w]
  have hlt := Nat.mod_lt i hw
  rcases (by omega : i / w % 2 = 0 ∨ i / w % 2 = 1) with h0 | h1
  · rw [h0] at h; simp at h; omega
  · rw [h1] at h; simp at h; omega

namespace PagedTombstones

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.PagedTombstones

private theorem rows_perm (c : Config) :
    (rows layout c).Perm ((layout.lanes c).flatMap lanePoints) := by
  have hw : 0 < width c := by unfold width; omega
  refine rows_perm_lanes layout c (2 * width c) (by omega)
    (fun i => (i / width c) % 2 == 0) (fun r => decide (r < width c))
    (fun i => c.base + c.step * (i : Int))
    (fun r j => (c.base + c.step * (r : Int)) + (j : Int) * (c.step * (2 * (width c : Int))))
    (fun i => by simp only [layout]) ?_ ?_ ?_
  · intro i _
    have := paged_iff (width c) i hw
    exact Bool.eq_iff_iff.mpr (by simpa using this)
  · intro i _
    have hi : (i : Int) = ((i % (2 * width c) : Nat) : Int) +
        ((2 * width c : Nat) : Int) * ((i / (2 * width c) : Nat) : Int) := by
      have := Nat.mod_add_div i (2 * width c)
      exact_mod_cast this.symm
    rw [hi]
    simp [Int.mul_add, Int.mul_comm, Int.mul_left_comm, Int.add_assoc]
  · simp only [layout, List.flatMap_map]
    rw [filter_lt_range]
    rw [show min (min (2 * width c) c.n) (width c) = min c.n (width c) by omega]
    simp [lanePoints, lane]

theorem sound_PagedTombstones_SliceState : PagedTombstones.SliceState.Goal := by
  intro c lo hi hle
  exact slice_from_perm layout c lo hi hle (rows_perm c) (by
    intro a ha
    simp only [layout, List.mem_map] at ha
    obtain ⟨r, _, rfl⟩ := ha
    have : 0 < width c := by unfold width; omega
    simp [lane]
    omega)

end PagedTombstones

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.DeletedAndRestartedSliceStates
