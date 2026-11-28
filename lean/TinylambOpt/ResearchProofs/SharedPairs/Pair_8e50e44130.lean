import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8e50e44130
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
def lanePoints (a : Lane) : List (Nat × Int) :=
  (List.range a.n).map (fun i : Nat => (a.start + i * a.stride, a.base + (i : Int) * a.step))

theorem list_sum_perm {l₁ l₂ : List Int} (p : l₁.Perm l₂) : l₁.sum = l₂.sum := by
  induction p with
  | nil => rfl
  | cons a p ih => simpa using ih
  | swap a b l => simp; omega
  | trans p₁ p₂ ih₁ ih₂ => rw [ih₁, ih₂]

theorem decide_eq_of_iff {a b : Prop} [Decidable a] [Decidable b] (h : a ↔ b) :
    decide a = decide b := by
  by_cases ha : a
  · have hb : b := h.mp ha
    simp [ha, hb]
  · have hb : ¬ b := fun hb => ha (h.mpr hb)
    simp [ha, hb]

theorem filter_congr_bool {α : Type} (l : List α) (p q : α → Bool)
    (h : ∀ x ∈ l, p x = q x) : l.filter p = l.filter q := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      simp only [List.filter_cons]
      rw [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

theorem map_pair_filter {α β : Type} (xs : List α) (f : α → Nat) (g : α → β)
    (p : Nat → Bool) :
    (xs.map (fun x => (f x, g x))).filter (fun r => p r.1) =
      (xs.filter (fun x => p (f x))).map (fun x => (f x, g x)) := by
  induction xs with
  | nil => rfl
  | cons x xs ih => by_cases h : p (f x) <;> simp [h, ih]

theorem range_count_lt (n t : Nat) :
    ((List.range n).filter (fun i => i < t)).length = min n t := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append]
      by_cases h : n < t <;> simp [h, ih] <;> omega

theorem range_sum_between (n tlo thi : Nat) (f : Nat → Int) (hle : tlo ≤ thi) :
    (((List.range n).filter (fun i => tlo ≤ i && i < thi)).map f).sum =
      ((List.range (min n thi)).map f).sum - ((List.range (min n tlo)).map f).sum := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append]
      by_cases h1 : tlo ≤ n <;> by_cases h2 : n < thi
      · simp [h1, h2]
        rw [ih]
        have hmthi : min n thi = n := Nat.min_eq_left (by omega)
        have hmtlo : min n tlo = tlo := Nat.min_eq_right (by omega)
        have hmnthi : min (n + 1) thi = n + 1 := Nat.min_eq_left (by omega)
        have hmntlo : min (n + 1) tlo = tlo := Nat.min_eq_right (by omega)
        rw [hmthi, hmtlo, hmnthi, hmntlo]
        simp [List.range_succ]
        omega
      · simp [h1, h2]
        rw [ih]
        have hnthi : min (n + 1) thi = min n thi := by omega
        have hntlo : min (n + 1) tlo = min n tlo := by omega
        rw [hnthi, hntlo]
      · simp [h1, h2]
        rw [ih]
        have hmthi : min n thi = n := Nat.min_eq_left (by omega)
        have hmtlo : min n tlo = n := Nat.min_eq_left (by omega)
        have hmnthi : min (n + 1) thi = n + 1 := Nat.min_eq_left (by omega)
        have hmntlo : min (n + 1) tlo = n + 1 := Nat.min_eq_left (by omega)
        rw [hmthi, hmtlo, hmnthi, hmntlo]
        simp [List.range_succ]
      · simp [h1, h2]
        omega

theorem pos_lt_iff (start stride i p : Nat) (hs : 0 < stride) :
    start + i * stride < p ↔ i < (p - start + stride - 1) / stride := by
  by_cases hps : p ≤ start
  · have hp0 : p - start = 0 := by omega
    have hzero : (p - start + stride - 1) / stride = 0 := by
      rw [hp0, Nat.zero_add]
      exact Nat.div_eq_of_lt (by omega)
    rw [hzero]
    omega
  · rw [Nat.lt_div_iff_mul_lt hs]
    have hrewrite : p - start + stride - 1 - (stride - 1) = p - start := by omega
    rw [hrewrite]
    omega

theorem beforePos_eq_min (a : Lane) (p : Nat) (hs : 0 < a.stride) :
    beforePos a p = ((List.range a.n).filter (fun i => a.start + i * a.stride < p)).length := by
  unfold beforePos
  have hiff : ∀ i : Nat, (a.start + i * a.stride < p) ↔
      (i < (p - a.start + a.stride - 1) / a.stride) :=
    fun i => pos_lt_iff a.start a.stride i p hs
  rw [filter_congr_bool _ _ _ (fun i _ => decide_eq_of_iff (hiff i)), range_count_lt]

theorem lanePoints_filter_eq (a : Lane) (lo hi : Nat) (hs : 0 < a.stride) :
    (lanePoints a).filter (fun r => lo ≤ r.1 && r.1 < hi) =
      ((List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi)).map
        (fun i : Nat => (a.start + i * a.stride, a.base + (i : Int) * a.step)) := by
  unfold lanePoints
  simpa using (map_pair_filter (List.range a.n) (fun i : Nat => a.start + i * a.stride)
    (fun i : Nat => a.base + (i : Int) * a.step) (fun p : Nat => lo ≤ p && p < hi))

theorem flatMap_filter_length (ls : List Lane) (p : Nat × Int → Bool) :
    ((ls.flatMap lanePoints).filter p).length =
      (ls.map (fun a => ((lanePoints a).filter p).length)).sum := by
  induction ls with
  | nil => simp [lanePoints]
  | cons a as ih => simp [List.filter_append, ih]

theorem flatMap_filter_snd_sum (ls : List Lane) (p : Nat × Int → Bool) :
    (((ls.flatMap lanePoints).filter p).map Prod.snd).sum =
      (ls.map (fun a => (((lanePoints a).filter p).map Prod.snd).sum)).sum := by
  induction ls with
  | nil => simp [lanePoints]
  | cons a as ih => simp [List.filter_append, List.map_append, List.sum_append, ih]

theorem transpose_perm (P n : Nat) (hP : 0 < P) (keep : Nat → Bool) (V : Nat → Nat → Int) :
    (((List.range n).filter (fun i => keep (i % P))).map (fun i => (i, V (i % P) (i / P)))).Perm
    (((List.range (min P n)).filter keep).flatMap (fun r =>
      (List.range ((n - r + P - 1)/P)).map (fun j => (r + j*P, V r j)))) := by
  apply (List.perm_ext_iff_of_nodup ?_ ?_).mpr
  · intro a
    obtain ⟨i0, v0⟩ := a
    simp only [List.mem_map, List.mem_filter, List.mem_range, List.mem_flatMap, Prod.mk.injEq,
      decide_eq_true_eq]
    constructor
    · rintro ⟨i, ⟨hi, hk⟩, rfl, rfl⟩
      refine ⟨i % P, ⟨?_, hk⟩, i / P, ?_, ?_, rfl⟩
      · have := Nat.mod_lt i hP
        have := Nat.mod_le i P
        omega
      · have h := (pos_lt_iff (i % P) P (i / P) n hP).mp (by
          have := Nat.mod_add_div i P
          rw [Nat.mul_comm] at this
          omega)
        exact h
      · have := Nat.mod_add_div i P
        rw [Nat.mul_comm] at this
        omega
    · rintro ⟨r, ⟨hr, hk⟩, j, hj, rfl, rfl⟩
      have hrP : r < P := by omega
      have hlt := (pos_lt_iff r P j n hP).mpr hj
      have hmod : (r + j * P) % P = r := by
        rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hrP]
      have hdiv : (r + j * P) / P = j := by
        rw [Nat.add_mul_div_right _ _ hP, Nat.div_eq_of_lt hrP]; omega
      refine ⟨r + j * P, ⟨hlt, ?_⟩, rfl, ?_⟩
      · rw [hmod]; exact hk
      · rw [hmod, hdiv]
  · have hnd : ((List.range n).filter (fun i => keep (i % P))).Pairwise (· ≠ ·) :=
      List.Pairwise.sublist List.filter_sublist List.nodup_range
    exact List.Pairwise.map _ (fun a b h hab => h (Prod.mk.inj hab).1) hnd
  · show List.Pairwise (· ≠ ·) _
    rw [List.pairwise_flatMap]
    constructor
    · intro r _
      have hnd : (List.range ((n - r + P - 1)/P)).Pairwise (· ≠ ·) := List.nodup_range
      exact List.Pairwise.map _ (fun a b h hab => by
        have := (Prod.mk.inj hab).1
        exact h (Nat.eq_of_mul_eq_mul_right hP (Nat.add_left_cancel this))) hnd
    · have hnd : ((List.range (min P n)).filter keep).Pairwise (· ≠ ·) :=
        List.Pairwise.sublist List.filter_sublist List.nodup_range
      apply hnd.imp_of_mem
      intro r r' hr hr' hne
      intro a ha b hb hab
      simp only [List.mem_map, List.mem_range] at ha hb
      obtain ⟨j, hj, rfl⟩ := ha
      obtain ⟨j', hj', rfl⟩ := hb
      have h1 := (Prod.mk.inj hab).1
      have hrP : r < P := by
        have := (List.mem_filter.mp hr).1
        simp only [List.mem_range] at this; omega
      have hrP' : r' < P := by
        have := (List.mem_filter.mp hr').1
        simp only [List.mem_range] at this; omega
      have e1 : (r + j * P) % P = r := by rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hrP]
      have e2 : (r' + j' * P) % P = r' := by rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hrP']
      rw [h1] at e1
      exact hne (by omega)

theorem rows_eq_filter_map (lay : Layout) (c : Config) (p : Nat → Bool) (g : Nat → Int)
    (h : ∀ i, lay.read c i = if p i then some (g i) else none) :
    rows lay c = ((List.range c.n).filter p).map (fun i => (i, g i)) := by
  unfold rows
  induction (List.range c.n) with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.filterMap_cons, List.filter_cons, h x]
    by_cases hx : p x = true <;> simp [hx, ih]

theorem rows_perm_lanes (lay : Layout) (c : Config) (P : Nat) (hP : 0 < P)
    (p keep : Nat → Bool) (g : Nat → Int) (V : Nat → Nat → Int)
    (h : ∀ i, lay.read c i = if p i then some (g i) else none)
    (hp : ∀ i, i < c.n → p i = keep (i % P)) (hg : ∀ i, i < c.n → g i = V (i % P) (i / P))
    (hl : (lay.lanes c).flatMap lanePoints =
      ((List.range (min P c.n)).filter keep).flatMap (fun r =>
        (List.range ((c.n - r + P - 1)/P)).map (fun j => (r + j*P, V r j)))) :
    (rows lay c).Perm ((lay.lanes c).flatMap lanePoints) := by
  rw [hl, rows_eq_filter_map lay c p g h]
  have e : ((List.range c.n).filter p).map (fun i => (i, g i)) =
      ((List.range c.n).filter (fun i => keep (i % P))).map (fun i => (i, V (i % P) (i / P))) := by
    rw [List.filter_congr (fun i hi => hp i (List.mem_range.mp hi))]
    apply List.map_congr_left
    intro i hi
    have := (List.mem_filter.mp hi).1
    rw [hg i (List.mem_range.mp this)]
  rw [e]
  exact transpose_perm P c.n hP keep V

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8e50e44130
