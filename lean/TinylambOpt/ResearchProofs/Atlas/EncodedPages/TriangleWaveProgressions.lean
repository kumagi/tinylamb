import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a7cc89dc62
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0f7378ab1d

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `TriangleWave.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `TriangleWave.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `TriangleWave.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.TriangleWaveProgressions
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0f7378ab1d.V1 (sum_affine)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a7cc89dc62.V1 (sum_natCast_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (countP_between_eq_sub sum_map_const_int sum_map_ite_zero sum_range_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f.V1 (bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem count_eq_one_of_mem_nodup div_eq_one_of_bounds first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos list_sum_perm mem_of_bounds_dvd mem_progVals mod_step_count nodup_filter_bool partialSum_eq_sum partialSum_succ period_dvd_delta perm_progVals_intersection progMem progVal progVals progVals_nodup progVals_nodup_aux range_filter_mod_eq reduced_coprime root_dvd span_contains_iff squares_succ stripedValue stripedValue_residue striped_sum striped_sum_nat striped_sum_partition striped_sum_partition_nat succ_div_step succ_mod_step sum_map_zero sum_map_zero_nat sum_progVals_filter sum_range_const_nat sum_range_ite_nat sum_range_trunc sum_update sum_update_nat tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

-- Generic list algebra (adapted from a verified sibling proof).
private theorem countP_eq_sum {α : Type} (l : List α) (p : α → Bool) :
    l.countP p = (l.map (fun x => if p x then 1 else 0)).sum := by
  induction l with
  | nil => rfl
  | cons x xs ih => by_cases h : p x <;> simp [h, ih] <;> omega












-- Finite-progression foundations (adapted from a verified sibling proof).




























-- Striped-layout partitioning helpers (adapted from a verified sibling proof).

















open TinylambOpt.ResearchGoals.Atlas.EncodedPages.TriangleWave

private def twVal (c : Config) (i : Nat) : Int :=
  c.base + c.step * (min (i % (2 * width c)) (2 * width c - i % (2 * width c)) : Nat)

private theorem twVal_mod (c : Config) (i : Nat) :
    twVal c (i % (2 * width c)) = twVal c i := by
  unfold twVal
  rw [Nat.mod_mod]

private theorem striped_tw (c : Config) (i : Nat) :
    stripedValue (2 * width c) (fun r => (twVal c r, 0)) i = twVal c i := by
  unfold stripedValue
  simp only [Prod.fst, Prod.snd, Int.zero_mul, Int.add_zero]
  exact twVal_mod c i

private theorem rows_tw (c : Config) :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.rows layout c =
      (List.range c.n).map (fun i => (i, twVal c i)) := by
  unfold twVal
  simp [TinylambOpt.ResearchGoals.Atlas.EncodedPages.rows,
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.TriangleWave.layout]

private theorem lanes_tw (c : Config) :
    layout.lanes c = (List.range (min (2 * width c) c.n)).map (fun r =>
      lane c.n r (2 * width c) (twVal c r) 0) := by
  simp only [TinylambOpt.ResearchGoals.Atlas.EncodedPages.TriangleWave.layout, striped]
  apply List.map_congr_left
  intro r hr
  have hr : r < 2 * width c := by
    have := List.mem_range.mp hr
    omega
  simp [twVal, Nat.mod_eq_of_lt hr]

private theorem countP_map_eq {α : Type} (l : List α) (f : α → Int) (v : Int) :
    l.countP (fun x => v == f x) = (l.map f).countP (fun y => v == y) := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : v == f x <;> simp [h, ih]

private theorem countP_beq_eq_count {α : Type} [BEq α] [LawfulBEq α] (l : List α) (v : α) :
    l.countP (fun x => x == v) = l.count v := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases h : x == v
      · have hveq : x = v := beq_iff_eq.mp h
        have hv : v == x := by rw [hveq]; simp
        simp [h, hveq, hv, ih]
      · have hnev : x ≠ v := by intro he; exact h (by rw [he]; simp)
        have hv : ¬ v == x := by
          intro hh
          exact hnev (beq_iff_eq.mp hh).symm
        simp [h, hnev, hv, ih]

private theorem countP_eq_count_rev {α : Type} [BEq α] [LawfulBEq α] (l : List α) (v : α) :
    l.countP (fun x => v == x) = l.count v := by
  rw [show l.countP (fun x => v == x) = l.countP (fun x => x == v) by
    apply List.countP_congr
    intro x hx
    rw [beq_iff_eq, beq_iff_eq]
    exact eq_comm]
  exact countP_beq_eq_count l v

private theorem countP_const (n : Nat) (b : Bool) :
    (List.range n).countP (fun _ : Nat => b) = if b then n else 0 := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.countP_append]
      by_cases h : b <;> simp [ih, h]

private theorem affine_nodup (base step : Int) (hs : step ≠ 0) : ∀ n : Nat,
    ((List.range n).map (fun k : Nat => base + step * (k : Int))).Nodup := by
  intro n
  induction n with
  | zero => simp
  | succ n ih =>
      rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.map_append]
      simp only [List.nodup_append]
      constructor
      · exact ih
      · constructor
        · simp
        · intro a ha b hb
          rw [List.mem_map] at ha hb
          rcases ha with ⟨k, hk, hka⟩
          rcases hb with ⟨j, hj, hjb⟩
          simp only [List.mem_singleton] at hj
          subst j
          intro heq
          have heq0 : base + step * (k : Int) = base + step * (n : Int) := by
            rw [← hka, ← hjb] at heq
            exact heq
          have heq' : step * (k : Int) = step * (n : Int) := Int.add_left_cancel heq0
          have heq'' : (k : Int) * step = (n : Int) * step := by simpa [Int.mul_comm] using heq'
          have hkn : (k : Int) = (n : Int) := Int.eq_of_mul_eq_mul_right hs heq''
          have hklt : k < n := List.mem_range.mp hk
          omega

private theorem bvals_mem_values (b : Lane) (v : Int) :
    (∃ i, i < b.n ∧ v = b.base + b.step * (i : Int)) ↔ contains (values b) v = true := by
  rw [contains_iff_mem]
  constructor
  · rintro ⟨i, hi, hv⟩
    by_cases hneg : b.step < 0
    · have hnat : (b.step.natAbs : Int) = -b.step := by
        rw [← Int.natAbs_neg b.step]
        exact Int.ofNat_natAbs_of_nonneg (by omega)
      refine ⟨b.n - 1 - i, ?_, ?_⟩
      · simpa [values] using (show b.n - 1 - i < b.n by omega)
      dsimp [progVal]
      unfold values
      simp only [hneg, ↓reduceIte]
      rw [hnat]
      have hi_le : i ≤ b.n - 1 := by omega
      have hsubNat : b.n - 1 - i + i = b.n - 1 := Nat.sub_add_cancel hi_le
      have hsub : ((b.n - 1 - i : Nat) : Int) = ((b.n - 1 : Nat) : Int) - (i : Int) := by
        omega
      rw [hsub]
      grind
    · have hs0or : b.step = 0 ∨ 0 < b.step := by omega
      rcases hs0or with hs0 | hsp
      · have hs0eq : b.step = 0 := hs0
        simp [hs0eq, progVal, values] at hv
        refine ⟨i, ?_, ?_⟩
        · simpa [values] using hi
        · simpa [progVal, values, hs0eq] using hv
      · have hnat : (b.step.natAbs : Int) = b.step :=
          Int.ofNat_natAbs_of_nonneg (by omega)
        refine ⟨i, hi, ?_⟩
        dsimp [progVal]
        unfold values
        simp only [hneg, hsp, ↓reduceIte]
        rw [hnat]
        grind
  · rintro ⟨k, hk, hv⟩
    by_cases hneg : b.step < 0
    · have hnat : (b.step.natAbs : Int) = -b.step := by
        rw [← Int.natAbs_neg b.step]
        exact Int.ofNat_natAbs_of_nonneg (by omega)
      have hk' : k < b.n := by simpa [values] using hk
      have hnpos : 0 < b.n := by omega
      refine ⟨b.n - 1 - k, by omega, ?_⟩
      dsimp [progVal] at hv
      unfold values at hv
      simp only [hneg, ↓reduceIte] at hv
      rw [hnat] at hv
      have hk_le : k ≤ b.n - 1 := by omega
      have hsubNat : b.n - 1 - k + k = b.n - 1 := Nat.sub_add_cancel hk_le
      have hsub : ((b.n - 1 - k : Nat) : Int) = ((b.n - 1 : Nat) : Int) - (k : Int) := by
        omega
      rw [hsub]
      grind
    · have hs0or : b.step = 0 ∨ 0 < b.step := by omega
      rcases hs0or with hs0 | hsp
      · have hs0eq : b.step = 0 := hs0
        simp [hs0eq, progVal, values] at hv
        refine ⟨k, ?_, ?_⟩
        · simpa [values] using hk
        · simpa [progVal, values, hs0eq] using hv
      · have hnat : (b.step.natAbs : Int) = b.step :=
            Int.ofNat_natAbs_of_nonneg (by omega)
        dsimp [progVal] at hv
        unfold values at hv
        simp only [hneg, hsp, ↓reduceIte] at hv
        rw [hnat] at hv
        exact ⟨k, by simpa [values] using hk, by grind⟩

private theorem count_bvals (b : Lane) (v : Int) :
    List.countP (fun i : Nat => v == b.base + b.step * (i : Int)) (List.range b.n) =
      if contains (values b) v then (if b.step == 0 then b.n else 1) else 0 := by
  by_cases hs0 : b.step == 0
  · have hs0eq : b.step = 0 := by simpa using hs0
    rw [hs0eq]
    simp only [Int.zero_mul, Int.add_zero, ↓reduceIte]
    rw [countP_const]
    by_cases hn : b.n = 0
    · rw [hn]
      simp [values]
    · have hnp : 0 < b.n := by omega
      by_cases hv : v == b.base
      · have hveq : v = b.base := beq_iff_eq.mp hv
        rw [if_pos hv]
        have hc : contains (values b) v = true := by
          simp [values, hs0eq, hveq, hnp, contains, lastVal]
        rw [if_pos hc]
        simp
      · rw [if_neg hv]
        have hc : ¬ contains (values b) v := by
          simp [values, hs0eq, hv, hnp, contains, lastVal]
          intro hle
          have hvne : v ≠ b.base := by intro he; exact hv (by rw [he]; simp)
          omega
        rw [if_neg hc]
  · have hsne : b.step ≠ 0 := by simpa using hs0
    rw [countP_map_eq]
    rw [countP_eq_count_rev]
    have hnd : ((List.range b.n).map (fun i : Nat => b.base + b.step * (i : Int))).Nodup :=
      affine_nodup b.base b.step hsne b.n
    by_cases hmem : v ∈ (List.range b.n).map (fun i : Nat => b.base + b.step * (i : Int))
    · have hc : contains (values b) v = true := by
        rw [← bvals_mem_values]
        rcases List.mem_map.mp hmem with ⟨i, hi, hiv⟩
        exact ⟨i, List.mem_range.mp hi, hiv.symm⟩
      rw [if_pos hc, count_eq_one_of_mem_nodup hnd hmem]
      rw [if_neg hs0]
    · have hc : ¬ contains (values b) v := by
        intro hc
        have hex := (bvals_mem_values b v).mpr hc
        rcases hex with ⟨i, hi, hiv⟩
        exact hmem (List.mem_map.mpr ⟨i, List.mem_range.mpr hi, hiv.symm⟩)
      rw [if_neg hc, List.count_eq_zero.mpr hmem]


private theorem intersection_const_left (z : Int) (n : Nat) (q : Progression) :
    intersection ⟨z, 0, n⟩ q =
      if n == 0 || q.n == 0 then ⟨0, 1, 0⟩ else ⟨z, 1, if contains q z then 1 else 0⟩ := by
  by_cases h : n == 0 || q.n == 0
  · simp [intersection, h]
  · simp [intersection, h]

private theorem joinCount_const (z : Int) (nA : Nat) (b : Lane) :
    joinCount (⟨0, 1, nA, z, 0⟩ : Lane) b =
      nA * (if contains (values b) z then (if b.step == 0 then b.n else 1) else 0) := by
  unfold joinCount
  have hva : values (⟨0, 1, nA, z, 0⟩ : Lane) = ⟨z, 0, nA⟩ := by
    simp [values]
  rw [hva, intersection_const_left]
  by_cases hcond : nA = 0 ∨ (values b).n = 0
  · by_cases hn0 : nA = 0
    · subst nA
      simp
    · have hbvn0 : (values b).n = 0 := by omega
      have hc : ¬ contains (values b) z := by
        rw [contains_iff_mem]
        simp [progMem, hbvn0]
      simp [hcond, hn0, hbvn0, hc]
  · have hnA : nA ≠ 0 := by omega
    have hbvn : (values b).n ≠ 0 := by omega
    by_cases hc : contains (values b) z = true
    · simp [hcond, hnA, hbvn, hc, Nat.mul_comm, Nat.mul_left_comm, Nat.mul_assoc]
    · simp [hcond, hnA, hbvn, hc]

private theorem joinCount_lane_eq (start stride n : Nat) (z : Int) (b : Lane) :
    joinCount (⟨start, stride, n, z, 0⟩ : Lane) b = joinCount (⟨0, 1, n, z, 0⟩ : Lane) b := by
  simp [joinCount, values]

theorem sound_ResidueJoin : ResidueJoin.Goal := by
  intro c b
  let p := 2 * width c
  have hp : 0 < p := by dsimp [p, width]; omega
  let make : Nat → Int × Int := fun r => (twVal c r, 0)
  let F : Int → Nat := fun v => List.countP
    (fun i : Nat => v == b.base + b.step * (i : Int)) (List.range b.n)
  rw [rows_tw]
  rw [List.map_map]
  change ((List.range c.n).map (fun i => List.countP
    (fun j : Nat => twVal c i == b.base + b.step * (j : Int)) (List.range b.n))).sum = _
  have hstrip := striped_sum_nat p hp c.n make F
  rw [show (fun i : Nat => F (stripedValue p make i)) = (fun i : Nat => F (twVal c i)) by
    funext i; rw [striped_tw]] at hstrip
  dsimp [make, F] at hstrip
  simp only [Int.zero_mul, Int.add_zero] at hstrip
  rw [hstrip]
  rw [lanes_tw]
  have hinner : ∀ r : Nat,
      ((List.range ((c.n - r + p - 1) / p)).map
        (fun _ : Nat => List.countP
          (fun i : Nat => twVal c r == b.base + b.step * (i : Int)) (List.range b.n))).sum =
      ((c.n - r + p - 1) / p) *
        List.countP (fun i : Nat => twVal c r == b.base + b.step * (i : Int)) (List.range b.n) := by
    intro r
    exact sum_range_const_nat _ _
  simp only [hinner]
  have hcnt : ∀ r : Nat, List.countP
      (fun i : Nat => twVal c r == b.base + b.step * (i : Int)) (List.range b.n) =
      if contains (values b) (twVal c r) then (if b.step == 0 then b.n else 1) else 0 := by
    intro r
    exact count_bvals b (twVal c r)
  simp only [hcnt]
  -- reduce the lane-side sum over r < min p n
  have htrunc : ((List.range p).map (fun r =>
      ((c.n - r + p - 1) / p) *
        (if contains (values b) (twVal c r) then (if b.step == 0 then b.n else 1) else 0))).sum =
      ((List.range (min p c.n)).map (fun r =>
      ((c.n - r + p - 1) / p) *
        (if contains (values b) (twVal c r) then (if b.step == 0 then b.n else 1) else 0))).sum := by
    let f : Nat → Nat := fun r =>
      ((c.n - r + p - 1) / p) *
        (if contains (values b) (twVal c r) then (if b.step == 0 then b.n else 1) else 0)
    have htail : ∀ r ∈ List.range p, ¬ r < min p c.n → (c.n - r + p - 1) / p = 0 := by
      intro r hr hnot
      have hrp : r < p := List.mem_range.mp hr
      have hnle : c.n ≤ r := by
        by_cases hpn : p ≤ c.n
        · have hmin : min p c.n = p := Nat.min_eq_left hpn
          omega
        · have hmin : min p c.n = c.n := Nat.min_eq_right (Nat.le_of_not_ge hpn)
          omega
      have heq : c.n - r + p - 1 = p - 1 := by omega
      rw [heq, Nat.div_eq_of_lt (Nat.sub_lt hp (by omega : 0 < 1))]
    have hf : (List.range p).map f = (List.range p).map (fun r => if r < min p c.n then f r else 0) := by
      apply List.map_congr_left
      intro r hr
      by_cases hlt : r < min p c.n
      · simp [f, hlt]
      · simp [f, hlt, htail r hr hlt]
    change ((List.range p).map f).sum = ((List.range (min p c.n)).map f).sum
    rw [hf]
    exact sum_range_trunc f (min p c.n) p (Nat.min_le_left _ _)
  rw [htrunc]
  rw [show 2 * width c = p by rfl]
  rw [List.map_map]
  change ((List.range (min p c.n)).map (fun r =>
      ((c.n - r + p - 1) / p) *
        (if contains (values b) (twVal c r) then (if b.step == 0 then b.n else 1) else 0))).sum =
    ((List.range (min p c.n)).map (fun r =>
      joinCount (lane c.n r p (twVal c r) 0) b)).sum
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  simp only [lane]
  rw [joinCount_lane_eq, joinCount_const]


private theorem countP_neg (k : Nat) (P : Nat → Bool) :
    (List.range k).countP (fun q => !P q) = k - (List.range k).countP P := by
  induction k with
  | zero => simp
  | succ k ih =>
      rw [show k + 1 = Nat.succ k by omega, List.range_succ, List.countP_append, List.countP_append]
      have hle : (List.range k).countP P ≤ k := by
        rw [List.countP_eq_length_filter]
        simpa using (List.length_filter_le P (List.range k))
      by_cases h : P k <;> simp [h, ih] <;> omega

private theorem sum_not_contains (k : Nat) (z : Int) (P : Nat → Bool) :
    ((List.range k).map (fun q => if P q then 0 else z)).sum =
      ((k - (List.range k).countP P : Nat) : Int) * z := by
  rw [show (fun q => if P q then 0 else z) = (fun q => if (!P q) then z else 0) by
    funext q
    by_cases h : P q <;> simp [h]]
  rw [← sum_map_ite_zero (List.range k) (fun q => !P q) (fun _ => z)]
  rw [sum_map_const_int]
  rw [List.countP_eq_length_filter]
  rw [show ((List.range k).filter (fun q => !P q)).length = k - (List.range k).countP P by
    rw [← List.countP_eq_length_filter, countP_neg]]
  rw [List.countP_eq_length_filter]

private theorem countP_map_fun {α : Type} (l : List α) (f : α → Int) (P : Int → Bool) :
    (l.map f).countP P = l.countP (fun x => P (f x)) := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : P (f x) <;> simp [h, ih]

private theorem partialSum_const (start stride n : Nat) (z : Int) :
    partialSum (⟨start, stride, n, z, 0⟩ : Lane) n = (n : Int) * z := by
  unfold partialSum
  simp

private theorem deletedSum_const (n start stride : Nat) (z : Int) (m : Progression) :
    deletedSum (⟨start, stride, n, z, 0⟩ : Lane) m =
      ((intersection (⟨start, stride, n⟩ : Progression) m).n : Int) * z := by
  unfold deletedSum firstAt slopeAt positions
  simp

private theorem count_del_positions (r p n : Nat) (hp : 0 < p) (m : Progression) :
    (List.range ((n - r + p - 1) / p)).countP (fun q => contains m ((r + q * p : Nat) : Int)) =
      (intersection (⟨r, p, (n - r + p - 1) / p⟩ : Progression) m).n := by
  let A : Progression := ⟨r, p, (n - r + p - 1) / p⟩
  have hApos : 0 < A.step := by dsimp [A]; exact hp
  have hperm := perm_progVals_intersection A m hApos
  have hlen := hperm.length_eq
  have hprog : progVals A = (List.range ((n - r + p - 1) / p)).map (fun q => ((r + q * p : Nat) : Int)) := by
    unfold progVals
    dsimp [A]
  have hlenI : (progVals (intersection A m)).length = (intersection A m).n := by
    simp [progVals]
  rw [hprog] at hlen
  rw [← List.countP_eq_length_filter] at hlen
  rw [countP_map_fun] at hlen
  rw [hlenI] at hlen
  simpa [A] using hlen.symm

private theorem filter_range_lt (p k : Nat) (hk : k ≤ p) :
    (List.range p).filter (fun r => decide (r < k)) = List.range k := by
  induction p with
  | zero =>
      have : k = 0 := by omega
      subst k
      simp
  | succ p ih =>
      rw [show p + 1 = Nat.succ p by omega, List.range_succ, List.filter_append]
      by_cases hkp : k ≤ p
      · rw [ih hkp]
        simp [show ¬ p < k by omega]
      · have hkeq : k = p + 1 := by omega
        subst k
        have hf : (List.range p).filter (fun r => decide (r < p + 1)) = List.range p := by
          apply List.filter_eq_self.mpr
          intro r hr
          have hrp : r < p := List.mem_range.mp hr
          simp [show r < p + 1 by omega]
        rw [hf]
        simp [List.range_succ]

private theorem rows_filter_sum (c : Config) (P : Nat → Bool) :
    (((TinylambOpt.ResearchGoals.Atlas.EncodedPages.rows layout c).filter
      (fun r => P r.1)).map Prod.snd).sum =
    ((List.range c.n).map (fun i => if P i then twVal c i else 0)).sum := by
  rw [rows_tw]
  rw [show ((List.range c.n).map (fun i => (i, twVal c i))).filter (fun r => P r.1) =
      ((List.range c.n).filter (fun i => P i)).map (fun i => (i, twVal c i)) by
    induction List.range c.n with
    | nil => simp
    | cons x xs ih => by_cases h : P x <;> simp [h, ih]]
  simp only [List.map_map]
  rw [show (Prod.snd ∘ fun i => (i, twVal c i)) = twVal c by funext i; rfl]
  rw [← sum_map_ite_zero]

theorem sound_DeleteProgression : DeleteProgression.Goal := by
  intro c mask
  let p := 2 * width c
  have hp : 0 < p := by dsimp [p, width]; omega
  let make : Nat → Int × Int := fun r => (twVal c r, 0)
  let g : Nat → Int → Int := fun i v => if contains mask i then 0 else v
  rw [rows_filter_sum c (fun i => !contains mask i)]
  rw [show (fun i : Nat => if (!contains mask i) = true then twVal c i else 0) =
      (fun i : Nat => g i (twVal c i)) by
    funext i
    dsimp [g]
    by_cases h : contains mask i <;> simp [h]]
  have hstrip := striped_sum p hp c.n make g
  rw [show (fun i : Nat => g i (stripedValue p make i)) = (fun i : Nat => g i (twVal c i)) by
    funext i; rw [striped_tw]] at hstrip
  rw [hstrip]
  dsimp [make, g]
  simp only [Int.zero_mul, Int.add_zero]
  rw [lanes_tw]
  rw [show 2 * width c = p by rfl]
  rw [List.map_map]
  change _ = ((List.range (min p c.n)).map (fun r =>
    partialSum (lane c.n r p (twVal c r) 0) (lane c.n r p (twVal c r) 0).n -
      deletedSum (lane c.n r p (twVal c r) 0) mask)).sum
  have hinner : ∀ r : Nat,
      ((List.range ((c.n - r + p - 1) / p)).map
        (fun q => if contains mask (((r : Nat) : Int) + ((q : Nat) : Int) * ((p : Nat) : Int)) then 0 else twVal c r)).sum =
      ((twVal c r) * (((c.n - r + p - 1) / p) -
        (intersection (⟨r, p, (c.n - r + p - 1) / p⟩ : Progression) mask).n : Nat) : Int) := by
    intro r
    have hcast : ∀ q : Nat, ((r : Nat) : Int) + ((q : Nat) : Int) * ((p : Nat) : Int) = ((r + q * p : Nat) : Int) := by
      intro q
      omega
    rw [show (fun q : Nat => if contains mask (((r : Nat) : Int) + ((q : Nat) : Int) * ((p : Nat) : Int)) then 0 else twVal c r) =
        (fun q : Nat => if contains mask ((r + q * p : Nat) : Int) then 0 else twVal c r) by
      funext q
      rw [hcast]]
    rw [sum_not_contains]
    rw [count_del_positions r p c.n hp mask]
    rw [Int.mul_comm]
  simp only [hinner]
  have htrunc : ((List.range p).map (fun r =>
      (twVal c r * (((c.n - r + p - 1) / p) -
        (intersection (⟨r, p, (c.n - r + p - 1) / p⟩ : Progression) mask).n : Nat) : Int))).sum =
      ((List.range (min p c.n)).map (fun r =>
      (twVal c r * (((c.n - r + p - 1) / p) -
        (intersection (⟨r, p, (c.n - r + p - 1) / p⟩ : Progression) mask).n : Nat) : Int))).sum := by
    let f : Nat → Int := fun r =>
      twVal c r * (((c.n - r + p - 1) / p -
        (intersection (⟨r, p, (c.n - r + p - 1) / p⟩ : Progression) mask).n : Nat) : Int)
    have htail : ∀ r ∈ List.range p, ¬ r < min p c.n → f r = 0 := by
      intro r hr hnot
      have hrp : r < p := List.mem_range.mp hr
      have hnle : c.n ≤ r := by
        by_cases hpn : p ≤ c.n
        · have hmin : min p c.n = p := Nat.min_eq_left hpn
          omega
        · have hmin : min p c.n = c.n := Nat.min_eq_right (Nat.le_of_not_ge hpn)
          omega
      have hq : (c.n - r + p - 1) / p = 0 := by
        have heq : c.n - r + p - 1 = p - 1 := by omega
        rw [heq, Nat.div_eq_of_lt (Nat.sub_lt hp (by omega : 0 < 1))]
      dsimp [f]
      rw [hq]
      simp
    have hf : (List.range p).map f = (List.range p).map (fun r => if r < min p c.n then f r else 0) := by
      apply List.map_congr_left
      intro r hr
      by_cases hlt : r < min p c.n
      · simp [hlt]
      · simp [hlt, htail r hr hlt]
    change ((List.range p).map f).sum = ((List.range (min p c.n)).map f).sum
    rw [hf]
    rw [show (fun r : Nat => if r < min p c.n then f r else 0) =
        (fun r : Nat => if decide (r < min p c.n) then f r else 0) by
      funext r
      by_cases h : r < min p c.n <;> simp [h]]
    rw [← sum_map_ite_zero]
    rw [filter_range_lt p (min p c.n) (Nat.min_le_left _ _)]
  rw [htrunc]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  simp only [lane]
  rw [partialSum_const, deletedSum_const]
  let k := (intersection (⟨r, p, (c.n - r + p - 1) / p⟩ : Progression) mask).n
  have hk : k ≤ (c.n - r + p - 1) / p := by
    dsimp [k]
    rw [← count_del_positions r p c.n hp mask]
    rw [List.countP_eq_length_filter]
    simpa using (List.length_filter_le (fun q => contains mask ((r + q * p : Nat) : Int)) (List.range ((c.n - r + p - 1) / p)))
  have hcast : (((c.n - r + p - 1) / p - k : Nat) : Int) =
      (((c.n - r + p - 1) / p : Nat) : Int) - ((k : Nat) : Int) := by
    omega
  rw [hcast]
  rw [Int.mul_sub]
  rw [Int.mul_comm (twVal c r) (((c.n - r + p - 1) / p : Nat) : Int)]
  rw [Int.mul_comm (twVal c r) ((k : Nat) : Int)]


private def bvalAt (b : Lane) (pos : Int) : Int :=
  b.base + b.step * ((pos - (b.start : Int)) / (b.stride : Int))

private theorem bvalAt_progVal (b : Lane) (hstride : 0 < b.stride) (R : Progression)
    (hR : 0 < R.step) (hdvd : b.stride ∣ R.step)
    (hlo : contains (positions b) R.lo) : ∀ k : Nat,
    bvalAt b (progVal R k) =
      bvalAt b R.lo + (k : Int) * (((R.step / b.stride : Nat) : Int) * b.step) := by
  intro k
  have hstrne : (b.stride : Int) ≠ 0 := by omega
  obtain ⟨m, hm⟩ := hdvd
  have hmInt : (R.step : Int) = (b.stride : Int) * (m : Int) := by exact_mod_cast hm
  obtain ⟨j, hj, hjval⟩ := (contains_iff_mem (positions b) R.lo).mp hlo
  dsimp [positions, progVal] at hjval
  have hdivlo : (R.lo - (b.start : Int)) / (b.stride : Int) = (j : Int) := by
    apply Int.ediv_eq_of_eq_mul_right hstrne
    grind
  have harg : progVal R k - (b.start : Int) =
      (b.stride : Int) * ((j : Int) + (k : Int) * (m : Int)) := by
    unfold progVal
    rw [hmInt]
    grind
  have hdivk : (progVal R k - (b.start : Int)) / (b.stride : Int) =
      (j : Int) + (k : Int) * (m : Int) := by
    rw [harg]
    exact Int.mul_ediv_cancel_left ((j : Int) + (k : Int) * (m : Int)) hstrne
  have hmdvd : R.step / b.stride = m := by
    rw [hm]
    exact Nat.mul_div_right m hstride
  unfold bvalAt
  rw [hdivlo, hdivk, hmdvd]
  grind

private theorem intersection_step_dvd (A B : Progression) (hA : 0 < A.step) (hB : 0 < B.step)
    (hR : 1 < (intersection A B).n) : B.step ∣ (intersection A B).step := by
  let R := intersection A B
  have hRpos : 0 < R.step := intersection_step_pos A B hA
  have hRn : 1 < R.n := by simpa [R] using hR
  have hmemR : ∀ k < R.n, contains R (progVal R k) = true := by
    intro k hk
    rw [contains_iff_mem]
    exact ⟨k, hk, rfl⟩
  have hmemB : ∀ k < R.n, contains B (progVal R k) = true := by
    intro k hk
    exact ((intersection_contains A B (progVal R k)).mp (hmemR k hk)).2
  have h0 := (contains_iff_mem B R.lo).mp (by
    simpa [progVal] using hmemB 0 (by omega))
  have h1 := (contains_iff_mem B (R.lo + R.step)).mp (by
    have hh := hmemB 1 (by omega)
    simpa [progVal] using hh)
  rcases h0 with ⟨i0, hi0, hv0⟩
  rcases h1 with ⟨i1, hi1, hv1⟩
  unfold progVal at hv0 hv1
  have hi01 : i0 ≤ i1 := by
    have hsB : (0 : Int) < B.step := by exact_mod_cast hB
    have hle : (i0 : Int) * B.step ≤ (i1 : Int) * B.step := by grind
    exact_mod_cast (Int.le_of_mul_le_mul_right hle hsB)
  have hdiff : R.step = (i1 - i0) * B.step := by
    have hsub : ((i1 - i0 : Nat) : Int) = (i1 : Int) - (i0 : Int) := by omega
    grind
  change B.step ∣ R.step
  refine ⟨i1 - i0, ?_⟩
  rw [hdiff, Nat.mul_comm]

private theorem aligned_const (a b : Lane) (ha : a.step = 0) :
    aligned a b = a.base *
      (((intersection (positions a) (positions b)).n : Int) *
        firstAt b (intersection (positions a) (positions b)) +
        tri (intersection (positions a) (positions b)).n *
          (slopeAt b (intersection (positions a) (positions b)))) := by
  unfold aligned firstAt slopeAt
  simp [ha]
  grind



private theorem bvalAt_lo_eq_first (b : Lane) (hb : 0 < b.stride) (R : Progression)
    (hlo : contains (positions b) R.lo) : bvalAt b R.lo = firstAt b R := by
  obtain ⟨i, hi, hiv⟩ := (contains_iff_mem (positions b) R.lo).mp hlo
  dsimp [positions, progVal] at hiv
  have hdiv : (R.lo - (b.start : Int)) / (b.stride : Int) = (i : Int) := by
    apply Int.ediv_eq_of_eq_mul_right (by omega : (b.stride : Int) ≠ 0)
    grind
  unfold bvalAt firstAt
  rw [hdiv]
  rw [Int.mul_comm b.step (i : Int)]


private theorem aligned_sum_aux (b : Lane) (hb : 0 < b.stride) (R : Progression)
    (hRpos : 0 < R.step) (hmem : ∀ k < R.n, contains (positions b) (progVal R k) = true) :
    ((progVals R).map (bvalAt b)).sum =
      (R.n : Int) * firstAt b R + tri R.n * slopeAt b R := by
  by_cases h0 : R.n = 0
  · simp [progVals, h0, tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  by_cases h1 : R.n = 1
  · unfold progVals
    rw [h1]
    simp
    have hlo : contains (positions b) R.lo := by simpa [progVal] using hmem 0 (by omega)
    rw [bvalAt_lo_eq_first b hb R hlo]
    unfold slopeAt
    dsimp [positions]
    simp [tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  · have hn2 : 1 < R.n := by omega
    have hlo : contains (positions b) R.lo := by simpa [progVal] using hmem 0 (by omega)
    have hnext : contains (positions b) (R.lo + R.step) := by
      simpa [progVal] using hmem 1 (by omega)
    obtain ⟨i0, hi0, hv0⟩ := (contains_iff_mem (positions b) R.lo).mp hlo
    obtain ⟨i1, hi1, hv1⟩ := (contains_iff_mem (positions b) (R.lo + R.step)).mp hnext
    dsimp [positions, progVal] at hv0 hv1
    have hsB : (0 : Int) < b.stride := by exact_mod_cast hb
    have hi01 : i0 ≤ i1 := by
      have hle : (i0 : Int) * b.stride ≤ (i1 : Int) * b.stride := by grind
      exact_mod_cast (Int.le_of_mul_le_mul_right hle hsB)
    have hdiff : R.step = (i1 - i0) * b.stride := by
      grind
    have hdvd : b.stride ∣ R.step := ⟨i1 - i0, by rw [hdiff, Nat.mul_comm]⟩
    unfold progVals
    rw [List.map_map]
    rw [show (bvalAt b ∘ fun k : Nat => R.lo + (k : Int) * R.step) =
        (fun k : Nat => firstAt b R + (k : Int) * slopeAt b R) by
      funext k
      change bvalAt b (progVal R k) = firstAt b R + (k : Int) * slopeAt b R
      rw [bvalAt_progVal b hb R hRpos hdvd hlo k]
      rw [bvalAt_lo_eq_first b hb R hlo]
      unfold slopeAt
      dsimp [positions]]
    exact sum_affine R.n (firstAt b R) (slopeAt b R)

private theorem sum_eq_single_int (p r : Nat) (hr : r < p) (f : Nat → Int) :
    ((List.range p).map (fun x => if x == r then f x else 0)).sum = f r := by
  have hconst : ∀ x, (if x == r then f x else 0) = if x == r then f r else 0 := by
    intro x
    by_cases h : x == r
    · have h' : x = r := beq_iff_eq.mp h
      simp [h, h']
    · simp [h]
  rw [show (List.range p).map (fun x => if x == r then f x else 0) =
      (List.range p).map (fun x => if x == r then f r else 0) by
    apply List.map_congr_left
    intro x hx
    exact hconst x]
  rw [show (List.range p).map (fun x => if x == r then f r else 0) =
      (List.range p).map (fun x => if x == r then f r + 0 else 0) by
    apply List.map_congr_left
    intro x hx
    by_cases h : x == r <;> simp [h]]
  rw [sum_update p r hr (fun _ : Nat => 0) (f r)]
  rw [sum_map_zero]
  simp

private theorem sum_map_mul_left_int {α : Type} (l : List α) (c : Int) (f : α → Int) :
    ((l.map fun x => c * f x).sum) = c * (l.map f).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih, Int.mul_add]

private theorem bvalAt_of_nat_match (b : Lane) (hb : 0 < b.stride) (pos i : Nat)
    (h : pos = b.start + i * b.stride) :
    bvalAt b (pos : Int) = b.base + b.step * (i : Int) := by
  unfold bvalAt
  have hcast : (pos : Int) = (b.start : Int) + (i : Int) * (b.stride : Int) := by
    exact_mod_cast h
  have hdiv : ((pos : Int) - (b.start : Int)) / (b.stride : Int) = (i : Int) := by
    apply Int.ediv_eq_of_eq_mul_right (by omega : (b.stride : Int) ≠ 0)
    grind
  rw [hdiv]

private theorem inner_sum_match (b : Lane) (hb : 0 < b.stride) (z : Int) (pos i : Nat)
    (hi : i < b.n) (hmatch : pos = b.start + i * b.stride) :
    ((List.range b.n).map (fun j => if pos == b.start + j * b.stride then
      z * (b.base + b.step * (j : Int)) else 0)).sum = z * bvalAt b (pos : Int) := by
  have hfun : ∀ j : Nat, (if pos == b.start + j * b.stride then
      z * (b.base + b.step * (j : Int)) else 0) =
      if j == i then z * bvalAt b (pos : Int) else 0 := by
    intro j
    by_cases hji : j == i
    · have hjeq : j = i := beq_iff_eq.mp hji
      subst j
      have hpj : pos == b.start + i * b.stride := by rw [hmatch]; simp
      rw [if_pos hpj, if_pos hji]
      congr 1
      exact (bvalAt_of_nat_match b hb pos i hmatch).symm
    · have hnone : ¬ pos == b.start + j * b.stride := by
        intro hpj
        have hpj' : pos = b.start + j * b.stride := beq_iff_eq.mp hpj
        have heq : b.start + i * b.stride = b.start + j * b.stride := by omega
        have hmul : i * b.stride = j * b.stride := by omega
        have hij : i = j := Nat.eq_of_mul_eq_mul_right hb (by simpa [Nat.mul_comm] using hmul)
        exact hji (by rw [hij]; simp)
      simp [hnone, hji]
  rw [show (List.range b.n).map (fun j => if pos == b.start + j * b.stride then
      z * (b.base + b.step * (j : Int)) else 0) =
      (List.range b.n).map (fun j => if j == i then z * bvalAt b (pos : Int) else 0) by
    apply List.map_congr_left
    intro j hj
    exact hfun j]
  rw [sum_eq_single_int b.n i hi (fun _ => z * bvalAt b (pos : Int))]

private theorem inner_sum_nomatch (b : Lane) (hb : 0 < b.stride) (z : Int) (pos : Nat)
    (hnone : ∀ i, i < b.n → pos ≠ b.start + i * b.stride) :
    ((List.range b.n).map (fun j => if pos == b.start + j * b.stride then
      z * (b.base + b.step * (j : Int)) else 0)).sum = 0 := by
  rw [show (List.range b.n).map (fun j => if pos == b.start + j * b.stride then
      z * (b.base + b.step * (j : Int)) else 0) =
      (List.range b.n).map (fun _ : Nat => 0) by
    apply List.map_congr_left
    intro j hj
    have hjlt : j < b.n := List.mem_range.mp hj
    have hne := hnone j hjlt
    have hnebeq : ¬ pos == b.start + j * b.stride := by
      intro he
      exact hne (beq_iff_eq.mp he)
    simp [hnebeq]]
  rw [sum_map_zero]

private theorem aligned_lane_aux (r p nA : Nat) (hp : 0 < p) (z : Int) (b : Lane)
    (hb : 0 < b.stride) :
    ((List.range nA).map (fun q =>
      ((List.range b.n).map (fun i => if r + q * p == b.start + i * b.stride then
        z * (b.base + b.step * (i : Int)) else 0)).sum)).sum =
    aligned (⟨r, p, nA, z, 0⟩ : Lane) b := by
  let A : Progression := ⟨r, p, nA⟩
  let B : Progression := positions b
  have hA : 0 < A.step := by dsimp [A]; exact hp
  have hRpos : 0 < (intersection A B).step := intersection_step_pos A B hA
  have hmemR : ∀ k < (intersection A B).n, contains (intersection A B) (progVal (intersection A B) k) = true := by
    intro k hk
    rw [contains_iff_mem]
    exact ⟨k, hk, rfl⟩
  have hmemB : ∀ k < (intersection A B).n, contains B (progVal (intersection A B) k) = true := by
    intro k hk
    exact ((intersection_contains A B (progVal (intersection A B) k)).mp (hmemR k hk)).2
  have hq : ∀ q < nA,
      ((List.range b.n).map (fun i => if r + q * p == b.start + i * b.stride then
        z * (b.base + b.step * (i : Int)) else 0)).sum =
      if contains B ((r + q * p : Nat) : Int) then z * bvalAt b ((r + q * p : Nat) : Int) else 0 := by
    intro q hq
    have hcastq : ((r + q * p : Nat) : Int) = (r : Int) + (q : Int) * (p : Int) := by omega
    by_cases hc : contains B ((r + q * p : Nat) : Int) = true
    · obtain ⟨i, hi, hiv⟩ := (contains_iff_mem B ((r + q * p : Nat) : Int)).mp hc
      dsimp [B, positions, progVal] at hiv
      have hivNat : r + q * p = b.start + i * b.stride := by omega
      rw [inner_sum_match b hb z (r + q * p) i hi hivNat]
      simp [hcastq] at hc ⊢
      simp [hc]
    · have hnone : ∀ i, i < b.n → r + q * p ≠ b.start + i * b.stride := by
        intro i hi he
        apply hc
        rw [contains_iff_mem]
        exact ⟨i, hi, by dsimp [B, positions, progVal]; omega⟩
      rw [inner_sum_nomatch b hb z (r + q * p) hnone]
      simp [hcastq] at hc ⊢
      simp [hc]
  rw [show (List.range nA).map (fun q : Nat => ((List.range b.n).map (fun i => if r + q * p == b.start + i * b.stride then
      z * (b.base + b.step * (i : Int)) else 0)).sum) =
      (List.range nA).map (fun q : Nat => if contains B ((r + q * p : Nat) : Int) then
        z * bvalAt b ((r + q * p : Nat) : Int) else 0) by
    apply List.map_congr_left
    intro q hqmem
    exact hq q (List.mem_range.mp hqmem)]
  rw [show (List.range nA).map (fun q : Nat => if contains B ((r + q * p : Nat) : Int) then
      z * bvalAt b ((r + q * p : Nat) : Int) else 0) =
      (List.range nA).map (fun q : Nat => z * (if contains B ((r + q * p : Nat) : Int) then
        bvalAt b ((r + q * p : Nat) : Int) else 0)) by
    apply List.map_congr_left
    intro q hqmem
    have hcastq : ((r + q * p : Nat) : Int) = (r : Int) + (q : Int) * (p : Int) := by omega
    by_cases hc : contains B ((r + q * p : Nat) : Int)
    · simp [hcastq] at hc ⊢
      simp [hc]
    · simp [hcastq] at hc ⊢
      simp [hc]]
  rw [sum_map_mul_left_int]
  rw [← sum_map_ite_zero (List.range nA)
      (fun q : Nat => contains B ((r + q * p : Nat) : Int))
      (fun q : Nat => bvalAt b ((r + q * p : Nat) : Int))]
  have hprogA : progVals A = (List.range nA).map (fun q => ((r + q * p : Nat) : Int)) := by
    unfold progVals A
    rfl
  rw [show ((List.range nA).filter (fun q : Nat => contains B ((r + q * p : Nat) : Int))).map
        (fun q : Nat => bvalAt b ((r + q * p : Nat) : Int)) =
      ((progVals A).filter (contains B)).map (bvalAt b) by
    rw [hprogA, List.filter_map, List.map_map]
    rfl]
  rw [← sum_progVals_filter A B hA (bvalAt b)]
  rw [aligned_sum_aux b hb (intersection A B) hRpos hmemB]
  rw [aligned_const (a := (⟨r, p, nA, z, 0⟩ : Lane)) (b := b) (by rfl)]
  rfl

theorem sound_AlignedProduct : AlignedProduct.Goal := by
  intro c b hstride
  let p := 2 * width c
  have hp : 0 < p := by dsimp [p, width]; omega
  let make : Nat → Int × Int := fun r => (twVal c r, 0)
  let g : Nat → Int → Int := fun i v =>
    ((List.range b.n).map (fun j => if i == b.start + j * b.stride then
      v * (b.base + b.step * (j : Int)) else 0)).sum
  rw [rows_tw]
  rw [List.map_map]
  change ((List.range c.n).map (fun i => g i (twVal c i))).sum = _
  have hstrip := striped_sum p hp c.n make g
  rw [show (fun i : Nat => g i (stripedValue p make i)) = (fun i : Nat => g i (twVal c i)) by
    funext i; rw [striped_tw]] at hstrip
  rw [hstrip]
  dsimp [make, g]
  simp only [Int.zero_mul, Int.add_zero]
  rw [lanes_tw]
  rw [show 2 * width c = p by rfl]
  rw [List.map_map]
  change _ = ((List.range (min p c.n)).map (fun r =>
    aligned (lane c.n r p (twVal c r) 0) b)).sum
  let f : Nat → Int := fun r =>
    ((List.range ((c.n - r + p - 1) / p)).map (fun q =>
      ((List.range b.n).map (fun i => if r + q * p == b.start + i * b.stride then
        twVal c r * (b.base + b.step * (i : Int)) else 0)).sum)).sum
  have htail : ∀ r ∈ List.range p, ¬ r < min p c.n → f r = 0 := by
    intro r hr hnot
    have hrp : r < p := List.mem_range.mp hr
    have hnle : c.n ≤ r := by
      by_cases hpn : p ≤ c.n
      · have hmin : min p c.n = p := Nat.min_eq_left hpn
        omega
      · have hmin : min p c.n = c.n := Nat.min_eq_right (Nat.le_of_not_ge hpn)
        omega
    have hq : (c.n - r + p - 1) / p = 0 := by
      have heq : c.n - r + p - 1 = p - 1 := by omega
      rw [heq, Nat.div_eq_of_lt (Nat.sub_lt hp (by omega : 0 < 1))]
    dsimp [f]
    rw [hq]
    simp
  have hf : (List.range p).map f = (List.range p).map (fun r => if r < min p c.n then f r else 0) := by
    apply List.map_congr_left
    intro r hr
    by_cases hlt : r < min p c.n
    · simp [hlt]
    · simp [hlt, htail r hr hlt]
  have htrunc : ((List.range p).map f).sum = ((List.range (min p c.n)).map f).sum := by
    rw [hf]
    rw [show (fun r : Nat => if r < min p c.n then f r else 0) =
        (fun r : Nat => if decide (r < min p c.n) then f r else 0) by
      funext r
      by_cases h : r < min p c.n <;> simp [h]]
    rw [← sum_map_ite_zero]
    rw [filter_range_lt p (min p c.n) (Nat.min_le_left _ _)]
  change ((List.range p).map f).sum = _
  rw [htrunc]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  dsimp [f]
  exact aligned_lane_aux r p ((c.n - r + p - 1) / p) hp (twVal c r) b hstride

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.TriangleWaveProgressions
