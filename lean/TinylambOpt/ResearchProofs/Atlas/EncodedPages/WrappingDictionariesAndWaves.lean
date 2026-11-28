import TinylambOpt.ResearchProofs.SharedPairs.Pair_494b20cb64
import TinylambOpt.ResearchProofs.SharedPairs.Pair_ce63da4180
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_8d34641c3b
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a7cc89dc62
import TinylambOpt.ResearchProofs.SharedPairs.Sig_37e5cb369c

open TinylambOpt.ResearchProofs.SharedPairs.Pair_494b20cb64.V1 (filter_congr_bool lanePoints range_count_between range_count_lt range_sum_between residue_count_eq_zero_of_ge residue_lt_of_count sum_const_one_range sum_map_le sum_map_sub_nat)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_ce63da4180.V1 (choose2_succ countP_eq_sum div_eq_one_of_bounds even_or_odd filterMap_congr' filterMap_some_eq_map list_sum_perm partialSum_eq_sum partialSum_succ range_filterMap_all range_succ_map' range_succ_map_sum stripedValue succ_div_step sum_map_add_int sum_map_mul_int sum_map_sub sum_map_zero_nat sum_range_add sum_range_const_nat sum_range_get_count sum_range_ite_nat sum_range_mul_const sum_range_trunc sum_update_nat tri_succ)

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved (9 claims, including the following)

- `AlternatingSign.CancelPairs` — `∀ c, ((rows layout c).map Prod.snd).sum =
  -c.step*((c.n/2:Nat):Int) + if c.n%2 == 1 then c.base+c.step*(c.n-1:Nat) else 0`
- `AlternatingSign.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
- `DictionaryCycle.DuplicateCodes` — `∀ c v, c.dict ≠ [] → occurrence layout c v =
  (c.n/c.dict.length)*c.dict.count v + (c.dict.take (c.n%c.dict.length)).count v`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.WrappingDictionariesAndWaves
open TinylambOpt.ResearchProofs.SharedPairs.Sig_37e5cb369c.V1 (ceilDiv_eq pos_lt_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a7cc89dc62.V1 (sum_natCast_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_8d34641c3b.V1 (succ_mod_step)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## Generic list and arithmetic helpers -/









private theorem decide_eq_of_iff {a b : Prop} [Decidable a] [Decidable b] (h : a ↔ b) :
    decide a = decide b := by
  by_cases ha : a
  · have hb : b := h.mp ha
    simp [ha, hb]
  · have hb : ¬ b := fun hb => ha (h.mpr hb)
    simp [ha, hb]


private theorem map_pair_filter {α β : Type} (xs : List α) (f : α → Nat) (g : α → β)
    (p : Nat → Bool) :
    (xs.map (fun x => (f x, g x))).filter (fun r => p r.1) =
      (xs.filter (fun x => p (f x))).map (fun x => (f x, g x)) := by
  induction xs with
  | nil => rfl
  | cons x xs ih => by_cases h : p (f x) <;> simp [h, ih]

private theorem map_congr {α β : Type} (l : List α) (f g : α → β)
    (h : ∀ x ∈ l, f x = g x) : l.map f = l.map g := by
  induction l with
  | nil => rfl
  | cons x xs ih => simp [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

private theorem sum_congr_int {α : Type} (l : List α) (f g : α → Int)
    (h : ∀ x ∈ l, f x = g x) : (l.map f).sum = (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [h x (by simp), ih (fun y hy => h y (by simp [hy]))]






private theorem sum_eq_single (p r : Nat) (hr : r < p) (f : Nat → Nat) :
    ((List.range p).map (fun x => if x == r then f x else 0)).sum = f r := by
  have hconst : ∀ x, (if x == r then f x else 0) = if x == r then f r else 0 := by
    intro x
    by_cases h : x == r
    · have h' : x = r := Nat.eq_of_beq_eq_true h
      simp [h, h']
    · simp [h]
  rw [show (List.range p).map (fun x => if x == r then f x else 0) =
      (List.range p).map (fun x => if x == r then f r else 0) from
      List.map_congr_left (fun x hx => hconst x)]
  rw [show (List.range p).map (fun x => if x == r then f r else 0) =
      (List.range p).map (fun x => if x == r then f r + 0 else 0) by
        apply List.map_congr_left
        intro x hx
        by_cases h : x == r <;> simp [h]]
  rw [sum_update_nat p r hr (fun _ : Nat => 0) (f r), sum_map_zero_nat]
  simp



private theorem count_take_get : ∀ (k : Nat) (l : List Int) (v : Int),
    (l.take k).count v =
      ((List.range k).map (fun r => if r < l.length && l[r]?.getD 0 == v then 1 else 0)).sum := by
  intro k
  induction k with
  | zero => intro l v; simp
  | succ k ih =>
      intro l v
      cases l with
      | nil => simp [sum_map_zero_nat]
      | cons a as =>
          simp only [List.length_cons]
          rw [show k + 1 = Nat.succ k by omega, List.take_succ_cons]
          rw [List.count_cons]
          rw [ih as v]
          rw [range_succ_map']
          simp only [List.sum_cons, List.getElem?_cons_zero, Option.getD_some,
            List.getElem?_cons_succ]
          have hsimp : ∀ i : Nat,
              (if i + 1 < as.length + 1 && as[i]?.getD 0 == v then 1 else 0) =
              if i < as.length && as[i]?.getD 0 == v then 1 else 0 := by
            intro i
            by_cases h : i < as.length && as[i]?.getD 0 == v <;> simp [h] <;> omega
          rw [show (List.range k).map (fun i : Nat =>
              if i + 1 < as.length + 1 && as[i]?.getD 0 == v then 1 else 0) =
              (List.range k).map (fun i : Nat =>
              if i < as.length && as[i]?.getD 0 == v then 1 else 0) from
              List.map_congr_left (fun i hi => hsimp i)]
          simp
          omega








/-! ## Lane slices -/







private theorem beforePos_eq_min (a : Lane) (p : Nat) (hs : 0 < a.stride) :
    beforePos a p = ((List.range a.n).filter (fun i => a.start + i * a.stride < p)).length := by
  unfold beforePos
  have hiff : ∀ i : Nat, (a.start + i * a.stride < p) ↔ (i < (p - a.start + a.stride - 1) / a.stride) :=
    fun i => pos_lt_iff a.start a.stride i p hs
  have hf : (List.range a.n).filter (fun i => a.start + i * a.stride < p) =
      (List.range a.n).filter (fun i => i < (p - a.start + a.stride - 1) / a.stride) :=
    filter_congr_bool _ _ _ (fun i _ => decide_eq_of_iff (hiff i))
  rw [hf, range_count_lt]

private theorem lanePoints_filter_eq (a : Lane) (lo hi : Nat) (hs : 0 < a.stride) :
    (lanePoints a).filter (fun r => lo ≤ r.1 && r.1 < hi) =
      ((List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi)).map
        (fun i : Nat => (a.start + i * a.stride, a.base + (i : Int) * a.step)) := by
  unfold lanePoints
  simpa using (map_pair_filter (List.range a.n) (fun i : Nat => a.start + i * a.stride)
    (fun i : Nat => a.base + (i : Int) * a.step) (fun p : Nat => lo ≤ p && p < hi))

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
    intro i hi_mem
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
  rw [lanePoints_filter_eq a lo hi hs]
  simp only [List.map_map]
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
    intro i hi_mem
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
  rw [← partialSum_eq_sum, ← partialSum_eq_sum]
  have bh : beforePos a hi = min a.n thi := by
    rw [beforePos_eq_min a hi hs]
    rw [filter_congr_bool _ _ _ (fun i _ => decide_eq_of_iff (hiff_hi i))]
    rw [range_count_lt]
  have bl : beforePos a lo = min a.n tlo := by
    rw [beforePos_eq_min a lo hs]
    rw [filter_congr_bool _ _ _ (fun i _ => decide_eq_of_iff (hiff_lo i))]
    rw [range_count_lt]
  rw [bh, bl]

private theorem slice_flatMap (ls : List Lane)
    (hspos : ∀ a ∈ ls, 0 < a.stride) (lo hi : Nat) (hle : lo ≤ hi) :
    let selected := (ls.flatMap lanePoints).filter (fun r => lo ≤ r.1 && r.1 < hi)
    (selected.length,(selected.map Prod.snd).sum) =
      ((ls.map (fun a => beforePos a hi - beforePos a lo)).sum,
       (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a (beforePos a lo))).sum) := by
  dsimp
  induction ls with
  | nil => simp
  | cons a ls ih =>
      simp only [List.flatMap_cons, List.filter_append, List.map_append, List.length_append,
        List.sum_append, List.map_cons, List.sum_cons, List.length_cons, List.mem_cons]
      have ha := hspos a (by simp)
      have hlen := lane_slice_count a lo hi hle ha
      have hsum := lane_slice_sum a lo hi hle ha
      have ih' := ih (fun b hb => hspos b (by simp [hb]))
      have ih1 := congrArg Prod.fst ih'
      have ih2 := congrArg Prod.snd ih'
      simp only at ih1 ih2
      apply Prod.ext <;> simp only [Prod.fst, Prod.snd]
      · rw [ih1]; simp [hlen]
      · rw [ih2]; simp [hsum]

private theorem slice_from_perm (lay : Layout) (c : Config) (lo hi : Nat) (hle : lo ≤ hi)
    (hperm : (rows lay c).Perm ((lay.lanes c).flatMap lanePoints))
    (hs : ∀ a ∈ lay.lanes c, 0 < a.stride) :
    let selected := (rows lay c).filter (fun r => lo ≤ r.1 && r.1 < hi)
    let ls := lay.lanes c
    (selected.length,(selected.map Prod.snd).sum) =
      ((ls.map (fun a => beforePos a hi - beforePos a lo)).sum,
       (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a (beforePos a lo))).sum) := by
  dsimp only
  let p : Nat × Int → Bool := fun r => lo ≤ r.1 && r.1 < hi
  have hf : ((rows lay c).filter p).Perm (((lay.lanes c).flatMap lanePoints).filter p) := hperm.filter p
  have hslic := slice_flatMap (lay.lanes c) hs lo hi hle
  apply Prod.ext
  · rw [hf.length_eq]
    simpa [p] using congrArg Prod.fst hslic
  · rw [list_sum_perm (hf.map Prod.snd)]
    simpa [p] using congrArg Prod.snd hslic

/-! ## Modular residue partitions and striped lanes -/


private theorem mod_step_count (n p r : Nat) (hp : 0 < p) (hr : r < p) :
    (n - r + p - 1) / p = n / p + if r < n % p then 1 else 0 := by
  have hd := Nat.div_add_mod n p
  have hs := Nat.mod_lt n hp
  by_cases hnr : n < r
  · have hdiv : n / p = 0 := Nat.div_eq_of_lt (by omega)
    have hm : n - r + p - 1 = p - 1 := by grind
    have hnot : ¬ r < n % p := by omega
    have hpdiv : (p - 1) / p = 0 := Nat.div_eq_of_lt (Nat.sub_lt hp (by omega : 0 < 1))
    simp [hm, hdiv, hnot, hpdiv]
  · have hrn : r ≤ n := by omega
    have hsub : n - r + p - 1 = n / p * p + (n % p + p - 1 - r) := by grind
    rw [hsub, Nat.mul_comm (n / p) p]
    rw [Nat.mul_add_div hp (n / p) (n % p + p - 1 - r)]
    by_cases hlt : r < n % p
    · have hge : p ≤ n % p + p - 1 - r := by omega
      have hlt2 : n % p + p - 1 - r < 2 * p := by omega
      have hdiv2 : (n % p + p - 1 - r) / p = 1 := div_eq_one_of_bounds _ _ hp hge hlt2
      simp [hlt, hdiv2]
    · have hle : n % p ≤ r := by omega
      have hlt2 : n % p + p - 1 - r < p := by omega
      have hdiv2 : (n % p + p - 1 - r) / p = 0 := Nat.div_eq_of_lt hlt2
      simp [hlt, hdiv2]



private theorem residue_count_succ (n p r : Nat) (hp : 0 < p) (hr : r < p) :
    (n + 1 - r + p - 1) / p = (n - r + p - 1) / p + if n % p == r then 1 else 0 := by
  rw [mod_step_count (n+1) p r hp hr, mod_step_count n p r hp hr]
  rw [succ_mod_step n p hp, succ_div_step n p hp]
  by_cases hn : n % p == r
  · have hnp : n % p = r := Nat.eq_of_beq_eq_true hn
    have hltold : ¬ r < n % p := by omega
    by_cases hs : r + 1 < p
    · have hltnew : r < r + 1 := by omega
      simp [hnp, hs, hltnew, hltold]
    · have hltnew : ¬ r < 0 := by omega
      simp [hnp, hs, hltnew, hltold]
  · have hne0 : n % p ≠ r := by intro he; exact hn (by rw [he]; simp)
    have hltold : r < n % p ∨ n % p < r := by
      by_cases hrlt : r < n % p
      · exact Or.inl hrlt
      · right; omega
    by_cases h : n % p + 1 < p
    · rcases hltold with hlt | hgt
      · have hltnew : r < n % p + 1 := by omega
        simp [hn, h, hlt, hltnew]
      · have hltnew : ¬ r < n % p + 1 := by omega
        have hnlt : ¬ r < n % p := by omega
        simp [hn, h, hnlt, hltnew]
    · have heq : n % p + 1 = p := by have hs' := Nat.mod_lt n hp; omega
      have hlt : r < n % p := by omega
      have hltnew : ¬ r < 0 := by omega
      simp [hn, h, hlt, hltnew]


private theorem sum_ite_filter {α : Type} (l : List α) (p : α → Bool) (v : Int) :
    ((l.map (fun x => if p x then v else 0)).sum) =
      (((l.filter p).map (fun _ => v)).sum) := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih]

private theorem range_filter_eq_out (p a : Nat) (h : p ≤ a) :
    (List.range p).filter (fun r => r == a) = [] := by
  induction p with
  | zero => simp
  | succ p ih =>
      rw [List.range_succ, List.filter_append]
      have hne : (p == a) = false := beq_eq_false_iff_ne.mpr (by omega)
      rw [ih (by omega)]
      simp [hne]

private theorem range_filter_eq_singleton (p a : Nat) (ha : a < p) :
    (List.range p).filter (fun r => r == a) = [a] := by
  induction p with
  | zero => omega
  | succ p ih =>
      rw [List.range_succ, List.filter_append]
      by_cases hap : a < p
      · have htail : (List.filter (fun r => r == a) [p]) = [] := by
          have hne : (p == a) = false := beq_eq_false_iff_ne.mpr (by omega)
          simp [hne]
        rw [ih hap, htail]
        simp
      · have haeq : a = p := by omega
        subst a
        rw [range_filter_eq_out p p (by omega)]
        simp

private theorem range_filter_mod_singleton (n p : Nat) (hp : 0 < p) :
    (List.range p).filter (fun r => n % p == r) = [n % p] := by
  have hlt : n % p < p := Nat.mod_lt n hp
  have hf : (List.range p).filter (fun r => n % p == r) =
      (List.range p).filter (fun r => r == n % p) := by
    apply filter_congr_bool
    intro r hr
    by_cases h : n % p == r
    · have h' : r == n % p := by
        have heq : n % p = r := Nat.eq_of_beq_eq_true h
        rw [heq]
        simp
      simp [h, h']
    · have hne : n % p ≠ r := by intro he; exact h (by rw [he]; simp)
      have h' : ¬ r == n % p := by
        intro hh
        have heq : r = n % p := Nat.eq_of_beq_eq_true hh
        exact hne heq.symm
      simp [h, h']
  rw [hf, range_filter_eq_singleton p (n % p) hlt]

private theorem residue_partition_sum (n p : Nat) (hp : 0 < p) (f : Nat → Int) :
    ((List.range (min p n)).map (fun r =>
      ((List.range ((n - r + p - 1) / p)).map (fun q => f (r + q*p))).sum)).sum =
      ((List.range n).map f).sum := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ← ih]
      simp
      by_cases hnp : n < p
      · have hminn : min p n = n := Nat.min_eq_right (by omega)
        have hmins : min p (n+1) = n+1 := Nat.min_eq_right (by omega)
        rw [hminn, hmins]
        rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.map_append, List.sum_append]
        have hsum : ((List.range n).map (fun r =>
            ((List.range ((n+1-r+p-1)/p)).map (fun q => f (r+q*p))).sum)).sum =
            ((List.range n).map (fun r =>
            ((List.range ((n-r+p-1)/p)).map (fun q => f (r+q*p))).sum)).sum := by
          apply sum_congr_int
          intro r hr
          have hrp : r < p := by have := List.mem_range.mp hr; omega
          have hnmod : n % p = n := Nat.mod_eq_of_lt hnp
          have hne : ¬ n % p == r := by
            intro hh
            have heq : n % p = r := Nat.eq_of_beq_eq_true hh
            have hmem := List.mem_range.mp hr
            omega
          rw [residue_count_succ n p r hp hrp]
          simp [hne]
        rw [hsum]
        have hlast : ((List.range ((n+1-n+p-1)/p)).map (fun q => f (n+q*p))).sum = f n := by
          have hcnt : (n+1-n+p-1)/p = 1 := by
            have hn1 : n + 1 - n = 1 := by omega
            rw [hn1]
            have hp1 : 1 + p - 1 = p := by omega
            rw [hp1, Nat.div_self hp]
          rw [hcnt]; simp
        simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
        rw [hlast]; omega
      · have hminn : min p n = p := Nat.min_eq_left (by omega)
        have hmins : min p (n+1) = p := Nat.min_eq_left (by omega)
        rw [hminn, hmins]
        have hsum : ((List.range p).map (fun r =>
            ((List.range ((n+1-r+p-1)/p)).map (fun q => f (r+q*p))).sum)).sum =
            ((List.range p).map (fun r =>
              ((List.range ((n-r+p-1)/p)).map (fun q => f (r+q*p))).sum +
                if n % p == r then f n else 0)).sum := by
          apply sum_congr_int
          intro r hr
          have hrp : r < p := List.mem_range.mp hr
          rw [residue_count_succ n p r hp hrp]
          by_cases hnr : n % p == r
          · rw [if_pos hnr, range_succ_map_sum]
            have hcnt : (n - r + p - 1) / p = n / p := by
              rw [mod_step_count n p r hp hrp]
              have hlt : ¬ r < n % p := by
                have heq : n % p = r := Nat.eq_of_beq_eq_true hnr
                omega
              simp [hlt]
            rw [hcnt]
            have hval : r + (n / p) * p = n := by
              have hd := Nat.div_add_mod n p
              rw [Nat.mul_comm p (n / p)] at hd
              have heq : n % p = r := Nat.eq_of_beq_eq_true hnr
              omega
            rw [hval]; simp [hnr]
          · simp [hnr]
        rw [hsum, sum_map_add_int]
        have hif : ((List.range p).map (fun r => if n % p == r then f n else 0)).sum = f n := by
          rw [sum_ite_filter, range_filter_mod_singleton n p hp]
          simp
        rw [hif]

private theorem residue_partition_sum_range (n p k : Nat) (hp : 0 < p)
    (hkmin : min p n ≤ k) (hkp : k ≤ p) (f : Nat → Int) :
    ((List.range k).map (fun r =>
      ((List.range ((n - r + p - 1) / p)).map (fun q => f (r + q*p))).sum)).sum =
      ((List.range n).map f).sum := by
  induction k with
  | zero =>
      have hn0 : n = 0 := by omega
      subst n
      simp
  | succ k ih =>
      by_cases hk : min p n ≤ k
      · rw [List.range_succ, List.map_append, List.sum_append, ih hk (by omega)]
        have hp_le_n_false : ¬ p ≤ n := by
          intro hpn
          have hmin : min p n = p := Nat.min_eq_left hpn
          omega
        have hmin : min p n = n := Nat.min_eq_right (by omega)
        have hkge : n ≤ k := by omega
        have hz : (n - k + p - 1) / p = 0 := residue_count_eq_zero_of_ge n k p hkge hp
        simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
        rw [hz]; simp
      · have hkeq : k + 1 = min p n := by omega
        rw [show k + 1 = min p n by omega]
        exact residue_partition_sum n p hp f



private theorem residue_partition_count_range (n p k : Nat) (hp : 0 < p)
    (hkmin : min p n ≤ k) (hkp : k ≤ p) :
    ((List.range k).map (fun r => (n - r + p - 1) / p)).sum = n := by
  have h := residue_partition_sum_range n p k hp hkmin hkp (fun _ => (1 : Int))
  simp only [sum_const_one_range] at h
  rw [sum_natCast_eq (List.range k) (fun r => (n - r + p - 1) / p)] at h
  exact_mod_cast h

private theorem beforePos_lane_eq_count (c : Config) (p r t : Nat) (z d : Int)
    (hp : 0 < p) (hr : r < p) :
    beforePos (lane c.n r p z d) t = (min c.n t - r + p - 1) / p := by
  unfold beforePos lane
  dsimp
  by_cases htc : c.n ≤ t
  · have hmin : min c.n t = c.n := Nat.min_eq_left htc
    rw [hmin]
    have hle : (c.n - r + p - 1) / p ≤ (t - r + p - 1) / p := by
      apply Nat.div_le_div_right; omega
    rw [Nat.min_eq_left hle]
  · have ht : t < c.n := by omega
    have hmin : min c.n t = t := Nat.min_eq_right (by omega)
    rw [hmin]
    have hle : (t - r + p - 1) / p ≤ (c.n - r + p - 1) / p := by
      apply Nat.div_le_div_right; omega
    rw [Nat.min_eq_right hle]


private theorem lane_value_of_striped (p : Nat) (hp : 0 < p) (r q : Nat) (hr : r < p)
    (f : Nat → Int) (make : Nat → Int × Int)
    (hval : ∀ i, f i = (make (i % p)).1 + (make (i % p)).2 * ((i / p : Nat) : Int)) :
    f (r + q*p) = (make r).1 + (make r).2 * (q : Int) := by
  have hmod : (r + q*p) % p = r := by rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hr]
  have hdiv : (r + q*p) / p = q := by rw [Nat.add_mul_div_right r q hp, Nat.div_eq_of_lt hr]; simp
  rw [hval, hmod, hdiv]

private theorem filter_map_pair_range (n lo hi : Nat) (f : Nat → Int) :
    ((List.range n).map (fun i => (i, f i))).filter (fun r => lo ≤ r.1 && r.1 < hi) =
      ((List.range n).filter (fun i => lo ≤ i && i < hi)).map (fun i => (i, f i)) := by
  simpa using (map_pair_filter (List.range n) (fun i : Nat => i) f (fun x : Nat => lo ≤ x && x < hi))



private theorem stripedSlice (c : Config) (p : Nat) (hp : 0 < p)
    (make : Nat → Int × Int) (f : Nat → Int)
    (hval : ∀ i, f i = (make (i % p)).1 + (make (i % p)).2 * ((i / p : Nat) : Int))
    (lo hi : Nat) (hle : lo ≤ hi) :
    let selected := ((List.range c.n).map (fun i => (i, f i))).filter (fun r => lo ≤ r.1 && r.1 < hi)
    (selected.length,(selected.map Prod.snd).sum) =
      (((striped c p make).map (fun a => beforePos a hi - beforePos a lo)).sum,
       ((striped c p make).map (fun a => partialSum a (beforePos a hi)-partialSum a (beforePos a lo))).sum) := by
  dsimp
  let Nhi := min c.n hi
  let Nlo := min c.n lo
  let k := min p c.n
  have hk_le_p : k ≤ p := Nat.min_le_left _ _
  have hNhi_le : Nhi ≤ c.n := Nat.min_le_left _ _
  have hNlo_le : Nlo ≤ c.n := Nat.min_le_left _ _
  have min_mono_right (a b c : Nat) (h : a ≤ b) : min c a ≤ min c b := by
    simp only [Nat.min_def]; split <;> split <;> omega
  have min_mono_left (a b c : Nat) (h : a ≤ b) : min a c ≤ min b c := by
    simp only [Nat.min_def]; split <;> split <;> omega
  have hkhi : min p Nhi ≤ k := by dsimp [k]; exact min_mono_right Nhi c.n p hNhi_le
  have hklo : min p Nlo ≤ k := by dsimp [k]; exact min_mono_right Nlo c.n p hNlo_le
  have hLenL : ((((List.range c.n).map (fun i => (i, f i))).filter (fun r => lo ≤ r.1 && r.1 < hi)).length) =
      Nhi - Nlo := by
    rw [filter_map_pair_range]
    simp only [List.length_map]
    rw [range_count_between c.n lo hi hle]
  have hLenR : (((striped c p make).map (fun a => beforePos a hi - beforePos a lo)).sum) = Nhi - Nlo := by
    unfold striped
    simp only [List.map_map, Function.comp_apply]
    change ((List.range (min p c.n)).map (fun r =>
      beforePos (lane c.n r p (make r).1 (make r).2) hi -
      beforePos (lane c.n r p (make r).1 (make r).2) lo)).sum = Nhi - Nlo
    rw [show (List.range (min p c.n)).map (fun r =>
        beforePos (lane c.n r p (make r).1 (make r).2) hi -
        beforePos (lane c.n r p (make r).1 (make r).2) lo) =
        (List.range k).map (fun r => (Nhi - r + p - 1)/p - (Nlo - r + p - 1)/p) by
          dsimp [k]
          apply map_congr
          intro r hr
          have hrp : r < p := by have := List.mem_range.mp hr; omega
          rw [beforePos_lane_eq_count c p r hi (make r).1 (make r).2 hp hrp]
          rw [beforePos_lane_eq_count c p r lo (make r).1 (make r).2 hp hrp]]
    have hpoint : ∀ r ∈ List.range k, (Nlo - r + p - 1) / p ≤ (Nhi - r + p - 1) / p := by
      intro r hr
      apply Nat.div_le_div_right
      dsimp [Nhi, Nlo]
      have hlohi : min c.n lo ≤ min c.n hi := by
        rw [Nat.min_comm c.n lo, Nat.min_comm c.n hi]
        exact min_mono_left lo hi c.n hle
      omega
    rw [sum_map_sub_nat (h := hpoint)]
    rw [residue_partition_count_range Nhi p k hp hkhi hk_le_p]
    rw [residue_partition_count_range Nlo p k hp hklo hk_le_p]
  have hSumL : ((((List.range c.n).map (fun i => (i, f i))).filter (fun r => lo ≤ r.1 && r.1 < hi)).map Prod.snd).sum =
      ((List.range Nhi).map f).sum - ((List.range Nlo).map f).sum := by
    rw [filter_map_pair_range]
    simp only [List.map_map, Function.comp_apply]
    change (((List.range c.n).filter (fun i => lo ≤ i && i < hi)).map f).sum =
      ((List.range Nhi).map f).sum - ((List.range Nlo).map f).sum
    rw [range_sum_between c.n lo hi f hle]
  have hSumR : (((striped c p make).map (fun a => partialSum a (beforePos a hi) - partialSum a (beforePos a lo))).sum) =
      ((List.range Nhi).map f).sum - ((List.range Nlo).map f).sum := by
    unfold striped
    simp only [List.map_map, Function.comp_apply]
    change ((List.range (min p c.n)).map (fun r =>
      partialSum (lane c.n r p (make r).1 (make r).2)
        (beforePos (lane c.n r p (make r).1 (make r).2) hi) -
      partialSum (lane c.n r p (make r).1 (make r).2)
        (beforePos (lane c.n r p (make r).1 (make r).2) lo))).sum =
      ((List.range Nhi).map f).sum - ((List.range Nlo).map f).sum
    rw [show (List.range (min p c.n)).map (fun r =>
        partialSum (lane c.n r p (make r).1 (make r).2)
          (beforePos (lane c.n r p (make r).1 (make r).2) hi) -
        partialSum (lane c.n r p (make r).1 (make r).2)
          (beforePos (lane c.n r p (make r).1 (make r).2) lo)) =
        (List.range k).map (fun r =>
          ((List.range ((Nhi - r + p - 1)/p)).map (fun q => f (r+q*p))).sum -
          ((List.range ((Nlo - r + p - 1)/p)).map (fun q => f (r+q*p))).sum) by
          dsimp [k]
          apply map_congr
          intro r hr
          have hrp : r < p := by have := List.mem_range.mp hr; omega
          rw [beforePos_lane_eq_count c p r hi (make r).1 (make r).2 hp hrp]
          rw [beforePos_lane_eq_count c p r lo (make r).1 (make r).2 hp hrp]
          rw [partialSum_eq_sum, partialSum_eq_sum]
          unfold lane
          dsimp
          congr 1
          · apply sum_congr_int
            intro q hq
            have hq' : q < (Nhi - r + p - 1)/p := List.mem_range.mp hq
            have hrq : r + q*p < Nhi := residue_lt_of_count Nhi p r q hp hrp hq'
            have hpos : r + q*p < c.n := by omega
            rw [lane_value_of_striped p hp r q hrp f make hval]
            simp [Int.mul_comm]
          · apply sum_congr_int
            intro q hq
            have hq' : q < (Nlo - r + p - 1)/p := List.mem_range.mp hq
            have hrq : r + q*p < Nlo := residue_lt_of_count Nlo p r q hp hrp hq'
            have hpos : r + q*p < c.n := by omega
            rw [lane_value_of_striped p hp r q hrp f make hval]
            simp [Int.mul_comm]]
    rw [sum_map_sub]
    rw [residue_partition_sum_range Nhi p k hp hkhi hk_le_p f]
    rw [residue_partition_sum_range Nlo p k hp hklo hk_le_p f]
  apply Prod.ext <;> simp only [Prod.fst, Prod.snd]
  · exact hLenL.trans hLenR.symm
  · exact hSumL.trans hSumR.symm


private theorem sum_ite_filter_nat {α : Type} (l : List α) (p : α → Bool) (v : Nat) :
    ((l.map (fun x => if p x then v else 0)).sum) = v * (l.filter p).length := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih, Nat.mul_add] <;> omega

private theorem sum_filter_const_nat {α : Type} (l : List α) (p : α → Bool) (v : Nat) :
    (((l.filter p).map (fun _ => v)).sum) = v * (l.filter p).length := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih, Nat.mul_add] <;> omega

private theorem striped_sum_partition_nat (p : Nat) (hp : 0 < p) (F : Nat → Nat) :
    ∀ xs : List Nat, (xs.map F).sum =
      ((List.range p).map (fun r => ((xs.filter (fun i => i % p == r)).map F).sum)).sum := by
  intro xs
  induction xs with
  | nil =>
      rw [List.map_nil, List.sum_nil]
      have hz := sum_map_zero_nat (List.range p)
      exact hz.symm
  | cons x xs ih =>
      rw [List.map_cons, List.sum_cons, ih]
      rw [← sum_update_nat p (x % p) (Nat.mod_lt x hp)
        (fun r => ((xs.filter (fun i => i % p == r)).map F).sum) (F x)]
      apply congrArg List.sum
      apply List.map_congr_left
      intro r hr
      by_cases h : x % p == r
      · have h' : x % p = r := Nat.eq_of_beq_eq_true h
        simp [h, h']
      · have h' : x % p ≠ r := by intro e; exact h (by rw [e]; simp)
        simp [h']
        intro hrx
        exact (h' hrx.symm).elim

private theorem count_residue_mod (n p r : Nat) (hp : 0 < p) (hr : r < p) :
    ((List.range n).filter (fun i => i % p == r)).length = (n - r + p - 1) / p := by
  induction n with
  | zero =>
      rw [residue_count_eq_zero_of_ge 0 r p (by omega) hp]
      simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append, List.length_append, ih]
      rw [residue_count_succ n p r hp hr]
      by_cases h : n % p == r <;> simp [h]


private theorem filter_map_pair_snd {α : Type} [BEq α] (xs : List Nat) (f : Nat → α) (v : α) :
    ((xs.map (fun i => (i, f i))).filter (fun r => r.2 == v)).map Prod.fst =
      xs.filter (fun i => f i == v) := by
  induction xs with
  | nil => simp
  | cons x xs ih => by_cases h : f x == v <;> simp [h, ih]

/-! ## Finite progressions and Chinese-remainder intersections -/

private theorem bezout_eq (a b : Nat) (hb : b ≠ 0) :
    bezout a b =
      let (x,y) := bezout b (a%b)
      (y, x-(a/b:Int)*y) := by
  rw [bezout.eq_1, dif_neg hb]

private theorem bezout_spec (a b : Nat) :
    (a:Int)*(bezout a b).1 + (b:Int)*(bezout a b).2 = (Nat.gcd a b:Int) := by
  have main : ∀ b a : Nat,
      (a:Int)*(bezout a b).1 + (b:Int)*(bezout a b).2 = (Nat.gcd a b:Int) := by
    intro b
    induction b using Nat.strongRecOn with
    | ind b ih =>
        intro a
        by_cases hb0 : b = 0
        · subst b
          simp [bezout]
        · have hb : b ≠ 0 := hb0
          rw [bezout_eq a b hb]
          rcases hpair : bezout b (a%b) with ⟨x,y⟩
          have hrec := ih (a%b) (Nat.mod_lt a (Nat.pos_of_ne_zero hb)) b
          rw [hpair] at hrec
          change (b:Int)*x + ((a%b:Nat):Int)*y = (Nat.gcd b (a%b):Int) at hrec
          have hgcd : Nat.gcd a b = Nat.gcd b (a%b) := by
            rw [Nat.gcd_comm a b, Nat.gcd_rec b a, Nat.gcd_comm]
          have hd : (a:Int) = (b:Int)*((a/b:Nat):Int) + ((a%b:Nat):Int) := by
            exact_mod_cast (Nat.div_add_mod a b).symm
          clear ih
          rw [hgcd]
          grind
  exact main b a

private theorem contains_iff_mem (p : Progression) (v : Int) :
    contains p v = true ↔ v ∈ (List.range p.n).map (fun i : Nat => p.lo + (i:Int)*p.step) := by
  unfold contains
  simp only [Bool.and_eq_true, decide_eq_true_eq, Bool.or_eq_true, beq_iff_eq]
  rw [List.mem_map]
  constructor
  · intro h
    rcases h with ⟨⟨⟨hn,hlo⟩, hhi⟩, hmod⟩
    by_cases hs : p.step = 0
    · refine ⟨0, List.mem_range.mpr hn, ?_⟩
      have hlast : lastVal p = p.lo := by simp [lastVal, hs]
      omega
    · have hpos : 0 < (p.step:Int) := by exact_mod_cast Nat.pos_of_ne_zero hs
      have hm : (v-p.lo)%(p.step:Int) = 0 := by
        rcases hmod with hz | hm
        · exact False.elim (hs hz)
        · exact hm
      have hdvd : (p.step:Int) ∣ v-p.lo := Int.dvd_of_emod_eq_zero hm
      have hcancel : (v-p.lo)/(p.step:Int)*(p.step:Int) = v-p.lo := Int.ediv_mul_cancel hdvd
      have hnonneg : 0 ≤ (v-p.lo)/(p.step:Int) :=
        Int.ediv_nonneg (by omega) (by omega)
      have hle : (v-p.lo)/(p.step:Int) ≤ ((p.n-1:Nat):Int) := by
        apply Int.ediv_le_of_le_mul hpos
        simp only [lastVal] at hhi
        omega
      have hleNat : ((v-p.lo)/(p.step:Int)).toNat ≤ p.n-1 := by
        simpa using Int.toNat_le_toNat hle
      refine ⟨((v-p.lo)/(p.step:Int)).toNat, List.mem_range.mpr (by omega), ?_⟩
      rw [Int.toNat_of_nonneg hnonneg]
      omega
  · rintro ⟨i, hi, rfl⟩
    have hin : i < p.n := List.mem_range.mp hi
    have hic : i ≤ p.n-1 := by omega
    have hs : 0 ≤ (p.step:Int) := Int.natCast_nonneg _
    have hi' : 0 ≤ (i:Int) := Int.natCast_nonneg _
    have hnpos : 0 < p.n := by omega
    refine ⟨⟨⟨hnpos, Int.le_add_of_nonneg_right (Int.mul_nonneg hi' hs)⟩, ?_⟩, Or.inr ?_⟩
    · have hu := Int.mul_le_mul_of_nonneg_right (show (i:Int) ≤ ((p.n-1:Nat):Int) by
        exact_mod_cast hic) hs
      simpa only [lastVal, Int.natCast_sub (by omega : 1 ≤ p.n)] using
        Int.add_le_add_left hu p.lo
    · have hsub : p.lo + (i:Int)*(p.step:Int) - p.lo = (i:Int)*(p.step:Int) := by omega
      rw [hsub]
      exact Int.mul_emod_left (i:Int) (p.step:Int)

private theorem crt_delta_mod (s t : Nat) (hs : 0 < s) (ht : 0 < t) (gap : Int)
    (hgap : gap%(Nat.gcd s t:Int) = 0) :
    (((s:Int)*(((gap/(Nat.gcd s t:Int))*(bezout (s/Nat.gcd s t) (t/Nat.gcd s t)).1) %
      ((t/Nat.gcd s t):Int))) - gap) % (t:Int) = 0 := by
  let g := Nat.gcd s t
  let sa := s/g
  let tb := t/g
  have hg : 0 < g := Nat.gcd_pos_of_pos_left t hs
  have hsa : 0 < sa := by
    dsimp [sa]
    exact Nat.div_pos (Nat.le_of_dvd hs (Nat.gcd_dvd_left s t)) hg
  have htb : 0 < tb := by
    dsimp [tb]
    exact Nat.div_pos (Nat.le_of_dvd ht (Nat.gcd_dvd_right s t)) hg
  have hsEq : (s:Int) = (g:Int)*(sa:Int) := by
    exact_mod_cast (by simpa [sa, g, Nat.mul_comm] using
      (Nat.div_mul_cancel (Nat.gcd_dvd_left s t)).symm)
  have htEq : (t:Int) = (g:Int)*(tb:Int) := by
    exact_mod_cast (by simpa [tb, g, Nat.mul_comm] using
      (Nat.div_mul_cancel (Nat.gcd_dvd_right s t)).symm)
  have hcop : Nat.gcd sa tb = 1 := Nat.coprime_div_gcd_div_gcd hg
  have hdvd : (g:Int) ∣ gap := Int.dvd_of_emod_eq_zero hgap
  obtain ⟨z, hz⟩ := hdvd
  rcases hpair : bezout sa tb with ⟨u,v⟩
  have hbez := bezout_spec sa tb
  rw [hpair] at hbez
  change (sa:Int)*u + (tb:Int)*v = (Nat.gcd sa tb:Int) at hbez
  rw [hcop] at hbez
  have hzdiv : gap/(g:Int) = z := by
    rw [hz, Int.mul_ediv_cancel_left z (by exact_mod_cast Nat.ne_of_gt hg)]
  rw [hzdiv]
  let x := (z*u)%(tb:Int)
  let q := (z*u)/(tb:Int)
  change ((s:Int)*x-gap) % (t:Int) = 0
  have hx : x + (tb:Int)*q = z*u := Int.emod_add_mul_ediv (z*u) (tb:Int)
  have hexpr : (s:Int)*x - gap = -(t:Int)*(z*v+(sa:Int)*q) := by
    rw [hz, hsEq, htEq]
    grind
  have hsubmod : ((s:Int)*x-gap)%(t:Int) = 0 := by
    rw [hexpr]
    have hcomm : -(t:Int)*(z*v+(sa:Int)*q) = (z*v+(sa:Int)*q)*(-(t:Int)) := Int.mul_comm _ _
    rw [hcomm]
    simpa only [Int.emod_neg] using Int.mul_emod_left (z*v+(sa:Int)*q) (-(t:Int))
  exact hsubmod

private theorem period_dvd_delta (s t : Nat) (hs : 0 < s) (ht : 0 < t) (delta : Int)
    (hds : (s:Int) ∣ delta) (hdt : (t:Int) ∣ delta) :
    (((s/Nat.gcd s t)*t):Int) ∣ delta := by
  let g := Nat.gcd s t
  let sa := s/g
  let tb := t/g
  have hg : 0 < g := Nat.gcd_pos_of_pos_left t hs
  have hsEq : (s:Int) = (g:Int)*(sa:Int) := by
    exact_mod_cast (by simpa [sa, g, Nat.mul_comm] using
      (Nat.div_mul_cancel (Nat.gcd_dvd_left s t)).symm)
  have htEq : (t:Int) = (g:Int)*(tb:Int) := by
    exact_mod_cast (by simpa [tb, g, Nat.mul_comm] using
      (Nat.div_mul_cancel (Nat.gcd_dvd_right s t)).symm)
  have hcop : Nat.gcd sa tb = 1 := Nat.coprime_div_gcd_div_gcd hg
  obtain ⟨k1,hk1⟩ := hds
  obtain ⟨k2,hk2⟩ := hdt
  rcases hpair : bezout sa tb with ⟨u,v⟩
  have hbez := bezout_spec sa tb
  rw [hpair] at hbez
  change (sa:Int)*u + (tb:Int)*v = (Nat.gcd sa tb:Int) at hbez
  rw [hcop] at hbez
  clear hpair
  refine ⟨u*k2+v*k1, ?_⟩
  change delta = ((sa*t):Int)*(u*k2+v*k1)
  grind

private theorem emod_shift_of_dvd (x shift m : Int) (hd : m ∣ shift) :
    (x+shift)%m = x%m := by
  rw [Int.add_emod, Int.emod_eq_zero_of_dvd hd, Int.add_zero, Int.emod_emod]

private theorem crt_first_solution (s t : Nat) (hs : 0 < s) (ht : 0 < t)
    (alo blo gap : Int) (hgapdef : gap = blo - alo) (hgap : gap%(Nat.gcd s t:Int) = 0) :
    let g := Nat.gcd s t
    let sa := s/g
    let tb := t/g
    let root := alo + (s:Int)*((gap/(g:Int))*(bezout sa tb).1 % (tb:Int))
    let period := sa*t
    let low := max alo blo
    let first := low + (root-low)%(period:Int)
    0 < period ∧ low ≤ first ∧ first < low+(period:Int) ∧
      (first-alo)%(s:Int) = 0 ∧ (first-blo)%(t:Int) = 0 := by
  dsimp only
  let g := Nat.gcd s t
  let sa := s/g
  let tb := t/g
  let k := (gap/(g:Int))*(bezout sa tb).1 % (tb:Int)
  let root := alo + (s:Int)*k
  let period := sa*t
  let low := max alo blo
  let first := low + (root-low)%(period:Int)
  change 0 < period ∧ low ≤ first ∧ first < low+(period:Int) ∧
    (first-alo)%(s:Int) = 0 ∧ (first-blo)%(t:Int) = 0
  have hg : 0 < g := Nat.gcd_pos_of_pos_left t hs
  have hsa : 0 < sa := Nat.div_pos (Nat.le_of_dvd hs (Nat.gcd_dvd_left s t)) hg
  have htb : 0 < tb := Nat.div_pos (Nat.le_of_dvd ht (Nat.gcd_dvd_right s t)) hg
  have hsEq : (s:Int) = (g:Int)*(sa:Int) := by
    exact_mod_cast (by simpa [sa, g, Nat.mul_comm] using
      (Nat.div_mul_cancel (Nat.gcd_dvd_left s t)).symm)
  have htEq : (t:Int) = (g:Int)*(tb:Int) := by
    exact_mod_cast (by simpa [tb, g, Nat.mul_comm] using
      (Nat.div_mul_cancel (Nat.gcd_dvd_right s t)).symm)
  have hperS : (s:Int) ∣ (period:Int) := by
    refine ⟨(tb:Int), ?_⟩
    change (period:Int) = (s:Int)*(tb:Int)
    have hnat : period = s*tb := by
      dsimp [period, g, sa, tb]
      have hdiv := Nat.div_mul_cancel (Nat.gcd_dvd_right s t)
      grind
    exact_mod_cast hnat
  have hperT : (t:Int) ∣ (period:Int) := by
    refine ⟨(sa:Int), ?_⟩
    change (period:Int) = (t:Int)*(sa:Int)
    have hnat : period = t*sa := by dsimp [period, sa]; rw [Nat.mul_comm]
    exact_mod_cast hnat
  have hperNat : 0 < period := by
    dsimp [period]
    exact Nat.mul_pos hsa ht
  have hper : 0 < (period:Int) := by exact_mod_cast hperNat
  have hrootA : (root-alo)%(s:Int) = 0 := by
    dsimp [root]
    have hsub : alo + (s:Int)*k - alo = (s:Int)*k := by omega
    rw [hsub, Int.mul_comm]
    exact Int.mul_emod_left k (s:Int)
  have hrootB : (root-blo)%(t:Int) = 0 := by
    have hdelta := crt_delta_mod s t hs ht gap hgap
    have hgdef : gap = blo - alo := hgapdef
    rw [hgdef] at hdelta
    dsimp [root, k]
    rw [hgdef]
    have heq : alo + (s : Int) * ((blo - alo) / (g:Int) * (bezout sa tb).1 % (tb:Int)) - blo =
        (s : Int) * ((blo - alo) / (g:Int) * (bezout sa tb).1 % (tb:Int)) - (blo - alo) := by omega
    rw [heq]
    simpa [g, sa, tb] using hdelta
  have hremS : ((root-low)%(period:Int))%(s:Int) = (root-low)%(s:Int) :=
    Int.emod_emod_of_dvd _ hperS
  have hremT : ((root-low)%(period:Int))%(t:Int) = (root-low)%(t:Int) :=
    Int.emod_emod_of_dvd _ hperT
  have hfirstS : first%(s:Int) = root%(s:Int) := by
    dsimp [first]
    calc
      (low + (root - low) % (period : Int)) % (s : Int) =
          (low % (s:Int) + ((root-low)%(period:Int)) % (s:Int)) % (s:Int) := Int.add_emod low ((root - low) % (period : Int)) (s : Int)
      _ = (low % (s:Int) + (root-low) % (s:Int)) % (s:Int) := by rw [hremS]
      _ = (low + (root-low)) % (s:Int) := (Int.add_emod low (root-low) (s:Int)).symm
      _ = root % (s:Int) := by congr 1 <;> omega
  have hfirstT : first%(t:Int) = root%(t:Int) := by
    dsimp [first]
    calc
      (low + (root - low) % (period : Int)) % (t : Int) =
          (low % (t:Int) + ((root-low)%(period:Int)) % (t:Int)) % (t:Int) := Int.add_emod low ((root - low) % (period : Int)) (t : Int)
      _ = (low % (t:Int) + (root-low) % (t:Int)) % (t:Int) := by rw [hremT]
      _ = (low + (root-low)) % (t:Int) := (Int.add_emod low (root-low) (t:Int)).symm
      _ = root % (t:Int) := by congr 1 <;> omega
  have hrootSA : root%(s:Int) = alo%(s:Int) :=
    (Int.emod_eq_emod_iff_emod_sub_eq_zero (m := root) (n := s) (k := alo)).mpr hrootA
  have hrootTB : root%(t:Int) = blo%(t:Int) :=
    (Int.emod_eq_emod_iff_emod_sub_eq_zero (m := root) (n := t) (k := blo)).mpr hrootB
  have hfirstA : (first-alo)%(s:Int) = 0 :=
    (Int.emod_eq_emod_iff_emod_sub_eq_zero (m := first) (n := s) (k := alo)).mp
      (hfirstS.trans hrootSA)
  have hfirstB : (first-blo)%(t:Int) = 0 :=
    (Int.emod_eq_emod_iff_emod_sub_eq_zero (m := first) (n := t) (k := blo)).mp
      (hfirstT.trans hrootTB)
  have hremNonneg : 0 ≤ (root-low)%(period:Int) := Int.emod_nonneg _ (by omega)
  have hremLt : (root-low)%(period:Int) < (period:Int) := Int.emod_lt_of_pos _ hper
  refine ⟨hperNat, by dsimp [first]; omega, by dsimp [first]; omega, hfirstA, hfirstB⟩

/-! ## Slice state for the assigned encoded-page models -/

namespace WrappingSequence

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence

theorem sound_WrappingSequence_SliceState : SliceState.Goal := by
  intro c lo hi hle
  dsimp
  let p := width c
  have hp : 0 < p := by dsimp [p, width]; omega
  let make : Nat → Int × Int := fun r => (c.base + c.step*(r:Int), 0)
  let f : Nat → Int := fun i => c.base + c.step*(i%width c:Nat)
  have hval : ∀ i, f i = (make (i%p)).1 + (make (i%p)).2*((i/p:Nat):Int) := by
    intro i
    change c.base + c.step*(i%width c:Nat) =
      (c.base + c.step*(i%width c:Nat)) + 0*((i/width c:Nat):Int)
    simp
  have hrows : rows layout c = (List.range c.n).map (fun i => (i, f i)) := by
    unfold rows
    apply range_filterMap_all
    intro i hi
    simp [layout, f]
  have hlanes : layout.lanes c = striped c p make := by
    rfl
  rw [hrows, hlanes]
  exact stripedSlice c p hp make f hval lo hi hle

theorem sound_WrappingSequence_QuotientHistogram : QuotientHistogram.Goal := by
  intro c r hs hr
  let p := width c
  have hp : 0 < p := by dsimp [p, width]; omega
  have hrows : rows layout c = (List.range c.n).map (fun i =>
      (i, c.base + c.step*(i%p:Nat))) := by
    unfold rows
    apply range_filterMap_all
    intro i hi
    simp [layout, p]
  have hbool : ∀ i : Nat,
      (c.base + c.step*(i%p:Nat) == c.base + c.step*(r:Int)) = (i%p == r) := by
    intro i
    by_cases h : i%p = r
    · simp [h]
    · have hne : c.base + c.step*(i%p:Nat) ≠ c.base + c.step*(r:Int) := by
        intro hh
        have hm : c.step*((i%p:Nat):Int) = c.step*(r:Int) := Int.add_left_cancel hh
        have hc := (Int.mul_eq_mul_left_iff hs).mp hm
        exact h (by exact_mod_cast hc)
      rw [beq_eq_false_iff_ne.mpr hne, beq_eq_false_iff_ne.mpr h]
  unfold occurrence
  rw [hrows, countP_eq_sum (f := fun v => v == c.base + c.step*(r:Int))]
  simp only [List.map_map, Function.comp_apply]
  change ((List.range c.n).map (fun i =>
      if c.base + c.step*(i%p:Nat) == c.base + c.step*(r:Int) then 1 else 0)).sum =
    c.n / width c + if r < c.n % width c then 1 else 0
  rw [show (List.range c.n).map (fun i =>
      if c.base + c.step*(i%p:Nat) == c.base + c.step*(r:Int) then 1 else 0) =
      (List.range c.n).map (fun i => if i%p == r then 1 else 0) from
      map_congr _ _ _ (fun i _ => by rw [hbool i])]
  rw [sum_ite_filter_nat]
  change 1 * ((List.range c.n).filter (fun i => i%p == r)).length =
    c.n / width c + if r < c.n % width c then 1 else 0
  rw [count_residue_mod c.n p r hp (by dsimp [p] at hr ⊢; exact hr),
    mod_step_count c.n p r hp (by dsimp [p] at hr ⊢; exact hr)]
  simp [Nat.one_mul, p]

end WrappingSequence

namespace DictionaryCycle

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryCycle

theorem sound_DictionaryCycle_SliceState : SliceState.Goal := by
  intro c lo hi hle
  dsimp
  by_cases hne : c.dict = []
  · have hempty : rows layout c = [] := by
      unfold rows
      apply List.filterMap_eq_nil_iff.mpr
      intro i hi
      simp [layout, hne]
    have hlanes0 : layout.lanes c = [] := by simp [layout, hne]
    rw [hempty, hlanes0]
    simp
  · let p := c.dict.length
    have hp : 0 < p := List.length_pos_iff.mpr hne
    let make : Nat → Int × Int := fun r => (c.dict[r]?.getD 0, 0)
    let f : Nat → Int := fun i => c.dict[i%p]?.getD 0
    have hval : ∀ i, f i = (make (i%p)).1 + (make (i%p)).2*((i/p:Nat):Int) := by
      intro i
      simp [f, make, stripedValue, Int.zero_mul, Int.add_zero]
    have hrows : rows layout c = (List.range c.n).map (fun i => (i, f i)) := by
      unfold rows
      apply range_filterMap_all
      intro i hi
      have hlt : i % c.dict.length < c.dict.length := Nat.mod_lt i hp
      have hget : c.dict[i % c.dict.length]? = some (c.dict[i % c.dict.length]) := by
        rw [List.getElem?_eq_some_iff]
        exact ⟨hlt, rfl⟩
      simp [layout, f, p, hget]
    have hlanes : layout.lanes c = striped c p make := by
      rfl
    rw [hrows, hlanes]
    exact stripedSlice c p hp make f hval lo hi hle

private theorem rows_dict (c : Config) (hne : c.dict ≠ []) :
    rows layout c = (List.range c.n).map (fun i =>
      (i, c.dict[i%c.dict.length]?.getD 0)) := by
  unfold rows
  simp only [layout]
  have hp : 0 < c.dict.length := List.length_pos_iff.mpr hne
  apply range_filterMap_all
  intro i hi
  have hlt : i % c.dict.length < c.dict.length := Nat.mod_lt i hp
  have hget : c.dict[i % c.dict.length]? = some (c.dict[i % c.dict.length]) := by
    rw [List.getElem?_eq_some_iff]
    exact ⟨hlt, rfl⟩
  simp [hget]

theorem sound_DictionaryCycle_DuplicateCodes : DuplicateCodes.Goal := by
  intro c v hne
  let p := c.dict.length
  have hp : 0 < p := List.length_pos_iff.mpr hne
  let it : Nat → Nat := fun r => if c.dict[r]?.getD 0 == v then 1 else 0
  unfold occurrence
  rw [rows_dict c hne, countP_eq_sum (f := fun x => x == v)]
  simp only [List.map_map, Function.comp_apply]
  change ((List.range c.n).map (fun i => if c.dict[i%p]?.getD 0 == v then 1 else 0)).sum =
    (c.n/p)*c.dict.count v + (c.dict.take (c.n%p)).count v
  rw [striped_sum_partition_nat p hp (fun i => if c.dict[i%p]?.getD 0 == v then 1 else 0)
    (List.range c.n)]
  have hinner : ∀ r : Nat, r < p →
      (((List.range c.n).filter (fun i => i%p == r)).map
        (fun i => if c.dict[i%p]?.getD 0 == v then 1 else 0)).sum =
      it r * ((c.n-r+p-1)/p) := by
    intro r hr
    have hmap : ((List.range c.n).filter (fun i => i%p == r)).map
        (fun i => if c.dict[i%p]?.getD 0 == v then 1 else 0) =
        ((List.range c.n).filter (fun i => i%p == r)).map (fun _ => it r) := by
      apply map_congr
      intro i hi
      have hmod : i%p = r := Nat.eq_of_beq_eq_true ((List.mem_filter.mp hi).2)
      simp [it, hmod]
    rw [hmap, sum_filter_const_nat,
      count_residue_mod c.n p r hp (by dsimp [p] at hr ⊢; exact hr)]
  have hsum : (((List.range p).map (fun r =>
      (((List.range c.n).filter (fun i => i%p == r)).map
        (fun i => if c.dict[i%p]?.getD 0 == v then 1 else 0)).sum))) =
      ((List.range p).map (fun r => it r * ((c.n-r+p-1)/p))) := by
    apply map_congr
    intro r hr
    exact hinner r (List.mem_range.mp hr)
  rw [hsum]
  have hmod : ∀ r : Nat, r < p →
      (c.n-r+p-1)/p = c.n/p + if r < c.n%p then 1 else 0 := by
    intro r hr
    exact mod_step_count c.n p r hp (by dsimp [p] at hr ⊢; exact hr)
  have hsum2 : ((List.range p).map (fun r => it r * ((c.n-r+p-1)/p))).sum =
      ((List.range p).map (fun r => (c.n/p)*it r + (if r < c.n%p then it r else 0))).sum := by
    apply congrArg List.sum
    apply map_congr
    intro r hr
    rw [hmod r (List.mem_range.mp hr)]
    dsimp [it]
    by_cases hlt : r < c.n%p <;> by_cases heq : c.dict[r]?.getD 0 == v <;>
      simp [hlt, heq] <;> omega
  change ((List.range p).map (fun r => it r * ((c.n-r+p-1)/p))).sum =
    (c.n/p)*c.dict.count v + (c.dict.take (c.n%p)).count v
  rw [hsum2, sum_range_add, sum_range_mul_const]
  rw [show ((List.range p).map it).sum = c.dict.count v by
    dsimp [it, p]
    exact sum_range_get_count c.dict v]
  rw [show ((List.range p).map (fun r => if r < c.n%p then it r else 0)).sum =
      ((List.range (c.n%p)).map it).sum by
    exact sum_range_trunc it (c.n%p) p (Nat.le_of_lt (Nat.mod_lt c.n hp))]
  rw [show ((List.range (c.n%p)).map it).sum = (c.dict.take (c.n%p)).count v by
    rw [count_take_get]
    apply congrArg List.sum
    apply map_congr
    intro r hr
    have hrlt : r < c.n%p := List.mem_range.mp hr
    have hltlen : r < c.dict.length := by
      have hmodlt : c.n%p < p := Nat.mod_lt c.n hp
      omega
    simp [it, hltlen]]

end DictionaryCycle

namespace DictionaryDrift

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryDrift

theorem sound_DictionaryDrift_SliceState : SliceState.Goal := by
  intro c lo hi hle
  dsimp
  by_cases hne : c.dict = []
  · have hempty : rows layout c = [] := by
      unfold rows
      apply List.filterMap_eq_nil_iff.mpr
      intro i hi
      simp [layout, hne]
    have hlanes0 : layout.lanes c = [] := by simp [layout, hne]
    rw [hempty, hlanes0]
    simp
  · let p := c.dict.length
    have hp : 0 < p := List.length_pos_iff.mpr hne
    let make : Nat → Int × Int := fun r => (c.dict[r]?.getD 0, c.step)
    let f : Nat → Int := fun i => c.dict[i%p]?.getD 0 + c.step*(i/p:Nat)
    have hval : ∀ i, f i = (make (i%p)).1 + (make (i%p)).2*((i/p:Nat):Int) := by
      intro i
      simp [f, make, stripedValue, Int.mul_comm]
    have hrows : rows layout c = (List.range c.n).map (fun i => (i, f i)) := by
      unfold rows
      apply range_filterMap_all
      intro i hi
      have hlt : i % c.dict.length < c.dict.length := Nat.mod_lt i hp
      have hget : c.dict[i % c.dict.length]? = some (c.dict[i % c.dict.length]) := by
        rw [List.getElem?_eq_some_iff]
        exact ⟨hlt, rfl⟩
      simp [layout, f, p, hget]
    have hlanes : layout.lanes c = striped c p make := by
      rfl
    rw [hrows, hlanes]
    exact stripedSlice c p hp make f hval lo hi hle

end DictionaryDrift

namespace AlternatingSign

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.AlternatingSign

theorem sound_AlternatingSign_SliceState : SliceState.Goal := by
  intro c lo hi hle
  dsimp
  let p := 2
  have hp : 0 < p := by omega
  let make : Nat → Int × Int := fun r =>
    if r == 0 then (c.base, 2*c.step) else (-(c.base+c.step), -2*c.step)
  let f : Nat → Int := fun i =>
    (if i%2 == 0 then 1 else (-1:Int))*(c.base+c.step*(i:Int))
  have hval : ∀ i, f i = (make (i%p)).1 + (make (i%p)).2*((i/p:Nat):Int) := by
    intro i
    have hmod := Nat.mod_lt i (by omega : 0 < 2)
    rcases Nat.eq_zero_or_pos (i % 2) with h0 | hpos
    · have hm : i % 2 = 0 := by omega
      have hd : i / 2 * 2 = i := by
        have h := Nat.div_add_mod i 2
        omega
      have hc : (i:Int) = (i/2:Int)*2 := by exact_mod_cast hd.symm
      dsimp only [f, make, p]
      rw [hm]
      simp only [beq_self_eq_true, if_true, Prod.fst, Prod.snd, Int.one_mul]
      rw [hc]
      grind
    · have hm : i % 2 = 1 := by omega
      have hd : i / 2 * 2 + 1 = i := by
        have h := Nat.div_add_mod i 2
        omega
      have hc : (i:Int) = (i/2:Int)*2 + 1 := by exact_mod_cast hd.symm
      have hb : (i % 2 == 0) = false := beq_eq_false_iff_ne.mpr (by omega)
      dsimp only [f, make, p]
      rw [hm, show ((1:Nat) == 0) = false by decide]
      simp only [if_false, Prod.fst, Prod.snd, Int.neg_mul]
      rw [hc]
      grind
  have hrows : rows layout c = (List.range c.n).map (fun i => (i, f i)) := by
    unfold rows
    apply range_filterMap_all
    intro i hi
    simp [layout, f]
  rw [hrows]
  by_cases hn2 : 2 ≤ c.n
  · have hlanes : layout.lanes c = striped c p make := by
      simp only [layout, striped, p, Nat.min_eq_left hn2]
      change [lane c.n 0 2 c.base (2*c.step),
        lane c.n 1 2 (-(c.base+c.step)) (-2*c.step)] =
        (List.range 2).map (fun r =>
          lane c.n r 2 (make r).1 (make r).2)
      simp only [show List.range 2 = [0,1] by decide, List.map_cons, List.map_nil]
      simp [make]
    rw [hlanes]
    exact stripedSlice c p hp make f hval lo hi hle
  · have hn : c.n = 0 ∨ c.n = 1 := by omega
    rcases hn with hn | hn
    · have hrows_eq : rows layout c =
          lanePoints (lane c.n 0 2 c.base (2*c.step)) ++
          lanePoints (lane c.n 1 2 (-(c.base+c.step)) (-2*c.step)) := by
        simp [rows, layout, lanePoints, lane, hn]
      rw [← hrows]
      apply slice_from_perm layout c lo hi hle
      · rw [hrows_eq]
        simp [layout, List.flatMap_cons, List.flatMap_nil]
      · intro a ha
        simp [layout] at ha
        rcases ha with rfl | rfl <;> simp [lane] <;> omega
    · have hrows_eq : rows layout c =
          lanePoints (lane c.n 0 2 c.base (2*c.step)) ++
          lanePoints (lane c.n 1 2 (-(c.base+c.step)) (-2*c.step)) := by
        simp [rows, layout, lanePoints, lane, hn]
      rw [← hrows]
      apply slice_from_perm layout c lo hi hle
      · rw [hrows_eq]
        simp [layout, List.flatMap_cons, List.flatMap_nil]
      · intro a ha
        simp [layout] at ha
        rcases ha with rfl | rfl <;> simp [lane] <;> omega

private def altTerm (c : Config) (i : Nat) : Int :=
  (if i % 2 == 0 then (1:Int) else -1) * (c.base + c.step*(i:Int))

private def altSum (c : Config) (n : Nat) : Int := ((List.range n).map (altTerm c)).sum

private theorem rows_alt (c : Config) :
    (rows layout c).map Prod.snd = (List.range c.n).map (altTerm c) := by
  unfold rows
  simp [layout, altTerm]

private theorem alt_sum_succ (c : Config) (n : Nat) :
    altSum c (n+1) = altSum c n + altTerm c n := by
  unfold altSum
  exact range_succ_map_sum (altTerm c) n

private theorem alt_pair_even (c : Config) (k : Nat) (hk : k % 2 = 0) :
    altTerm c k + altTerm c (k+1) = -c.step := by
  have hk1 : (k+1) % 2 = 1 := by omega
  simp [altTerm, hk, hk1, Int.natCast_add, Int.mul_add]
  omega

private theorem alt_pair_odd (c : Config) (k : Nat) (hk : k % 2 = 1) :
    altTerm c k + altTerm c (k+1) = c.step := by
  have hk1 : (k+1) % 2 = 0 := by omega
  simp [altTerm, hk, hk1, Int.natCast_add, Int.mul_add]
  omega

private theorem alt_sum_closed (c : Config) : ∀ n : Nat,
    altSum c n = -c.step*((n/2:Nat):Int) +
      if n%2 == 1 then c.base+c.step*(n-1:Nat) else 0 := by
  intro n
  induction n with
  | zero => simp [altSum]
  | succ n ih =>
      by_cases hn : n = 0
      · subst n
        simp [altSum, altTerm]
      · have hnpos : 0 < n := by omega
        rcases even_or_odd n with he | ho
        · have hn2 : (n+1)/2 = n/2 := by omega
          have hodd1 : (n+1)%2 = 1 := by omega
          have hnot : ¬ n%2 = 1 := by omega
          rw [alt_sum_succ, ih, hn2]
          simp [altTerm, he, hodd1]
        · have hn2 : (n+1)/2 = n/2 + 1 := by omega
          have hodd0 : (n+1)%2 = 0 := by omega
          have hncast : ((n : Nat) : Int) = ((n-1 : Nat) : Int) + 1 := by omega
          rw [alt_sum_succ, ih, hn2]
          simp [altTerm, ho, hodd0, Int.natCast_add]
          rw [hncast]
          simp [Int.mul_add]
          omega

theorem sound_AlternatingSign_CancelPairs : CancelPairs.Goal := by
  intro c
  rw [rows_alt]
  exact alt_sum_closed c c.n

end AlternatingSign

namespace TriangleWave

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.TriangleWave

theorem sound_TriangleWave_SliceState : SliceState.Goal := by
  intro c lo hi hle
  dsimp
  let p := 2*width c
  have hp : 0 < p := by dsimp [p, width]; omega
  let make : Nat → Int × Int := fun r =>
    (c.base + c.step*(min r (2*width c-r):Nat), 0)
  let f : Nat → Int := fun i =>
    c.base + c.step*(min (i%p) (2*width c-i%p):Nat)
  have hval : ∀ i, f i = (make (i%p)).1 + (make (i%p)).2*((i/p:Nat):Int) := by
    intro i
    simp [f, make, p, stripedValue, Int.zero_mul, Int.add_zero]
  have hrows : rows layout c = (List.range c.n).map (fun i => (i, f i)) := by
    unfold rows
    apply range_filterMap_all
    intro i hi
    simp [layout, f, p]
  have hlanes : layout.lanes c = striped c p make := by
    rfl
  rw [hrows, hlanes]
  exact stripedSlice c p hp make f hval lo hi hle

private theorem rows_tri (c : Config) :
    rows layout c = (List.range c.n).map (fun i : Nat =>
      (i, c.base + c.step*(min (i%(2*width c)) (2*width c - i%(2*width c)) : Nat))) := by
  unfold rows
  simp [layout]

private theorem peak_bool (c : Config) (hs : c.step ≠ 0) (i : Nat) :
    (c.base + c.step*(min (i%(2*width c)) (2*width c - i%(2*width c)) : Nat) ==
       c.base + c.step*(width c)) = (i%(2*width c) == width c) := by
  let w := width c
  have hw : 0 < w := by dsimp [w, width]; omega
  have hpos : 0 < 2*w := by omega
  have hlt : i % (2*w) < 2*w := Nat.mod_lt _ hpos
  by_cases hle : i%(2*w) ≤ w
  · have hmin : min (i%(2*w)) (2*w - i%(2*w)) = i%(2*w) := Nat.min_eq_left (by omega)
    have hval : (c.base + c.step*((i%(2*w) : Nat) : Int) == c.base + c.step*(w:Int)) =
        (i%(2*w) == w) := by
      by_cases hrw : i%(2*w) = w
      · have hcast : ((i%(2*w) : Nat) : Int) = (w:Int) := by exact_mod_cast hrw
        rw [hcast]
        simp [hrw]
      · have hne : c.base + c.step*((i%(2*w) : Nat) : Int) ≠ c.base + c.step*(w:Int) := by
          intro hh
          have hm : c.step*((i%(2*w) : Nat) : Int) = c.step*(w:Int) := Int.add_left_cancel hh
          have hc : ((i%(2*w) : Nat) : Int) = (w:Int) := (Int.mul_eq_mul_left_iff hs).mp hm
          exact hrw (by exact_mod_cast hc)
        rw [beq_eq_false_iff_ne.mpr hne, beq_eq_false_iff_ne.mpr hrw]
    simpa [w, hmin] using hval
  · have hgt : w < i%(2*w) := by omega
    have hmin : min (i%(2*w)) (2*w - i%(2*w)) = 2*w - i%(2*w) := Nat.min_eq_right (by omega)
    have hneq : 2*w - i%(2*w) ≠ w := by omega
    have hneq' : i%(2*w) ≠ w := by omega
    have hneqInt : c.base + c.step*((2*w - i%(2*w) : Nat) : Int) ≠ c.base + c.step*(w:Int) := by
      intro hh
      have hm : c.step*((2*w - i%(2*w) : Nat) : Int) = c.step*(w:Int) := Int.add_left_cancel hh
      have hc : ((2*w - i%(2*w) : Nat) : Int) = (w:Int) := (Int.mul_eq_mul_left_iff hs).mp hm
      have hn : (2*w - i%(2*w) : Nat) = w := by exact_mod_cast hc
      exact hneq hn
    have hres : (c.base + c.step*((2*w-i%(2*w):Nat):Int) == c.base + c.step*(w:Int)) =
        (i%(2*w) == w) := by
      rw [beq_eq_false_iff_ne.mpr hneqInt, beq_eq_false_iff_ne.mpr hneq']
    simpa only [w, hmin] using hres

theorem sound_TriangleWave_PeakPositions : PeakPositions.Goal := by
  intro c hs
  rw [rows_tri]
  rw [filter_map_pair_snd]
  apply List.filter_congr
  intro i hi
  simpa using peak_bool c hs i

end TriangleWave

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.WrappingDictionariesAndWaves
