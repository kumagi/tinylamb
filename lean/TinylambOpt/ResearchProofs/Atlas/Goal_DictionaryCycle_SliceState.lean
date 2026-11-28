import TinylambOpt.ResearchProofs.SharedPairs.Pair_9cf32c2898
import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `DictionaryCycle.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_DictionaryCycle_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9cf32c2898.V1 (lane_slice_count lane_slice_sum slice_flatMap slice_from_perm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (beforePos_eq_min pos_lt_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V2 (contains_iff_mem)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (beforePos_lane_eq_count bezout_eq ceilDiv_eq choose2_succ countP_eq_sum count_residue_mod decide_eq_of_iff div_eq_one_of_bounds emod_shift_of_dvd even_or_odd filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_map_pair_range filter_map_pair_snd lanePoints lanePoints_filter_eq lane_value_of_striped list_sum_perm map_congr map_pair_filter mod_step_count partialSum_eq_sum partialSum_succ range_count_between range_count_lt range_filterMap_all range_filter_eq_out range_filter_eq_singleton range_filter_mod_singleton range_succ_map' range_succ_map_sum range_sum_between residue_count_eq_zero_of_ge residue_count_succ residue_lt_of_count residue_partition_count_range residue_partition_sum residue_partition_sum_range stripedSlice stripedValue striped_sum_partition_nat succ_div_step succ_mod_step sum_congr_int sum_const_one_range sum_eq_single sum_filter_const_nat sum_ite_filter sum_ite_filter_nat sum_map_add_int sum_map_le sum_map_mul_int sum_map_sub sum_map_sub_nat sum_map_zero_nat sum_natCast_eq' sum_range_add sum_range_const_nat sum_range_get_count sum_range_ite_nat sum_range_mul_const sum_range_trunc sum_update_nat tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryCycle

/-! ## Generic list and arithmetic helpers -/






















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













/-! ## Modular residue partitions and striped lanes -/






























/-! ## Finite progressions and Chinese-remainder intersections -/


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

end TinylambOpt.ResearchProofs.Atlas.Goal_DictionaryCycle_SliceState
