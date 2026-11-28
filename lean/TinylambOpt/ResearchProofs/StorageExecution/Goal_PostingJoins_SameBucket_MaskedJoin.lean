import TinylambOpt.ResearchProofs.SharedPairs.Pair_62e9007a9f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_ec8f4bab0d
import TinylambOpt.ResearchProofs.SharedPairs.Pair_ec55f3f5f3
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_57a23c2c71
import TinylambOpt.ResearchProofs.SharedPairs.Sig_3f24027562

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `SameBucket.MaskedJoin` — A point-delete bitmap on the right can subtract removed
  multiplicities from the offset count.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_MaskedJoin
open TinylambOpt.ResearchProofs.SharedPairs.Sig_3f24027562.V1 (countP_zipIdx_aux)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_57a23c2c71.V1 (filter_mem_length_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_62e9007a9f.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono lower_sub_eq_filter lower_sub_eq_zero_of_ge)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ec8f4bab0d.V1 (searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ec55f3f5f3.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut filter_interval_nil_of_ge filter_lt_prefix_filter_lt getD_eq_getElem getD_toArray pow)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket

/-! ## Small-input truth check (valid sorted right lists over [0,u)) -/


private def eqcase (u t x : Nat) (ys ds : List Nat) : Bool :=
  fan search u t x ys - ds.eraseDups.countP (fun i => ys[i]?.any (search.test t x)) ==
    ((ys.zipIdx.filter (fun p => !ds.contains p.2)).map Prod.fst).countP (search.test t x)

private def check : Bool :=
  (List.range 7).all fun u =>
  (List.range 4).all fun t =>
  (List.range (u + 2)).all fun x =>
  (pow (List.range u)).all fun ys =>
  (pow (List.range (u + 2))).all fun ds =>
    eqcase u t x ys ds

#eval check
example : check := by native_decide

/-! ## The binary lower bound on a sorted right column -/
















/-! ## The same-bucket span describes exactly the matching right keys -/

private theorem sameBucket_interval_spec (u t x y : Nat) (hyu : y < u) :
    x / (t + 1) * (t + 1) ≤ y ∧
        y < min u (x / (t + 1) * (t + 1) + (t + 1)) ↔
      search.test t x y = true := by
  let w := t + 1
  have hw : 0 < w := by omega
  constructor
  · intro h
    have hlo : x / w * w ≤ y := by simpa [w] using h.1
    have hyupper : y < x / (t + 1) * (t + 1) + (t + 1) := (Nat.lt_min.mp h.2).2
    have hhi : y < (x / w + 1) * w := by
      simpa [w, Nat.add_mul] using hyupper
    have hdiv : y / w = x / w := Nat.div_eq_of_lt_le hlo hhi
    simp [search, w, hdiv]
  · intro ht
    have ht' : x / w = y / w := by simpa [search, w, beq_iff_eq] using ht
    have hya : x / w * w ≤ y := by
      rw [ht']
      exact Nat.div_mul_le_self y w
    have hyb0 : y < y / w * w + w := Nat.lt_div_mul_add (a := y) hw
    rw [← ht'] at hyb0
    have hyb : y < x / w * w + w := hyb0
    constructor
    · simpa [w] using hya
    · have hyb' : y < x / (t + 1) * (t + 1) + (t + 1) := by simpa [w] using hyb
      exact Nat.lt_min.mpr ⟨hyu, hyb'⟩

private theorem fan_search_eq_filter (u t x : Nat) {ys : List Nat}
    (hs : ys.Pairwise (· ≤ ·)) :
    fan search u t x ys =
      (ys.filter (fun y => decide (x / (t + 1) * (t + 1) ≤ y &&
        y < min u (x / (t + 1) * (t + 1) + (t + 1))))).length := by
  unfold fan search
  dsimp
  let a := x / (t + 1) * (t + 1)
  let b := min u (a + (t + 1))
  change ((TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b).map
      (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
    (ys.filter (fun y => decide (a ≤ y && y < b))).length
  by_cases h : a < b
  · rw [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, ite_eq_left h]
    have hz := lower_sub_eq_filter (ys := ys) hs (Nat.le_of_lt h)
    simpa [Bool.and_eq_true] using hz
  · have hba : b ≤ a := by omega
    rw [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, ite_eq_right h]
    rw [filter_interval_nil_of_ge ys hba]
    simp

private theorem fan_search_eq_countP (u t x : Nat) {ys : List Nat} (hv : valid u ys) :
    fan search u t x ys = ys.countP (search.test t x) := by
  rw [fan_search_eq_filter u t x hv.1, List.countP_eq_length_filter]
  apply congrArg List.length
  apply List.filter_congr
  intro y hy
  have hyu : y < u := hv.2 y hy
  have hiff := sameBucket_interval_spec u t x y hyu
  let a := x / (t + 1) * (t + 1)
  let b := min u (a + (t + 1))
  have hiff' : a ≤ y ∧ y < b ↔ search.test t x y = true := by simpa [a, b] using hiff
  change decide (a ≤ y && y < b) = search.test t x y
  by_cases hp : a ≤ y ∧ y < b
  · have ht : search.test t x y = true := hiff'.mp hp
    simp [hp, ht]
  · have ht : search.test t x y = false := by
      cases h : search.test t x y <;> simp_all
    have hdec : decide (a ≤ y && y < b) = false := by
      cases hd' : decide (a ≤ y && y < b)
      · rfl
      · exfalso
        have hp' : a ≤ y ∧ y < b := by simpa [Bool.and_eq_true] using hd'
        have httrue : search.test t x y = true := hiff'.mp hp'
        simp [ht] at httrue
    rw [hdec, ht]

/-! ## Generic list bookkeeping for a point-delete mask -/

private theorem eraseDups_nodup_aux {α : Type} [BEq α] [LawfulBEq α] :
    ∀ n : Nat, ∀ xs : List α, xs.length ≤ n → xs.eraseDups.Nodup
  | 0, [], _ => by simp
  | 0, _ :: _, h => by simp at h
  | n + 1, [], _ => by simp
  | n + 1, a :: xs, h => by
      simp at h
      rw [List.eraseDups_cons, List.nodup_cons]
      constructor
      · intro ha
        have hm := List.mem_filter.mp (List.mem_eraseDups.mp ha)
        simpa using hm.2
      · apply eraseDups_nodup_aux n (xs.filter (fun b => !b == a))
        have hf : (xs.filter (fun b => !b == a)).length ≤ xs.length := List.length_filter_le _ _
        omega

private theorem eraseDups_nodup {α : Type} [BEq α] [LawfulBEq α] (xs : List α) :
    xs.eraseDups.Nodup := eraseDups_nodup_aux xs.length xs (Nat.le_refl _)

private theorem filter_not_perm_filter {α : Type} (p : α → Bool) (xs : List α) :
    (xs.filter (fun x => !p x) ++ xs.filter p).Perm xs := by
  induction xs with
  | nil => simp
  | cons a xs ih =>
      by_cases hp : p a = true
      · simp only [List.filter_cons, hp, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
        have hcomm : ((xs.filter (fun x => !p x) ++ [a]) ++ xs.filter p).Perm
            (([a] ++ xs.filter (fun x => !p x)) ++ xs.filter p) :=
          (List.perm_append_comm (l₁ := xs.filter (fun x => !p x)) (l₂ := [a])).append_right (xs.filter p)
        have hswap : (xs.filter (fun x => !p x) ++ a :: xs.filter p).Perm
            (a :: (xs.filter (fun x => !p x) ++ xs.filter p)) := by
          rw [show xs.filter (fun x => !p x) ++ a :: xs.filter p =
              (xs.filter (fun x => !p x) ++ [a]) ++ xs.filter p by simp [List.append_assoc]]
          rw [show a :: (xs.filter (fun x => !p x) ++ xs.filter p) =
              ([a] ++ xs.filter (fun x => !p x)) ++ xs.filter p by simp [List.append_assoc]]
          exact hcomm
        exact hswap.trans (List.Perm.cons a ih)
      · simpa [hp] using (List.Perm.cons a ih)



private theorem zipIdx_filter_snd_count (ys ds : List Nat) (p : Nat → Bool) (off : Nat) :
    ((ys.zipIdx off).filter (fun q => ds.contains q.2 && p q.1)).length =
      ((List.range ys.length).filter
        (fun j => ds.contains (off + j) && p (ys.getD j 0))).length := by
  induction ys generalizing off with
  | nil => simp [List.zipIdx]
  | cons y ys ih =>
      rw [List.zipIdx_cons, List.filter_cons, List.length_cons]
      rw [List.range_succ_eq_map]
      simp only [List.filter_cons, List.length_cons, Nat.zero_add, Nat.add_zero,
        List.getD_cons_zero, Prod.fst, Prod.snd]
      have htail :
          (List.filter (fun q => ds.contains q.snd && p q.fst) (ys.zipIdx (off + 1))).length =
            (List.filter (fun j => ds.contains (off + j) && p ((y :: ys).getD j 0))
              (List.map Nat.succ (List.range ys.length))).length := by
        rw [List.filter_map, List.length_map]
        rw [ih (off + 1)]
        apply congrArg List.length
        apply List.filter_congr
        intro j hj
        simp only [Function.comp_def, Nat.succ_eq_add_one, List.getD_cons_succ]
        have heq : off + (j + 1) = off + 1 + j := by omega
        rw [heq]
      by_cases h0 : (ds.contains off && p y) = true
      · simp only [h0, ↓reduceIte, List.length_cons]
        omega
      · simp only [h0, Bool.false_eq_true, ↓reduceIte]
        exact htail

private theorem deleted_count_eq (ys ds : List Nat) (p : Nat → Bool) :
    ds.eraseDups.countP (fun i => ys[i]?.any p) =
      (ys.zipIdx.filter (fun q => ds.contains q.2 && p q.1)).length := by
  rw [List.countP_eq_length_filter]
  have hlhs : ds.eraseDups.filter (fun i => ys[i]?.any p) =
      ds.eraseDups.filter (fun i => decide (i < ys.length) && p (ys.getD i 0)) := by
    apply List.filter_congr
    intro i hi
    by_cases h : i < ys.length
    · simp [h, List.getElem?_eq_getElem h, getD_eq_getElem h]
    · simp [h, List.getElem?_eq_none (by omega : ys.length ≤ i)]
  rw [hlhs]
  have hlen := filter_mem_length_eq ds.eraseDups (List.range ys.length)
    (fun i => p (ys.getD i 0)) (eraseDups_nodup ds) List.nodup_range
  have hmap := zipIdx_filter_snd_count ys ds p 0
  simp only [Nat.zero_add] at hmap
  rw [show (fun i => ds.contains i && p (ys.getD i 0)) =
      (fun i => decide (i ∈ ds.eraseDups) && p (ys.getD i 0)) from by
    funext i
    simp [List.contains_eq_mem]] at hmap
  calc
    (ds.eraseDups.filter (fun i => decide (i < ys.length) && p (ys.getD i 0))).length =
        ((List.range ys.length).filter
          (fun i => decide (i ∈ ds.eraseDups) && p (ys.getD i 0))).length := by
      simpa [List.mem_range] using hlen
    _ = (ys.zipIdx.filter (fun q => ds.contains q.2 && p q.1)).length := hmap.symm

theorem sound_MaskedJoin : SameBucket.MaskedJoin.Goal := by
  intro u t x ys ds hv
  rw [fan_search_eq_countP u t x hv]
  let pred := search.test t x
  let keep := ys.zipIdx.filter (fun q => !ds.contains q.2)
  let del := ys.zipIdx.filter (fun q => ds.contains q.2)
  change ys.countP pred - ds.eraseDups.countP (fun i => ys[i]?.any pred) =
      ((ys.zipIdx.filter (fun p => !ds.contains p.2)).map Prod.fst).countP pred
  have hperm : (keep ++ del).Perm ys.zipIdx := by
    simpa only [keep, del] using filter_not_perm_filter (fun q => ds.contains q.2) ys.zipIdx
  have hzip : ys.zipIdx.countP (fun q => pred q.1) =
      keep.countP (fun q => pred q.1) + del.countP (fun q => pred q.1) := by
    rw [← hperm.countP_eq (fun q => pred q.1), List.countP_append]
  have hsurv : ((ys.zipIdx.filter (fun p => !ds.contains p.2)).map Prod.fst).countP pred =
      keep.countP (fun q => pred q.1) := by
    rw [List.countP_map]
    rfl
  have hdel_filter : del.filter (fun q => pred q.1) =
      ys.zipIdx.filter (fun q => ds.contains q.2 && pred q.1) := by
    dsimp [del]
    rw [List.filter_filter]
    apply List.filter_congr
    intro q hq
    by_cases hc : ds.contains q.2 <;> by_cases hpq : pred q.1 <;>
      simp [hc, hpq, Bool.and_eq_true]
  have hdel_count : del.countP (fun q => pred q.1) =
      ds.eraseDups.countP (fun i => ys[i]?.any pred) := by
    rw [List.countP_eq_length_filter, hdel_filter]
    exact (deleted_count_eq ys ds pred).symm
  have hcountzip : ys.zipIdx.countP (fun q => pred q.1) = ys.countP pred := by
    exact (countP_zipIdx_aux ys pred 0).symm
  rw [← hcountzip, hzip, hsurv, hdel_count]
  omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_MaskedJoin
