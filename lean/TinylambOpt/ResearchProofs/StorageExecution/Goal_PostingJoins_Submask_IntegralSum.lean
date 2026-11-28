import TinylambOpt.ResearchProofs.SharedPairs.Pair_115a7b82aa
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5261b4842a
import TinylambOpt.ResearchProofs.SharedPairs.Sig_63ced3ea3a
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5e3986b5a9

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Submask.IntegralSum` — Subtraction on a stored prefix-sum column yields the right
  payload sum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Submask_IntegralSum
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5e3986b5a9.V1 (filter_lt_prefix_filter_lt integralSum_of_spec lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut seek_eq_filter_member slice_eq_filter slice_sum total_eq_seek_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_63ced3ea3a.V1 (pairwise_range_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5261b4842a.V1 (drop_take_eq_take_drop)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_115a7b82aa.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut SpansOrdered SpansSpec filter_member_cons_of_ordered filter_member_eq_flatMap getD_eq_getElem getD_toArray inR member_cons member_lower_bound sum_flatMap_nat take_sum_split valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask
open TinylambOpt.ResearchGoals.Compression.Wire

/-! A self-contained certificate for `Submask.IntegralSum`.
The binary lower bound cuts the sorted key column exactly at each singleton
submask posting.  The fold that generates `submasks x` is shown to enumerate
exactly the submasks of `x`, in strictly increasing order; hence the spans are
ordered and disjoint and their coverage agrees with the predicate on `y < u`.
Then the generic interval/prefix-sum reduction applies. -/






























/-! The generation of submasks. -/

private def Good (bs acc : List Nat) : Prop :=
  acc.Pairwise (· < ·) ∧
  (∀ y ∈ acc, ∀ i, y.testBit i = true → i ∈ bs) ∧
  (∀ y, (∀ i, y.testBit i = true → i ∈ bs) → y ∈ acc)

private theorem good_nil : Good [] [0] := by
  constructor
  · simp
  constructor
  · intro y hy i hi
    simp only [List.mem_singleton] at hy
    subst y
    simpa using hi
  · intro y hy
    have hy0 : y = 0 := by
      apply Nat.eq_of_testBit_eq
      intro i
      have hfalse : y.testBit i = false := by
        by_cases h : y.testBit i = true
        · have := hy i h
          simpa using this
        · simpa using h
      simp [hfalse]
    simp [hy0]

private theorem good_step {bs acc : List Nat} {b : Nat}
    (hbsb : ∀ i ∈ bs, i < b) (hgood : Good bs acc) :
    Good (bs ++ [b]) (acc ++ acc.map (fun y => y + 2 ^ b)) := by
  obtain ⟨hinc, hsub, hcompl⟩ := hgood
  have hsmall : ∀ y ∈ acc, y < 2 ^ b := by
    intro y hy
    apply Nat.lt_pow_two_of_testBit
    intro i hib
    by_cases hti : y.testBit i = true
    · have hibs := hsub y hy i hti
      have hilt := hbsb i hibs
      omega
    · simpa using hti
  have hmapinc : (acc.map (fun y => y + 2 ^ b)).Pairwise (· < ·) := by
    rw [List.pairwise_map]
    exact hinc.imp (by intro a c hac; omega)
  have hcross : ∀ a ∈ acc, ∀ c ∈ acc.map (fun y => y + 2 ^ b), a < c := by
    intro a ha c hc
    rcases List.mem_map.mp hc with ⟨z, hz, rfl⟩
    have haz := hsmall a ha
    omega
  constructor
  · rw [List.pairwise_append]
    exact ⟨hinc, hmapinc, hcross⟩
  constructor
  · intro y hy i hi
    simp only [List.mem_append] at hy
    rcases hy with hy | hy
    · have hib := hsub y hy i hi
      simp [hib]
    · rcases List.mem_map.mp hy with ⟨z, hz, rfl⟩
      have hzor : z + 2 ^ b = z ||| 2 ^ b := (Nat.or_two_pow_eq_add_of_lt (hsmall z hz)).symm
      rw [hzor, Nat.testBit_or, Nat.testBit_two_pow] at hi
      by_cases hbi : b = i
      · simp [hbi]
      · have hzi : z.testBit i = true := by
          cases h1 : z.testBit i <;> cases h2 : decide (b = i) <;> simp_all
        have hiz := hsub z hz i hzi
        simp [hiz, hbi]
  · intro y hybits
    by_cases hyb : y.testBit b = true
    · let z := y &&& (2 ^ b - 1)
      have hztwo : 2 ^ b - 1 < 2 ^ b := by
        have := Nat.two_pow_pos b
        omega
      have hzsmall : z < 2 ^ b := by
        exact Nat.and_lt_two_pow y hztwo
      have hzsub : ∀ i, z.testBit i = true → i ∈ bs := by
        intro i hzi
        have hzi' : i < b ∧ y.testBit i = true := by
          simpa [z, Nat.testBit_and] using hzi
        have hyi : y.testBit i = true := hzi'.2
        have hyibs : i ∈ bs ++ [b] := hybits i hyi
        have hib : i < b := hzi'.1
        simp only [List.mem_append, List.mem_singleton] at hyibs
        rcases hyibs with h | h
        · exact h
        · omega
      have hzmem : z ∈ acc := hcompl z hzsub
      have hyeq : y = z + 2 ^ b := by
        apply Nat.eq_of_testBit_eq
        intro i
        have hzor : z + 2 ^ b = z ||| 2 ^ b := (Nat.or_two_pow_eq_add_of_lt hzsmall).symm
        rw [hzor, Nat.testBit_or, Nat.testBit_two_pow]
        by_cases hib : i < b
        · have hne : b ≠ i := by omega
          have hzbit : z.testBit i = y.testBit i := by
            simp [z, Nat.testBit_and, hib]
          simp [hzbit, hne]
        · by_cases hbi : b = i
          · subst i
            simp [z, Nat.testBit_and, hyb]
          · have hyi : y.testBit i = false := by
              by_cases hbit : y.testBit i = true
              · have hiin := hybits i hbit
                simp only [List.mem_append, List.mem_singleton] at hiin
                rcases hiin with h | h
                · have := hbsb i h
                  omega
                · omega
              · simpa using hbit
            have hzbit : z.testBit i = false := by
              simp [z, Nat.testBit_and, hib]
            simp [hyi, hzbit, hbi]
      have hymap : y ∈ acc.map (fun w => w + 2 ^ b) := List.mem_map.mpr ⟨z, hzmem, hyeq.symm⟩
      exact List.mem_append_right acc hymap
    · have hybs : ∀ i, y.testBit i = true → i ∈ bs := by
        intro i hi
        have hiin := hybits i hi
        simp only [List.mem_append, List.mem_singleton] at hiin
        rcases hiin with h | h
        · exact h
        · subst i
          exact False.elim (by simpa [hyb] using hi)
      have hyacc : y ∈ acc := hcompl y hybs
      exact List.mem_append_left (acc.map (fun w => w + 2 ^ b)) hyacc

private theorem good_fold_from {bs bl acc : List Nat}
    (hinc_bs : bs.Pairwise (· < ·)) (hinc_bl : bl.Pairwise (· < ·))
    (hsep : ∀ a ∈ bs, ∀ c ∈ bl, a < c) (hacc : Good bs acc) :
    Good (bs ++ bl) (bl.foldl (fun s bit => s ++ s.map (fun y => y + 2 ^ bit)) acc) := by
  induction bl generalizing bs acc with
  | nil => simpa using hacc
  | cons b bl ih =>
      have hb_bs : ∀ a ∈ bs, a < b := fun a ha => hsep a ha b (by simp)
      have hstep : Good (bs ++ [b])
          (acc ++ acc.map (fun y => y + 2 ^ b)) := good_step hb_bs hacc
      have hinc_bs' : (bs ++ [b]).Pairwise (· < ·) := by
        rw [List.pairwise_append]
        exact ⟨hinc_bs, by simp, by
          intro a ha c hc
          simp at hc
          subst c
          exact hb_bs a ha⟩
      have hinc_bl' : bl.Pairwise (· < ·) := (List.pairwise_cons.mp hinc_bl).2
      have hsep' : ∀ a ∈ bs ++ [b], ∀ c ∈ bl, a < c := by
        intro a ha c hc
        simp only [List.mem_append, List.mem_singleton] at ha
        rcases ha with ha | ha
        · exact hsep a ha c (by simp [hc])
        · subst a
          exact (List.pairwise_cons.mp hinc_bl).1 c hc
      have hres := ih hinc_bs' hinc_bl' hsep' hstep
      simpa [List.append_assoc] using hres


private theorem submasks_good (x : Nat) :
    Good ((List.range (width x)).filter (fun b => x.testBit b)) (submasks x) := by
  unfold submasks
  simpa only [List.nil_append] using
    (good_fold_from (bs := []) (bl := (List.range (width x)).filter (fun b => x.testBit b))
      (acc := [0]) (by simp)
      ((pairwise_range_lt (width x)).filter (fun b => x.testBit b))
      (by simp) good_nil)

private theorem bit_lt_width {x i : Nat} (hi : x.testBit i = true) : i < width x := by
  have h2le : 2 ^ i ≤ x := Nat.ge_two_pow_of_testBit hi
  have hpos : 0 < 2 ^ i := Nat.two_pow_pos i
  have hxne : x ≠ 0 := by omega
  unfold width
  simp [hxne]
  have hlog : i ≤ x.log2 := (Nat.le_log2 hxne).2 h2le
  omega

private theorem mem_submasks {x y : Nat} :
    y ∈ submasks x ↔ ∀ i, y.testBit i = true → x.testBit i = true := by
  let bs := (List.range (width x)).filter (fun b => x.testBit b)
  have hgood := submasks_good x
  constructor
  · intro hy i hi
    have hib := hgood.2.1 y hy i hi
    have hib' : i < width x ∧ x.testBit i = true := by simpa [bs] using hib
    exact hib'.2
  · intro h
    have hsub : ∀ i, y.testBit i = true → i ∈ bs := by
      intro i hi
      have hxi := h i hi
      have hiw := bit_lt_width hxi
      simpa [bs, hiw, hxi]
    have hyin := hgood.2.2 y hsub
    simpa [bs] using hyin

private theorem land_eq_self_of_sub {x y : Nat}
    (hsub : ∀ i, y.testBit i = true → x.testBit i = true) : y &&& x = y := by
  apply Nat.eq_of_testBit_eq
  intro i
  rw [Nat.testBit_and]
  by_cases hy : y.testBit i
  · simp [hy, hsub i hy]
  · simp [hy]

private theorem sub_of_land_eq_self {x y : Nat} (h : y &&& x = y) :
    ∀ i, y.testBit i = true → x.testBit i = true := by
  intro i hi
  have ht := congrArg (fun n : Nat => n.testBit i) h
  rw [Nat.testBit_and] at ht
  by_cases hxi : x.testBit i
  · exact hxi
  · have : y.testBit i = false := by simpa [hxi] using ht.symm
    simp_all

private theorem mem_submask_spans {u t x y : Nat} (hyu : y < u) :
    member (search.spans u t x) y ↔ search.test t x y = true := by
  unfold search
  constructor
  · intro hm
    unfold member at hm
    rw [List.any_eq_true] at hm
    rcases hm with ⟨p, hp, hpred⟩
    simp only [List.mem_map] at hp
    rcases hp with ⟨z, hz, rfl⟩
    have hz' : z ∈ submasks x ∧ z < u ∧ z ≤ t := by
      simpa [decide_eq_true_eq, Bool.and_eq_true] using hz
    simp only [decide_eq_true_eq, Bool.and_eq_true] at hpred
    have hzy : z = y := by omega
    subst z
    have hzsub := (mem_submasks (x := x) (y := y)).mp hz'.1
    have hland : y &&& x = y := land_eq_self_of_sub hzsub
    have hyt : y ≤ t := by simpa using hz'.2.2
    simp [hland, hyt]
  · intro ht
    simp only [Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at ht
    have hland : y &&& x = y := ht.1
    have hyt : y ≤ t := ht.2
    have hzsub := sub_of_land_eq_self hland
    have hzmem : y ∈ submasks x := (mem_submasks (x := x) (y := y)).mpr hzsub
    unfold member
    rw [List.any_eq_true]
    refine ⟨(y, y + 1), ?_, ?_⟩
    · rw [List.mem_map]
      refine ⟨y, ?_, by simp⟩
      simp [hzmem, hyu, hyt]
    · simp

private theorem spec : SpansSpec search := by
  intro u t x y hyu
  exact mem_submask_spans hyu

private theorem ordered : SpansOrdered search := by
  intro u t x
  have hgood := submasks_good x
  constructor
  · unfold search
    rw [List.pairwise_map]
    have hfilt := hgood.1.filter (fun y : Nat => decide (y < u && y ≤ t))
    exact hfilt.imp (by
      intro a c hac
      dsimp
      omega)
  · intro p hp
    simp only [search, List.mem_map] at hp
    rcases hp with ⟨y, hy, rfl⟩
    simp

theorem sound_IntegralSum :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.IntegralSum.Goal :=
  integralSum_of_spec spec ordered

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Submask_IntegralSum
