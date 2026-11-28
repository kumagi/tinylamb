import TinylambOpt.ResearchProofs.SharedPairs.Pair_3c8678cc79
import TinylambOpt.ResearchGoals.JitKernels.RadixCursors

/-!
Scatter destinations form a permutation of the live output slots. Sorting the
input lanes by bucket is a lane permutation that preserves the destination
multiset, and in sorted order each live lane receives its own ordinal. This
justifies a dense vector scatter in a SQL radix JIT kernel.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false

namespace Nov26.Proof_RadixCursors_DenseStableScatterPermutation
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3c8678cc79.V1 (active_swap_base_pref active_swap_rank_pref addresses_swap_pref countP_swap_heads countP_swap_pref count_swap_heads count_swap_pref dst_swap_pref_prefix dst_swap_pref_tail filterMap_eq_of_mem head_dst_none_some head_dst_some_none head_dst_some_some_1 head_dst_some_some_2 range_add_two range_append_two)

open TinylambOpt.ResearchGoals.JitKernels.RadixCursors
open TinylambOpt.ResearchGoals.JitKernels.RadixCursors.DenseStableScatterPermutation














private theorem swizzle : SwizzleBucketOrder.Goal := by
  intro a b hp
  have hgen : ∀ (pre : List (Option Nat)) (l m : List (Option Nat)), l.Perm m →
      (addresses (pre ++ l)).Perm (addresses (pre ++ m)) := by
    intro pre l m h
    induction h generalizing pre with
    | nil => exact List.Perm.refl _
    | cons x h ih =>
        simpa [List.append_assoc] using ih (pre ++ [x])
    | swap x y l =>
        exact addresses_swap_pref pre y x l
    | trans h1 h2 ih1 ih2 =>
        exact (ih1 pre).trans (ih2 pre)
  exact hgen [] a b hp

def key (a : Option Nat) : Nat := match a with | none => 0 | some b => b + 1

private theorem filterMap_map_option {α β : Type} (f : α → Option β) (g : β → β) (l : List α) :
    l.filterMap (fun a => Option.map g (f a)) = (l.filterMap f).map g := by
  induction l with
  | nil => simp
  | cons a l ih =>
      cases h : f a <;> simp [h, ih]

private theorem rank_none_cons (rest : List (Option Nat)) (p k : Nat) :
    rank (none :: rest) (p + 1) k = rank rest p k := by
  simp [rank, active]

private theorem dst_none_cons_succ (rest : List (Option Nat)) (p : Nat) :
    dst (none :: rest) (p + 1) = dst rest p := by
  cases h : rest[p]? with
  | none => simp [dst, h]
  | some v =>
      cases v with
      | none => simp [dst, h]
      | some k =>
          have h1 : (none :: rest)[p+1]? = some (some k) := by simpa using h
          simp [dst, h, h1, rank_none_cons, active, base]

private theorem addresses_none_cons (rest : List (Option Nat)) :
    addresses (none :: rest) = addresses rest := by
  unfold addresses
  rw [show (none :: rest).length = rest.length + 1 by simp]
  rw [List.range_succ_eq_map]
  simp only [List.filterMap_cons, List.filterMap_map]
  simp [dst]
  apply filterMap_eq_of_mem
  intro i hi
  change dst (none :: rest) (Nat.succ i) = dst rest i
  exact dst_none_cons_succ rest i

private theorem dst_some_cons_succ (b : Nat) (rest : List (Option Nat)) (p c : Nat)
    (hp : rest[p]? = some (some c)) (hbc : b ≤ c) :
    dst (some b :: rest) (p + 1) = some (base rest c + rank rest p c + 1) := by
  have h1 : (some b :: rest)[p+1]? = some (some c) := by simpa using hp
  by_cases heq : b = c
  · subst c
    simp [dst, hp, h1, base, rank, active]
    omega
  · have hlt : b < c := by omega
    simp [dst, hp, h1, base, rank, active, heq, hlt]
    omega

private theorem addresses_some_cons (b : Nat) (rest : List (Option Nat))
    (hall : ∀ c ∈ active rest, b ≤ c) :
    addresses (some b :: rest) = 0 :: (addresses rest).map (fun v => v + 1) := by
  unfold addresses
  rw [show (some b :: rest).length = rest.length + 1 by simp]
  rw [List.range_succ_eq_map]
  simp only [List.filterMap_cons, List.filterMap_map]
  have hb0 : base (some b :: rest) b = 0 := by
    unfold base
    have hz : (active rest).countP (fun x => x < b) = 0 := by
      apply (List.countP_eq_zero).mpr
      intro a ha
      have hba : b ≤ a := hall a ha
      intro hlt
      simp at hlt
      omega
    change (b :: active rest).countP (fun x => x < b) = 0
    simp [hz]
  have h0 : dst (some b :: rest) 0 = some 0 := by
    simp [dst, hb0, rank, active]
  rw [h0]
  congr 1
  simp only [Option.map_some]
  rw [← filterMap_map_option]
  congr 1
  apply filterMap_eq_of_mem
  intro i hi
  change dst (some b :: rest) (Nat.succ i) = Option.map (fun v => v + 1) (dst rest i)
  cases h : rest[i]? with
  | none => simp [dst, h]
  | some v =>
      cases v with
      | none => simp [dst, h]
      | some c =>
          have hle : b ≤ c := by
            have hi' : i < rest.length := by simpa using hi
            -- get c in active rest at position i
            have hmem : c ∈ active rest := by
              rcases List.getElem?_eq_some_iff.mp h with ⟨hidx, hci⟩
              unfold active
              exact List.mem_filterMap.mpr
                ⟨some c, by simpa [hci] using List.getElem_mem hidx, rfl⟩
            exact hall c hmem
          have hs := dst_some_cons_succ b rest i c h hle
          change dst (some b :: rest) (i + 1) = Option.map (fun v => v + 1) (dst rest i)
          rw [hs]
          simp [dst, h]

private theorem hall_of_sorted (b : Nat) (rest : List (Option Nat))
    (h : (some b :: rest).Pairwise (fun a c => key a ≤ key c)) :
    ∀ c ∈ active rest, b ≤ c := by
  rw [List.pairwise_cons] at h
  intro c hc
  have hmem : some c ∈ rest := by
    unfold active at hc
    rcases List.mem_filterMap.mp hc with ⟨x, hxmem, hx⟩
    cases x with
    | none => simp at hx
    | some d =>
        simp at hx
        subst d
        exact hxmem
  have hkey := h.1 (some c) hmem
  dsimp [key] at hkey
  omega

private theorem addresses_sorted : ∀ xs : List (Option Nat),
    xs.Pairwise (fun a c => key a ≤ key c) →
    addresses xs = List.range (active xs).length := by
  intro xs
  induction xs with
  | nil => intro; simp [addresses, active]
  | cons a rest ih =>
      intro h
      rw [List.pairwise_cons] at h
      cases a with
      | none =>
          rw [addresses_none_cons, ih h.2]
          simp [active]
      | some b =>
          have hall : ∀ c ∈ active rest, b ≤ c := hall_of_sorted b rest (List.pairwise_cons.mpr h)
          rw [addresses_some_cons b rest hall, ih h.2]
          simp [active, List.range_succ_eq_map]

theorem sound: Goal := by
  intro xs
  let S := xs.mergeSort (fun a b : Option Nat => decide (key a ≤ key b))
  have hperm : S.Perm xs := by
    dsimp [S]
    exact List.mergeSort_perm xs _
  have hsorted : S.Pairwise (fun a c => key a ≤ key c) := by
    dsimp [S]
    simpa using (List.pairwise_mergeSort
      (α := Option Nat) (le := fun a b : Option Nat => decide (key a ≤ key b))
      (by intro a b c hab hbc; simp at hab hbc ⊢; exact Nat.le_trans hab hbc)
      (by intro a b; by_cases h : key a ≤ key b <;> simp [h] <;> omega) xs)
  have haddr : addresses S = List.range (active S).length := addresses_sorted S hsorted
  have hswap : (addresses S).Perm (addresses xs) := swizzle S xs hperm
  have hlen : (active S).length = (active xs).length := (hperm.filterMap id).length_eq
  rw [haddr] at hswap
  simpa [hlen] using hswap.symm

end Nov26.Proof_RadixCursors_DenseStableScatterPermutation
