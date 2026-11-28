import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_080fc973ba
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

namespace V1
theorem pairwise_lt_of_le_nodup {xs : List Nat}
    (hle : xs.Pairwise (fun a b => a ≤ b)) (hnd : xs.Nodup) :
    xs.Pairwise (fun a b => a < b) := by
  induction xs with
  | nil => exact .nil
  | cons x xs ih =>
    rw [List.pairwise_cons] at hle ⊢
    constructor
    · intro b hb
      have hne : x ≠ b := by
        intro heq
        subst b
        exact (List.nodup_cons.mp hnd).1 hb
      have hle' := hle.1 b hb
      omega
    · exact ih hle.2 (List.nodup_cons.mp hnd).2

theorem covers_nonempty (xs : List Nat) : ∃ ps, ps ∈ covers xs := by
  induction xs with
  | nil => exact ⟨[], by simp [covers]⟩
  | cons x xs ih =>
    obtain ⟨q, hq⟩ := ih
    cases q with
    | nil =>
      exact ⟨[(x, x)], by
        rw [covers]
        exact List.mem_flatMap.mpr ⟨[], hq, by simp⟩⟩
    | cons e rest =>
      exact ⟨(x, x) :: e :: rest, by
        rw [covers]
        exact List.mem_flatMap.mpr ⟨e :: rest, hq, by simp⟩⟩

theorem covers_mem_nil {xs : List Nat} : [] ∈ covers xs ↔ xs = [] := by
  cases xs with
  | nil => simp [covers]
  | cons x xs =>
    rw [covers, List.mem_flatMap]
    constructor
    · intro h
      obtain ⟨q, hq, hmem⟩ := h
      cases q <;> simp at hmem
    · intro h
      simp at h

theorem mem_drop_after {xs : List Nat} {d : Nat} {b m : Nat}
    (hsort : xs.Pairwise (fun a c => a < c)) (hget : xs[d]? = some b)
    (hm : m ∈ xs) (hbm : b < m) : m ∈ xs.drop (d + 1) := by
  induction xs generalizing d with
  | nil => simp at hget
  | cons y ys ih =>
    cases d with
    | zero =>
      simp at hget
      subst b
      simp only [List.mem_cons] at hm
      rcases hm with rfl | hm
      · omega
      · simpa using hm
    | succ d =>
      have hget' : ys[d]? = some b := by simpa using hget
      have hsort' : ys.Pairwise (fun a c => a < c) := (List.pairwise_cons.mp hsort).2
      have hbmem : b ∈ ys := List.mem_iff_getElem?.mpr ⟨d, hget'⟩
      have hyb : y < b := (List.pairwise_cons.mp hsort).1 b hbmem
      have hm' : m ∈ ys := by
        simp only [List.mem_cons] at hm
        rcases hm with rfl | hm
        · omega
        · exact hm
      exact ih hsort' hget' hm'

theorem choose_mem_covers (f : Price) (xs : List Nat) :
    choose f xs ∈ covers (points xs) := by
  unfold choose
  let cs := covers (points xs)
  let cmp : List Extent → List Extent → Bool := fun a b => decide (cost f a ≤ cost f b)
  change (cs.mergeSort cmp).head?.getD [] ∈ cs
  have hne : cs ≠ [] := by
    obtain ⟨q, hq⟩ := covers_nonempty (points xs)
    intro hnil
    simp [cs, hnil] at hq
  have hsne : cs.mergeSort cmp ≠ [] := by
    intro hnil
    have hlen := (List.mergeSort_perm cs cmp).length_eq
    simp [hnil] at hlen
    exact hne (List.length_eq_zero_iff.mp hlen.symm)
  cases hsortlist : cs.mergeSort cmp with
  | nil => exact False.elim (hsne hsortlist)
  | cons e tl =>
    have he : e ∈ cs.mergeSort cmp := by simp [hsortlist]
    have hecs : e ∈ cs := (List.mergeSort_perm cs cmp).mem_iff.mp he
    simpa [hsortlist] using hecs

theorem lookup_of_mem_of_value {l : List (Nat × Nat)} {m v : Nat}
    (hmem : (m, v) ∈ l) (hall : ∀ w, (m, w) ∈ l → w = v) :
    l.lookup m = some v := by
  induction l with
  | nil => simp at hmem
  | cons kv rest ih =>
    rcases kv with ⟨k, w⟩
    by_cases hkm : k = m
    · subst k
      have hwv : w = v := hall w (by simp)
      simp [hwv]
    · have hmem' : (m, v) ∈ rest := by
        simp only [List.mem_cons, Prod.mk.injEq] at hmem
        rcases hmem with h | h
        · exact False.elim (hkm h.1.symm)
        · exact h
      have hall' : ∀ w', (m, w') ∈ rest → w' = v := by
        intro w' hw'
        exact hall w' (by simp [hw'])
      have hmk : m ≠ k := by omega
      have hbeq : (m == k) = false := by simp [hmk]
      rw [List.lookup_cons, hbeq]
      exact ih hmem' hall'

theorem tagged_mem (ps : List Extent) (src : Nat → Nat) (m : Nat)
    (h : ∃ e ∈ ps, e.1 ≤ m ∧ m ≤ e.2) : (m, src m) ∈ tagged ps src := by
  unfold tagged
  rw [List.mem_flatMap]
  rcases h with ⟨⟨a, b⟩, he, ham, hmb⟩
  refine ⟨(a, b), he, ?_⟩
  rw [List.mem_map]
  refine ⟨m - a, ?_, ?_⟩
  · rw [List.mem_range]
    omega
  · simp only [Prod.mk.injEq]
    constructor
    · omega
    · have ham' : a + (m - a) = m := by omega
      rw [ham']

theorem tagged_value (ps : List Extent) (src : Nat → Nat) (m w : Nat)
    (h : (m, w) ∈ tagged ps src) : w = src m := by
  unfold tagged at h
  rw [List.mem_flatMap] at h
  rcases h with ⟨⟨a, b⟩, he, hmem⟩
  rw [List.mem_map] at hmem
  rcases hmem with ⟨t, ht, hp⟩
  simp only [Prod.mk.injEq] at hp
  rcases hp with ⟨ham, hsw⟩
  subst m
  exact hsw.symm

theorem tagged_lookup (ps : List Extent) (src : Nat → Nat) (m : Nat)
    (h : ∃ e ∈ ps, e.1 ≤ m ∧ m ≤ e.2) :
    (tagged ps src).lookup m = some (src m) := by
  exact lookup_of_mem_of_value (tagged_mem ps src m h) (tagged_value ps src m)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_080fc973ba
