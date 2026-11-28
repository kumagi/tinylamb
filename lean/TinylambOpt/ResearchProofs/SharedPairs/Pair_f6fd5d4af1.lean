import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_f6fd5d4af1
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals

namespace V1
theorem nodup_eraseDups_aux {α : Type} [BEq α] [LawfulBEq α] :
    ∀ n : Nat, ∀ xs : List α, xs.length = n → xs.eraseDups.Nodup := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro xs hlen
      cases xs with
      | nil => exact List.nodup_nil
      | cons x xs =>
          rw [List.eraseDups_cons, List.nodup_cons]
          have hlt : (xs.filter fun y => !y == x).length < n := by
            have hle := List.length_filter_le (fun y => !y == x) xs
            simp only [List.length_cons] at hlen
            omega
          constructor
          · intro hmem
            rw [List.mem_eraseDups, List.mem_filter] at hmem
            obtain ⟨_, hne⟩ := hmem
            simp at hne
          · exact ih _ hlt _ rfl

theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] (xs : List α) :
    xs.eraseDups.Nodup := nodup_eraseDups_aux xs.length xs rfl

theorem nodup_filter {α : Type} (p : α → Bool) {l : List α} (h : l.Nodup) :
    (l.filter p).Nodup := by
  rw [List.nodup_iff_pairwise_ne] at h ⊢
  exact List.Pairwise.filter p h

theorem countP_compl {α : Type} (l : List α) (p : α → Bool) :
    l.countP p + l.countP (fun x => !p x) = l.length := by
  rw [List.countP_eq_length_filter, List.countP_eq_length_filter]
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases h : p x = true <;> simp [h] at ih ⊢ <;> omega

theorem countP_map_snd (l : List (Nat × Nat)) (q : Nat → Bool) :
    (l.map Prod.snd).countP q = l.countP (fun e => q e.2) := by
  rw [List.countP_eq_length_filter, List.countP_eq_length_filter]
  induction l with
  | nil => simp
  | cons e es ih =>
      by_cases h : q e.2 = true <;> simp [h, ih]

theorem filter_pred_congr {α : Type} (l : List α) (p q : α → Bool)
    (h : ∀ x ∈ l, p x = q x) : l.filter p = l.filter q := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.filter_cons]
      have hpq := h x (by simp)
      have htail := ih (by intro y hy; exact h y (by simp [hy]))
      simp [hpq, htail]

theorem zipIdx_snd_nodup (l : List Nat) (n : Nat) :
    ((l.zipIdx n).map Prod.snd).Nodup := by
  induction l generalizing n with
  | nil => simp
  | cons x xs ih =>
      rw [List.zipIdx_cons, List.map_cons, List.nodup_cons]
      constructor
      · intro hmem
        rcases List.mem_map.mp hmem with ⟨e, he, heq⟩
        obtain ⟨y, i⟩ := e
        simp only at heq
        subst i
        obtain ⟨hlo, hi, hval⟩ := List.mem_zipIdx (k := n + 1) he
        omega
      · simpa using ih (n + 1)

theorem idxs_nodup (xs : List Nat) (k : Nat) :
    ((xs.zipIdx.filter (fun e : Nat × Nat => e.1 == k)).map Prod.snd).Nodup := by
  have hsub : ((xs.zipIdx.filter (fun e : Nat × Nat => e.1 == k)).map Prod.snd).Sublist
      (xs.zipIdx.map Prod.snd) :=
    List.Sublist.map Prod.snd List.filter_sublist
  exact hsub.nodup (zipIdx_snd_nodup xs 0)

theorem mem_idxs_iff_getElem? (xs : List Nat) (k i : Nat) :
    i ∈ ((xs.zipIdx.filter (fun e : Nat × Nat => e.1 == k)).map Prod.snd) ↔
      xs[i]? = some k := by
  constructor
  · intro h
    rcases List.mem_map.mp h with ⟨e, he, heq⟩
    obtain ⟨x, j⟩ := e
    simp only at heq
    subst j
    have hf := List.mem_filter.mp he
    have hpred : (x == k) = true := hf.2
    have hzip := List.mem_zipIdx (k := 0) hf.1
    have ha : i < xs.length := by simpa using hzip.2.1
    have hx : x = xs[i] := by simpa using hzip.2.2
    have hxk : x = k := eq_of_beq hpred
    rw [List.getElem?_eq_getElem ha]
    rw [← hx, hxk]
  · intro hget
    obtain ⟨ha, hval⟩ := List.getElem?_eq_some_iff.mp hget
    apply List.mem_map.mpr
    refine ⟨(k, i), ?_, rfl⟩
    apply List.mem_filter.mpr
    constructor
    · have hzget : (xs.zipIdx)[i]? = some (k, i) := by
        rw [List.getElem?_zipIdx]
        simp [List.getElem?_eq_getElem ha, hval]
      obtain ⟨hidx, hidxval⟩ := List.getElem?_eq_some_iff.mp hzget
      rw [← hidxval]
      exact List.getElem_mem hidx
    · simp

theorem count_eq_zipIdx_filter_length (xs : List Nat) (k o : Nat) :
    ((xs.zipIdx o).filter (fun e : Nat × Nat => e.1 == k)).length = xs.count k := by
  induction xs generalizing o with
  | nil => simp
  | cons x xs ih =>
      rw [List.zipIdx_cons]
      by_cases hx : (x == k) = true
      · simp [hx, ih (o + 1), List.count_cons]
      · simp [hx, ih (o + 1), List.count_cons]

theorem countP_eraseDups_eq (ds l : List Nat) (hl : l.Nodup)
    (P : Nat → Bool) (hP : ∀ i : Nat, P i ↔ i ∈ l) :
    ds.eraseDups.countP P = l.countP (fun i => ds.contains i) := by
  have hnd1 : (ds.eraseDups.filter P).Nodup := nodup_filter P (nodup_eraseDups ds)
  have hnd2 : (l.filter (fun i => ds.contains i)).Nodup :=
    nodup_filter (fun i => ds.contains i) hl
  have hperm : (ds.eraseDups.filter P).Perm (l.filter (fun i => ds.contains i)) := by
    apply (List.perm_ext_iff_of_nodup hnd1 hnd2).mpr
    intro i
    simp only [List.mem_filter, List.mem_eraseDups, List.contains_iff_mem]
    rw [hP i]
    constructor <;> intro h <;> exact ⟨h.2, h.1⟩
  simpa only [List.countP_eq_length_filter] using hperm.length_eq

theorem mass_eq_filter (xs ds : List Nat) (k : Nat) :
    bag.mass (xs, ds) k =
      (xs.zipIdx.filter (fun e : Nat × Nat => e.1 == k && !ds.contains e.2)).length := by
  let L := xs.zipIdx.filter (fun e : Nat × Nat => e.1 == k)
  have hcount : xs.count k = L.length := by
    dsimp [L]
    exact (count_eq_zipIdx_filter_length xs k 0).symm
  have hP : ∀ i : Nat, (xs[i]? == some k) ↔ i ∈ L.map Prod.snd := by
    intro i
    rw [beq_iff_eq]
    dsimp [L]
    exact (mem_idxs_iff_getElem? xs k i).symm
  have hdel : ds.eraseDups.countP (fun i => xs[i]? == some k) =
      L.countP (fun e => ds.contains e.2) := by
    have h := countP_eraseDups_eq ds (L.map Prod.snd)
      (by dsimp [L]; exact idxs_nodup xs k) (fun i => xs[i]? == some k) hP
    rw [h, countP_map_snd]
  have hsplit := countP_compl L (fun e => ds.contains e.2)
  simp only [List.countP_eq_length_filter] at hsplit
  change xs.count k - ds.eraseDups.countP (fun i => xs[i]? == some k) = _
  rw [hcount, hdel]
  have hfilt : (xs.zipIdx.filter (fun e : Nat × Nat => e.1 == k && !ds.contains e.2)) =
      L.filter (fun e => !ds.contains e.2) := by
    dsimp [L]
    rw [List.filter_filter]
    apply filter_pred_congr
    intro e he
    rw [Bool.and_comm]
  rw [hfilt]
  simp only [List.countP_eq_length_filter]
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_f6fd5d4af1
