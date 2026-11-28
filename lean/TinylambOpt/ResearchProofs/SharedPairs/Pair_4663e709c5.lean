
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_4663e709c5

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

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_4663e709c5
