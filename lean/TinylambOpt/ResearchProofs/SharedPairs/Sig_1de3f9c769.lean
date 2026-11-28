import TinylambOpt.ResearchProofs.SharedPairs.Pair_8f2274feca

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_1de3f9c769
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8f2274feca.V1 (count_append_singleton split_entry)

namespace V1
theorem nodup_eraseDups : ∀ (l : List Nat), l.eraseDups.Nodup := by
  intro l
  have key : ∀ (n : Nat) (xs : List Nat), xs.length = n → xs.eraseDups.Nodup := by
    intro n
    induction n using Nat.strongRecOn with
    | ind n ih =>
        intro xs hxn
        cases xs with
        | nil => exact List.Pairwise.nil
        | cons a as =>
            rw [List.eraseDups_cons]
            have hlen : (as.filter fun b => !b == a).length < n := by
              rw [List.length_cons] at hxn
              have hle := List.length_filter_le (fun b => !b == a) as
              omega
            refine List.Pairwise.cons (fun b hb => ?_)
              (ih (as.filter fun b => !b == a).length hlen _ rfl)
            have hb' := (List.mem_filter.mp (List.mem_eraseDups.mp hb)).2
            rw [Nat.not_beq_eq_true_eq] at hb'
            exact fun heq => hb' heq.symm
  exact key l.length l rfl

theorem perm_sum' {l₁ l₂ : List Nat} (p : l₁.Perm l₂) : l₁.sum = l₂.sum := by
  induction p with
  | nil => rfl
  | cons a p ih => simp [ih]
  | swap a b l => simp [Nat.add_left_comm]
  | trans p₁ p₂ ih₁ ih₂ => exact ih₁.trans ih₂

theorem nodup_keys_dec (l : List (Nat × Nat))
    (hnd : l.Pairwise (fun a b => (a.1 == b.1) = false)) (v : Nat) :
    (l.filter (fun p => p.1 == v)).length ≤ 1 := by
  induction l with
  | nil => simp
  | cons p ps ih =>
      rw [List.pairwise_cons] at hnd
      by_cases hpv : p.1 == v
      · have hno : ∀ q ∈ ps, (q.1 == v) = false := by
          intro q hq
          have hnq : (p.1 == q.1) = false := hnd.1 q hq
          have hnq' : p.1 ≠ q.1 := by
            intro he
            have : (p.1 == q.1) = true := by simp [he]
            rw [hnq] at this
            contradiction
          rw [beq_eq_false_iff_ne]
          intro hqv
          have hpe : p.1 = v := beq_iff_eq.mp hpv
          exact hnq' (hpe.trans hqv.symm)
        have hf : ps.filter (fun q => q.1 == v) = [] := by
          rw [List.eq_nil_iff_forall_not_mem]
          intro q hq
          rw [List.mem_filter] at hq
          rcases hq with ⟨hqmem, hqbeq⟩
          have hfq := hno q hqmem
          rw [hfq] at hqbeq
          contradiction
        simp [hpv, hf]
      · have ht := ih hnd.2
        have hf : (p :: ps).filter (fun q => q.1 == v) = ps.filter (fun q => q.1 == v) := by simp [hpv]
        rw [hf]
        exact ht

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_1de3f9c769
