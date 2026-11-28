
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8f2274feca

namespace V1
theorem split_entry (l : List (Nat × Nat))
    (hnd : l.Pairwise (fun a b => (a.1 == b.1) = false))
    (v n : Nat) (hmem : ∃ p ∈ l, p.1 == v ∧ p.2 = n) :
    ∃ l₁ l₂, l = l₁ ++ (v, n) :: l₂ ∧ ∀ p ∈ l₁ ++ l₂, (p.1 == v) = false := by
  induction l with
  | nil => simp at hmem
  | cons p ps ih =>
      rcases hmem with ⟨q, hqmem, hqv, hqn⟩
      by_cases hpv : p.1 == v
      · have hqeq : q = p := by
          have hqmem' : q = p ∨ q ∈ ps := by simpa using hqmem
          rcases hqmem' with h | hqps
          · exact h
          · have hqe : q.1 = v := beq_iff_eq.mp hqv
            have hpe : p.1 = v := beq_iff_eq.mp hpv
            have : (p.1 == q.1) = true := by simp [hpe, hqe]
            rw [(List.pairwise_cons.mp hnd).1 q hqps] at this
            contradiction
        subst q
        have hpe : p.1 = v := beq_iff_eq.mp hpv
        have hpn : p.2 = n := hqn
        have hno : ∀ r ∈ ps, (r.1 == v) = false := by
          intro r hr
          rw [beq_eq_false_iff_ne]
          intro hrv
          have : (p.1 == r.1) = true := by simp [hpe, hrv]
          rw [(List.pairwise_cons.mp hnd).1 r hr] at this
          contradiction
        refine ⟨[], ps, ?_, ?_⟩
        · cases p with
          | mk p1 p2 => simp_all
        · simpa using hno
      · have hqps : q ∈ ps := by
          have hqmem' : q = p ∨ q ∈ ps := by simpa using hqmem
          rcases hqmem' with h | h
          · subst q
            exfalso
            exact hpv hqv
          · exact h
        have hnd_tail := (List.pairwise_cons.mp hnd).2
        rcases ih hnd_tail ⟨q, hqps, hqv, hqn⟩ with ⟨l₁, l₂, hl, hno⟩
        have hpvf : (p.1 == v) = false := by by_cases h : p.1 == v <;> simp_all
        refine ⟨p :: l₁, l₂, ?_, ?_⟩
        · simp [hl]
        · intro r hr
          simp at hr
          rcases hr with heq | hr
          · subst r
            exact hpvf
          · exact hno r (List.mem_append.mpr hr)

theorem count_append_singleton (pre : List Nat) (k v : Nat) :
    (pre ++ [k]).count v = pre.count v + (if k == v then 1 else 0) := by
  rw [List.count_append]
  simp [List.count]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8f2274feca
