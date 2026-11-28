import TinylambOpt.ResearchGoals.JitKernels.ConflictScatter

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_108a0a2842
open TinylambOpt.ResearchGoals.JitKernels.ConflictScatter

namespace V1
theorem filtered_map_single (ks : List Nat) (hf : ks.Nodup) (f : Nat → Int) (k : Nat) :
    ((ks.map (fun x => (x, f x))).filter (fun u : Nat × Int => u.1 == k)).map Prod.snd =
      if k ∈ ks then [f k] else [] := by
  induction ks with
  | nil => simp
  | cons a t ih =>
      obtain ⟨hat, htt⟩ := List.nodup_cons.mp hf
      by_cases hak : a = k
      · subst hak
        have hnil : List.filter (fun u : Nat × Int => u.1 == a) (t.map fun x => (x, f x)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro u hu h
          rcases List.mem_map.mp hu with ⟨y, hy, hyu⟩
          apply hat
          have hxy : y = u.1 := congrArg Prod.fst hyu
          have ha : u.1 = a := by simpa using h
          rw [← ha, ← hxy]
          exact hy
        rw [List.map_cons,
          List.filter_cons_of_pos (p := fun u : Nat × Int => u.1 == a) (by simp), hnil]
        simp
      · rw [List.map_cons,
          List.filter_cons_of_neg (p := fun u : Nat × Int => u.1 == k)
            (fun h => hak (by simpa using h)),
          ih htt]
        by_cases hkt : k ∈ t
        · rw [if_pos hkt, if_pos (by simp [hkt])]
        · have h2 : ¬ k ∈ a :: t := by
            intro hmem
            rcases List.mem_cons.mp hmem with h | h
            · exact hak h.symm
            · exact hkt h
          rw [if_neg hkt, if_neg h2]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_108a0a2842
