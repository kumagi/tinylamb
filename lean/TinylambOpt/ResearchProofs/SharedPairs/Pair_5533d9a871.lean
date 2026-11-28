import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5533d9a871
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DictionaryAliases

namespace V1
theorem mem_idxs_iff_getElem? (d : List Nat) (k a : Nat) :
    a ∈ ((d.zipIdx.filter (fun e => e.1 == k)).map Prod.snd) ↔ d[a]? = some k := by
  constructor
  · intro h
    rcases List.mem_map.mp h with ⟨e, he, heq⟩
    obtain ⟨x, i⟩ := e
    simp only at heq
    subst i
    have hf := List.mem_filter.mp he
    have hpred : (x == k) = true := hf.2
    have hzip := List.mem_zipIdx (k := 0) hf.1
    have ha : a < d.length := by simpa using hzip.2.1
    have hx : x = d[a] := by simpa using hzip.2.2
    have hxk : x = k := eq_of_beq hpred
    rw [List.getElem?_eq_getElem ha]
    rw [← hx, hxk]
  · intro hget
    obtain ⟨ha, hval⟩ := List.getElem?_eq_some_iff.mp hget
    apply List.mem_map.mpr
    refine ⟨(k, a), ?_, rfl⟩
    apply List.mem_filter.mpr
    constructor
    · have hzget : (d.zipIdx)[a]? = some (k, a) := by
        rw [List.getElem?_zipIdx]
        simp [List.getElem?_eq_getElem ha, hval]
      obtain ⟨hidx, hidxval⟩ := List.getElem?_eq_some_iff.mp hzget
      rw [← hidxval]
      exact List.getElem_mem hidx
    · simp

theorem sum_count_cons_pair (l : List (Nat × Nat)) (a : Nat) (ids : List Nat) :
    (l.map (fun e => (a :: ids).count e.2)).sum =
      (l.map (fun e => ids.count e.2)).sum + (l.map Prod.snd).count a := by
  induction l with
  | nil => simp
  | cons e es ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      by_cases hia : a = e.2
      · subst a
        simp [List.count_cons_self]
        omega
      · have hne : e.2 ≠ a := by intro h; exact hia h.symm
        simp [hne, hia]
        omega

theorem sum_map_zero {α : Type} (l : List α) : (l.map (fun _ => 0)).sum = 0 := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5533d9a871
