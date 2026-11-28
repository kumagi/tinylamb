import TinylambOpt.ResearchProofs.SharedPairs.Pair_1c8067b72e
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_15617bdb98
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1c8067b72e.V1 (Ann Rw cons_append_perm leRow leRow_antisymm)
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

namespace V1
theorem snd_zipIdx_ge (rs : List Rw) (n k : Nat) :
    k ∈ (rs.zipIdx n).map Prod.snd → n ≤ k := by
  intro h
  induction rs generalizing n with
  | nil => simp at h
  | cons r rs ih =>
      rw [List.zipIdx_cons] at h
      simp only [List.map_cons, List.mem_cons] at h
      rcases h with rfl | hk
      · omega
      · have := ih (n + 1) hk
        omega

theorem snd_zipIdx_lt (rs : List Rw) (n k : Nat) :
    k ∈ (rs.zipIdx n).map Prod.snd → k < n + rs.length := by
  intro h
  induction rs generalizing n with
  | nil => simp at h
  | cons r rs ih =>
      rw [List.zipIdx_cons] at h
      simp only [List.map_cons, List.mem_cons, List.length_cons] at h ⊢
      rcases h with rfl | hk
      · omega
      · have := ih (n + 1) hk
        omega

theorem snd_zipIdx_nodup (rs : List Rw) (n : Nat) :
    ((rs.zipIdx n).map Prod.snd).Nodup := by
  induction rs generalizing n with
  | nil => simp
  | cons r rs ih =>
      rw [List.zipIdx_cons]
      simp only [List.map_cons, List.nodup_cons]
      constructor
      · intro hmem
        have hge := snd_zipIdx_ge rs (n + 1) n hmem
        omega
      · exact ih (n + 1)

theorem getD_zipIdx (rs : List Rw) (ri : Ann) (h : ri ∈ rs.zipIdx) :
    rs[ri.2]?.getD (0, 0) = ri.1 := by
  rcases ri with ⟨r, i⟩
  have hm := List.mem_zipIdx h
  simp at hm
  have hg : rs[i]? = some rs[i] := List.getElem?_eq_getElem hm.1
  rw [hg]
  simpa [hm.2]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_15617bdb98
