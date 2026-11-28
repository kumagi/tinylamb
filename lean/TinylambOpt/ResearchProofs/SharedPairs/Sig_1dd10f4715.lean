import TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_1dd10f4715
open TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (contains_eraseDups_eq countP_and_not countP_or_disjoint countP_zipIdx_single count_eq_one_of_mem_nodup count_eraseDups_le_one count_map_fst_eq_countP_fst dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_eq_count_head sum_map_filter_eq)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals

namespace V1
theorem countP_zipIdx_memD (xs D : List Nat) (k : Nat) (hD : D.Nodup) :
    xs.zipIdx.countP (fun e => (e.1 == k) && D.contains e.2) =
      D.countP (fun i => xs[i]? == some k) := by
  induction D with
  | nil => simp
  | cons i D ih =>
      obtain ⟨hi_not, hDtail⟩ := List.nodup_cons.mp hD
      rw [List.countP_cons]
      rw [show xs.zipIdx.countP (fun e => (e.1 == k) && (i :: D).contains e.2) =
             xs.zipIdx.countP (fun e => (e.1 == k) && (decide (e.2 = i) || D.contains e.2)) by
             apply congrArg (List.countP · xs.zipIdx)
             funext e
             simp]
      rw [countP_or_disjoint xs.zipIdx (fun e => e.1 == k)
          (fun e => decide (e.2 = i)) (fun e => D.contains e.2) (by
            intro e he hboth
            rcases hboth with ⟨h1, h2⟩
            have heqi : e.2 = i := of_decide_eq_true h1
            apply hi_not
            have : e.2 ∈ D := by simpa using h2
            simpa [heqi] using this)]
      rw [countP_zipIdx_single]
      rw [ih hDtail]
      simp
      omega

theorem count_expand_eq_mass (xs ds : List Nat) (k : Nat) :
    (B.expand (xs, ds)).count k = B.mass (xs, ds) k := by
  change List.count k ((xs.zipIdx.filter (fun e => !(ds.contains e.2))).map Prod.fst) =
    xs.count k - ds.eraseDups.countP (fun i => xs[i]? == some k)
  have hcontains : (xs.zipIdx.filter (fun e => !(ds.contains e.2))) =
      (xs.zipIdx.filter (fun e => !(ds.eraseDups.contains e.2))) := by
    apply List.filter_congr
    intro e he
    rw [contains_eraseDups_eq]
  rw [hcontains]
  rw [count_map_fst_eq_countP_fst]
  rw [List.countP_filter]
  have htotal : xs.count k = xs.zipIdx.countP (fun e => e.1 == k) := by
    calc
      xs.count k = (xs.zipIdx.map Prod.fst).count k := by rw [List.zipIdx_map_fst 0 xs]
      _ = xs.zipIdx.countP (fun e => e.1 == k) := count_map_fst_eq_countP_fst xs.zipIdx k
  have hpart := countP_and_not xs.zipIdx (fun e => e.1 == k)
      (fun e => ds.eraseDups.contains e.2)
  have hB : xs.zipIdx.countP (fun e => (e.1 == k) && ds.eraseDups.contains e.2) =
      ds.eraseDups.countP (fun i => xs[i]? == some k) :=
    countP_zipIdx_memD xs ds.eraseDups k (eraseDups_nodup ds)
  rw [hB, ← htotal] at hpart
  omega

theorem mass_zero_of_not_mem_expand (xs ds : List Nat) (k : Nat)
    (h : k ∉ B.expand (xs, ds)) : B.mass (xs, ds) k = 0 := by
  rw [← count_expand_eq_mass xs ds k]
  exact List.count_eq_zero.mpr h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_1dd10f4715
