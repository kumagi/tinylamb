import TinylambOpt.ResearchProofs.SharedPairs.Pair_6ad5c2cfbd
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_3644dd898b
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6ad5c2cfbd.V1 (sum_filter_partition)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem sum_filter_eq_count (l : List Nat) (x : Nat) (f : Nat → Nat) :
    ((l.filter (fun y => y == x)).map f).sum = l.count x * f x := by
  induction l with
  | nil => simp
  | cons a t ih =>
      by_cases h : a == x
      · have hax : a = x := by simpa using h
        simp [hax, ih]
        rw [Nat.succ_mul]
        omega
      · have hbeq : (a == x) = false := by simpa using h
        simp [h, ih, List.count_cons]

theorem sum_map_eraseDups_count (l : List Nat) (f : Nat → Nat) :
    (l.map f).sum = (l.eraseDups.map (fun x => l.count x * f x)).sum := by
  induction hl : l.length using Nat.strongRecOn generalizing l with
  | ind n ih =>
      cases l with
      | nil => simp
      | cons x xs =>
          let u : List Nat := xs.filter (fun y : Nat => !y == x)
          have hulen : u.length < n := by
            rw [← hl]
            have hh := List.length_filter_le (fun y : Nat => !y == x) xs
            dsimp [u]
            change (xs.filter (fun y : Nat => !y == x)).length < xs.length + 1
            omega
          have ihu := ih u.length hulen u rfl
          have hpart := sum_filter_partition xs (fun y : Nat => y == x) f
          have hcount_part := sum_filter_eq_count xs x f
          have hxs : (xs.map f).sum = xs.count x * f x + (u.map f).sum := by
            rw [hpart, hcount_part]
          have hxcount : (x :: xs).count x = xs.count x + 1 := by
            rw [List.count_cons]
            simp
          have hycount : ∀ y ∈ u.eraseDups, (x :: xs).count y = u.count y := by
            intro y hy
            have hyu : y ∈ u := List.mem_eraseDups.mp hy
            have hbad : (!y == x) = true := (List.mem_filter.mp hyu).2
            have hxne : (x == y) = false := by
              by_cases h : x == y
              · have : y == x := by simpa [Bool.beq_comm] using h
                simp [this] at hbad
              · simpa using h
            have hu_count : u.count y = xs.count y := by
              dsimp [u]
              exact List.count_filter hbad
            rw [List.count_cons]
            simp [hxne, hu_count]
          have hsumy : (u.eraseDups.map (fun y => (x :: xs).count y * f y)).sum =
              (u.eraseDups.map (fun y => u.count y * f y)).sum := by
            congr 1
            apply List.map_congr_left
            intro y hy
            rw [hycount y hy]
          simp only [List.map_cons, List.sum_cons, List.eraseDups_cons]
          rw [hxs, hxcount, hsumy, ← ihu]
          rw [Nat.succ_mul]
          omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_3644dd898b
