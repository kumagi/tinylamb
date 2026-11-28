import TinylambOpt.ResearchGoals.JitKernels.CodeReachability

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_cd1d8b42f2
open TinylambOpt.ResearchGoals.JitKernels.CodeReachability

namespace V1
theorem not_true_eq_false {b : Bool} (h : ¬(b = true)) : b = false := by
  cases b with
  | false => rfl
  | true => exact absurd rfl h

theorem contains_of_key_mem (live : List Key) (o : Obj)
    (h : o.key ∈ live) : live.contains o.key = true := by
  rw [List.contains_eq_mem]; exact decide_eq_true h

theorem find?_retain (live : List Key) (p : Obj → Bool)
    (h : ∀ o, p o = true → o.key ∈ live) :
    ∀ heap : List Obj, (heap.filter (fun o => live.contains o.key)).find? p = heap.find? p
  | [] => rfl
  | o :: os => by
      by_cases hc : live.contains o.key = true
      · rw [List.filter_cons, if_pos hc, List.find?_cons, List.find?_cons]
        by_cases hp : p o = true
        · rw [hp]
        · rw [not_true_eq_false hp, find?_retain live p h os]
      · have hpnf : p o = false := not_true_eq_false
          (fun hp => hc (contains_of_key_mem live o (h o hp)))
        rw [List.filter_cons, if_neg hc, find?_retain live p h os, List.find?_cons, hpnf]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_cd1d8b42f2
