
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_542b5c39fc

namespace V1
theorem pairwise_le_to_lt {l : List Nat}
    (hle : l.Pairwise (fun a b => a ≤ b)) (hnd : l.Nodup) :
    l.Pairwise (fun a b => a < b) := by
  induction l with
  | nil => exact .nil
  | cons a l ih =>
    rw [List.pairwise_cons] at hle
    rw [List.nodup_cons] at hnd
    exact .cons (by
      intro b hb
      exact Nat.lt_of_le_of_ne (hle.1 b hb) (by
        intro hab
        apply hnd.1
        simpa [hab] using hb)) (ih hle.2 hnd.2)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_542b5c39fc
