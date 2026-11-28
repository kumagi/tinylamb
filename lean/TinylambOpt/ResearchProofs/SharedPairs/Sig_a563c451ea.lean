
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a563c451ea

namespace V1
theorem eraseDups_length_le {α : Type} [BEq α] (xs : List α) :
    xs.eraseDups.length ≤ xs.length := by
  let motive : Nat → Prop := fun n => ∀ xs : List α, xs.length = n → xs.eraseDups.length ≤ xs.length
  exact (Nat.strongRecOn xs.length (motive := motive) (fun n ih => by
    intro xs hlen
    cases xs with
    | nil => simp
    | cons a as =>
        rw [List.eraseDups_cons]
        simp only [List.length_cons] at hlen
        have h2 := List.length_filter_le (fun b => !b == a) as
        have hsub : (as.filter (fun b => !b == a)).length < n := by omega
        have h1 := ih (as.filter (fun b => !b == a)).length hsub
          (as.filter (fun b => !b == a)) rfl
        simp only [List.length_cons]
        omega)) xs rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a563c451ea
