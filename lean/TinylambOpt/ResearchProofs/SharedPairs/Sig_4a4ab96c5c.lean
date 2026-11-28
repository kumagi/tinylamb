
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_4a4ab96c5c

namespace V1
theorem perm_flatMap {α β : Type} (f : α → List β) {l₁ l₂ : List α}
    (p : l₁.Perm l₂) : (l₁.flatMap f).Perm (l₂.flatMap f) := by
  induction p with
  | nil => rfl
  | cons a p ih => simpa using ih.append_left (f a)
  | swap a b l =>
      simpa using (List.perm_append_comm (l₁ := f b) (l₂ := f a)).append_right (l.flatMap f)
  | trans p₁ p₂ ih₁ ih₂ => exact ih₁.trans ih₂

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_4a4ab96c5c
