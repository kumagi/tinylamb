import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_8ff5692e74
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem fromLittle_append (a b : Bytes) :
    fromLittle (a ++ b) = fromLittle a + 256 ^ a.length * fromLittle b := by
  induction a with
  | nil => simp [fromLittle]
  | cons x xs ih =>
      simp only [List.cons_append, fromLittle, List.length_cons]
      rw [ih]
      rw [Nat.pow_succ]
      rw [Nat.mul_add]
      rw [show 256 * (256 ^ xs.length * fromLittle b) = 256 ^ xs.length * 256 * fromLittle b by ac_rfl]
      omega

theorem fromLittle_lt (bs : Bytes) (h : ∀ b ∈ bs, b < 256) :
    fromLittle bs < 256 ^ bs.length := by
  induction bs with
  | nil => simp [fromLittle]
  | cons x xs ih =>
      simp only [fromLittle, List.length_cons]
      rw [Nat.pow_succ]
      have hx : x < 256 := h x (by simp)
      have hi := ih (by intro b hb; exact h b (by simp [hb]))
      have hs := Nat.mul_le_mul_left 256 (Nat.succ_le_of_lt hi)
      rw [show 256 ^ xs.length * 256 = 256 * 256 ^ xs.length by ac_rfl]
      omega

theorem pack_length (w : Nat) (xs : List Nat) :
    (pack w xs).length = byteCount (xs.length*w) := by
  simp [pack, little]

theorem peak_le_of_mem (xs : List Nat) (x : Nat) (hx : x ∈ xs) : x ≤ peak xs := by
  cases hm : xs.max? with
  | none =>
      have hnil : xs = [] := List.max?_eq_none_iff.mp hm
      simp [hnil] at hx
  | some m =>
      simpa [peak, hm] using (List.max?_eq_some_iff.mp hm).2 x hx

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_8ff5692e74
