import TinylambOpt.ResearchProofs.SharedPairs.Pair_188a52c310
import TinylambOpt.ResearchProofs.SharedPairs.Pair_35507135b9
import TinylambOpt.ResearchGoals.Compression.TemporalText
import TinylambOpt.ResearchGoals.Compression.Wire
import TinylambOpt.ResearchGoals.Compression.Text

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0446192a4b
open TinylambOpt.ResearchProofs.SharedPairs.Pair_188a52c310.V1 (digits_spec)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_35507135b9.V1 (digits_inj digits_paint lval lval_append_singleton lval_digits_lt mapM_length valueAux_eq value_cons value_decDigits value_lt_pow value_rev)
open TinylambOpt.ResearchGoals.Compression.TemporalText
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Text (Words)

namespace V1
theorem word_lt_pow (w : Nat) (xs : List Nat) : word w xs < 2 ^ (xs.length * w) := by
  induction xs with
  | nil => simp [word]
  | cons x xs ih =>
      have hxmod : x % 2 ^ w < 2 ^ w := Nat.mod_lt x (Nat.two_pow_pos w)
      have hsum : x % 2 ^ w + 2 ^ w * word w xs < 2 ^ w * (word w xs + 1) := by
        rw [Nat.mul_succ, Nat.add_comm (2 ^ w * word w xs) (2 ^ w)]
        exact Nat.add_lt_add_right hxmod _
      have hle : 2 ^ w * (word w xs + 1) ≤ 2 ^ w * 2 ^ (xs.length * w) :=
        Nat.mul_le_mul_left (2 ^ w) (Nat.succ_le_of_lt ih)
      have hp_exp : (xs.length + 1) * w = w + xs.length * w := by
        rw [Nat.add_mul, Nat.one_mul]
        omega
      have hp : 2 ^ ((xs.length + 1) * w) = 2 ^ w * 2 ^ (xs.length * w) := by
        rw [hp_exp, Nat.pow_add]
      rw [word]
      change x % 2 ^ w + 2 ^ w * word w xs < 2 ^ ((xs.length + 1) * w)
      rw [hp]
      exact Nat.lt_of_lt_of_le hsum hle

theorem mapM_append {α β : Type} (f : α → Option β) (l₁ l₂ : List α)
    (v₁ v₂ : List β) (h₁ : l₁.mapM f = some v₁) (h₂ : l₂.mapM f = some v₂) :
    (l₁ ++ l₂).mapM f = some (v₁ ++ v₂) := by
  simp [List.mapM_append, h₁, h₂]

theorem word_append (w : Nat) (a b : List Nat) :
    word w (a ++ b) = word w a + 2 ^ (w * a.length) * word w b := by
  induction a with
  | nil => simp [word]
  | cons x xs ih =>
      rw [List.cons_append, word, ih, word]
      have hp_exp : w * (xs.length + 1) = w + w * xs.length := by
        rw [Nat.mul_add, Nat.mul_one, Nat.add_comm]
      have hp : 2 ^ (w * (xs.length + 1)) = 2 ^ w * 2 ^ (w * xs.length) := by
        rw [hp_exp, Nat.pow_add]
      rw [List.length_cons, hp]
      simp only [Nat.mul_add, Nat.add_assoc]
      ac_rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0446192a4b
