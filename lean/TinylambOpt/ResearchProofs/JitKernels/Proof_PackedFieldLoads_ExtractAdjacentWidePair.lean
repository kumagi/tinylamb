import TinylambOpt.ResearchProofs.SharedPairs.Pair_7b61cba875
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b17971aa7e
import TinylambOpt.ResearchGoals.JitKernels.PackedFieldLoads

/-!
**Proved: one wide load unpacks two adjacent packed fields.** For a canonical
byte stream, reading the `2*w`-bit field at lane index `j` of a width-`2*w`
view equals `takeAt bs w (2*j) + 2^w * takeAt bs w (2*j+1)`: both `w`-bit
neighbours share the bit offset `2*j*w`, and a base-`2^w` digit split separates
the low half from the high half without carry. SQL execution may let the JIT
decode a pair of adjacent equal-width columns (e.g. DELTA base + delta) with a
single wide unaligned load plus one shift and mask per pair, preserving all
decoded values.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.PackedFieldLoads_ExtractAdjacentWidePair
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7b61cba875.V1 (fromLittle_cons fromLittle_drop_div fromLittle_nil fromLittle_take_mod load_eq_extract takeAt_eq_extract window_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b17971aa7e.V1 (extract_step mod_pow_add pow_shift_split shift_mod_pow)
open TinylambOpt.ResearchGoals.JitKernels.PackedFieldLoads
open TinylambOpt.ResearchGoals.Compression.Wire











/-- Base-`2^w` digit split of a twice-wide value into its two `w`-bit halves. -/
private theorem pair_extract (Y w : Nat) :
    Y % 2 ^ (2 * w) = Y % 2 ^ w + 2 ^ w * ((Y / 2 ^ w) % 2 ^ w) := by
  have h2 : 2 * w = w + w := by omega
  have h2p : (0 : Nat) < 2 := by decide
  rw [h2, mod_pow_add Y 2 w w h2p]

theorem sound : ExtractAdjacentWidePair.Goal := by
  intro bs w j hb
  rw [takeAt_eq_extract bs (2 * w) j hb, takeAt_eq_extract bs w (2 * j) hb,
    takeAt_eq_extract bs w (2 * j + 1) hb]
  have he1 : j * (2 * w) = 2 * j * w := by
    rw [← Nat.mul_assoc, show j * 2 = 2 * j from by omega]
  have he2 : (2 * j + 1) * w = 2 * j * w + w := by
    rw [Nat.add_mul, Nat.one_mul]
  rw [he1, he2, Nat.pow_add, ← Nat.div_div_eq_div_mul,
    pair_extract (fromLittle bs / 2 ^ (2 * j * w)) w]

end TinylambOpt.ResearchProofs.JitKernels.PackedFieldLoads_ExtractAdjacentWidePair
