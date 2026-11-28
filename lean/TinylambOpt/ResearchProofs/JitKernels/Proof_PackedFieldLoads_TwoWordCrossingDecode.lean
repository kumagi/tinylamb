import TinylambOpt.ResearchProofs.SharedPairs.Pair_7b61cba875
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b17971aa7e
import TinylambOpt.ResearchGoals.JitKernels.PackedFieldLoads

/-!
**Proved: two crossing machine words decode every packed field up to width 64.**
For any canonical byte stream (`∀ b ∈ bs, b < 256`), any width `w ≤ 64` and any
lane `i`, a 16-byte window load `load bs w i 16` equals the reference decoder
`takeAt bs w i`: the field's bits always fit in the `shift + w ≤ 8 + 64` bits
covered by sixteen bytes, and both sides reduce to the same arithmetic
extraction `(fromLittle bs / 2^(i*w)) % 2^w` of the field from the whole
stream. SQL execution may let a JIT decoder fetch each ≤ 64-bit packed column
value with two unaligned 64-bit loads plus a shift/mask, instead of the
byte-at-a-time loop, without changing decoded query results.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.PackedFieldLoads_TwoWordCrossingDecode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7b61cba875.V1 (fromLittle_cons fromLittle_drop_div fromLittle_nil fromLittle_take_mod load_eq_extract takeAt_eq_extract window_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b17971aa7e.V1 (extract_step mod_pow_add pow_shift_split shift_mod_pow)
open TinylambOpt.ResearchGoals.JitKernels.PackedFieldLoads
open TinylambOpt.ResearchGoals.Compression.Wire











theorem sound : TwoWordCrossingDecode.Goal := by
  intro bs w i hw hb
  have hmod : i * w % 8 < 8 := Nat.mod_lt _ (by decide : (0 : Nat) < 8)
  have h16 : i * w % 8 + w ≤ 8 * 16 := by omega
  rw [load_eq_extract bs w i 16 hb h16, takeAt_eq_extract bs w i hb]

end TinylambOpt.ResearchProofs.JitKernels.PackedFieldLoads_TwoWordCrossingDecode
