import TinylambOpt.ResearchProofs.SharedPairs.Pair_d7e1f87377
import TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

/-! Concatenated components identify the tuple exactly.

Decoding the first field of a concatenated byte string recovers the leading
component and the remaining encoded suffix; equality of two concatenations
therefore forces equality component by component. SQL execution may encode
compound VARCHAR keys by simple concatenation without losing tuple identity. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_CompoundKeyComponentIdentity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d7e1f87377.V1 (groups_body_aux groups_cont groups_short_none)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys





example : BinaryKeySelfDelimiting.Goal := by
  intro s tail
  dsimp [decode, encode]
  exact groups_body_aux s.length true s rfl (by intro h; cases h) tail

private theorem decode_encode_append (s : Bytes) (tail : Bytes) :
    decode (encode s ++ tail) = some (s, tail) := by
  dsimp [decode, encode]
  exact groups_body_aux s.length true s rfl (by intro h; cases h) tail

theorem sound : CompoundKeyComponentIdentity.Goal := by
  intro a b
  constructor
  · intro h
    induction a generalizing b with
    | nil =>
        cases b with
        | nil => rfl
        | cons b0 btl =>
            have hlen := congrArg List.length h
            simp [List.flatMap, encode, body] at hlen
    | cons a0 atl ih =>
        cases b with
        | nil =>
            have hlen := congrArg List.length h
            simp [List.flatMap, encode, body] at hlen
        | cons b0 btl =>
            have hdec := congrArg decode h
            simp only [List.flatMap_cons] at hdec
            rw [decode_encode_append, decode_encode_append] at hdec
            have hp : (a0, List.flatMap encode atl) = (b0, List.flatMap encode btl) := Option.some.inj hdec
            have hhead : a0 = b0 := congrArg Prod.fst hp
            have htail : List.flatMap encode atl = List.flatMap encode btl := congrArg Prod.snd hp
            subst b0
            have htail' := ih btl htail
            subst btl
            rfl
  · intro h
    subst b
    rfl
end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_CompoundKeyComponentIdentity
