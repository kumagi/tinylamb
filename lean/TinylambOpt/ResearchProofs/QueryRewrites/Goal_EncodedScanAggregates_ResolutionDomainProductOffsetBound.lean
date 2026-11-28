import TinylambOpt.ResearchProofs.SharedPairs.Pair_25be705767
import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

set_option linter.unusedSimpArgs false
set_option linter.deprecated false



/-!
# ResolutionDomainProductOffsetBound

Distinct resolution pairs are contained in the Cartesian product of the two
observed marginal domains, so a product bound on those domains makes the
offset past 10000 empty. The executor can bound the dictionary before building
the pair list.
-/


namespace TinylambOpt.ResearchProofs.QueryRewrites.EncodedScanAggregates.Goal_ResolutionDomainProductOffsetBound
open TinylambOpt.ResearchProofs.SharedPairs.Pair_25be705767.V1 (length_pairProduct mem_pairProduct nodup_eraseDups nodup_length_le_of_mem pairProduct)

open TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates



set_option maxHeartbeats 0
set_option maxRecDepth 10000

open TinylambOpt.ResearchGoals.QueryRewrites






theorem sound : TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates.ResolutionDomainProductOffsetBound.Goal := by
  intro dims h
  let fsts := (dims.map Prod.fst).eraseDups
  let snds := (dims.map Prod.snd).eraseDups
  have hmem : ∀ p ∈ dims.eraseDups, p ∈ pairProduct fsts snds := by
    intro p hp
    have hp_dims : p ∈ dims := List.mem_eraseDups.mp hp
    have hf : p.1 ∈ fsts := by
      dsimp [fsts]
      rw [List.mem_eraseDups]
      exact List.mem_map.mpr ⟨p, hp_dims, rfl⟩
    have hs : p.2 ∈ snds := by
      dsimp [snds]
      rw [List.mem_eraseDups]
      exact List.mem_map.mpr ⟨p, hp_dims, rfl⟩
    exact mem_pairProduct fsts snds hf hs
  have hlen := nodup_length_le_of_mem (nodup_eraseDups dims) hmem
  rw [length_pairProduct] at hlen
  dsimp [fsts, snds] at hlen h
  rw [List.drop_eq_nil_iff]
  omega
end TinylambOpt.ResearchProofs.QueryRewrites.EncodedScanAggregates.Goal_ResolutionDomainProductOffsetBound
