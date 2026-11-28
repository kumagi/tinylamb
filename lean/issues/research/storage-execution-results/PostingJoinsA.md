# PostingJoinsA results

Scope: the 50 fixed Goals in `PostingJoins` for `Following`, `Annulus`, `SameBucket`, `AdjacentBucket`, `ModuloClass`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_PostingJoins_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **36 PROVEN, 14 REFUTED**.

## Following

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.SlidingOffsets.Goal` | PROVEN | Proved in `Goal_PostingJoins_Following_SlidingOffsets.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_Following_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.OffsetCount.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Following_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_Following_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.LeftMultiplicity.Goal` | PROVEN | Proved in `Goal_PostingJoins_Following_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.RepeatedProbe.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Following_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.KthMatch.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Following_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_Following_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.MaskedJoin.Goal` | PROVEN | Proved in `Goal_PostingJoins_Following_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.ZeroLookahead.Goal` | PROVEN | Proved in `Goal_PostingJoins_Following_ZeroLookahead.lean` (registered in `AllGoalProofs.lean`). |

## Annulus

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.SubtractInnerBand.Goal` | PROVEN | Proved in `Goal_PostingJoins_Annulus_SubtractInnerBand.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_Annulus_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.OffsetCount.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Annulus_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_Annulus_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.LeftMultiplicity.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Annulus_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.RepeatedProbe.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Annulus_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.KthMatch.Goal` | PROVEN | Proved in `Goal_PostingJoins_Annulus_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_Annulus_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.MaskedJoin.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Annulus_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus.TwoSlices.Goal` | PROVEN | Proved in `Goal_PostingJoins_Annulus_TwoSlices.lean` (registered in `AllGoalProofs.lean`). |

## SameBucket

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.HistogramProduct.Goal` | PROVEN | Proved in `Goal_PostingJoins_SameBucket_HistogramProduct.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_SameBucket_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.OffsetCount.Goal` | PROVEN | Proved in `Goal_PostingJoins_SameBucket_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_SameBucket_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.LeftMultiplicity.Goal` | PROVEN | Proved in `Goal_PostingJoins_SameBucket_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.RepeatedProbe.Goal` | REFUTED | Refuted in `Goal_PostingJoins_SameBucket_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.KthMatch.Goal` | REFUTED | Refuted in `Goal_PostingJoins_SameBucket_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_SameBucket_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.MaskedJoin.Goal` | PROVEN | Proved in `Goal_PostingJoins_SameBucket_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.BucketReuse.Goal` | PROVEN | Proved in `Goal_PostingJoins_SameBucket_BucketReuse.lean` (registered in `AllGoalProofs.lean`). |

## AdjacentBucket

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.SymmetricJoin.Goal` | REFUTED | Refuted in `Goal_PostingJoins_AdjacentBucket_SymmetricJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_AdjacentBucket_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.OffsetCount.Goal` | REFUTED | Refuted in `Goal_PostingJoins_AdjacentBucket_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_AdjacentBucket_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.LeftMultiplicity.Goal` | REFUTED | Refuted in `Goal_PostingJoins_AdjacentBucket_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.RepeatedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_AdjacentBucket_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.KthMatch.Goal` | REFUTED | Refuted in `Goal_PostingJoins_AdjacentBucket_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_AdjacentBucket_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.MaskedJoin.Goal` | REFUTED | Refuted in `Goal_PostingJoins_AdjacentBucket_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.NoSelf.Goal` | PROVEN | Proved in `Goal_PostingJoins_AdjacentBucket_NoSelf.lean` (registered in `AllGoalProofs.lean`). |

## ModuloClass

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.ResidueCache.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_ResidueCache.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.OffsetCount.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.LeftMultiplicity.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.RepeatedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.KthMatch.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.MaskedJoin.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.ClassPopulation.Goal` | PROVEN | Proved in `Goal_PostingJoins_ModuloClass_ClassPopulation.lean` (registered in `AllGoalProofs.lean`). |
