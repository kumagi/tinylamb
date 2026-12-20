import TinylambOpt
import flock.BuildPrepare
import flock.ClientCount
import flock.DurableCount
import flock.GatherCount
import flock.LambdaScan
import flock.PgwireCount
import flock.ReplayWire
import flock.SkewCutover
import flock.SnapshotRanges
import flock.StartFence
import flock.StreamingReplay
import Lean.Util.CollectAxioms
import Lean.Elab.Command
import Lean.Meta.Basic

/-!
Global kernel axiom audit covering every module under `TinylambOpt.*` and `flock.*`.

Guarantees:
1. Every theorem and `Prop`-valued definition under `TinylambOpt.*` or `flock.*`
   uses only Lean's standard sound axioms (`propext`, `Classical.choice`, `Quot.sound`)
   plus bounded `bv_decide` bit-vector certificates (`_native.bv_decide.ax_*`).
2. `sorryAx`, custom `axiom` declarations, and `native_decide` (`_native.native_decide.ax_*`)
   are strictly rejected (zero tolerance).
3. At least one declaration is audited in both `TinylambOpt` and `flock`, and the count
   of `bv_decide`-backed declarations cannot grow past the recorded ceiling without an
   explicit update here.
-/

open Lean in
run_cmd do
  let env ← getEnv
  let allowedAxioms : Array Name := #[``propext, ``Classical.choice, ``Quot.sound]
  let maxBvDecideDecls : Nat := 20
  let mut checkedTinylamb : Nat := 0
  let mut checkedFlock : Nat := 0
  let mut bvDecideDecls : Nat := 0
  let mut theorems := 0
  let mut propDefs := 0
  let mut goals : Array (Name × Name) := #[]
  let mut referenced : NameSet := {}
  for (name, info) in env.constants.toList do
    let some idx := env.getModuleIdxFor? name | continue
    let mod := env.header.moduleNames[idx.toNat]!
    let isTinylamb := (`TinylambOpt).isPrefixOf mod
    let isFlock := (`flock).isPrefixOf mod
    unless isTinylamb || isFlock do continue
    if let .axiomInfo _ := info then
      unless name.toString.contains "_native.bv_decide.ax_" do
        throwError "{mod}: disallowed axiom declaration {name}"
    let isPropDecl ←
      if info.isTheorem then
        pure true
      else match info with
        | .defnInfo d =>
          let act : MetaM Bool := do
            if (← Meta.isProp d.type) then
              pure true
            else
              Meta.isPropFormerType d.type
          let (res, _) ← act.run' {} |>.toIO
            { fileName := "<CheckProofs>", fileMap := FileMap.ofString "" }
            { env := env }
          pure res
        | _ => pure false
    unless isPropDecl do continue
    if info.isTheorem then
      theorems := theorems + 1
      for dep in info.type.getUsedConstants do
        referenced := referenced.insert dep
    else
      propDefs := propDefs + 1
      if name.toString.endsWith ".Goal" then
        goals := goals.push (mod, name)
    if isTinylamb then
      checkedTinylamb := checkedTinylamb + 1
    else
      checkedFlock := checkedFlock + 1
    let axioms ← collectAxioms name
    let mut usesBvDecide := false
    for ax in axioms do
      if ax.toString.contains "_native.bv_decide.ax_" then
        usesBvDecide := true
      else if ax.toString.contains "_native.native_decide.ax_" then
        throwError "{mod}: {name} depends on disallowed native_decide axiom {ax}"
      else unless allowedAxioms.contains ax do
        throwError "{mod}: {name} depends on disallowed axiom {ax}"
    if usesBvDecide then
      bvDecideDecls := bvDecideDecls + 1
  if checkedTinylamb == 0 then
    throwError "CheckProofs scanned 0 TinylambOpt declarations; umbrella import may be empty"
  if checkedFlock == 0 then
    throwError "CheckProofs scanned 0 flock declarations; flock imports may be missing"
  if bvDecideDecls > maxBvDecideDecls then
    throwError "CheckProofs: bv_decide-backed declarations ({bvDecideDecls}) exceeded ceiling ({maxBvDecideDecls})"
  -- Historical specifications without theorem-type references. No entry may
  -- justify an optimization. Remove each entry when proved or retired.
  let mut pending : NameSet := {}
  -- Legacy pipeline layout. Rebuild the bridge for current masks and final-only sums.
  for goal in #[`JitBranchless_FilterFirstMatchEarliestBeforeFault.Goal,
                `JitBranchless_FilterOkFlagMatchesSequential.Goal,
                `JitBranchless_ZoneMapIntervalAddSubSound.Goal,
                `JitBranchless_ZoneMapIntervalMulFourCornersSound.Goal,
                `JitBridge_NullFreeFastPathSkipLoadsSound.Goal,
                `JitBridge_PaxMsbToUnpackNullBytesExact.Goal,
                `JitBridge_UnsignedGuardCounterexample.Goal,
                `JitBridge_ZoneMapNamedLayoutMismatchCounterexample.Goal,
                `JitDenseSplit_AccumMatchedVsNonnullBitsSound.Goal,
                `JitDenseSplit_ExtractRangeOffsetInBounds.Goal,
                `JitDenseSplit_ExtractValNullMaskCoalesceSound.Goal,
                `JitDenseSplit_PartitionHistogramConservation.Goal,
                `JitInt64_CanUseFilterProjectSumSound.Goal,
                `JitInt64_CanUseUncheckedSumNoIntermediateOverflow.Goal,
                `JitInt64_FilterHashProbeCursorPartitionExact.Goal,
                `JitInt64_FilterOperandFlipExact.Goal,
                `JitInt64_MaskedSumMatchesNonNullSum.Goal,
                `JitLiteralSearch_FirstMatchMinimal.Goal,
                `JitPacked2x32_BloomNoFalseNegatives.Goal,
                `JitPacked2x32_GenerationStampReuseSound.Goal,
                `JitPacked2x32_NullKeyNeverProbesHit.Goal,
                `JitStringFingerprint_CollisionSafePrefilter.Goal,
                `PaxChunk_DecodeThenJitCommutesWithCompressedJit.Goal] do
    pending := pending.insert (`TinylambOpt.Storage.PaxChunk.JitExecutionBridge ++ goal)
  -- Legacy codec suite. Reconcile each layout with the eleven current schemes first.
  for goal in #[`AnsFor_NormalizedFreqSumInvariant.Goal,
                `AnsFor_NullAwareCheckpointScan.Goal,
                `AnsFor_StepRoundTrip.Goal,
                `DdRice_NullAwareMaskSound.Goal,
                `DdRice_SecondOrderPrefixExact.Goal,
                `DdRice_ZigzagRiceRoundTrip.Goal,
                `DeltaBitweave_CheckpointIndependence.Goal,
                `DeltaBitweave_NullAwareMaskSound.Goal,
                `DeltaBitweave_RoundTrip.Goal,
                `DeltaFor_CheckpointRandomAccess.Goal,
                `DeltaFor_ForBaDeltaRoundTrip.Goal,
                `DeltaFor_NullAwareFilteredSum.Goal,
                `DeltaFp_CheckpointBracketPrune.Goal,
                `DeltaFp_MonotoneReconstruction.Goal,
                `DeltaFp_NullAwareCountSum.Goal,
                `DeltaSimd_FourLanePrefixEquivalence.Goal,
                `DeltaSimd_NullAwareMaskSound.Goal,
                `DeltaSimd_RoundTrip.Goal,
                `DeltaVarint_NullAwareFilteredSum.Goal,
                `DeltaVarint_TenByteCapCoversU64.Goal,
                `DeltaVarint_ZigzagRoundTrip.Goal,
                `EliasFano_NullAwareRangeCount.Goal,
                `EliasFano_SplitRecombineExact.Goal,
                `EliasFano_UnarySelectPositionFormula.Goal,
                `Interp_BlockBracketPruneSound.Goal,
                `Interp_MidpointRangeBound.Goal,
                `Interp_NullAwareCountSum.Goal,
                `Qpp_NullAwareRegionCountSum.Goal,
                `Qpp_QuadraticResidualRoundTrip.Goal,
                `Qpp_ZeroResidualClosedFormSum.Goal,
                `S4_BlockCheckpointCarry.Goal,
                `S4_NullAwareFilteredSum.Goal,
                `S4_WrappingDeltaRoundTrip.Goal,
                `WaveletR_NullAwareCountSum.Goal,
                `WaveletR_RangeCountDecomposition.Goal,
                `WaveletR_RankDirectoryExact.Goal,
                `Wavelet_BitPartitionPreservesCount.Goal,
                `Wavelet_BitReconstructionExact.Goal,
                `Wavelet_NullAwareRangeCount.Goal] do
    pending := pending.insert (`TinylambOpt.Storage.PaxChunk.Schemes.DeltaAndEntropy ++ goal)
  -- Legacy RLE variants. Match the current decoder and run boundary checks first.
  for goal in #[`OpRle_NullAwareWindowSound.Goal,
                `OpRle_SortedDictRangeWindow.Goal,
                `OpRle_WindowFoldCountSumExact.Goal,
                `Rle8_ByteRunBounds.Goal,
                `Rle8_RegionCountSumExact.Goal,
                `Rle8_ReverseByteNullAlignment.Goal,
                `RleBp_NullAwareRunCount.Goal,
                `RleBp_RegionCountSumExact.Goal,
                `RleBp_RoundTrip.Goal,
                `RleDelta_NullMaskDoesNotBreakPrefixChain.Goal,
                `RleDelta_PrefixSumLength.Goal,
                `RleDelta_RunClosedFormSum.Goal,
                `RleDict_NullAwareRunMaskSound.Goal,
                `RleDict_PassTableFoldExact.Goal,
                `RleDict_RoundTrip.Goal,
                `RleIdx_MonotoneRangeBisect.Goal,
                `RleIdx_NullAwareRangeCountSum.Goal,
                `RleIdx_RestartIndexExact.Goal,
                `RleX_CascadedRoundTrip.Goal,
                `RleX_NonZeroRunLengthsInvariant.Goal,
                `RleX_NullMaskOnLeafRegions.Goal,
                `Rle_CompressedCountSumExact.Goal,
                `Rle_ExpandLengthExact.Goal,
                `Rle_NullMaskSplitsRunContribution.Goal] do
    pending := pending.insert (`TinylambOpt.Storage.PaxChunk.Schemes.RunLength ++ goal)
  -- Legacy text codecs. Establish representation and dictionary identity guards first.
  for goal in #[`DStream_GreedyCanonicalCodeEquality.Goal,
                `DStream_LengthByteCap.Goal,
                `DStream_NullAndExceptionMerge.Goal,
                `FrontCode_BlockDecodeLengthExact.Goal,
                `FrontCode_NullAwarePredicateMask.Goal,
                `FrontCode_SortedFlagEnablesBinarySearch.Goal,
                `Fsst_DecodeConcatHomomorphism.Goal,
                `Fsst_NullMaskExcludesEmptyString.Goal,
                `Fsst_SymbolLengthBound.Goal,
                `Template_FixedDigitWidthInjective.Goal,
                `Template_NullAndExceptionMerge.Goal,
                `Template_SkeletonEqualityFold.Goal,
                `VarcharDictX_FsstPoolLookupExact.Goal,
                `VarcharDict_OpDictLexRangeWindow.Goal] do
    pending := pending.insert (`TinylambOpt.Storage.PaxChunk.Schemes.Varchar ++ goal)
  let mut missing : NameMap Nat := {}
  for (mod, name) in goals do
    unless referenced.contains name do
      unless pending.contains name do
        throwError "{mod}: untracked .Goal without theorem-type reference: {name}"
      pending := pending.erase name
      missing := missing.insert mod (missing.getD mod 0 + 1)
  for name in pending do
    throwError "Remove stale .Goal exception: {name}"
  for (mod, n) in missing do
    logInfo m!"Unreferenced goals {mod}: {n}"
  logInfo m!"CheckProofs OK: theorems={theorems}, Prop definitions={propDefs}, audited {checkedTinylamb + checkedFlock} declarations (TinylambOpt={checkedTinylamb}, flock={checkedFlock}, native_decide=0, bv_decide={bvDecideDecls}/{maxBvDecideDecls})"
