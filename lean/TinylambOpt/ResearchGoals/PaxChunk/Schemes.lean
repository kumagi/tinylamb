import TinylambOpt.ResearchGoals.PaxChunk.Schemes.FixedWidthAndBitmap
import TinylambOpt.ResearchGoals.PaxChunk.Schemes.RunLength
import TinylambOpt.ResearchGoals.PaxChunk.Schemes.DictionaryAndSparse
import TinylambOpt.ResearchGoals.PaxChunk.Schemes.DeltaAndEntropy
import TinylambOpt.ResearchGoals.PaxChunk.Schemes.PatchedAndModels
import TinylambOpt.ResearchGoals.PaxChunk.Schemes.FloatingPoint
import TinylambOpt.ResearchGoals.PaxChunk.Schemes.Varchar

/-!
# PaxChunk Per-Scheme Specification Goals (All 68 Schemes: `0..67`)

Umbrella module importing the 7 family-grouped specification files (`*.Goal : Prop`,
zero `sorry`) covering every single entry of `PaxChunk::Scheme` (`0 = kPlain` through
`67 = kDeltaFastPfor`):

- `FixedWidthAndBitmap`: 12 schemes (`0, 1, 3, 6, 8, 13, 34, 40, 46, 48, 50, 53`)
- `RunLength`: 8 schemes (`2, 23, 25, 30, 36, 41, 42, 49`)
- `DictionaryAndSparse`: 10 schemes (`4, 22, 24, 26, 28, 51, 56, 59, 61, 63`)
- `DeltaAndEntropy`: 13 schemes (`5, 9, 10, 11, 12, 17, 19, 29, 35, 38, 39, 54, 55`)
- `PatchedAndModels`: 9 schemes (`16, 27, 37, 47, 52, 58, 62, 66, 67`)
- `FloatingPoint`: 12 schemes (`7, 14, 18, 20, 31, 32, 33, 43, 44, 45, 57, 60`)
- `Varchar`: 4 dedicated varchar schemes (`15, 21, 64, 65`) + multi-type varchar arms
-/
