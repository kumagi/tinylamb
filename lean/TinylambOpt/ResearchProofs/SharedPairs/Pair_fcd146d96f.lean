import TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0c2a98c96e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_2ff601da91
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_fcd146d96f
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32.V1 (dictEq sum_map_le)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0c2a98c96e.V1 (mem_removeAll_iff nodup_eraseDups nodup_eraseDups_filter nodup_filter sum_map_partition)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2ff601da91.V1 (sum_eq_of_perm)
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
def wpay (s : Symbol) : Nat := ubytes s.length + s.length

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_fcd146d96f
