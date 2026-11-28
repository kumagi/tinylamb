import TinylambOpt.ResearchProofs.SharedPairs.Pair_3a5e101406
import TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_EvictionWriteback_BoundedTicketTagAlias
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3a5e101406.V1 (add_mod_eq_self_iff nat_eq_of_mod_eq_of_lt)
open TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback



theorem sound : BoundedTicketTagAlias.Goal := by
  intro modulus a b hm hinc hrev htag
  simp only [tag, Prod.mk.injEq] at htag
  exact ⟨nat_eq_of_mod_eq_of_lt hm hinc htag.1, nat_eq_of_mod_eq_of_lt hm hrev htag.2⟩
end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_EvictionWriteback_BoundedTicketTagAlias
