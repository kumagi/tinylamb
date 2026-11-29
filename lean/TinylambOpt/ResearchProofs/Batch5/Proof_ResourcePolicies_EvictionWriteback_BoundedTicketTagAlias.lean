import Std
import TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0e1de931fe

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.EvictionWriteback.Goal_BoundedTicketTagAlias
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0e1de931fe.V1 (mod_eq_of_diff_lt)

open TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback


/-!
Compact (incarnation, revision) ticket tags are injective inside a bounded
window of both counters. Equal residues plus a strictly-sub-modulus distance
force the counters themselves to agree, so a recycled slot cannot alias a
still-live flush ticket inside the window. This justifies tag-only dispatch
without consulting the full ticket image.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

open TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback


theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback.BoundedTicketTagAlias.Goal := by
  intro m a b hm hdi hdr ht
  have hinci : a.incarnation % m = b.incarnation % m := by
    have h := congrArg Prod.fst ht
    simpa [tag] using h
  have hinc : a.incarnation = b.incarnation := by
    by_cases hle : a.incarnation ≤ b.incarnation
    · have hd : b.incarnation - a.incarnation < m := by
        simpa [Nat.max_eq_right hle, Nat.min_eq_left hle] using hdi
      exact (mod_eq_of_diff_lt hm hle hd hinci.symm).symm
    · have hle' : b.incarnation ≤ a.incarnation := by omega
      have hd : a.incarnation - b.incarnation < m := by
        simpa [Nat.max_eq_left hle', Nat.min_eq_right hle'] using hdi
      exact mod_eq_of_diff_lt hm hle' hd hinci
  have hrevmod : a.revision % m = b.revision % m := by
    have h := congrArg Prod.snd ht
    simpa [tag] using h
  have hrev : a.revision = b.revision := by
    by_cases hle : a.revision ≤ b.revision
    · have hd : b.revision - a.revision < m := by
        simpa [Nat.max_eq_right hle, Nat.min_eq_left hle] using hdr
      exact (mod_eq_of_diff_lt hm hle hd hrevmod.symm).symm
    · have hle' : b.revision ≤ a.revision := by omega
      have hd : a.revision - b.revision < m := by
        simpa [Nat.max_eq_left hle', Nat.min_eq_right hle'] using hdr
      exact mod_eq_of_diff_lt hm hle' hd hrevmod
  exact ⟨hinc, hrev⟩
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.EvictionWriteback.Goal_BoundedTicketTagAlias
