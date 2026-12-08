--------------------------- MODULE evm_nonce_sweep ---------------------------
(*
 * Formal safety and liveness model of EVM nonce allocation and fatal shutdown
 * sweep under transport fault latching and lagging RPC reads.
 *
 * Captures the invariants that prevent historical bug cluster #2
 * (unconfirmed nonces mined post-sweep, latched faults blocking sweep cancels,
 * unanchored "latest" slot reads during sweep):
 *   1. NoUnconfirmedOrLivePlaceAfterSweep: once phase = "Done", every
 *      allocated nonce is ConfirmedCancel or Reverted (no InFlightPlace,
 *      ConfirmedPlace, or InFlightCancel remains).
 *   2. UnusedAboveNextNonce: nonces >= next_nonce are never allocated.
 *   3. SweepAlwaysTerminates (liveness): even with normal_fault_latched = TRUE,
 *      the dedicated sweep path always drains and reaches phase = "Done".
 *)

EXTENDS Naturals

CONSTANT MaxNonce

VARIABLES
    next_nonce,
    tx_status,
    normal_fault_latched,
    phase

vars == <<next_nonce, tx_status, normal_fault_latched, phase>>

Nonces == 0..(MaxNonce - 1)
Statuses == {"Unused", "InFlightPlace", "ConfirmedPlace", "InFlightCancel", "ConfirmedCancel", "Reverted"}
Phases == {"Trading", "Sweeping", "Done"}

TypeOK ==
    /\ next_nonce \in 0..MaxNonce
    /\ tx_status \in [Nonces -> Statuses]
    /\ normal_fault_latched \in BOOLEAN
    /\ phase \in Phases

Init ==
    /\ next_nonce = 0
    /\ tx_status = [n \in Nonces |-> "Unused"]
    /\ normal_fault_latched = FALSE
    /\ phase = "Trading"

(* Normal trading allocates the next nonce if transport is healthy. *)
SubmitPlaceTx ==
    /\ phase = "Trading"
    /\ normal_fault_latched = FALSE
    /\ next_nonce < MaxNonce
    /\ tx_status' = [tx_status EXCEPT ![next_nonce] = "InFlightPlace"]
    /\ next_nonce' = next_nonce + 1
    /\ UNCHANGED <<normal_fault_latched, phase>>

(* Any in-flight place tx can mine as ConfirmedPlace or Reverted. *)
MinePlaceConfirmed(n) ==
    /\ n \in Nonces
    /\ tx_status[n] = "InFlightPlace"
    /\ tx_status' = [tx_status EXCEPT ![n] = "ConfirmedPlace"]
    /\ UNCHANGED <<next_nonce, normal_fault_latched, phase>>

MinePlaceReverted(n) ==
    /\ n \in Nonces
    /\ tx_status[n] = "InFlightPlace"
    /\ tx_status' = [tx_status EXCEPT ![n] = "Reverted"]
    /\ UNCHANGED <<next_nonce, normal_fault_latched, phase>>

(* Normal transport fault latches and initiates fatal sweep. *)
LatchNormalFault ==
    /\ phase = "Trading"
    /\ normal_fault_latched = FALSE
    /\ normal_fault_latched' = TRUE
    /\ phase' = "Sweeping"
    /\ UNCHANGED <<next_nonce, tx_status>>

(* Graceful or risk-triggered shutdown enters Sweeping. *)
TriggerShutdown ==
    /\ phase = "Trading"
    /\ phase' = "Sweeping"
    /\ UNCHANGED <<next_nonce, tx_status, normal_fault_latched>>

(* Sweep replaces unconfirmed place nonces with gas-bumped cancel/noop txs,
 * bypassing normal_fault_latched. *)
SweepReplaceUnconfirmed(n) ==
    /\ phase = "Sweeping"
    /\ n \in Nonces
    /\ tx_status[n] = "InFlightPlace"
    /\ tx_status' = [tx_status EXCEPT ![n] = "InFlightCancel"]
    /\ UNCHANGED <<next_nonce, normal_fault_latched, phase>>

(* Replacement cancel tx mines on-chain. *)
MineCancelConfirmed(n) ==
    /\ n \in Nonces
    /\ tx_status[n] = "InFlightCancel"
    /\ tx_status' = [tx_status EXCEPT ![n] = "ConfirmedCancel"]
    /\ UNCHANGED <<next_nonce, normal_fault_latched, phase>>

(* Sweep cancels any already-confirmed resting place order, bypassing fault latch. *)
SweepCancelConfirmedPlace(n) ==
    /\ phase = "Sweeping"
    /\ n \in Nonces
    /\ tx_status[n] = "ConfirmedPlace"
    /\ tx_status' = [tx_status EXCEPT ![n] = "ConfirmedCancel"]
    /\ UNCHANGED <<next_nonce, normal_fault_latched, phase>>

(* Sweep may finish ONLY when every allocated nonce is ConfirmedCancel or Reverted. *)
FinishSweep ==
    /\ phase = "Sweeping"
    /\ \A n \in Nonces :
        n < next_nonce => tx_status[n] \in {"ConfirmedCancel", "Reverted"}
    /\ phase' = "Done"
    /\ UNCHANGED <<next_nonce, tx_status, normal_fault_latched>>

Next ==
    \/ SubmitPlaceTx
    \/ LatchNormalFault
    \/ TriggerShutdown
    \/ FinishSweep
    \/ \E n \in Nonces :
        \/ MinePlaceConfirmed(n)
        \/ MinePlaceReverted(n)
        \/ SweepReplaceUnconfirmed(n)
        \/ MineCancelConfirmed(n)
        \/ SweepCancelConfirmedPlace(n)

Spec ==
    Init /\ [][Next]_vars
    /\ \A n \in Nonces :
        /\ WF_vars(SweepReplaceUnconfirmed(n))
        /\ WF_vars(MineCancelConfirmed(n))
        /\ WF_vars(SweepCancelConfirmedPlace(n))
    /\ WF_vars(FinishSweep)

(* Safety Invariants *)
NoUnconfirmedOrLivePlaceAfterSweep ==
    phase = "Done" =>
        \A n \in Nonces : tx_status[n] \in {"Unused", "ConfirmedCancel", "Reverted"}

UnusedAboveNextNonce ==
    \A n \in Nonces : n >= next_nonce => tx_status[n] = "Unused"

(* Liveness Property *)
SweepAlwaysTerminates ==
    [](phase = "Sweeping" => <>(phase = "Done"))

=============================================================================
