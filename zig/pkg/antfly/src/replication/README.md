# Replication boundaries

Raft and QuePaxa order commands within a group. Hot standby tracks a deployment's replay position and promotion fence. A group term or work generation cannot authorize deployment promotion.

| Boundary | Shared responsibility | Proof supplied by the caller |
| --- | --- | --- |
| [Write outcomes](write_outcome.zig) | Decide whether a stateless batch can be resubmitted | Fresh pre-dispatch refusal, coordinator rejection, or durable abort |
| [Read admission](read_admission.zig) | Apply deployment read policy, preserve the tightest deadline, and admit group reads | Standby replay progress and the selected group's read safety barrier |
| [Peer HTTP](transport/httpx_runtime.zig) | Own listener tasks, connection limits, timeouts, request counters, and shutdown | Wire adapters choose route sets, forwarded headers, and frame size |
| [Application](application.zig) and [retention](snapshot_retention.zig) | Apply ordered commands and retain immutable checkpoints | The engine validates its own recovery position |

## Retrying writes

The HTTP clients for metadata, transaction participants, forwarded batches and backups classify each transport failure with `write_outcome.transportFailure`. An executor can prove it sent no bytes. An executor without delivery tracking can establish non-delivery only on connection refusal. Once transmission may have started, even a connection refusal leaves the attempt unknown.

A rejection describes one attempt. It cannot resolve an earlier ambiguous attempt under the same identity. The batch coordinator also checks predicates, cancellation, and its attempt limit. A lost reply after possible dispatch leaves the result unknown. Reconcile an identified write with its original identity. Starting a new anonymous write can duplicate the effect. Local application with a pending standby acknowledgement requires waiting for the original position. A generic HTTP 503 supplies no evidence of rejection.

## Qualifying recovery

The [common workload](../../../../e2e/antfly/replication_recovery_workload.py) withholds one response, confirms durability through the fixture, and checks table identity, updates, and deletion before failure. The [distributed fixture](../../../../e2e/antfly/test_replication_recovery.py) loses a quorum and reopens cold majorities. The [standby fixture](../../../../e2e/antfly/test_standby.py) waits for the applied position, isolates a later local write, and promotes with an explicit fence. Both verify the recovered prefix, scan pages, and index results. Set `ANTFLY_E2E_QUEPAXA=1` to include the QuePaxa parameter.
