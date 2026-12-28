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

The [shared HTTP request adapter](../common/http/httpx_request.zig) uses the same delivery observer for buffered and streaming requests on both HTTPX executors. Worker admission, DNS and connection setup precede the send notification. The observer marks possible delivery immediately before HTTP/1 request bytes or HTTP/2 headers can be sent. A response copy failure cannot reset that evidence.

The [QuePaxa catalog adapter](../metadata/quepaxa_catalog_http.zig) tracks proposal admission separately from HTTP delivery. A request can reach the owner and still fail during worker admission, ownership validation, or command encoding. The owner joins the proposal task before checking whether it entered consensus. A stale snapshot before submission can then carry a retryable rejection. After submission the same error leaves the outcome unknown unless the owner has proof that another command won the slot.

A rejection describes one attempt. It cannot resolve an earlier ambiguous attempt under the same identity. The batch coordinator also checks predicates, cancellation, and its attempt limit. A lost reply after possible dispatch leaves the result unknown. Reconcile an identified write with its original identity. Starting a new anonymous write can duplicate the effect. Local application with a pending standby acknowledgement requires waiting for the original position. A generic HTTP 503 supplies no evidence of rejection.

A managed SQL write has an operation ticket. If a gateway loses its reply,
use the same ticket to observe the durable result. A transient failure of a
receipt lookup can be retried as a read. A session compare may be repeated
only when its precondition failed or the session owner proves it never
submitted the command. An unknown session outcome stays unknown.

## Admitting reads

Check deployment policy before asking a group for a read barrier. A standby can serve a stale read when its replay gate allows it. Lease and read-index requests require the primary. A caller may explicitly allow stale fallback on a lease refusal from a group, except for relational scans. Timeouts and read-index failures never authorize fallback.

Search, lookup and scan check cancellation before forwarding. Each hop uses the remaining time on the caller’s clock. An expired deadline fails locally. A positive fraction of a millisecond rounds up because a zero HTTP timeout can disable the limit.

Run `zig build antfly-api-retained-quota-test antfly-api-table-read-test -Dstrip=true` from `zig/` to exercise the outcome, deadline and routing contracts.

## Qualifying recovery

The [common workload](../../../../e2e/antfly/replication_recovery_workload.py) withholds one response, confirms durability through the fixture, and checks table identity, updates, and deletion before failure. The [distributed fixture](../../../../e2e/antfly/test_replication_recovery.py) loses a quorum and reopens cold majorities. The [standby fixture](../../../../e2e/antfly/test_standby.py) waits for the applied position, isolates a later local write, and promotes with an explicit fence. Both verify the recovered prefix, scan pages, and index results. Set `ANTFLY_E2E_QUEPAXA=1` to include the QuePaxa parameter.

### Reproducing ambiguous catalog writes

From `zig/e2e/antfly/`, use the same server binary for both engines. Set `ANTFLY_BIN` to its absolute path and run the following in the E2E Python environment.

```sh
ANTFLY_E2E_QUEPAXA=1 ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE=1 \
  python -m pytest -v --tb=short \
  test_sql_population.py::test_population_and_lock_ownership_survive_cold_majorities \
  test_online_merge_recovery.py::test_cdc_destination_grant_survives_handoff_and_revocation
```

For a timeout at `PREPARE TRANSACTION 'process_lock_custody'`, check the coordinator's durable transaction state and lock ownership before retrying. For a CDC setup failure, distinguish spool provisioning from target table creation. If creation returned an unknown outcome, preserve the original response and subsequent catalog observations. A single missing table observation cannot prove the write was rejected.
