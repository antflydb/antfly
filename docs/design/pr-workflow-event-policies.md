# PR workflow event policies

Antfly uses two repository Actions policies to permit trusted workflows to handle
`pull_request_target` events. Each policy selects one exact workflow path.

| Workflow | Allowed events | Responsibility |
| --- | --- | --- |
| `.github/workflows/pr-ci-controller.yml` | `pull_request_target`, `issue_comment`, `workflow_run` | Track PR changes, process approvals for a specific commit, and record CI completion. |
| `.github/workflows/docs-design-approval.yml` | `pull_request_target` | Inspect GitHub metadata and approve an eligible docs/design change at its inspected commit. |

Both handlers execute repository-controlled scripts. The controller dispatches PR
tests through a separate workflow. The docs reviewer uses a GitHub App credential
held in the main-only approval environment.

## Updating a policy

The reviewed API request bodies live under `.github/actions-policies/`. GitHub
stores the active policies in repository settings. Merging a JSON change does
not update those settings. After review, a repository administrator can list
the current policy IDs and update the matching policy. For example, to apply a
reviewed change to the controller policy from the repository root:

```sh
gh api repos/antflydb/antfly/actions/policies --jq '.policies[] | [.id, .name] | @tsv'
gh api --method PUT "repos/antflydb/antfly/actions/policies/${policy_id}" \
  --input .github/actions-policies/pr-ci-controller.json
```

Set `policy_id` to the ID listed for **PR CI Controller events**. Verify the
returned workflow path, event list, and active enforcement. A workflow rename
requires a matching policy path change.
