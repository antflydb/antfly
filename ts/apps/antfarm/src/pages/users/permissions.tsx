import { toast } from "@antfly/design-system";
import { type Column, ConfirmDialog, RecordsTable } from "@antfly/design-system/console";
import { useState } from "react";
import { useRemoveUserPermission } from "@/hooks/use-users";
import {
  isAdministratorPermission,
  type Permission,
  permissionKey,
  permissionName,
  permissionResource,
  permissionResourceInSentence,
  permissionResourceType,
  permissionType,
  userErrorMessage,
} from "@/lib/users";

const columns: Column<Permission>[] = [
  { header: "Resource", cell: permissionResource },
  { header: "Resource type", cell: permissionResourceType },
  { header: "Permission", cell: permissionType },
];

/** True for two permissions on the same resource, which the API removes together. */
function sameResource(a: Permission, b: Permission): boolean {
  return (
    a.resource_type === b.resource_type &&
    (a.resource ?? null) === (b.resource ?? null) &&
    JSON.stringify(a.table_target ?? null) === JSON.stringify(b.table_target ?? null)
  );
}

function listOf(words: string[]): string {
  if (words.length <= 1) return words.join("");
  return `${words.slice(0, -1).join(", ")} and ${words[words.length - 1]}`;
}

/**
 * What removing a permission takes away, stated before it is removed. The API
 * removes every permission a user has on one resource together.
 */
export function removalConsequence(
  username: string,
  permission: Permission,
  all: Permission[],
  own: boolean
): string {
  const removed = all.filter((other) => sameResource(other, permission));
  const going = removed.length > 0 ? removed : [permission];
  const resource = permissionResourceInSentence(permission);
  const who = own ? "You lose" : `${username} loses`;
  const sentences =
    going.length > 1
      ? [
          `${who} ${listOf(going.map(permissionType))} on ${resource}. Permissions on one resource are removed together.`,
        ]
      : [`${who} ${permissionType(permission)} on ${resource}.`];
  if (own && going.some(isAdministratorPermission)) {
    sentences.push("You will no longer be able to manage this instance.");
  }
  return sentences.join(" ");
}

/**
 * The permissions of one user as a table, each row with "Remove permission",
 * and the confirmation that removing opens. The table is the first element
 * returned, for the section that holds it, and the dialog the second.
 */
export function usePermissionsTable(
  username: string,
  permissions: Permission[],
  own: boolean
): { table: React.JSX.Element; dialog: React.JSX.Element } {
  const removePermission = useRemoveUserPermission(username);
  const [removing, setRemoving] = useState<Permission | null>(null);

  const remove = async () => {
    if (!removing) return;
    try {
      await removePermission.mutateAsync(removing);
      setRemoving(null);
      toast.success("Permission removed");
    } catch (cause) {
      toast.error(userErrorMessage("remove-permission", cause));
    }
  };

  return {
    table: (
      <RecordsTable
        label="Permissions"
        rows={permissions}
        rowKey={permissionKey}
        columns={columns}
        rowAction={(permission) => ({
          label: "Remove permission",
          rowName: permissionName(permission),
          onSelect: () => setRemoving(permission),
        })}
      />
    ),
    dialog: (
      <ConfirmDialog
        open={removing !== null}
        onOpenChange={(open) => {
          if (!open) setRemoving(null);
        }}
        title={removing ? `Remove ${permissionName(removing)} from ${username}?` : ""}
        consequence={removing ? removalConsequence(username, removing, permissions, own) : ""}
        confirmLabel="Remove permission"
        onConfirm={remove}
        pending={removePermission.isPending}
      />
    ),
  };
}
