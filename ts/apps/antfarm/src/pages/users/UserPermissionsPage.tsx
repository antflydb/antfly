import { ListPage, RecordsTable } from "@antfly/design-system/console";
import { addPermissionPath, type Permission, type User, userPath } from "@/lib/users";
import { usePermissionsTable } from "./permissions";
import { useUserPage } from "./use-user-page";

const EMPTY = "No permissions yet. A permission lets the user read or change a resource.";

function UserPermissions({
  user,
  permissions,
  own,
}: {
  user: User;
  permissions: Permission[];
  own: boolean;
}) {
  const { table, dialog } = usePermissionsTable(user.username, permissions, own);
  return (
    <>
      <ListPage
        title="Permissions"
        description={`Everything ${user.username} may do, one resource to a row.`}
        parents={[{ label: user.username, href: userPath(user.username) }]}
        create={{ label: "Add permission", href: addPermissionPath(user.username) }}
        empty={EMPTY}
      >
        {table}
      </ListPage>
      {dialog}
    </>
  );
}

/** Permissions: every permission of one user, for a user with more than its page shows. */
export function UserPermissionsPage() {
  const page = useUserPage("list");
  if (page.state === "notice") {
    return (
      <ListPage
        title="Permissions"
        parents={[{ label: page.username, href: userPath(page.username) }]}
        notice={page.notice}
        empty={EMPTY}
      >
        <RecordsTable label="Permissions" rows={[]} rowKey={() => ""} columns={[]} />
      </ListPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <UserPermissions user={page.user} permissions={page.permissions} own={page.own} />;
}
