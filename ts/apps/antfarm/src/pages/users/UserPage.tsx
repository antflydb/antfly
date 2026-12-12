import { DetailPage, Related } from "@antfly/design-system/console";
import {
  addPermissionPath,
  type Permission,
  type User,
  userPermissionsPath,
  userSettingsPath,
} from "@/lib/users";
import { usePermissionsTable } from "./permissions";
import { useUserPage } from "./use-user-page";

function UserDetail({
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
      <DetailPage
        title={user.username}
        // The username is the user's name and its identifier, so it is copied from the title.
        titleCopy={{ label: "username" }}
        identity={own ? [{ label: "Account", value: "You" }] : undefined}
        actions={[{ label: "Settings", href: userSettingsPath(user.username) }]}
      >
        <Related
          title="Permissions"
          description="What this user may do, one resource to a row."
          add={{ label: "Add permission", href: addPermissionPath(user.username) }}
          all={{ label: "All permissions", href: userPermissionsPath(user.username) }}
          empty="This user has no permissions yet. A permission lets the user read or change a resource."
        >
          {table}
        </Related>
      </DetailPage>
      {dialog}
    </>
  );
}

/** User: one account, and what it may do. */
export function UserPage() {
  const page = useUserPage("detail");
  if (page.state === "notice") return <DetailPage title="User" notice={page.notice} />;
  if (page.state === "standing") return page.stand;
  return <UserDetail user={page.user} permissions={page.permissions} own={page.own} />;
}
