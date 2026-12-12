import { Skeleton } from "@antfly/design-system";
import {
  type Column,
  LinkTable,
  ListFilter,
  ListPage,
  PageInRange,
  readTextFilter,
  type Sorters,
  sortList,
  wholeListPage,
} from "@antfly/design-system/console";
import { useSearchParams } from "react-router-dom";
import { usePermissionsOfUsers, useUsers } from "@/hooks/use-users";
import {
  CREATE_USER_PATH,
  type Permission,
  permissionSummary,
  USERS_PATH,
  type User,
  userErrorMessage,
  userPath,
} from "@/lib/users";
import { useOwnUsername, usersNotice, useUsersAccess } from "./use-user-page";

/** The list is paged, and can be filtered, only when it is longer than this. */
const PAGE_SIZE = 20;

const sorters: Sorters<User> = { name: (user) => user.username };

/** Users: the accounts that can sign in to this instance, as a list. */
export function UsersPage() {
  const access = useUsersAccess();
  const ownUsername = useOwnUsername();
  const [searchParams] = useSearchParams();
  const users = useUsers({ enabled: access.allowed });

  // The text typed into the filter is kept in the address, beside the order and the page.
  const filter = readTextFilter(searchParams);
  const matching = users.users.filter((user) => filter.matches(user.username));

  const sorted = sortList(matching, sorters, searchParams, USERS_PATH, filter.params);
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const rows = sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);

  // The list holds usernames alone, so the permissions of the rows shown are asked for.
  const permissions = usePermissionsOfUsers(rows.map((user) => user.username));
  const columns: Column<User>[] = [
    {
      header: "Permissions",
      cell: (user) => <PermissionsCell permissions={permissions.get(user.username)} />,
    },
  ];

  return (
    <>
      <PageInRange outOfRange={outOfRange} href={sorted.hrefForPage(page)} />
      <ListPage
        title="Users"
        description="The accounts that sign in to this instance, and what each may do."
        create={{ label: "Create user", href: CREATE_USER_PATH }}
        notice={usersNotice(access, users)}
        empty="No users yet. A user signs in to this instance with a username and a password."
        loading={users.isLoading}
        error={
          users.isError
            ? {
                message: userErrorMessage("load", users.error),
                onRetry: users.refetch,
                retrying: users.isFetching,
              }
            : null
        }
        filters={
          users.users.length > PAGE_SIZE || filter.active ? (
            <ListFilter
              label="Username"
              value={filter.text}
              hrefFor={(text) => sorted.hrefForFilters(filter.with(text))}
            />
          ) : undefined
        }
        filtered={filter.active}
        pagination={
          pageCount > 1 ? { page, pageCount, hrefForPage: sorted.hrefForPage } : undefined
        }
      >
        <LinkTable
          label="Users"
          nameHeader="Username"
          rows={rows}
          rowKey={(user) => user.username}
          href={(user) => userPath(user.username)}
          name={(user) => user.username}
          nameDetail={(user) => (user.username === ownUsername ? "You" : null)}
          columns={columns}
          sort={sorted.sort}
        />
      </ListPage>
    </>
  );
}

function PermissionsCell({ permissions }: { permissions: Permission[] | undefined }) {
  if (!permissions) return <Skeleton className="h-4 w-24" />;
  return permissionSummary(permissions);
}
