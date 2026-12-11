import {
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  toast,
} from "@antfly/design-system";
import { CreatePage, Step } from "@antfly/design-system/console";
import { useId, useState } from "react";
import { useNavigate } from "react-router-dom";
import { useAddUserPermission } from "@/hooks/use-users";
import {
  PERMISSION_TYPES,
  type PermissionType,
  RESOURCE_TYPES,
  type ResourceType,
  userErrorMessage,
  userPath,
} from "@/lib/users";
import { useUserPage } from "./use-user-page";

const RESOURCE_HELP =
  "The name of a table, a graph or a user. Enter * for every resource of the chosen type.";

function AddPermission({ username }: { username: string }) {
  const navigate = useNavigate();
  const addPermission = useAddUserPermission(username);
  const resourceId = useId();
  const resourceHelpId = useId();
  const resourceTypeId = useId();
  const permissionId = useId();

  const [resource, setResource] = useState("");
  const [resourceType, setResourceType] = useState<ResourceType>("table");
  const [type, setType] = useState<PermissionType>("read");
  const [showErrors, setShowErrors] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const name = resource.trim();
  const needs = name ? null : "Enter a resource.";

  const submit = async () => {
    setError(null);
    try {
      await addPermission.mutateAsync({ resource: name, resource_type: resourceType, type });
      toast.success("Permission added");
      navigate(userPath(username));
    } catch (cause) {
      setError(userErrorMessage("add-permission", cause));
    }
  };

  return (
    <CreatePage
      title="Add permission"
      description={`Let ${username} read or change a resource of this instance.`}
      parents={[{ label: username, href: userPath(username) }]}
      cancelHref={userPath(username)}
      submit={{ label: "Add permission", pending: addPermission.isPending, needs }}
      onSubmit={() => void submit()}
      onIncomplete={() => setShowErrors(true)}
      error={error}
    >
      <Step title="Permission" description="The resource, and what the user may do with it.">
        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={resourceId}>Resource</Label>
          <Input
            id={resourceId}
            className="font-mono"
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            value={resource}
            onChange={(event) => setResource(event.target.value)}
            onBlur={() => setShowErrors(true)}
            aria-invalid={showErrors && needs ? true : undefined}
            aria-describedby={resourceHelpId}
          />
          <p
            id={resourceHelpId}
            className={
              showErrors && needs ? "text-sm text-destructive" : "text-sm text-muted-foreground"
            }
          >
            {showErrors && needs ? needs : RESOURCE_HELP}
          </p>
        </div>
        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={resourceTypeId}>Resource type</Label>
          <Select
            value={resourceType}
            onValueChange={(value) => setResourceType(value as ResourceType)}
          >
            <SelectTrigger id={resourceTypeId} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {RESOURCE_TYPES.map((entry) => (
                <SelectItem key={entry.value} value={entry.value}>
                  {entry.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={permissionId}>Permission</Label>
          <Select value={type} onValueChange={(value) => setType(value as PermissionType)}>
            <SelectTrigger id={permissionId} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {PERMISSION_TYPES.map((entry) => (
                <SelectItem key={entry.value} value={entry.value}>
                  {entry.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      </Step>
    </CreatePage>
  );
}

/** Add permission: one more thing a user may do. */
export function AddPermissionPage() {
  const page = useUserPage("create");
  if (page.state === "notice") {
    return (
      <CreatePage
        title="Add permission"
        parents={[{ label: page.username, href: userPath(page.username) }]}
        cancelHref={userPath(page.username)}
        notice={page.notice}
        submit={{ label: "Add permission" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <AddPermission username={page.user.username} />;
}
