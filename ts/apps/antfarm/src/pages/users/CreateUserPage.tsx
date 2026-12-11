import { Input, Label, toast } from "@antfly/design-system";
import { CreatePage, HiddenValueField, Step } from "@antfly/design-system/console";
import { useId, useState } from "react";
import { useNavigate } from "react-router-dom";
import { useCreateUser } from "@/hooks/use-users";
import {
  isUsersOff,
  USERNAME_RULE,
  USERS_OFF_NOTICE,
  USERS_PATH,
  userErrorMessage,
  usernameError,
  userPath,
} from "@/lib/users";
import { useUsersAccess } from "./use-user-page";

const DESCRIPTION =
  "A user signs in to this instance with a username and a password. A new user has no permissions until you add them on the user's page.";

/** Create user: a new account that can sign in to this instance. */
export function CreateUserPage() {
  const access = useUsersAccess();
  const navigate = useNavigate();
  const createUser = useCreateUser();
  const usernameId = useId();
  const usernameHelpId = useId();

  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [showErrors, setShowErrors] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [off, setOff] = useState(false);

  if (access.notice || off) {
    return (
      <CreatePage
        title="Create user"
        cancelHref={USERS_PATH}
        notice={access.notice ?? USERS_OFF_NOTICE}
        submit={{ label: "Create user" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }

  const name = username.trim();
  const nameError = usernameError(username);
  const needs = nameError ?? (password ? null : "Enter a password.");

  const submit = async () => {
    setError(null);
    try {
      await createUser.mutateAsync({ username: name, password });
      toast.success("User created");
      navigate(userPath(name));
    } catch (cause) {
      if (isUsersOff(cause)) setOff(true);
      else setError(userErrorMessage("create", cause));
    }
  };

  return (
    <CreatePage
      title="Create user"
      description={DESCRIPTION}
      cancelHref={USERS_PATH}
      submit={{ label: "Create user", pending: createUser.isPending, needs }}
      onSubmit={() => void submit()}
      onIncomplete={() => setShowErrors(true)}
      error={error}
    >
      <Step title="Sign-in" description="What the user types to sign in.">
        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={usernameId}>Username</Label>
          <Input
            id={usernameId}
            name="username"
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            value={username}
            onChange={(event) => setUsername(event.target.value)}
            onBlur={() => setShowErrors(true)}
            aria-invalid={showErrors && nameError ? true : undefined}
            aria-describedby={usernameHelpId}
          />
          <p
            id={usernameHelpId}
            className={
              showErrors && nameError ? "text-sm text-destructive" : "text-sm text-muted-foreground"
            }
          >
            {showErrors && nameError ? nameError : USERNAME_RULE}
          </p>
        </div>
        <HiddenValueField
          className="max-w-md"
          label="Password"
          showLabel="Show password"
          autoComplete="new-password"
          name="password"
          value={password}
          onChange={setPassword}
          error={showErrors && !nameError && !password ? "Enter a password." : null}
        />
      </Step>
    </CreatePage>
  );
}
