import { DetailPage, Fact, Facts, formatDate } from "@antfly/design-system/console";
import {
  SECRETS_READ_NOTICE,
  secretConfiguredIn,
  secretIsStoredHere,
  secretSettingsPath,
  secretSource,
} from "@/lib/secrets";
import { useSecretPage } from "./use-secret-page";

/** Secret: where one secret's value comes from. The value itself is never shown. */
export function SecretPage() {
  const page = useSecretPage("detail");
  if (page.state === "denied") return <DetailPage title="Secret" notice={SECRETS_READ_NOTICE} />;
  if (page.state === "standing") return page.stand;
  const { secret } = page;

  return (
    <DetailPage
      title={secret.key}
      // The key is the secret's name and its identifier, so it is copied from the title.
      titleCopy={{ label: "key" }}
      // Only a secret this server stores can be changed here.
      actions={
        secretIsStoredHere(secret)
          ? [{ label: "Settings", href: secretSettingsPath(secret.key) }]
          : []
      }
    >
      <Facts>
        <Fact label="Configured in" value={secretConfiguredIn(secret)} />
        <Fact label="Source" value={secretSource(secret)} />
        <Fact label="Environment variable" value={secret.env_var} copy />
        <Fact label="Updated" value={formatDate(secret.updated_at)} />
      </Facts>
    </DetailPage>
  );
}
