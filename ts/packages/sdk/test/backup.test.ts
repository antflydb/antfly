import { describe, expect, it, vi } from "vitest";
import { AntflyClient, verifyRestoreProgress } from "../src/client.js";
import { AntflyHTTPError, AntflyResponseError } from "../src/errors.js";
import type { RestoreJob, RestoreRequest } from "../src/types.js";

const archive = {
  backup_id: "nightly",
  location: "gs://backups/nightly",
  connection: "writer",
  format: "native",
} as const;

const restoreSource = {
  backup_id: archive.backup_id,
  location: archive.location,
  connection: "reader",
};

const portableRequest = {
  ...restoreSource,
  table_manifest_sha256: "0123456789abcdef".repeat(4),
} satisfies RestoreRequest;

const nativeRequest = {
  ...restoreSource,
  destination_primary_key_policy_id: "a".repeat(32),
};

const restoreJob = {
  job_id: "opaque-id",
  backup_id: archive.backup_id,
  table_name: "default.public.recovered",
  scope: "table",
  attempt_id: 1,
  phase: "running",
  cancel_requested: false,
  durability_pending_table_count: 0,
  published_table_count: 0,
  completed_table_count: 0,
  created_at_ms: 1,
  updated_at_ms: 2,
  idempotency_key: "recover-nightly",
} satisfies RestoreJob;

const portableJob = {
  ...restoreJob,
  job_id: "9223372036854775807",
  table_manifest_sha256: portableRequest.table_manifest_sha256,
} satisfies RestoreJob;

const nativeJob = {
  ...restoreJob,
  destination_primary_key_policy_id: nativeRequest.destination_primary_key_policy_id,
  manifest_policy_generation: 2,
  manifest_repository_id: "a".repeat(64),
  native_manifest_sha256: "b".repeat(64),
  manifest_mldsa_key_sha256: "c".repeat(64),
  manifest_slhdsa_key_sha256: "d".repeat(64),
} satisfies RestoreJob;

function fixture(body: unknown, status: number, headers?: HeadersInit) {
  const send = vi.fn(async (_input: RequestInfo | URL) =>
    body === undefined
      ? new Response(null, { status, headers })
      : Response.json(body, { status, headers })
  );
  const client = new AntflyClient({ baseUrl: "https://example.test", fetch: send });
  function request() {
    expect(send).toHaveBeenCalledTimes(1);
    const req = send.mock.calls[0][0] as Request;
    expect(req.method).toBe("POST");
    return req;
  }
  return { client, request };
}

describe("backup and restore admission", () => {
  it.each([
    307, 308,
  ])("blocks redirect replay on backup and restore routes (%i)", async (status) => {
    const send = vi.fn(async (request: Request) => {
      expect(request.redirect).toBe("error");
      expect(request.credentials).toBe("omit");
      expect(request.headers.get("Authorization")).toBe("Bearer operator");
      return Response.json({ error: "redirect" }, { status, headers: { Location: "/redirected" } });
    });
    const client = new AntflyClient({
      baseUrl: "https://example.test",
      auth: { type: "token", token: "operator" },
      fetch: send as typeof fetch,
    });
    const restore = {
      backup_id: archive.backup_id,
      location: archive.location,
      connection: "reader",
    };
    const params = {
      path: { databaseName: "default", namespaceName: "public", tableName: "docs" },
    };
    for (const submit of [
      () => client.tables.backup("docs", archive),
      () => client.clusterBackup(archive),
      () => client.tables.restore("docs", restore),
      () => client.restoreJobs.startCluster(restore),
      () => client.restoreJobs.get("123"),
      () => client.restoreJobs.list(),
      () => client.restoreJobs.cancel("123"),
    ]) {
      await expect(submit()).rejects.toThrow(/failed/i);
    }
    await client.api.POST(
      "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/backup",
      { params, body: archive }
    );
    await client.api.POST(
      "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/restore",
      { params, body: restore }
    );
    await client.api.GET("/db/v1/backups", {
      params: { query: { location: archive.location, connection: "reader" } },
    });
    expect(send).toHaveBeenCalledTimes(10);
  });

  it.each(["get", "cancel"] as const)("checks job identity on %s", async (method) => {
    const { client } = fixture({ job_id: "other" }, 200);
    await expect(client.restoreJobs[method]("123")).rejects.toThrow("Restore job ID mismatch");
  });

  it("preserves optional signed manifest pins on restore job lookup", async () => {
    const pins = {
      manifest_policy_generation: 2,
      manifest_repository_id: "a".repeat(64),
      manifest_mldsa_key_sha256: "b".repeat(64),
      manifest_slhdsa_key_sha256: "c".repeat(64),
    };
    for (const signed of [false, true]) {
      const { client } = fixture({ job_id: "123", ...(signed ? pins : {}) }, 200);
      const job = await client.restoreJobs.get("123");
      expect(job.manifest_policy_generation).toBe(
        signed ? pins.manifest_policy_generation : undefined
      );
      expect(job.manifest_repository_id).toBe(signed ? pins.manifest_repository_id : undefined);
      expect(job.manifest_mldsa_key_sha256).toBe(
        signed ? pins.manifest_mldsa_key_sha256 : undefined
      );
      expect(job.manifest_slhdsa_key_sha256).toBe(
        signed ? pins.manifest_slhdsa_key_sha256 : undefined
      );
    }
  });

  it("keeps a retained generation available for reconciliation after a cluster backup", async () => {
    const outcome = {
      backup_id: "nightly",
      status: "ambiguous",
      tables: [
        {
          name: "docs",
          status: "ambiguous",
          code: "backup_outcome_ambiguous",
          retryable: false,
          backup_id: "nightly/docs",
          artifact_backup_id: "generation-2",
          error: "inspect the generation",
        },
      ],
    };
    const { client, request } = fixture(outcome, 200);
    const body = { ...archive, table_names: ["docs"] };
    await expect(client.clusterBackup(body)).resolves.toEqual(outcome);
    const req = request();
    expect(new URL(req.url).pathname).toBe("/db/v1/backup");
    expect(await req.json()).toEqual(body);
  });

  it.each(["table", "cluster"])("preserves a %s decoder refusal without replay", async (scope) => {
    const body = {
      code: "backup_decoder_unavailable",
      error: "backup decoder unavailable",
      message: "check voter health",
    };
    const { client, request } = fixture(body, 503);
    const call =
      scope === "table" ? client.tables.backup("docs", archive) : client.clusterBackup(archive);
    await expect(call).rejects.toBeInstanceOf(AntflyHTTPError);
    await expect(call).rejects.toMatchObject({ status: 503, body, retryAfterSeconds: undefined });
    expect(await request().json()).toEqual(archive);
  });

  it("preserves both table backup IDs after an ambiguous conflict", async () => {
    const body = {
      code: "backup_outcome_ambiguous",
      error: "ambiguous",
      message: "inspect generation",
      retryable: false,
      backup_id: "nightly",
      artifact_backup_id: "opaque",
    };
    const { client, request } = fixture(body, 409);
    await expect(client.tables.backup("docs", archive)).rejects.toMatchObject({
      status: 409,
      body,
    });
    request();
  });

  it("does not accept a success for a different cluster backup", async () => {
    const { client, request } = fixture(
      { backup_id: "other", status: "completed", tables: [] },
      200
    );
    await expect(client.clusterBackup(archive)).rejects.toBeInstanceOf(AntflyResponseError);
    request();
  });

  it.each([
    null,
    "0".repeat(32),
    "a".repeat(31),
    "G".repeat(32),
  ])("rejects an invalid destination policy %s before submitting a restore", async (policy) => {
    const send = vi.fn();
    const client = new AntflyClient({ baseUrl: "https://example.test", fetch: send });
    await expect(
      client.tables.restore("docs", {
        backup_id: archive.backup_id,
        location: archive.location,
        connection: "reader",
        destination_primary_key_policy_id: policy as string,
      })
    ).rejects.toThrow("Invalid destination primary key policy ID");
    expect(send).not.toHaveBeenCalled();
  });

  it.each([
    undefined,
    "b".repeat(32),
  ])("rejects an unconfirmed policy in the admitted restore job", async (policy) => {
    const { client, request } = fixture(
      { job_id: "42", destination_primary_key_policy_id: policy },
      202
    );
    await expect(
      client.tables.restore("docs", {
        backup_id: archive.backup_id,
        location: archive.location,
        connection: "reader",
        destination_primary_key_policy_id: "a".repeat(32),
      })
    ).rejects.toThrow("policy mismatch");
    request();
  });

  it("pins the independent table manifest to the submitted restore identity", async () => {
    const { client, request } = fixture(portableJob, 202);
    const body: RestoreRequest = { ...portableRequest };
    const pending = client.tables.restore("recovered", body, { idempotencyKey: "recover-nightly" });
    body.table_manifest_sha256 = "e".repeat(64);
    await expect(pending).resolves.toEqual(portableJob);
    const req = request();
    expect(req.headers.get("Idempotency-Key")).toBe("recover-nightly");
    expect(await req.json()).toEqual(portableRequest);
    const observed = fixture(portableJob, 200).client.restoreJobs.get(portableJob.job_id);
    await expect(observed).resolves.toEqual(portableJob);
  });

  it.each(["table", "cluster"])("rejects unexpected table pins on %s admission", async (scope) => {
    const { client, request } = fixture(portableJob, 202);
    const pending =
      scope === "table"
        ? client.tables.restore("docs", restoreSource)
        : client.restoreJobs.startCluster(restoreSource);
    await expect(pending).rejects.toThrow(/uncertain.*original idempotency key/);
    request();
  });

  it("preserves a portable admission without a display name and snapshots it before polling", async () => {
    const unnamed = { ...portableJob, table_name: undefined };
    const initial = await fixture(unnamed, 202).client.tables.restore("docs", portableRequest);
    const next = { ...unnamed, attempt_id: 2, updated_at_ms: 3, phase: "succeeded" };
    const pending = fixture(next, 200).client.restoreJobs.getProgress(initial);
    initial.table_manifest_sha256 = "e".repeat(64);
    await expect(pending).resolves.toEqual(next);
    const stripped = { ...next, table_manifest_sha256: undefined };
    await expect(fixture(stripped, 200).client.restoreJobs.getProgress(unnamed)).rejects.toThrow(
      /pins changed/
    );
  });

  it.each([
    ["job_id", "123"],
    ["created_at_ms", 12],
    ["created_at_ms", Number.MAX_SAFE_INTEGER + 1],
    ["phase", "watched"],
    ["scope", "cluster"],
    ["backup_id", "other"],
    ["table_name", "other"],
    ["idempotency_key", "different"],
    ["destination_primary_key_policy_id", "e".repeat(32)],
    ["manifest_policy_generation", 4],
    ["manifest_repository_id", "e".repeat(64)],
    ["manifest_mldsa_key_sha256", "e".repeat(64)],
    ["manifest_slhdsa_key_sha256", "e".repeat(64)],
    ["native_manifest_sha256", "e".repeat(64)],
    ["table_manifest_sha256", "e".repeat(64)],
  ] as const)("rejects changed %s on poll and replay", async (field, value) => {
    for (const source of [nativeJob, portableJob, restoreJob]) {
      const accepted = { ...source, job_id: "9223372036854775807" };
      const completed = {
        ...accepted,
        phase: "succeeded" as const,
        attempt_id: 3,
        updated_at_ms: 5,
      };
      verifyRestoreProgress(accepted, completed);
      const changed = { ...completed, [field]: value };
      expect(() => verifyRestoreProgress(accepted, changed)).toThrow(AntflyResponseError);
      await expect(fixture(changed, 200).client.restoreJobs.getProgress(accepted)).rejects.toThrow(
        AntflyResponseError
      );
    }
  });

  it.each([
    { native_manifest_sha256: portableRequest.table_manifest_sha256 },
    { job_id: "01" },
    { job_id: "0" },
    { job_id: "18446744073709551615" },
    { manifest_policy_generation: 1 },
    { scope: "cluster" },
    { table_manifest_sha256: "A".repeat(64) },
  ])("rejects malformed pins in detached observations", async (fields) => {
    const job = { ...portableJob, ...fields };
    for (const method of ["get", "cancel"] as const) {
      await expect(fixture(job, 200).client.restoreJobs[method](job.job_id)).rejects.toThrow(
        AntflyResponseError
      );
    }
    await expect(fixture({ jobs: [job] }, 200).client.restoreJobs.list()).rejects.toThrow(
      AntflyResponseError
    );
  });

  it.each([
    null,
    1,
    "",
    "a".repeat(63),
    "a".repeat(65),
    "A".repeat(64),
    "g".repeat(64),
  ])("rejects invalid table manifest pin %s before submission", async (pin) => {
    const send = vi.fn();
    const client = new AntflyClient({ baseUrl: "https://example.test", fetch: send });
    await expect(
      client.tables.restore("docs", { ...restoreSource, table_manifest_sha256: pin as string })
    ).rejects.toThrow(/table manifest/i);
    expect(send).not.toHaveBeenCalled();
  });

  it("rejects a table manifest pin paired with a native destination policy", async () => {
    const send = vi.fn();
    const client = new AntflyClient({ baseUrl: "https://example.test", fetch: send });
    await expect(
      client.tables.restore("docs", { ...nativeRequest, ...portableRequest })
    ).rejects.toThrow(/cannot be combined/);
    expect(send).not.toHaveBeenCalled();
  });

  it.each([
    ["table_manifest_sha256", undefined],
    ["table_manifest_sha256", null],
    ["table_manifest_sha256", "b".repeat(64)],
    ["backup_id", "different"],
    ["idempotency_key", "different"],
    ["scope", "cluster"],
    ["native_manifest_sha256", portableRequest.table_manifest_sha256],
    ["destination_primary_key_policy_id", "b".repeat(32)],
  ] as const)("rejects uncertain portable restore admission for %s", async (field, value) => {
    const { client, request } = fixture({ ...portableJob, [field]: value }, 202);
    await expect(
      client.tables.restore("recovered", portableRequest, { idempotencyKey: "recover-nightly" })
    ).rejects.toThrow(/uncertain.*original idempotency key/);
    request();
  });

  it("sends the destination key policy with the restore idempotency key", async () => {
    const body: RestoreRequest = { ...nativeRequest };
    const options = { idempotencyKey: "recover-nightly" };
    const { client, request } = fixture(nativeJob, 202);
    const pending = client.tables.restore("recovered", body, options);
    // Reusing the caller's options must not change the submitted admission identity.
    options.idempotencyKey = "different";
    body.backup_id = "different";
    await expect(pending).resolves.toEqual(nativeJob);
    const req = request();
    expect(req.headers.get("Idempotency-Key")).toBe("recover-nightly");
    expect(await req.json()).toEqual(nativeRequest);
  });

  it.each([
    ["scope", "cluster"],
    ["backup_id", "different"],
    ["table_name", ""],
    ["job_id", ""],
    ["job_id", 123],
    ["idempotency_key", undefined],
    ["idempotency_key", "different"],
    ["manifest_policy_generation", undefined],
    ["manifest_policy_generation", 0],
    ["manifest_policy_generation", true],
    ["manifest_policy_generation", "2"],
    ["manifest_policy_generation", 1.5],
    ["manifest_policy_generation", Number.MAX_SAFE_INTEGER + 1],
    ["manifest_repository_id", "0".repeat(64)],
    ["manifest_repository_id", "A".repeat(64)],
    ["manifest_repository_id", undefined],
    ["native_manifest_sha256", null],
    ["table_manifest_sha256", portableRequest.table_manifest_sha256],
    ["manifest_mldsa_key_sha256", undefined],
    ["manifest_slhdsa_key_sha256", undefined],
    ["manifest_slhdsa_key_sha256", "0".repeat(64)],
    ["manifest_mldsa_key_sha256", "a".repeat(63)],
    ...["native_manifest_sha256", "manifest_mldsa_key_sha256", "manifest_slhdsa_key_sha256"].map(
      (field) =>
        [field, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"] as const
    ),
  ] as const)("rejects uncertain native restore admission for %s", async (field, value) => {
    const { client, request } = fixture({ ...nativeJob, [field]: value }, 202);
    await expect(
      client.tables.restore("recovered", nativeRequest, { idempotencyKey: "recover-nightly" })
    ).rejects.toThrow(/uncertain.*original idempotency key/);
    request();
  });

  it.each([
    [nativeRequest, nativeJob],
    [portableRequest, portableJob],
  ] as const)("requires status 202 even when all restore pins match", async (body, job) => {
    const { client, request } = fixture(job, 200);
    await expect(
      client.tables.restore("recovered", body, { idempotencyKey: "recover-nightly" })
    ).rejects.toThrow(/uncertain.*original idempotency key/);
    request();
  });

  it("accepts a safe generation without a caller-supplied idempotency key", async () => {
    const job = {
      ...nativeJob,
      idempotency_key: undefined,
      manifest_policy_generation: Number.MAX_SAFE_INTEGER,
    };
    const { client, request } = fixture(job, 202);
    await expect(client.tables.restore("recovered", nativeRequest)).resolves.toEqual(job);
    expect(request().headers.has("Idempotency-Key")).toBe(false);
  });

  it("keeps historical jobs readable and generic restores unchanged", async () => {
    const job = {
      job_id: "123",
      destination_primary_key_policy_id: nativeRequest.destination_primary_key_policy_id,
      native_manifest_sha256: "a".repeat(64),
    };
    await expect(fixture(job, 200).client.restoreJobs.get(job.job_id)).resolves.toEqual(job);
    await expect(
      fixture(job, 202).client.tables.restore("recovered", {
        backup_id: archive.backup_id,
        location: archive.location,
        connection: "reader",
      })
    ).resolves.toEqual(job);
  });

  it.each([
    [nativeRequest, ""],
    [nativeRequest, "{"],
    [portableRequest, ""],
    [portableRequest, "{"],
  ] as const)("reports unusable pinned admission without a retry", async (source, body) => {
    const send = vi.fn(async () => new Response(body, { status: 202 }));
    const client = new AntflyClient({ baseUrl: "https://example.test", fetch: send });
    await expect(client.tables.restore("recovered", source)).rejects.toThrow(
      /uncertain.*original idempotency key/
    );
    expect(send).toHaveBeenCalledTimes(1);
  });
});
