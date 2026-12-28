// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { type ChildProcess, spawn } from "node:child_process";
import { closeSync, constants, openSync } from "node:fs";
import { cp, mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

/** Each schema generation owns a fresh real server; no unrelated table-retirement work. */
export async function createRemoteServer(binary: string, baseline?: string) {
  const directory = await mkdtemp(join(tmpdir(), "antfly-auth-remote-"));
  const data = join(directory, "data");
  let child: ChildProcess | undefined;
  let url = "";
  async function stop() {
    const active = child;
    if (!active?.pid || active.exitCode !== null || active.signalCode !== null) return;
    const exited = new Promise<void>((resolve) => active.once("exit", () => resolve()));
    active.kill("SIGTERM");
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      exited,
      new Promise<void>((resolve) => {
        timer = setTimeout(resolve, 5000);
      }),
    ]);
    clearTimeout(timer);
    if (active.exitCode === null && active.signalCode === null) {
      active.kill("SIGKILL");
      await exited;
      return false;
    }
    return active.exitCode === 0;
  }
  async function start() {
    await stop();
    const listener = createServer();
    await new Promise<void>((resolve, reject) => {
      listener.once("error", reject);
      listener.listen(0, "127.0.0.1", resolve);
    });
    const address = listener.address();
    if (!address || typeof address === "string") throw new Error("No test server port");
    const port = address.port;
    await new Promise<void>((resolve, reject) =>
      listener.close((error) => (error ? reject(error) : resolve()))
    );
    const logfile = join(directory, "server.log");
    const fd = openSync(logfile, "w");
    const active = spawn(
      resolve(binary),
      ["standalone", "--port", String(port), "--health", "false", "--data-dir", data],
      { stdio: ["ignore", fd, fd] }
    );
    child = active;
    closeSync(fd);
    let failure: Error | undefined;
    let ready = false;
    active.once("error", (error) => {
      failure = error;
    });
    active.once("exit", (code, signal) => {
      if (active.killed) return; // stop() sent SIGTERM or SIGKILL.
      const status = signal ? `signal ${signal}` : `code ${code}`;
      // Keep server logs private and preserve the original request assertion.
      if (ready) console.warn(`Disposable Antfly server exited unexpectedly (${status})`);
      else failure ??= new Error(`Disposable Antfly server exited before readiness (${status})`);
    });
    url = `http://127.0.0.1:${port}`;
    for (let attempt = 0; !failure && attempt < 150; attempt++) {
      try {
        ready = (await fetch(`${url}/db/v1/tables`, { signal: AbortSignal.timeout(1000) })).ok;
        if (ready) break;
      } catch {
        /* Readiness reads only. */
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    if (failure) throw failure;
    if (!ready) throw new Error("Disposable Antfly server did not become ready");
  }
  try {
    if (baseline) await cp(baseline, data, { recursive: true, mode: constants.COPYFILE_FICLONE });
    await start();
  } catch (error) {
    await stop();
    await rm(directory, { recursive: true, force: true });
    throw error;
  }
  return {
    get url() {
      return url;
    },
    async saveBaseline(destination: string) {
      if (!(await stop())) throw new Error("Schema fixture did not stop gracefully");
      await cp(data, destination, { recursive: true, mode: constants.COPYFILE_FICLONE });
    },
    async close() {
      await stop();
      await rm(directory, { recursive: true, force: true });
    },
  };
}
