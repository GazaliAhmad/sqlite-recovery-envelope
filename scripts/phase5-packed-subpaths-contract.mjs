import assert from "node:assert/strict";
import {
  mkdtempSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";

const repositoryRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase5-packed-subpaths-"),
);
const packRoot = join(tempRoot, "pack");
const consumerRoot = join(tempRoot, "consumer");
const npmCli = process.env.npm_execpath;
assert.equal(typeof npmCli, "string", "Run this contract through an npm script.");

function run(command, args, cwd) {
  const result = spawnSync(command, args, {
    cwd,
    encoding: "utf8",
    stdio: "pipe",
  });
  if (result.status !== 0) {
    throw new Error(
      [
        `Command failed: ${command} ${args.join(" ")}`,
        result.error?.message,
        result.stdout,
        result.stderr,
      ].filter(Boolean).join("\n"),
    );
  }
  return result;
}

try {
  mkdirSync(packRoot, { recursive: true });
  mkdirSync(consumerRoot, { recursive: true });
  const packageJson = JSON.parse(
    readFileSync(join(repositoryRoot, "package.json"), "utf8"),
  );
  assert.deepEqual(Object.keys(packageJson.exports), [
    ".",
    "./adapter",
    "./config",
    "./health",
    "./inspect",
    "./keep-watch",
    "./replay",
    "./routing",
    "./runtime",
    "./storage",
    "./types",
    "./package.json",
  ]);

  run(
    process.execPath,
    [
      npmCli,
      "pack",
      "--pack-destination",
      packRoot,
      "--cache",
      join(repositoryRoot, ".local", "npm-cache"),
    ],
    repositoryRoot,
  );
  const tarballs = readdirSync(packRoot).filter((entry) => entry.endsWith(".tgz"));
  assert.equal(tarballs.length, 1);
  const tarballPath = join(packRoot, tarballs[0]);

  run(
    process.execPath,
    [
      npmCli,
      "install",
      "--offline",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      "--package-lock=false",
      "--prefix",
      consumerRoot,
      "--cache",
      join(repositoryRoot, ".local", "npm-cache"),
      tarballPath,
    ],
    repositoryRoot,
  );
  writeFileSync(
    join(consumerRoot, "package.json"),
    JSON.stringify({ private: true, type: "module" }, null, 2),
  );

  writeFileSync(
    join(consumerRoot, "runtime-consumer.mjs"),
    `
      import assert from "node:assert/strict";
      import { createRequire } from "node:module";
      import * as root from "sqlite-recovery-envelope";
      import * as adapter from "sqlite-recovery-envelope/adapter";
      import * as config from "sqlite-recovery-envelope/config";
      import * as health from "sqlite-recovery-envelope/health";
      import * as inspect from "sqlite-recovery-envelope/inspect";
      import * as keepWatch from "sqlite-recovery-envelope/keep-watch";
      import * as replay from "sqlite-recovery-envelope/replay";
      import * as routing from "sqlite-recovery-envelope/routing";
      import * as runtime from "sqlite-recovery-envelope/runtime";
      import * as storage from "sqlite-recovery-envelope/storage";
      import * as types from "sqlite-recovery-envelope/types";

      assert.equal(typeof root.createEnvelopeRuntime, "function");
      assert.equal(typeof adapter.DeliveryRecoveryAdapter, "function");
      assert.equal(typeof config.resolveEnvelopeConfig, "function");
      assert.equal(typeof health.HealthTracker, "function");
      assert.equal(typeof inspect.inspectEnvelopeSnapshot, "function");
      assert.equal(typeof keepWatch.KeepWatchAdapter, "function");
      assert.equal(typeof replay.ReplayController, "function");
      assert.equal(typeof routing.assessRouting, "function");
      assert.equal(typeof runtime.EnvelopeRuntime, "function");
      assert.equal(typeof storage.SQLiteReservoir, "function");
      assert.deepEqual(Object.keys(types), []);

      const require = createRequire(import.meta.url);
      const manifest = require("sqlite-recovery-envelope/package.json");
      assert.equal(manifest.version, ${JSON.stringify(packageJson.version)});
      console.log("phase5-packed-subpaths-runtime-consumer: ok");
    `,
  );

  writeFileSync(
    join(consumerRoot, "types-consumer.ts"),
    `
      import { createEnvelopeRuntime } from "sqlite-recovery-envelope";
      import { DeliveryRecoveryAdapter } from "sqlite-recovery-envelope/adapter";
      import type { ResolvedEnvelopeConfig } from "sqlite-recovery-envelope/config";
      import { HealthTracker } from "sqlite-recovery-envelope/health";
      import {
        inspectEnvelopeSnapshot,
        type EnvelopeOperatorStoragePressureSnapshot,
        type InspectedEnvelopeSnapshot,
      } from "sqlite-recovery-envelope/inspect";
      import {
        KeepWatchAdapter,
        type KeepWatchConfig,
        type KeepWatchStatus,
      } from "sqlite-recovery-envelope/keep-watch";
      import { ReplayController } from "sqlite-recovery-envelope/replay";
      import { assessRouting } from "sqlite-recovery-envelope/routing";
      import { EnvelopeRuntime } from "sqlite-recovery-envelope/runtime";
      import { SQLiteReservoir } from "sqlite-recovery-envelope/storage";
      import type {
        EnvelopeConfig,
        EnvelopeSnapshot,
      } from "sqlite-recovery-envelope/types";

      type RootFactory = typeof createEnvelopeRuntime;
      type AdapterConstructor = typeof DeliveryRecoveryAdapter;
      type HealthConstructor = typeof HealthTracker;
      type ReplayConstructor = typeof ReplayController;
      type KeepWatchConstructor = typeof KeepWatchAdapter;
      type RoutingFunction = typeof assessRouting;
      type RuntimeConstructor = typeof EnvelopeRuntime;
      type StorageConstructor = typeof SQLiteReservoir;
      type InspectFunction = typeof inspectEnvelopeSnapshot;
      type PublicContracts =
        | RootFactory
        | AdapterConstructor
        | HealthConstructor
        | ReplayConstructor
        | KeepWatchConstructor
        | RoutingFunction
        | RuntimeConstructor
        | StorageConstructor
        | InspectFunction
        | ResolvedEnvelopeConfig
        | EnvelopeOperatorStoragePressureSnapshot
        | InspectedEnvelopeSnapshot
        | EnvelopeConfig
        | EnvelopeSnapshot;
      type ReferenceContracts = KeepWatchConfig | KeepWatchStatus;

      declare const contracts: PublicContracts;
      declare const referenceContracts: ReferenceContracts;
      void contracts;
      void referenceContracts;
    `,
  );
  writeFileSync(
    join(consumerRoot, "tsconfig.json"),
    JSON.stringify(
      {
        compilerOptions: {
          target: "ES2022",
          module: "NodeNext",
          moduleResolution: "NodeNext",
          strict: true,
          noEmit: true,
          skipLibCheck: false,
          verbatimModuleSyntax: true,
          typeRoots: [join(repositoryRoot, "node_modules", "@types")],
          types: ["node"],
        },
        include: ["types-consumer.ts"],
      },
      null,
      2,
    ),
  );

  run(process.execPath, [join(consumerRoot, "runtime-consumer.mjs")], consumerRoot);
  run(
    process.execPath,
    [join(repositoryRoot, "node_modules", "typescript", "bin", "tsc"), "-p", consumerRoot],
    consumerRoot,
  );
  console.log("phase5-packed-subpaths-contract: ok");
} finally {
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // npm and Node can briefly retain temporary handles on Windows; cleanup is best-effort.
  }
}
