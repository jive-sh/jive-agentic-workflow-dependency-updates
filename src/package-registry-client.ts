import type { Resources } from "@jive-sh/workflow-platform";
import { Data, Effect, Schema } from "effect";
import { callsWithOutages } from "./organization-calls";

export const PACKAGE_REGISTRY_RESOURCE = "packageRegistry";

export class PackageRegistryOperationError extends Data.TaggedError("PackageRegistryOperationError")<{
  readonly operation: string;
  readonly detail: string;
}> {}

const Publisher = Schema.Struct({
  repository: Schema.Struct({ owner: Schema.String, name: Schema.String }),
  workflowFile: Schema.String,
  environment: Schema.String,
  status: Schema.Literals(["validated", "unvalidated"]),
});

const PackageRecord = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  access: Schema.Literals(["public", "restricted"]),
  publishers: Schema.Array(Publisher),
});
export type PackageRecord = typeof PackageRecord.Type;

const GetPackageAnswer = Schema.Union([
  Schema.Struct({ status: Schema.Literal("found"), resource: PackageRecord }),
  Schema.Struct({ status: Schema.Literal("missing") }),
  Schema.Struct({ status: Schema.Literal("refused"), reason: Schema.String }),
]);
export type GetPackageAnswer = typeof GetPackageAnswer.Type;

/**
 * Typed client for the declared `packageRegistry` resource (`jive-resource-provider-package-registry@0.3.0`).
 *
 * TODO(jive-resource-provider-package-registry): when `packages.getVersion` / release tarball provenance lookup is
 * added to `jive-resource-provider-package-registry`, extend `verifyRelease` to verify the exact `releaseVersion`
 * dist-tag and provenance attestation in addition to `packages.get`.
 *
 * Its calls go through `callsWithOutages`, as the git-host operations' do.
 */
export const makePackageRegistryClient = (resources: Resources.IResources) => {
  const calls = callsWithOutages(resources);
  return {
    getPackage: (packageName: string) =>
      Effect.flatMap(
        Effect.gen(() =>
          calls.call({
            resource: PACKAGE_REGISTRY_RESOURCE,
            module: "packages",
            function: "get",
            args: { id: packageName },
          }),
        ),
        (raw) =>
          Schema.decodeUnknownEffect(GetPackageAnswer)(raw).pipe(
            Effect.mapError(
              (cause) =>
                new PackageRegistryOperationError({
                  operation: "packages.get",
                  detail: `invalid package registry answer: ${cause.message}`,
                }),
            ),
          ),
      ),
  };
};
