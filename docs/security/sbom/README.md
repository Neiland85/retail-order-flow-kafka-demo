# Software Bill of Materials

## Full dependency inventory

sbom-full.cdx.json represents the npm lockfile inventory,
including development, optional and peer dependencies.

It was generated using npm 10.9.9 in package-lock-only
mode with CycloneDX output.

The inventory contains 175 components and includes
Vite 8.4.4.

It is not a platform-specific installed inventory.

Component names and versions were reconciled against
the complete lockfile, including occurrence counts.

This inventory comparison does not establish independent
verification of every edge in the full dependency graph.

## Production dependency inventory

sbom-production.cdx.json represents the approved
production dependency graph.

The existing verification script compares this inventory
against an isolated production installation and checks
component identities, dependency edges and reachability.

Recorded verification on 2026-12-16:

| Control | Result |
| --- | ---: |
| Lockfile production components | 16 |
| Installed production components | 16 |
| Generated SBOM components | 16 |
| Approved SBOM components | 16 |
| Graph edges | 17 |
| Required edges | 15 |
| Inventory discrepancies | 0 |
| Graph discrepancies | 0 |
| Unreachable components | 0 |
| Adversarial controls passed | 9/9 |

Run the production verification:

    npm run security:sbom

The verification exercises positive and negative
controls for inventory and graph discrepancies.

Neither inventory alone establishes vulnerability
absence or production deployment authorization.

## Verification record

See the [dependency remediation record](../../validation/2026-12-16-vite-remediation.md).
