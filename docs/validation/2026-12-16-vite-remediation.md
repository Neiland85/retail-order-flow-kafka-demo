# Dependency security remediation - 2026-12-16

## Advisory

- Package: Vite.
- Advisory: GHSA-p4f5-76q4-ffq7.
- Reported severity: critical.
- Previous version: 8.3.4.
- Remediated version: 8.4.4.
- Dependency scope: development.

## Engineering decision

The exact dependency lockfile proposed by Dependabot
was evaluated before integration.

The change affected 23 development dependency entries.
Application source code and package.json were unchanged.

## Security delta

| Assessment | Before | After |
| --- | ---: | ---: |
| npm audit, all dependencies | 1 | 0 |
| npm audit, production dependencies | 0 | 0 |
| Introduced advisory findings | - | 0 |

## Regression evidence

| Suite | Passed |
| --- | ---: |
| TypeScript unit regression | 85/85 |
| PostgreSQL integration | 20/20 |
| Distributed resilience | 11/11 |
| Python security regression | 51/51 |
| Total | 167/167 |

The isolated engineering showcase completed successfully.

Source integrity, temporary resource cleanup and internal
runtime snapshot preservation were verified.

An initial test summary parser failed. Normalization of
the existing execution log reconciled all test counts
without repeating the regression.

## Integration identity

Validated candidate:

859c0548aba88ab6ec4dc5ebcbd68c7cce8b4919

Merged revision:

67fa9fb8ff51b45bf319970927caef6599e63390

Both revisions have identical Git trees.

GitHub verified the commit signatures.

Integration: [PR #10](https://github.com/Neiland85/retail-order-flow-kafka-demo/pull/10).

## Post-remediation verification

A new npm audit against the merged lockfile reported
zero findings in both dependency scopes.

Dependabot alert 6 reported state fixed at
2026-12-16T19:57:06Z.

The alert was not manually dismissed.

## Supply chain assurance

The complete lockfile inventory was reconciled against
175 SBOM components, with no missing or unexpected entries.

The production inventory was independently compared
against an isolated installation of 16 components.

All nine SBOM controls passed: one positive control
and eight negative controls.

The production dependency graph contained 17 edges,
including 15 required edges.

Inventory discrepancies, graph discrepancies and
unreachable components: zero.

These controls are separate from the 167 regression tests.

## Boundaries

These are recorded local engineering results and GitHub
remediation status observations.

They do not establish absence of all vulnerabilities,
independent certification or production authorization.

Private execution evidence is retained separately.
