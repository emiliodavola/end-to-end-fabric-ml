# Security policy

## Supported versions

This repository is a proof of concept. Security fixes are applied to the `main` branch only; no
versioned releases are supported.

## Reporting a vulnerability

Do **not** open a public issue for an unpatched vulnerability. Report it privately through GitHub's
[private vulnerability reporting](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability):
open the **Security** tab of this repository and choose **Report a vulnerability**.

Include:

- the affected file, command or notebook, and the commit;
- a minimal reproduction and the observed impact;
- whether a secret or credential may have been exposed (rotate it first; never paste a live secret
  into the report);
- any suggested fix.

## Scope

In scope: the Python scripts under `scripts/`, the forecast library under `src/fabric_forecast/`,
the Fabric item definitions under `fabric/`, the CI workflows, and the deployment and
parameterization logic.

Out of scope: the Microsoft Fabric service itself, third-party dependencies (report them upstream;
Dependabot and `pip-audit` track them here), the public NYC TLC dataset, and the committed Fabric
trial identifiers (tenant, capacity, workspace and lakehouse ids). They are not credentials: the
trial expires and is deprovisioned automatically, and the identifiers are kept for reproducibility
(see `docs/architecture-decisions.md`, D38).

## Handling secrets

The repository is scanned with gitleaks in pre-commit and CI. If you find a real secret, treat it as
compromised: rotate it at the provider first, then report it. Never paste a live secret into an
issue, a pull request or a security advisory.

`.env` and the generated `fabric/<profile>/parameter.yml` are gitignored and must stay out of Git.

## Response

This is a single-maintainer proof of concept. Reports are triaged on a best-effort basis, normally
within a few days. A confirmed issue is fixed on a branch, merged through a pull request, and
disclosed in the advisory after the fix ships.

## Safe harbor

Good-faith research that respects this policy, avoids privacy violations and service disruption, and
does not exfiltrate data is welcome.
