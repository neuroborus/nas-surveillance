---
name: documentation-maintenance
description: Update owning NAS Surveillance docs, reading routes, requirements clarifications and evidence together with their changes.
---

# Documentation Maintenance

Use the [document map](../../../docs/README.md) to identify owning pages.
Search the checkout for affected paths, anchors, identifiers, old behavior and
test commands. Keep versioned docs and check inventories aligned with the
actual change. Record approved requirements interpretations in
[reviewed requirements](../../../docs/product/REQUIREMENTS.md) and preserve
the supplied source bytes.

When changing agent instructions or skills, preserve authorization and reader
routes, put each rule at its owner, and use the platform's general skill
authoring guidance and validator when available. Keep each skill Markdown
file within the [repository limits](../../../docs/CONVENTIONS.md#documentation-and-working-data).
Route supporting files from their consumer, retain valid name and description
metadata, and check canonical symlinks.

Read the full changed docs and their consumers. Fix moved inbound links and
anchors, and rerun `just check-repo`. Hand the complete resulting instruction
trees to the distinct reviewer under the [development workflow](../../../docs/DEVELOPMENT.md).
