---
name: Promotion
about: Issue template for promoting changes to stable deployments on a weekly basis
title: Promotion
labels: infra,no demo,operator
type: Chore
_priority: Medium
_start: 2024-02-27T09:00
_period: 7 days
---
- [ ] The title of this issue matches `Promotion yyyy-mm-dd`
- [ ] For `prod`
  - [ ] System administrator and operator determined the commit to be promoted
  - [ ] Operator created the promotion PR
- [ ] For `anvilprod`
  - [ ] System administrator and operator determined the commit to be promoted
  - [ ] System administrator and operator determined the procedure: blue-green if any of the promoted PRs is labeled `reindex:anvilprod` without a modifier, or with `reindex:catalogs`, or reindexes a large source, and in place otherwise (see [Promotions](https://github.com/DataBiosphere/azul/blob/develop/docs/blue-green-mode.md#promotions))
  - [ ] System administrator and operator determined the target instance: the [live instance](https://service.explore.anvilproject.org/deployment) for an in-place promotion, and the other instance for a blue-green promotion
  - [ ] Operator created the promotion PR, using the template for the target instance and the procedure
- [ ] This issue is part of the sprint that includes the date from the issue title
