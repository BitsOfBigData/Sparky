# Contributing

Issues are very welcome: bugs, questions, ideas, and **proposed solutions**.

**Pull requests are not accepted**; they are closed automatically. This GitHub repository is a
read-only mirror of our own repository. Sparky runs inside other people's builds, so every change is
written and reviewed on our side, which keeps the supply chain short. It also saves you from waiting
for a review.

## Reporting a problem

Please include:

- the Spark, Sparky and Scala, Java or Python versions,
- the profile (`stock`, `singleNodeConfig`, `planRewrites` or `patchedEngine`),
- a minimal test that shows the problem, and whether it passes with the `stock` profile.

## Proposing a solution

Describe it in the issue: the cause you found, the approach, and what could break. Naming files and
functions helps; so does a failing test. A short explanation is more useful than a finished patch,
because we write the change ourselves.

## License

Sparky is licensed under the [Apache License 2.0](LICENSE); see also [NOTICE](NOTICE). By posting code
or text in an issue, you agree that it may be used in Sparky under the same license.
