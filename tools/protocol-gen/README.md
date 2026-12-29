# protocol-gen

Builds the Rust message types for `crates/paseo-protocol` from the published
`@getpaseo/protocol` package. Needs Node 22.18 or later, `npm` (or `pnpm`) and
`rustfmt`.

```sh
npm install
npm run generate    # rewrites crates/paseo-protocol/src/generated
npm run compare     # checks the Rust crate against the original validator, message by message
npm run typecheck
```

`npm run generate` writes `src/generated/types.rs` and
`src/generated/schema.json` under `crates/paseo-protocol/` and formats
`types.rs` with `rustfmt`.

`npm run compare` makes valid and damaged messages of every kind and fails if
the two sides disagree. It uses seeds 1 and 8. Add `-- --seed 2` for a
different set. The comparison runs the `check_lines` example from
`crates/paseo-protocol` with `cargo`.

On a malformed web address, such as `from-the-future`, Paseo's validator throws
where it should refuse the message. The comparison counts that as a refusal, so
the port has to refuse it too, and shows how many there were as `threw`. Seed 8
makes one.

Fields that the daemon sends but its schema leaves out are listed in
`UNDECLARED` in `src/load.ts`. An entry is skipped when the schema already
declares the field.

To move to a new Paseo release:

1. Change the pinned `@getpaseo/protocol` version in `package.json` and run
   `npm install` (or `pnpm install`) to update the lockfile.
2. Run `npm run generate`.
3. Run `npm run typecheck` and `npm run compare`, then
   `cargo test -p paseo-protocol` from the repository root.
