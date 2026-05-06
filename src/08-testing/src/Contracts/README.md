# Contracts

Avro contracts shared between the producer and consumer projects in this sample.

The single source of truth is the schema file under `../../schemas/`. The C# class
in this project is **generated** from that schema by `avrogen` — do not edit it by
hand.

## Layout

| Path                                  | Role                                  |
|---------------------------------------|---------------------------------------|
| `../../schemas/*.avsc`                | Avro schemas (source of truth)        |
| `CustomerUpgraded.cs` (auto-generated)| Generated C# `ISpecificRecord` mirror |
| `Contracts.csproj`                    | Wires the codegen into the build      |

## How regeneration is triggered

Generation happens **automatically on build** via an MSBuild target in
`Contracts.csproj`. The target:

1. Restores the local `Apache.Avro.Tools` dotnet tool if needed.
2. Globs every `*.avsc` under `../../schemas/` into `@(AvroSchema)`.
3. Compares schema mtimes against the stamp file at `obj/avro-generated.stamp`
   and skips when nothing changed.
4. Otherwise runs `avrogen` for each schema, refreshes the stamp, and registers
   the freshly generated `*.cs` files in `@(Compile)` before `CoreCompile`.

`EnableDefaultCompileItems` is turned off in this project — every source file
here is generated, so the target is the single source of truth for `@(Compile)`.

In practice you just edit a `.avsc` and run `dotnet build`; the corresponding
`.cs` file is regenerated before compilation. A second build with no changes
is a no-op.

## One-time bootstrap (fresh clone)

The tool manifest is committed (`src/08-testing/.config/dotnet-tools.json`), so
on a fresh clone you only need:

```bash
dotnet tool restore
```

…and the very first build will generate the contract classes. (The MSBuild target
itself runs `dotnet tool restore` defensively, so even this step is optional.)

## Manual regeneration

If you want to run the codegen by hand (e.g. to inspect the output before
committing), from `src/08-testing/`:

```bash
dotnet avrogen -s schemas/customer-upgraded.avsc src/Contracts --skip-directories
```

`--skip-directories` keeps the generated file flat at
`src/Contracts/CustomerUpgraded.cs` instead of nesting it under a `Contracts/`
subfolder that mirrors the Avro namespace.

## How the manifest was created

For reference (already done — you do not need to repeat these on a fresh clone):

```bash
# from src/08-testing/
dotnet new tool-manifest --force
dotnet tool install Apache.Avro.Tools
```
