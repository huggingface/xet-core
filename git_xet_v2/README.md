# git_xet_v2

`git_xet_v2` is the library behind `git-xet`'s support for Xet V2 repositories, whose
large files are stored as Xet pointers. The `git-xet` binary, built by the `git_xet`
crate, runs these commands alongside its Git LFS transfer agent.

## Installation

`git xet install` also registers the Git LFS transfer agent; this section describes the
filter set-up. Run `git xet install` (or `git-xet install`) to register the filter globally, or
`git xet install --local` inside a repository to register it in the repository's
shared config, or `git xet install --system` for system-wide registration. Global installation is the
default; it works outside a repository and follows Git's global
configuration location rules.

Installation sets:

```gitconfig
[filter "xet"]
    process = git-xet filter-process --smudge-passthrough
    required = true
```

Installation rejects conflicting `filter.xet.process` values before changing either
setting. When the process is absent or matches, it sets `filter.xet.required=true`,
replacing any existing values. Repeated installation leaves the same settings. Other scopes and included files are
left untouched; Git's usual configuration precedence still applies.

`git xet uninstall` removes the entire `filter.xet` section from global config,
including modified values. Use `--system` or `--local` to select another scope,
or `--all` to attempt removal from system, global, and current repository config.
`--local` uses the repository Git selects for the current directory, as
`git config --local` does. A scope without `filter.xet.process` or `filter.xet.required`
is skipped without being written, so `--all` works for non-root users whose system config
isn't writable; `--all` also skips the local scope outside a repository. Other failures,
such as a locked or unwritable config file that has a registration, are reported. `--all` still attempts every scope and returns the first error.

The repository's `pre-push` hook uploads staged data when you push. Only repositories that
store Xet pointers need it, so `git xet install` does not install it: git-xet installs it the
first time it stores a file as a Xet pointer, and `git xet clone` installs it in the clones it
sets up. `git xet uninstall --local` removes it. Neither command modifies attributes or
diff/merge configuration.

An existing `pre-push` hook is left unchanged, and git-xet prints its path. To upload
staged data when you push, edit that file (usually `.git/hooks/pre-push`; run
`git rev-parse --git-path hooks` to find the hooks directory) and add this line right
after the `#!` line, before any other command:

```sh
git-xet pre-push "$@" || exit 1
```

git-xet reads the refs being pushed from the hook's standard input. If the rest of the
hook also reads standard input, save it first and pass a copy to each:

```sh
input=$(cat)
printf '%s\n' "$input" | git-xet pre-push "$@" || exit 1
printf '%s\n' "$input" | the-rest-of-the-hook
```

## Process filter and local staging

`git-xet filter-process` is the required filter that installation registers.

- **Smudge** (checkout) leaves content unchanged, so Xet-stored files are checked out
  as pointer files.
- **Clean** (`git add`, `git commit -a`, and similar) decides per file:
  - valid Xet pointers and small files are stored in Git unchanged;
  - files larger than 10 MiB, or binary files larger than 100,000 bytes, are stored as
    Xet pointers. This is the same rule the Hub uses, so a file is stored the same way
    however it is uploaded;
  - files larger than 500 GB, and malformed or Git LFS pointers, make the command fail.
- The content of files stored as Xet pointers is deduplicated and saved under
  `.git/xet/staging/`, which linked worktrees share. Nothing is uploaded until push.
- Deduplication against data already on the Hub is optional and never prompts. It uses
  the first credential found: a token in the remote URL, `HF_TOKEN` (or
  `HUGGING_FACE_HUB_TOKEN`), the token saved by `hf auth login`, `.netrc`, your SSH key
  for SSH remotes, or a credential already stored in Git's credential helper. Public
  repositories need no credential. If the Hub cannot be reached quickly, git-xet
  deduplicates against local data only.

If git-xet cannot save the staged data when a command finishes, the command still
succeeds, because Git has already updated the index. git-xet then prints the affected
files; run `git add --renormalize -- <paths>` in that worktree to stage them again.
Staging is not cleaned up automatically.

## Pushing

`git push` works as usual. Before Git sends commits, the `pre-push` hook uploads the
staged data for Xet pointers in the commits being pushed, including earlier commits of
a new branch. A push that references no staged data never contacts the Hub, so pushing
to a mirror or another non-Hub remote is unaffected.

After a successful upload, the uploaded data is removed from the repository's local
staging area. Later `git add` runs that can reach the Hub still deduplicate against it
through the shared Xet cache. Staged files that were not part of the push stay staged. Because the removed data
now exists only on the Hub that received the push, push those commits to that Hub
repository first if you also push them to another one.

Uploading needs write access to the Hub repository. git-xet uses the same credentials as
remote deduplication, and may prompt through Git's credential helper. If authentication
fails, the push stops with a message naming the repository and how to provide
credentials.

The push also stops, before anything is uploaded, if earlier staged data is missing:
either git-xet previously reported that it could not save files, or staged files were
deleted. Re-stage the reported files with `git add --renormalize -- <paths>` and push
again. If the upload fails, staged data is kept and the next push uploads it again.

## Command contracts

Run `git-xet --help`, or put the binary on PATH and use `git xet --help`.

`fetch`, `pull`, `checkout` and `track` depend on how the repository stores its large files, which
git-xet reads from the root `.gitattributes` file in the index, or in `HEAD` when the index doesn't
have it. A repository whose root `.gitattributes` sets `filter=xet` uses Xet; any other is treated as
a Git LFS repository, including one that tracks nothing yet, and these commands run the matching
`git lfs` command, which needs git-lfs installed. `.gitattributes` files in subdirectories, and
attribute files outside the repository, such as `.git/info/attributes`, are ignored.

| Command | Contract for subsequent implementation PRs |
| --- | --- |
| `install [--local \| --system]` | Register the required `xet` filter and the Git LFS transfer agent; default scope is global. |
| `uninstall [--local \| --system \| --all]` | Remove the xet filter section and the Git LFS transfer agent configuration; default scope is global. `--local` also removes the pre-push hook. |
| `clone <git-clone-args...>` | Run `git clone`; for a repository that uses the `xet` filter, also register the filter and pre-push hook locally and download and reconstruct its Xet files as `pull` does. |
| `fetch [remote] [revision]` | Download the Xet files of a local revision (default HEAD) into the repository's cache, skipping files already cached; do not fetch Git refs or change the worktree. In a Git LFS repository, runs `git lfs fetch [remote [revision]]`. |
| `checkout [--force] [paths...]` | Reconstruct the files of indexed Xet pointers from local Xet data, without network access; `--force` also replaces modified files. In a Git LFS repository, runs `git lfs checkout [paths...]` and ignores `--force`. |
| `pull [remote] [--force]` | Download the Xet files the current checkout is missing (contacting the Hub only if some are), then reconstruct them as `checkout` does; `--force` also replaces modified files. Does not run `git pull` or change Git refs. In a Git LFS repository, runs `git lfs pull [remote]` and ignores `--force`. |
| `track [patterns...]` | In a Xet repository, explains that no patterns are needed and ignores them. In any other repository, runs `git lfs track` with the arguments unchanged. |
| `filter-process [--smudge-passthrough]` | Internal required filter; smudge returns stored bytes unchanged. `--smudge-passthrough` is accepted and ignored. |
| `pre-push <remote> <location>` | Internal hook receiving Git's ref updates on stdin; uploads the staged data they reference. |

Internal commands are hidden from top-level help but have their own `--help`.

When stderr is a terminal, the clean filter (`Staging Xet files`), `fetch`, `pull` and `clone`
(`Downloading Xet files`), `checkout` (`Checking out Xet files`) and the pre-push hook
(`Uploading Xet data`) show a progress line, redrawn in place.
Use `--` before paths beginning with `-`. Paths and clone locations retain native
OS strings; they are not interpolated into shell commands.

Clone runs `git clone` with its arguments unchanged, including non-UTF-8 paths,
and with the `xet` filter registered for that command only, so the checkout writes
pointer files unchanged even without a global installation. Git starts the filter
only for a repository whose attributes use it, and the filter reports that
worktree's location; this includes submodules checked out with
`--recurse-submodules`. Clone then sets up each reported worktree: it registers the
filter there, as `git xet install --local` does, installs the pre-push hook, and downloads
and reconstructs its Xet files as `pull` does. If that fails, the pointer checkout
stays in place and clone lists the worktrees to retry with `git xet install --local`
and `git xet pull`. A repository that does not use the filter,
or a clone that checks nothing out (such as `--no-checkout` or `--bare`), is left as
`git clone` made it. `clone --help` and `clone --version` show git-xet's help/version.

To clone without large files, set `GIT_XET_SKIP_SMUDGE` or `GIT_LFS_SKIP_SMUDGE` to
`1` (or `true`, `t`, `yes`, `y` or `on`, in any case). Clone then leaves large files as
pointers in both kinds of repositories:

- **Xet repositories:** clone still registers the filter and installs the pre-push hook,
  but skips the download. Run `git xet pull` later to download the Xet files.
- **Git LFS repositories:** clone passes `GIT_LFS_SKIP_SMUDGE=1` to `git clone`, so
  git-lfs skips the download. Run `git xet pull` (which runs `git lfs pull`) later to
  download the LFS files.

## Pointer API

The pointer format is implemented in the `xet_pointer_file` crate; git-xet re-exports
`XetPointer`, `HexHash`, `PointerError`, and `MAX_POINTER_SIZE`.

`HexHash` holds a hash as exactly 64 lowercase hexadecimal digits, the form
`MerkleHash::hex()` writes; every `HexHash` parses with `MerkleHash::from_hex`.
`XetPointer::new(HexHash, size)` creates a pointer with the current version. `to_string()` and `write_to()` serialize it as:

```text
version https://hf.co/spec/xet/v1
oid xet:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08
size 12345
```

`XetPointer::parse` returns `Ok(None)` for ordinary file data, a validated
pointer for native content, or a typed `PointerError` for recognized malformed,
unsupported-version, or LFS pointers. Input longer than `MAX_POINTER_SIZE` (200 bytes) is always
ordinary data. Otherwise it enforces UTF-8/LF
syntax with a final newline, unique required fields, exact version, lowercase
64-digit Xet hash, and a u64 decimal size with no leading zeroes except `0`.
The `hash`, `size`, and `version` fields are directly accessible. Empty lines and unknown
extension keys are accepted and discarded. `to_string()` and `write_to()` serialize
the stored version, hash, and size in canonical order.

`XetPointer::parse_file(path)` opens a file and returns `Ok(None)` without reading
it when its metadata shows a regular file larger than 200 bytes. Otherwise,
including when metadata is unavailable, it reads at most 201 bytes (the file may
grow, or report no size) before calling the byte parser. It returns `PointerFileError::Io` for file errors and
`PointerFileError::Pointer` for pointer validation errors, or `Ok(None)` for ordinary data.

Recognition scans at most 200 bytes for a native version URL or `oid xet:` line
(or an LFS version URL), so probing stays bounded even for large file input. The
streaming filter supplies the complete small blob or at least 201 bytes of a larger
input, so the parser can recognize oversized input as ordinary data. The size field
represents logical file size; file selection uses the actual input size.

## Development

```sh
cargo run -p git_xet -- --help
cargo test -p git_xet_v2
cargo test -p git_xet
cargo +nightly fmt -p git_xet_v2 -- --check
```

Unit tests cover pointer boundaries, malformed inputs, and canonical serialization.
Install/uninstall unit tests live beside their implementations and call the handlers
directly, using shared `TestRepo`/`TempHome` fixtures and serialized environment guards.
They cover filter registration/removal, process conflicts, required-value replacement,
idempotence, uninstall scopes, and install/uninstall error propagation. Tests need Git, but no Hub
credentials or network access.
