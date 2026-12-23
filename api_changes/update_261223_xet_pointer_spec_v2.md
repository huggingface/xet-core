# The Xet pointer version URL is now `https://hf.co/spec/xet/v2`

**Date**: 2026-12-23
**Crates**: `xet_pointer_file`, `git_xet_v2` (re-exports it), `git_xet`

## What changed

The only version URL a pointer file may declare is now `https://hf.co/spec/xet/v2` instead of
`https://hf.co/spec/xet/v1`:

```text
version https://hf.co/spec/xet/v2
oid xet:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08
size 12345
```

`XetPointer::new` writes it. `XetPointer::parse` and `parse_file` return
`PointerError::UnsupportedVersion` for a v1 pointer. The other fields, the rules and the length are the
same, and no signature changed.

## Migration

- v1 pointers were only written before any release. There is no conversion: add the files again.
- Everything that reads or writes pointers must move to v2 together; a v1 reader rejects v2 pointers,
  and the reverse.
- The same hash and size now give a different Git blob ID.
