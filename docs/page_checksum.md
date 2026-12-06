# Storage integrity checks

Individual in-memory `Page` / `RowPage` objects do not carry a persistent
page checksum. `PagePool`, `Page::SetChecksum`, `DecodeDisk`
and the `TYB1` page format belong to the retired page storage implementation. `Page::IsValid` remains part of the current `Page` class.
They are not interfaces or format requirements of the current engine.

`PageManager::WriteFuzzyCheckpoint` writes a checksum over the complete
snapshot payload before the final checksum field using standard CRC-32C
(`Crc32C`, initial and final XOR `0xffffffff`). `LoadFuzzyCheckpoint`
(`StreamingCheckpointReader::VerifyFileCrc`) verifies the trailer before
decoding the payload and reports `Status::kCorrupt` on a mismatch. For
read-side compatibility with older snapshots, `VerifyFileCrc` also accepts the
legacy zero-seeded raw-register CRC (an intentional read-path exception to the
general no-on-disk-compatibility rule in
[ADR 0011](adr/0011-no-on-disk-compatibility.md), while new checkpoints always
write standard CRC-32C). PAX chunk data/footer checksums (`format_version = 2`,
the default) use the separate raw-register `Crc32cOf` convention; when
`TINYLAMB_NO_CRC` is set, the writer emits `format_version = 1` with no CRC
fields in the footer (readers accept both). See
[the format descriptions](page_format.md).

WAL record checksums and fixed-segment metadata have their own framing and
validation rules; see [WAL format](wal_format.md). A snapshot checksum does
not replace WAL-before-data ordering or protect unpersisted in-memory bytes.

Regression sources: `common/crc32c_test.cpp`, `page/page_manager_test.cpp`,
`recovery/checkpoint_manager_test.cpp`, and the PAX chunk tests under `table/`.
