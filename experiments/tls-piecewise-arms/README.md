# RINGLINE-56 cachebench arms

Control and treatment `cachebench-ringline` binaries, each built into
`bins-rl55a.tgz` by bakeoff's `rack/build-ringline-only.toml` (bakeoff
be41bca) on the pilot context `01a23e97-0c6d-7088-8562-f507969fc5ec`:

| bins | ringline | build experiment |
|---|---|---|
| bins-rl56ctl.tgz | edf6de24 (RINGLINE-55) | 01a24efb-f848-7194-c60e-540b83b168d8 |
| bins-rl56a.tgz | f8a1015e (this prototype; library code as at 96742917) | 01a24f00-09ef-71e0-a76e-00bd5db95cdd |

- `mkbundle.sh OUT RINGLINE_REV` packs bakeoff be41bca and its pins with the
  ringline revision overridden (run from anywhere; reads ~/workspace).
- `arms.py`, run from an export of bakeoff be41bca's `cachebench/`, submits
  ringline TLS memory-tier arms at 256 B, 4 KiB, 64 KiB and 1 MiB, both bins,
  4 reps, each rep shuffled (seed 56), with `rack-rl55b.tgz`.
- `arms-rl56.json` is the list it submitted and `submitted-rl56.txt` the IDs.
- Read results with bakeoff's `rack/cells.py` on the pilot context, labels
  `r*-rl56ctl-*` against `r*-rl56pw-*`.
