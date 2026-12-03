# Changelog

What changed in epc_CAT, newest first.

## 1.0.1 - 2026-12-03 - Fixes for polars 1.x and first release on PyPI

### Added
- **Published on PyPI.** `.github/workflows/publish.yml` builds the package
  and publishes it whenever a push to `master` brings a `VERSION` in
  `setup.py` that PyPI does not have yet (or by hand from the Actions tab),
  then tags the commit `v<VERSION>` and creates the GitHub release. PyPI
  trusted publishing: no token.

### Fixed
- Appending a page whose columns differ from those already downloaded
  failed: `DataFrame.with_column` no longer exists in polars 1.x
  (`with_columns`) and `vstack` needs the columns in the same order.
- The category mappings used `replace(..., default=...)`, deprecated in
  polars 1.x; now `replace_strict`. The output is identical.
- `setup.py`: EUPL-1.2 as in `LICENSE` (it said MIT); minimum versions of
  numpy, polars (`>=1.0`) and requests instead of exact ones;
  `python_requires>=3.10`; classifiers; the repository's URL; authors
  Broto and Mor.
- README: installation from PyPI, the `merge` example and the licence.
