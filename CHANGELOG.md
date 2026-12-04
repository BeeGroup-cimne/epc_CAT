# Changelog

What changed in epc_CAT, newest first.

## 1.1.0 - 2026-12-04 - Faster and resumable downloads

### Changed
- **Much faster downloads.** The datasets are paged by the row identifier
  (`$where=:id > '<last :id>'`, ordered by `:id`) instead of `$offset`, in
  pages of 50,000 rows instead of 1,000. With `$offset` every page took
  longer the deeper it was in the dataset (0.5 s at the start, 18 s at row
  30M), so `envelopes` (~38M rows) took days; now every page takes the same
  time and it downloads in ~1.5 h.
- Each page is saved to `<file>.parts/` as soon as it is downloaded instead
  of keeping the whole dataset in memory (`envelopes` needed more than 20 GB
  of RAM; now ~1 GB while downloading). If the download is interrupted,
  running it again resumes from the last saved page. At the end the pages
  are merged into the `.parquet` (written to a `.tmp` first) and the parts
  are removed.
- Failed requests are retried up to 10 times, waiting longer after each
  attempt, and then raise an error; before, they were retried forever and
  without waiting.

### Fixed
- README: `update=True` does not download everything again; it reuses the
  datasets already downloaded and adds the rows modified since then. And
  `merge` returns the merged DataFrame (it said it returned nothing).
- `.venv/` added to `.gitignore`.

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
